"""Celery tasks executed by the worker process."""

import csv
import logging
import random
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from celery.exceptions import Ignore

from app.celery_app import celery_app
from app.core.config import get_settings
from app.core.redis_client import get_redis
from app.services.task_store import TaskStore

logger = logging.getLogger(__name__)

PROGRESS_STATE = "PROGRESS"
CANCELLED_STATE = "CANCELLED"
TOTAL_STEPS = 10

# Column definitions per report type: name -> (min, max) of the random daily value.
REPORT_COLUMNS: dict[str, dict[str, tuple[float, float]]] = {
    "sales": {"orders": (20, 200), "revenue_usd": (500.0, 12000.0)},
    "inventory": {"items_received": (0, 500), "items_shipped": (0, 450)},
    "users": {"signups": (5, 150), "active_users": (300, 5000)},
}


def _build_row(rng: random.Random, report_type: str, day: date) -> dict:
    row: dict = {"date": day.isoformat()}
    for column, (low, high) in REPORT_COLUMNS[report_type].items():
        row[column] = rng.randint(int(low), int(high)) if isinstance(low, int) else round(rng.uniform(low, high), 2)
    return row


def _summarise(report_type: str, rows: list[dict]) -> dict[str, float]:
    summary: dict[str, float] = {}
    for column in REPORT_COLUMNS[report_type]:
        values = [row[column] for row in rows]
        summary[f"total_{column}"] = round(sum(values), 2)
        summary[f"avg_{column}"] = round(sum(values) / len(values), 2)
    return summary


@celery_app.task(bind=True, name="reports.generate")
def generate_report(self, params: dict) -> dict:
    """Simulate a long-running report: build rows in steps, write a CSV, return a summary."""
    task_id = self.request.id
    settings = get_settings()
    store = TaskStore(get_redis(), settings.task_ttl_seconds)

    report_type = params["report_type"]
    start = date.fromisoformat(params["start_date"])
    end = date.fromisoformat(params["end_date"])
    step_delay = params["duration_seconds"] / TOTAL_STEPS

    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    chunk_size = -(-len(days) // TOTAL_STEPS)  # ceil division
    rng = random.Random(task_id)
    rows: list[dict] = []

    logger.info("Task %s: generating %s report for %d days", task_id, report_type, len(days))

    for step in range(1, TOTAL_STEPS + 1):
        progress = {
            "current": step - 1,
            "total": TOTAL_STEPS,
            "percent": round((step - 1) / TOTAL_STEPS * 100, 1),
            "message": f"Processing step {step}/{TOTAL_STEPS}",
        }

        # Cooperative cancellation checkpoint.
        if store.is_cancel_requested(task_id):
            logger.info("Task %s: cancelled at step %d", task_id, step)
            progress["message"] = f"Cancelled before step {step}/{TOTAL_STEPS}"
            self.update_state(state=CANCELLED_STATE, meta=progress)
            raise Ignore()  # stop without overwriting the CANCELLED state

        self.update_state(state=PROGRESS_STATE, meta=progress)

        if params.get("simulate_failure") and step == TOTAL_STEPS // 2 + 1:
            raise RuntimeError("Simulated failure: data source unavailable")

        time.sleep(step_delay)
        for day in days[(step - 1) * chunk_size: step * chunk_size]:
            rows.append(_build_row(rng, report_type, day))

    # Write the report file.
    reports_dir = Path(settings.reports_dir)
    reports_dir.mkdir(parents=True, exist_ok=True)
    file_name = f"{report_type}_{start}_{end}_{task_id[:8]}.csv"
    with open(reports_dir / file_name, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    logger.info("Task %s: report written to %s", task_id, file_name)
    return {
        "report_type": report_type,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "rows": len(rows),
        "summary": _summarise(report_type, rows),
        "file_name": file_name,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
