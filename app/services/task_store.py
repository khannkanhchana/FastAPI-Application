"""Small Redis-backed store for task metadata.

Celery's result backend reports PENDING for *any* unknown id, so on its own it
can't tell "queued" from "never existed". We record every submitted task here,
which lets the API return 404 for unknown ids, and we keep a cancel flag that
the worker checks while it runs (cooperative cancellation, works on any pool,
including Windows' solo pool).
"""

from datetime import datetime

import redis

KEY_PREFIX = "report-task:"


class TaskStore:
    def __init__(self, client: redis.Redis, ttl_seconds: int = 86400):
        self.client = client
        self.ttl_seconds = ttl_seconds

    @staticmethod
    def _key(task_id: str) -> str:
        return f"{KEY_PREFIX}{task_id}"

    def create(self, task_id: str, report_type: str, submitted_at: datetime) -> None:
        key = self._key(task_id)
        pipe = self.client.pipeline()
        pipe.hset(
            key,
            mapping={
                "report_type": report_type,
                "submitted_at": submitted_at.isoformat(),
                "cancel_requested": "0",
            },
        )
        pipe.expire(key, self.ttl_seconds)
        pipe.execute()

    def get(self, task_id: str) -> dict[str, str] | None:
        data = self.client.hgetall(self._key(task_id))
        return data or None

    def request_cancel(self, task_id: str) -> None:
        self.client.hset(self._key(task_id), "cancel_requested", "1")

    def is_cancel_requested(self, task_id: str) -> bool:
        return self.client.hget(self._key(task_id), "cancel_requested") == "1"
