"""Business logic for queuing, inspecting and cancelling report tasks."""

import logging
import uuid
from datetime import datetime, timezone

import redis
from celery import Celery, states
from celery.result import AsyncResult
from kombu.exceptions import OperationalError

from app.schemas.task import (
    FINISHED_STATUSES,
    ReportRequest,
    ReportResult,
    ReportType,
    TaskCancelResponse,
    TaskProgress,
    TaskStatus,
    TaskStatusResponse,
)
from app.services.task_store import TaskStore
from app.workers.report_tasks import CANCELLED_STATE, PROGRESS_STATE, generate_report

logger = logging.getLogger(__name__)


# ---------- Domain errors (translated to HTTP errors by the router) ----------

class TaskNotFoundError(Exception):
    pass


class TaskAlreadyFinishedError(Exception):
    def __init__(self, status: TaskStatus):
        self.status = status
        super().__init__(f"task already finished with status {status.value}")


class QueueUnavailableError(Exception):
    pass


# ---------- Service ----------

class ReportTaskService:
    def __init__(self, store: TaskStore, celery_app: Celery):
        self.store = store
        self.celery_app = celery_app

    def submit(self, request: ReportRequest) -> tuple[str, datetime]:
        task_id = str(uuid.uuid4())
        submitted_at = datetime.now(timezone.utc)
        try:
            # Save metadata first so the worker never sees an unknown task.
            self.store.create(task_id, request.report_type.value, submitted_at)
            generate_report.apply_async(
                args=[request.model_dump(mode="json")],
                task_id=task_id,
            )
        except (redis.RedisError, OperationalError) as exc:
            logger.exception("Could not queue report task")
            raise QueueUnavailableError(str(exc)) from exc
        return task_id, submitted_at

    def get_status(self, task_id: str) -> TaskStatusResponse:
        meta = self._get_meta(task_id)
        result = AsyncResult(task_id, app=self.celery_app)
        try:
            state = result.state
            info = result.info
        except (redis.RedisError, OperationalError) as exc:
            raise QueueUnavailableError(str(exc)) from exc

        status = self._map_status(state, cancel_requested=meta["cancel_requested"] == "1")
        response = TaskStatusResponse(
            task_id=task_id,
            status=status,
            report_type=ReportType(meta["report_type"]),
            submitted_at=datetime.fromisoformat(meta["submitted_at"]),
        )

        if state in (PROGRESS_STATE, CANCELLED_STATE) and isinstance(info, dict) and "current" in info:
            response.progress = TaskProgress(**info)
        elif state == states.SUCCESS:
            response.result = ReportResult(**info)
        elif state == states.FAILURE:
            response.error = f"{type(info).__name__}: {info}"
        if status == TaskStatus.CANCELLED:
            response.error = "Task was cancelled by the user."
        return response

    def cancel(self, task_id: str) -> TaskCancelResponse:
        current = self.get_status(task_id)
        if current.status in FINISHED_STATUSES:
            raise TaskAlreadyFinishedError(current.status)
        if current.status == TaskStatus.CANCELLING:
            return TaskCancelResponse(
                task_id=task_id,
                status=TaskStatus.CANCELLING,
                message="Cancellation already requested; the worker will stop at its next checkpoint.",
            )

        try:
            # 1) Flag checked by the worker -> stops a running task at the next step.
            self.store.request_cancel(task_id)
            # 2) Celery revoke -> workers discard the task if it is still queued.
            self.celery_app.control.revoke(task_id, terminate=False)
        except (redis.RedisError, OperationalError) as exc:
            raise QueueUnavailableError(str(exc)) from exc

        if current.status in (TaskStatus.PENDING, TaskStatus.RETRY):
            return TaskCancelResponse(
                task_id=task_id,
                status=TaskStatus.CANCELLED,
                message="Queued task cancelled; it will not be executed.",
            )
        return TaskCancelResponse(
            task_id=task_id,
            status=TaskStatus.CANCELLING,
            message="Task is running; it will stop at its next checkpoint.",
        )

    # ---------- helpers ----------

    def _get_meta(self, task_id: str) -> dict[str, str]:
        try:
            meta = self.store.get(task_id)
        except redis.RedisError as exc:
            raise QueueUnavailableError(str(exc)) from exc
        if meta is None:
            raise TaskNotFoundError(task_id)
        return meta

    @staticmethod
    def _map_status(state: str, cancel_requested: bool) -> TaskStatus:
        if state in (states.REVOKED, CANCELLED_STATE):
            return TaskStatus.CANCELLED
        if state in (states.SUCCESS, states.FAILURE):
            return TaskStatus(state)
        if cancel_requested:
            # Queued tasks are dropped by revoke; running ones are winding down.
            return TaskStatus.CANCELLED if state == states.PENDING else TaskStatus.CANCELLING
        if state == PROGRESS_STATE:
            return TaskStatus.PROGRESS
        if state in (states.STARTED, states.RETRY):
            return TaskStatus(state)
        return TaskStatus.PENDING
