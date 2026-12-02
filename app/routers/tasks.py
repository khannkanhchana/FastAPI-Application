from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Path, Request, status

from app.dependencies import get_task_service
from app.schemas.task import (
    ErrorResponse,
    ReportRequest,
    TaskCancelResponse,
    TaskCreatedResponse,
    TaskStatus,
    TaskStatusResponse,
)
from app.services.task_service import (
    QueueUnavailableError,
    ReportTaskService,
    TaskAlreadyFinishedError,
    TaskNotFoundError,
)

router = APIRouter(prefix="/tasks", tags=["Background Tasks"])

ServiceDep = Annotated[ReportTaskService, Depends(get_task_service)]
TaskIdPath = Annotated[UUID, Path(description="The id returned by POST /tasks/report.")]

NOT_FOUND = {"model": ErrorResponse, "description": "No task with this id."}
UNAVAILABLE = {"model": ErrorResponse, "description": "Redis / the task queue is unreachable."}


def _not_found(task_id: UUID) -> HTTPException:
    return HTTPException(status.HTTP_404_NOT_FOUND, f"Task {task_id} not found")


def _unavailable(exc: Exception) -> HTTPException:
    return HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, f"Task queue unavailable: {exc}")


@router.post(
    "/report",
    response_model=TaskCreatedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Queue a long-running report job",
    responses={503: UNAVAILABLE},
)
def create_report_task(body: ReportRequest, request: Request, service: ServiceDep) -> TaskCreatedResponse:
    """Queue a report-generation job on the Celery worker and return its task id
    immediately (**202 Accepted**). Poll `GET /tasks/{task_id}` for progress and result."""
    try:
        task_id, submitted_at = service.submit(body)
    except QueueUnavailableError as exc:
        raise _unavailable(exc)
    return TaskCreatedResponse(
        task_id=task_id,
        status=TaskStatus.PENDING,
        report_type=body.report_type,
        submitted_at=submitted_at,
        status_url=str(request.url_for("get_task_status", task_id=task_id)),
    )


@router.get(
    "/{task_id}",
    response_model=TaskStatusResponse,
    summary="Get task status and result",
    responses={404: NOT_FOUND, 503: UNAVAILABLE},
)
def get_task_status(task_id: TaskIdPath, service: ServiceDep) -> TaskStatusResponse:
    """Return the current status. `progress` is filled while running,
    `result` on SUCCESS and `error` on FAILURE / CANCELLED."""
    try:
        return service.get_status(str(task_id))
    except TaskNotFoundError:
        raise _not_found(task_id)
    except QueueUnavailableError as exc:
        raise _unavailable(exc)


@router.delete(
    "/{task_id}",
    response_model=TaskCancelResponse,
    summary="Cancel a queued (or running) task",
    responses={
        404: NOT_FOUND,
        409: {"model": ErrorResponse, "description": "Task already finished; nothing to cancel."},
        503: UNAVAILABLE,
    },
)
def cancel_task(task_id: TaskIdPath, service: ServiceDep) -> TaskCancelResponse:
    """Cancel a task. A queued task is revoked and never runs (`CANCELLED`);
    a running task stops at its next checkpoint (`CANCELLING`)."""
    try:
        return service.cancel(str(task_id))
    except TaskNotFoundError:
        raise _not_found(task_id)
    except TaskAlreadyFinishedError as exc:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"Task {task_id} already finished with status {exc.status.value}; cannot cancel",
        )
    except QueueUnavailableError as exc:
        raise _unavailable(exc)
