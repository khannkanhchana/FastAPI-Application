from datetime import date, datetime
from enum import Enum
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

MAX_REPORT_DAYS = 366


class ReportType(str, Enum):
    sales = "sales"
    inventory = "inventory"
    users = "users"


class TaskStatus(str, Enum):
    PENDING = "PENDING"        # queued, waiting for a worker
    STARTED = "STARTED"        # picked up by a worker
    PROGRESS = "PROGRESS"      # running, progress info available
    SUCCESS = "SUCCESS"        # finished, result available
    FAILURE = "FAILURE"        # finished with an error
    RETRY = "RETRY"            # failed, will be retried
    CANCELLING = "CANCELLING"  # cancel requested while running
    CANCELLED = "CANCELLED"    # cancelled before or during execution


FINISHED_STATUSES = {TaskStatus.SUCCESS, TaskStatus.FAILURE, TaskStatus.CANCELLED}


# ---------- Requests ----------

class ReportRequest(BaseModel):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "report_type": "sales",
                    "start_date": "2026-01-01",
                    "end_date": "2026-03-31",
                    "duration_seconds": 20,
                    "simulate_failure": False,
                }
            ]
        }
    )

    report_type: ReportType = Field(description="Which report to generate.")
    start_date: date = Field(description="First day of the reporting period.")
    end_date: date = Field(description="Last day of the reporting period (inclusive).")
    duration_seconds: int = Field(
        default=20,
        ge=1,
        le=300,
        description="How long the simulated job should take. Use a high value to test cancellation.",
    )
    simulate_failure: bool = Field(
        default=False,
        description="Make the job fail halfway, to see the FAILURE status.",
    )

    @model_validator(mode="after")
    def check_period(self) -> "ReportRequest":
        if self.end_date < self.start_date:
            raise ValueError("end_date must be on or after start_date")
        days = (self.end_date - self.start_date).days + 1
        if days > MAX_REPORT_DAYS:
            raise ValueError(f"reporting period cannot exceed {MAX_REPORT_DAYS} days (got {days})")
        return self


# ---------- Responses ----------

class TaskCreatedResponse(BaseModel):
    task_id: UUID
    status: TaskStatus
    report_type: ReportType
    submitted_at: datetime
    status_url: str = Field(description="Poll this URL for the task status.")


class TaskProgress(BaseModel):
    current: int
    total: int
    percent: float
    message: str


class ReportResult(BaseModel):
    report_type: ReportType
    start_date: date
    end_date: date
    rows: int = Field(description="Number of rows (days) in the report.")
    summary: dict[str, float] = Field(description="Aggregated figures for the period.")
    file_name: str = Field(description="CSV file written by the worker into the reports directory.")
    generated_at: datetime


class TaskStatusResponse(BaseModel):
    task_id: UUID
    status: TaskStatus
    report_type: ReportType
    submitted_at: datetime
    progress: TaskProgress | None = None
    result: ReportResult | None = None
    error: str | None = None


class TaskCancelResponse(BaseModel):
    task_id: UUID
    status: Literal[TaskStatus.CANCELLED, TaskStatus.CANCELLING]
    message: str


class ErrorResponse(BaseModel):
    detail: str
