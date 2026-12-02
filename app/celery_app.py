from celery import Celery

from app.core.config import get_settings

settings = get_settings()

celery_app = Celery(
    "report_worker",
    broker=settings.celery_broker_url,
    backend=settings.celery_result_backend,
    include=["app.workers.report_tasks"],
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    # Report STARTED state so clients can tell "queued" from "running".
    task_track_started=True,
    result_expires=settings.task_ttl_seconds,
    # Fetch one task at a time so queued tasks stay cancellable in the broker.
    worker_prefetch_multiplier=1,
    task_acks_late=True,
    broker_connection_retry_on_startup=True,
)
