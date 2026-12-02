from app.celery_app import celery_app
from app.core.config import get_settings
from app.core.redis_client import get_redis
from app.services.task_service import ReportTaskService
from app.services.task_store import TaskStore


def get_task_service() -> ReportTaskService:
    store = TaskStore(get_redis(), get_settings().task_ttl_seconds)
    return ReportTaskService(store=store, celery_app=celery_app)
