from fastapi import FastAPI

from app.core.config import get_settings
from app.routers import tasks

settings = get_settings()

app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    description=(
        "Background jobs with **Celery + Redis**.\n\n"
        "1. `POST /tasks/report` queues a long-running report job and returns a task id.\n"
        "2. `GET /tasks/{task_id}` shows its status, progress and result.\n"
        "3. `DELETE /tasks/{task_id}` cancels it.\n\n"
        "Monitor workers and tasks in Flower at http://localhost:5555."
    ),
)

app.include_router(tasks.router)


@app.get("/", tags=["Health"], summary="Health check")
def root() -> dict[str, str]:
    return {"status": "ok", "docs": "/docs"}
