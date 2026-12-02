from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings, read from environment variables or a .env file."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "Report Task Queue API"
    app_version: str = "1.0.0"

    # Redis is used for three things: Celery broker, Celery result backend,
    # and our own task metadata (submitted time, cancel flag, ...).
    redis_url: str = "redis://localhost:6379/2"
    celery_broker_url: str = "redis://localhost:6379/0"
    celery_result_backend: str = "redis://localhost:6379/1"

    # Where the worker writes generated CSV reports.
    reports_dir: str = "reports"

    # How long task metadata and results are kept (seconds).
    task_ttl_seconds: int = 24 * 60 * 60


@lru_cache
def get_settings() -> Settings:
    return Settings()
