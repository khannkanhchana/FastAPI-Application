# Background Jobs & Task Queue API — FastAPI + Celery + Redis

A FastAPI application that queues long-running **report generation jobs** on a
**Celery** worker, using **Redis** as broker and result backend, and **Flower** for monitoring.

| Method | Endpoint | Description | Success code |
|---|---|---|---|
| `POST` | `/tasks/report` | Queue a long-running report job, return a task id | `202 Accepted` |
| `GET` | `/tasks/{task_id}` | Task status, progress and result | `200 OK` |
| `DELETE` | `/tasks/{task_id}` | Cancel a queued (or running) task | `200 OK` |

## How it works

```
 Client ──HTTP──▶ FastAPI (api) ──apply_async──▶ Redis db0 (broker) ──▶ Celery worker
    ▲                 │                                                      │
    │                 └──reads state──▶ Redis db1 (results) ◀──update_state──┘
    └── GET /tasks/{id}                 Redis db2 (task metadata + cancel flag)
                                        ./reports/*.csv  ◀── worker writes the report file
```

1. `POST /tasks/report` validates the request (Pydantic), records the task in Redis and
   sends it to the queue. It returns at once with a `task_id`.
2. The worker runs `reports.generate` in 10 steps, reporting `PROGRESS` after each step.
   When it finishes it writes a CSV into `reports/` and returns a summary.
3. `GET /tasks/{task_id}` reads the Celery state and returns status, progress, result or error.
4. `DELETE /tasks/{task_id}` cancels in two ways:
   - **queued task** → `celery.control.revoke()`; the worker discards it → `CANCELLED`
   - **running task** → a cancel flag in Redis is checked by the worker before every step,
     so it stops cleanly → `CANCELLING` then `CANCELLED`

### Task statuses

`PENDING` → `STARTED` → `PROGRESS` → `SUCCESS` / `FAILURE`, plus `CANCELLING` / `CANCELLED`.

### Error handling

| Code | When |
|---|---|
| `404` | Unknown `task_id` |
| `409` | `DELETE` on a task that already finished (`SUCCESS`, `FAILURE`, `CANCELLED`) |
| `422` | Invalid body or id (bad `report_type`, `end_date` before `start_date`, period > 366 days, `duration_seconds` outside 1–300, id not a UUID) |
| `503` | Redis / the queue is unreachable |

## Project structure

```
app/
├── main.py                 # FastAPI app, includes routers
├── celery_app.py           # Celery instance & configuration
├── dependencies.py         # Dependency injection (service factory)
├── core/
│   ├── config.py           # Settings (pydantic-settings, env vars)
│   └── redis_client.py     # Shared Redis client
├── routers/
│   └── tasks.py            # APIRouter: POST/GET/DELETE /tasks
├── schemas/
│   └── task.py             # Pydantic request/response models
├── services/
│   ├── task_service.py     # Submit / status / cancel logic
│   └── task_store.py       # Task metadata & cancel flag in Redis
└── workers/
    └── report_tasks.py     # Celery task that builds the report
docker-compose.yml          # redis, api, worker, flower
Dockerfile
requirements.txt
```

## Setup & run

### Option A — everything in Docker (recommended)

```bash
docker compose up -d --build
```

| Service | URL |
|---|---|
| Swagger UI | http://localhost:8000/docs |
| Flower (monitoring) | http://localhost:5555 |
| Redis | localhost:6379 |

Logs: `docker compose logs -f worker` · Stop: `docker compose down`

### Option B — run the API and worker locally (Redis in Docker)

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env

docker compose up -d redis

# terminal 1 — API
fastapi dev app/main.py

# terminal 2 — worker (on Windows add: --pool=solo)
celery -A app.celery_app worker --loglevel=info

# terminal 3 — Flower (optional)
celery -A app.celery_app flower --port=5555
```

## Example requests

### 1. Queue a report

```bash
curl -X POST http://localhost:8000/tasks/report \
  -H "Content-Type: application/json" \
  -d '{"report_type":"sales","start_date":"2026-01-01","end_date":"2026-03-31","duration_seconds":20}'
```

`202 Accepted`
```json
{
  "task_id": "9e9eb538-28f7-46aa-bd8a-553f8d9a5b35",
  "status": "PENDING",
  "report_type": "sales",
  "submitted_at": "2026-12-02T07:10:17.763906Z",
  "status_url": "http://localhost:8000/tasks/9e9eb538-28f7-46aa-bd8a-553f8d9a5b35"
}
```

Request fields: `report_type` (`sales` | `inventory` | `users`), `start_date`, `end_date`,
`duration_seconds` (1–300, default 20), `simulate_failure` (default `false`).

### 2. Check status

```bash
curl http://localhost:8000/tasks/9e9eb538-28f7-46aa-bd8a-553f8d9a5b35
```

While running:
```json
{
  "task_id": "9e9eb538-28f7-46aa-bd8a-553f8d9a5b35",
  "status": "PROGRESS",
  "report_type": "sales",
  "submitted_at": "2026-12-02T07:10:17.763906Z",
  "progress": {"current": 2, "total": 10, "percent": 20.0, "message": "Processing step 3/10"},
  "result": null,
  "error": null
}
```

When finished:
```json
{
  "task_id": "9e9eb538-28f7-46aa-bd8a-553f8d9a5b35",
  "status": "SUCCESS",
  "report_type": "sales",
  "submitted_at": "2026-12-02T07:10:17.763906Z",
  "progress": null,
  "result": {
    "report_type": "sales",
    "start_date": "2026-01-01",
    "end_date": "2026-03-31",
    "rows": 90,
    "summary": {"total_orders": 10177.0, "avg_orders": 113.08, "total_revenue_usd": 609783.11, "avg_revenue_usd": 6775.37},
    "file_name": "sales_2026-01-01_2026-03-31_9e9eb538.csv",
    "generated_at": "2026-12-02T07:10:22.867381Z"
  },
  "error": null
}
```

The CSV is saved in `./reports/`.

With `"simulate_failure": true`:
```json
{"status": "FAILURE", "error": "RuntimeError: Simulated failure: data source unavailable", "...": "..."}
```

### 3. Cancel a task

```bash
curl -X DELETE http://localhost:8000/tasks/9e9eb538-28f7-46aa-bd8a-553f8d9a5b35
```

Queued task:
```json
{"task_id": "...", "status": "CANCELLED", "message": "Queued task cancelled; it will not be executed."}
```

Running task:
```json
{"task_id": "...", "status": "CANCELLING", "message": "Task is running; it will stop at its next checkpoint."}
```

Already finished, `409 Conflict`:
```json
{"detail": "Task 9e9eb538-... already finished with status SUCCESS; cannot cancel"}
```

Unknown id, `404 Not Found`:
```json
{"detail": "Task 98fee978-f9e8-4297-94ef-5a0aed957d54 not found"}
```

## Testing in Swagger UI

1. Open http://localhost:8000/docs.
2. **POST /tasks/report** → *Try it out* → set `duration_seconds` to `60` → *Execute*. Copy the `task_id`.
3. **GET /tasks/{task_id}** → paste the id → run it a few times to watch `progress` go up.
4. **DELETE /tasks/{task_id}** → the status becomes `CANCELLING`, then `CANCELLED` on the next GET.
5. To cancel a *queued* task, submit three or more long jobs quickly (the worker runs 2 at a time), then delete the last one.
6. Watch the same tasks in Flower at http://localhost:5555.
