# Distributed Task Queue

A production-like distributed task queue built with **Python**, **Redis**, **FastAPI**, and **Docker Compose**.  
Supports async job processing across multiple workers, priority-based scheduling, exponential-backoff retries, and dead-letter queues — mirroring real-world systems like Celery/RabbitMQ.

---

## Features

| Feature | Details |
|---|---|
| **Priority scheduling** | Three queues — `high`, `default`, `low` — dequeued in order |
| **Retry with backoff** | Configurable max retries; delay = `BACKOFF_BASE ^ attempt` seconds |
| **Dead-letter queue** | Permanently failed jobs moved to DLQ after all retries exhausted |
| **Worker heartbeat** | Each worker publishes health info to Redis every 10 s |
| **Crash recovery** | In-flight jobs tracked in `tq:processing`; a reaper re-queues jobs whose worker's heartbeat expired |
| **Job timeout** | Tasks running longer than `JOB_TIMEOUT` are failed and retried |
| **REST API** | Submit jobs, poll status, inspect workers and queue depths |
| **Multi-threading** | Each worker container runs N threads (configurable) |
| **Docker Compose** | One command to start Redis + API + 3 worker replicas |

---

## Architecture

```
┌──────────────┐     POST /jobs      ┌───────────────────┐
│   Client     │ ──────────────────► │   FastAPI (API)   │
│  (curl/demo) │ ◄────────────────── │   :8000           │
└──────────────┘   GET /jobs/:id     └─────────┬─────────┘
                                               │ LPUSH job_id
                                               ▼
                              ┌────────────────────────────┐
                              │          Redis              │
                              │  tq:queue:high             │
                              │  tq:queue:default   ◄──────┼── requeue on retry
                              │  tq:queue:low              │
                              │  tq:job:<id>  (job JSON)   │
                              │  tq:dlq       (failed)     │
                              │  tq:worker:<id> (health)   │
                              └────────────┬───────────────┘
                                           │ BRPOP (blocking)
                              ┌────────────▼───────────────┐
                              │  Worker Pool (3 replicas)  │
                              │  ┌────────┐ ┌────────┐     │
                              │  │Thread 1│ │Thread 2│ …   │
                              │  └────────┘ └────────┘     │
                              └────────────────────────────┘
```

---

## Quick Start

### Prerequisites
- Docker & Docker Compose installed

### 1. Clone & configure
```bash
git clone https://github.com/Surya-0456/Distributed_Task_Queue_System.git
cd Distributed_Task_Queue_System
cp .env.example .env
```

### 2. Start the stack
```bash
docker compose up --build
```

This starts:
- `tq-redis` — Redis 7 on port 6379
- `tq-api` — FastAPI server on port 8000
- 3 × `worker` replicas (each with 1 thread by default)

### 3. Submit a job
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{"task_name": "add", "payload": {"a": 10, "b": 32}, "priority": "high"}'
```

### 4. Poll status
```bash
curl http://localhost:8000/jobs/<job_id>
```

### 5. Run the demo script
```bash
pip install httpx
python scripts/demo.py
```

---

## API Reference

### `POST /jobs`
Submit a job.

**Body**
```json
{
  "task_name": "add",
  "payload":   {"a": 1, "b": 2},
  "priority":  "high",
  "max_retries": 3
}
```

**Response** `202 Accepted`
```json
{"job_id": "...", "status": "pending", "queue": "tq:queue:high"}
```

---

### `GET /jobs/{job_id}`
Poll job status.

**Response**
```json
{
  "job": {
    "id": "...",
    "task_name": "add",
    "status": "success",
    "result": 42,
    "retries": 0,
    "worker_id": "worker-1-t0",
    "created_at": "...",
    "finished_at": "..."
  }
}
```

Status values: `pending` → `running` → `success` | `failed` | `dead`

---

### `GET /workers`
List active workers and their health.

### `GET /stats`
Queue depth snapshot.

### `GET /tasks`
List all registered task names.

### `GET /health`
Liveness probe (`{"status": "ok"}`).

---

## Available Tasks

| Task | Payload | Description |
|---|---|---|
| `add` | `{"a": int, "b": int}` | Returns `a + b` |
| `sleep` | `{"seconds": float}` | Simulates latency |
| `process_data` | `{"items": int, "delay_per_item": float}` | Simulated data processing |
| `send_email` | `{"to": str, "subject": str}` | Simulated email delivery |
| `compute_primes` | `{"limit": int}` | Sieve of Eratosthenes |
| `flaky_task` | `{}` | Fails ~60 % — tests retry logic |
| `failing_task` | `{}` | Always fails — tests DLQ |

---

## Configuration

All settings are read from environment variables (or `.env`):

| Variable | Default | Description |
|---|---|---|
| `REDIS_URL` | `redis://localhost:6379` | Redis connection string |
| `WORKER_ID` | container hostname | Worker identifier prefix (leave unset with replicas so each gets a unique ID) |
| `WORKER_THREADS` | `1` | Threads per worker container |
| `MAX_RETRIES` | `3` | Default max retries per job |
| `RETRY_BACKOFF_BASE` | `2` | Seconds; delay = base^attempt |
| `JOB_TIMEOUT` | `300` | Max job execution time (s) |
| `DEAD_LETTER_TTL` | `604800` | DLQ entry TTL (7 days) |

---

## Running Tests

```bash
# Start Redis first (or use Docker)
docker run -d -p 6379:6379 redis:7-alpine

pip install -r requirements.txt
pytest tests/ -v
```

---

## Benchmark

```bash
python scripts/benchmark.py
```

Demonstrates ~60 % wall-clock reduction for 20 identical jobs when using 4 parallel worker threads vs. sequential execution.

---

## Project Structure

```
task-queue/
├── app/
│   ├── config.py           # Pydantic settings
│   ├── models/             # Job, WorkerInfo, API schemas
│   ├── queue/
│   │   ├── redis_client.py # Async + sync Redis clients
│   │   └── manager.py      # Enqueue / dequeue / DLQ logic
│   ├── worker/
│   │   ├── tasks.py        # Task registry + built-in tasks
│   │   ├── worker.py       # Worker class (retry, heartbeat)
│   │   └── runner.py       # Multi-thread entrypoint
│   └── api/
│       └── server.py       # FastAPI routes
├── tests/
│   └── test_queue.py       # Unit + integration tests
├── scripts/
│   ├── demo.py             # End-to-end demo
│   └── benchmark.py        # Sync vs parallel benchmark
├── docker-compose.yml
├── Dockerfile.api
├── Dockerfile.worker
├── requirements.txt
└── .env.example
```

---

## Key Design Decisions

- **Three-queue priority**: Redis lists give O(1) push/pop; BRPOP lets workers block efficiently instead of busy-polling.
- **Exponential backoff**: Prevents thundering herd on transient failures without a separate scheduler process.
- **Dead-letter queue**: Separates permanently failed jobs for manual inspection/replay without losing them.
- **Heartbeat via Redis TTL**: Worker entries expire automatically if a worker crashes — no separate cleanup job needed.
- **Crash recovery via heartbeats**: A popped job is recorded in the `tq:processing` hash (job → worker). If that worker's heartbeat key expires, a reaper thread re-queues the job and counts it as a failed attempt, so a job that keeps crashing workers ends up in the DLQ.
- **Validate early**: `POST /jobs` rejects unknown task names with `400` instead of letting them fail in a worker.
- **Sync Redis in workers, async in API**: Worker threads cannot use an event loop; the API layer is fully async for high throughput.
