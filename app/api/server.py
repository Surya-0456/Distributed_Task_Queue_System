"""
REST API — job submission, status polling, worker health, queue stats.

Endpoints
---------
POST   /jobs                → submit a job
GET    /jobs/{job_id}       → poll job status
GET    /workers             → list live workers
GET    /stats               → queue depth stats
GET    /tasks               → list registered task names
GET    /health              → liveness probe
"""

from __future__ import annotations

import logging

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from app.models import (
    Job,
    JobStatus,
    JobSubmitRequest,
    JobSubmitResponse,
    JobStatusResponse,
    WorkerInfo,
    WorkerListResponse,
    QueueStatsResponse,
)
from app.queue import enqueue, get_job, queue_lengths
from app.queue.redis_client import get_async_redis
from app.config import settings
from app.worker.tasks import get_task, list_tasks   # import registers built-in tasks

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("api")

app = FastAPI(
    title="Distributed Task Queue",
    description="Async job processing with priority scheduling, retries, and dead-letter queues.",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/jobs", response_model=JobSubmitResponse, status_code=202)
async def submit_job(body: JobSubmitRequest):
    """Submit a new job to the task queue."""
    if get_task(body.task_name) is None:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown task {body.task_name!r}. Available: {list_tasks()}",
        )
    job = Job(
        task_name=body.task_name,
        payload=body.payload,
        priority=body.priority,
        max_retries=body.max_retries,
    )
    await enqueue(job)
    queue_name = f"tq:queue:{job.priority.value}"
    return JobSubmitResponse(job_id=job.id, status=job.status, queue=queue_name)


@app.get("/jobs/{job_id}", response_model=JobStatusResponse)
async def get_job_status(job_id: str):
    """Poll the status of a previously submitted job."""
    job = await get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job {job_id!r} not found")
    return JobStatusResponse(job=job)


@app.get("/workers", response_model=WorkerListResponse)
async def list_workers():
    """Return all workers that have sent a heartbeat recently."""
    r = get_async_redis()
    pattern = f"{settings.worker_prefix}*"
    keys = await r.keys(pattern)
    workers = []
    for key in keys:
        raw = await r.get(key)
        if raw:
            try:
                workers.append(WorkerInfo.from_redis(raw))
            except Exception:
                pass
    return WorkerListResponse(workers=workers)


@app.get("/stats", response_model=QueueStatsResponse)
async def queue_stats():
    """Return current queue depths."""
    lengths = await queue_lengths()
    return QueueStatsResponse(**lengths)


@app.get("/tasks")
async def available_tasks():
    """List all registered task names."""
    return {"tasks": list_tasks()}
