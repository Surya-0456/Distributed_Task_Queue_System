"""
Priority queue backed by three Redis lists:
  tq:queue:high     → highest priority (popped first)
  tq:queue:default  → normal priority
  tq:queue:low      → lowest priority

Jobs are stored as JSON in tq:job:<id>.
Dead-letter queue lives at tq:dlq (also a Redis list).

In-flight tracking (crash recovery)
-----------------------------------
When a worker pops a job it records it in the hash tq:processing
(job_id -> worker_id). The entry is removed when the job finishes, is
re-queued for retry, or goes to the DLQ. If a worker dies mid-job, its
heartbeat key expires; recover_orphaned_jobs_sync() then finds the job in
tq:processing and re-queues it (or sends it to the DLQ if out of retries).
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Optional

from app.config import settings
from app.models import Job, JobStatus, Priority
from app.queue.redis_client import get_async_redis, get_sync_redis

logger = logging.getLogger(__name__)

_PRIORITY_QUEUES = {
    Priority.HIGH: settings.queue_high,
    Priority.DEFAULT: settings.queue_default,
    Priority.LOW: settings.queue_low,
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _job_key(job_id: str) -> str:
    return f"{settings.job_prefix}{job_id}"


# ---------------------------------------------------------------------------
# Async API (used by FastAPI)
# ---------------------------------------------------------------------------

async def enqueue(job: Job) -> str:
    """Push a job onto the appropriate priority queue."""
    r = get_async_redis()
    queue_name = _PRIORITY_QUEUES[job.priority]

    pipe = r.pipeline()
    pipe.set(_job_key(job.id), job.to_redis())
    pipe.lpush(queue_name, job.id)
    await pipe.execute()

    logger.info("Enqueued job %s → %s", job.id, queue_name)
    return job.id


async def get_job(job_id: str) -> Optional[Job]:
    r = get_async_redis()
    raw = await r.get(_job_key(job_id))
    if raw is None:
        return None
    return Job.from_redis(raw)


async def update_job(job: Job) -> None:
    r = get_async_redis()
    await r.set(_job_key(job.id), job.to_redis())


async def queue_lengths() -> dict:
    r = get_async_redis()
    high = await r.llen(settings.queue_high)
    default = await r.llen(settings.queue_default)
    low = await r.llen(settings.queue_low)
    dlq = await r.llen(settings.dead_letter_queue)
    return {
        "high": high,
        "default": default,
        "low": low,
        "dead_letter": dlq,
        "total_pending": high + default + low,
    }


# ---------------------------------------------------------------------------
# Sync API (used by worker threads)
# ---------------------------------------------------------------------------

def dequeue_sync() -> Optional[Job]:
    """
    Blocking pop from priority queues in order: high → default → low.
    Returns None if all queues are empty (non-blocking check).
    """
    r = get_sync_redis()
    for queue_name in [
        settings.queue_high,
        settings.queue_default,
        settings.queue_low,
    ]:
        job_id = r.rpop(queue_name)
        if job_id:
            raw = r.get(_job_key(job_id))
            if raw:
                return Job.from_redis(raw)
    return None


def blocking_dequeue_sync(timeout: int = 2, worker_id: Optional[str] = None) -> Optional[Job]:
    """
    BRPOP with a timeout — worker blocks here instead of busy-waiting.
    Checks high → default → low in order.

    If worker_id is given, the job is recorded in tq:processing so it can be
    recovered if this worker crashes before finishing it.
    """
    r = get_sync_redis()
    result = r.brpop(
        [settings.queue_high, settings.queue_default, settings.queue_low],
        timeout=timeout,
    )
    if result is None:
        return None
    _, job_id = result
    if worker_id is not None:
        r.hset(settings.processing_key, job_id, worker_id)
    raw = r.get(_job_key(job_id))
    if raw is None:
        r.hdel(settings.processing_key, job_id)
        return None
    return Job.from_redis(raw)


def update_job_sync(job: Job) -> None:
    r = get_sync_redis()
    r.set(_job_key(job.id), job.to_redis())


def complete_job_sync(job: Job) -> None:
    """Save the finished job and remove it from the in-flight hash."""
    r = get_sync_redis()
    pipe = r.pipeline()
    pipe.set(_job_key(job.id), job.to_redis())
    pipe.hdel(settings.processing_key, job.id)
    pipe.execute()


def send_to_dlq_sync(job: Job) -> None:
    """Move a permanently failed job to the dead-letter queue."""
    r = get_sync_redis()
    job.status = JobStatus.DEAD
    job.finished_at = datetime.now(timezone.utc)
    pipe = r.pipeline()
    pipe.set(_job_key(job.id), job.to_redis(), ex=settings.dead_letter_ttl)
    pipe.lpush(settings.dead_letter_queue, job.id)
    pipe.hdel(settings.processing_key, job.id)
    pipe.execute()
    logger.warning("Job %s moved to DLQ after %d retries", job.id, job.retries)


def requeue_sync(job: Job) -> None:
    """Push a failed job back onto its original queue for retry."""
    r = get_sync_redis()
    queue_name = _PRIORITY_QUEUES[job.priority]
    pipe = r.pipeline()
    pipe.set(_job_key(job.id), job.to_redis())
    pipe.lpush(queue_name, job.id)
    pipe.hdel(settings.processing_key, job.id)
    pipe.execute()
    logger.info("Re-queued job %s (attempt %d)", job.id, job.retries)


def recover_orphaned_jobs_sync() -> int:
    """
    Re-queue jobs whose worker has died (its heartbeat key expired).

    Each orphaned job counts as a failed attempt, so a job that keeps
    crashing workers ends up in the DLQ instead of looping forever.
    Safe to run from many workers at once: HDEL acts as the claim, so only
    the reaper whose HDEL returns 1 re-queues the job.

    Returns the number of jobs recovered.
    """
    r = get_sync_redis()
    recovered = 0
    for job_id, worker_id in r.hgetall(settings.processing_key).items():
        if r.exists(f"{settings.worker_prefix}{worker_id}"):
            continue                      # worker still alive
        if not r.hdel(settings.processing_key, job_id):
            continue                      # another reaper claimed it
        raw = r.get(_job_key(job_id))
        if raw is None:
            continue
        job = Job.from_redis(raw)
        if job.status in (JobStatus.SUCCESS, JobStatus.DEAD):
            continue                      # finished just before the crash

        job.retries += 1
        job.error = f"Worker {worker_id} died while running the job"
        job.worker_id = None
        logger.warning("Recovered orphaned job %s from dead worker %s", job_id, worker_id)
        if job.retries >= job.max_retries:
            job.status = JobStatus.FAILED
            send_to_dlq_sync(job)
        else:
            job.status = JobStatus.PENDING
            requeue_sync(job)
        recovered += 1
    return recovered
