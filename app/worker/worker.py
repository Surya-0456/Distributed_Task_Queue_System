"""
Worker — picks jobs off the queue and executes them.

Key behaviours
--------------
* Priority-based dequeue: high → default → low (via BRPOP)
* Exponential back-off retry:  delay = BACKOFF_BASE ** attempt  seconds
* Dead-letter queue: job sent to DLQ after max_retries exhausted
* Heartbeat thread: writes worker info to Redis every 10 s
* Job timeout: a task running longer than JOB_TIMEOUT counts as a failure
* Crash recovery: in-flight jobs are tracked in tq:processing (see manager)
"""

from __future__ import annotations

import logging
import os
import time
import threading
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional

from app.config import settings
from app.models import Job, JobStatus, WorkerInfo
from app.queue import (
    blocking_dequeue_sync,
    update_job_sync,
    complete_job_sync,
    send_to_dlq_sync,
    requeue_sync,
)
from app.queue.redis_client import get_sync_redis
from app.worker.tasks import get_task

logger = logging.getLogger(__name__)

_HEARTBEAT_INTERVAL = 10   # seconds


def run_with_timeout(fn: Callable[[Dict[str, Any]], Any], payload: Dict[str, Any], timeout: float) -> Any:
    """
    Run fn(payload) in a helper thread and wait at most `timeout` seconds.

    Python cannot force-kill a thread, so a task that overruns is abandoned
    (it is a daemon thread and finishes or dies with the process) and the
    job is treated as failed, which triggers the normal retry / DLQ path.
    """
    outcome: Dict[str, Any] = {}

    def target():
        try:
            outcome["value"] = fn(payload)
        except BaseException as exc:          # re-raised in the worker thread
            outcome["error"] = exc

    t = threading.Thread(target=target, daemon=True, name="task")
    t.start()
    t.join(timeout)
    if t.is_alive():
        raise TimeoutError(f"Task exceeded the {timeout}s timeout")
    if "error" in outcome:
        raise outcome["error"]
    return outcome.get("value")


class Worker:
    def __init__(self, worker_id: Optional[str] = None):
        self.worker_id = worker_id or os.environ.get("WORKER_ID", "worker-1")
        self._stop_event = threading.Event()
        self._info = WorkerInfo(worker_id=self.worker_id)
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, daemon=True, name="heartbeat"
        )

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def start(self):
        logger.info("Worker %s starting", self.worker_id)
        # Write the first heartbeat before taking any job, so other workers'
        # orphan check never mistakes this worker for a dead one.
        self._update_info(status="idle", current_job_id=None)
        self._heartbeat_thread.start()
        self._run_loop()

    def stop(self):
        logger.info("Worker %s stopping", self.worker_id)
        self._stop_event.set()

    # ------------------------------------------------------------------
    # Main processing loop
    # ------------------------------------------------------------------

    def _run_loop(self):
        while not self._stop_event.is_set():
            job = blocking_dequeue_sync(timeout=2, worker_id=self.worker_id)
            if job is None:
                continue
            self._process(job)

    def _process(self, job: Job):
        logger.info("Worker %s picked up job %s (%s)", self.worker_id, job.id, job.task_name)

        # Mark as running
        job.status = JobStatus.RUNNING
        job.started_at = datetime.now(timezone.utc)
        job.worker_id = self.worker_id
        update_job_sync(job)
        self._update_info(status="busy", current_job_id=job.id)

        task_fn = get_task(job.task_name)

        try:
            if task_fn is None:
                raise ValueError(f"Unknown task: {job.task_name!r}")

            result = run_with_timeout(task_fn, job.payload, settings.job_timeout)

            job.status = JobStatus.SUCCESS
            job.result = result
            job.error = None
            job.finished_at = datetime.now(timezone.utc)
            complete_job_sync(job)

            self._info.jobs_processed += 1
            logger.info("Job %s completed successfully", job.id)

        except Exception as exc:
            logger.warning("Job %s failed (attempt %d): %s", job.id, job.retries + 1, exc)
            job.error = str(exc)
            job.retries += 1

            if job.retries >= job.max_retries:
                job.status = JobStatus.FAILED
                update_job_sync(job)
                send_to_dlq_sync(job)
                self._info.jobs_failed += 1
            else:
                job.status = JobStatus.PENDING
                update_job_sync(job)
                backoff = settings.retry_backoff_base ** job.retries
                logger.info(
                    "Scheduling retry for job %s in %ds (attempt %d/%d)",
                    job.id, backoff, job.retries, job.max_retries,
                )
                # Sleep then re-enqueue (simple approach; production systems
                # use a separate delay queue / sorted set)
                time.sleep(backoff)
                requeue_sync(job)

        finally:
            self._update_info(status="idle", current_job_id=None)

    # ------------------------------------------------------------------
    # Heartbeat
    # ------------------------------------------------------------------

    def _heartbeat_loop(self):
        r = get_sync_redis()
        key = f"{settings.worker_prefix}{self.worker_id}"
        while not self._stop_event.is_set():
            self._info.last_heartbeat = datetime.now(timezone.utc)
            r.set(key, self._info.to_redis(), ex=_HEARTBEAT_INTERVAL * 3)
            time.sleep(_HEARTBEAT_INTERVAL)

    def _update_info(self, status: str, current_job_id: Optional[str]):
        self._info.status = status
        self._info.current_job_id = current_job_id
        r = get_sync_redis()
        key = f"{settings.worker_prefix}{self.worker_id}"
        r.set(key, self._info.to_redis(), ex=_HEARTBEAT_INTERVAL * 3)
