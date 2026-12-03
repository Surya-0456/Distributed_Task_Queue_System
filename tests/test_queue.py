"""
Tests for the Distributed Task Queue system.

Run with:
    pytest tests/ -v

Note: These tests use a real Redis instance. Set REDIS_URL env var
or start Redis locally before running.
"""

from __future__ import annotations

import time
import threading
import pytest
import pytest_asyncio

from app.models import Job, JobStatus, Priority
from app.config import settings


# ---------------------------------------------------------------------------
# Helpers / fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def flush_redis():
    """Flush test keys before each test (non-destructive pattern-based)."""
    from app.queue.redis_client import get_sync_redis
    r = get_sync_redis()
    for pattern in ["tq:job:*", "tq:queue:*", "tq:dlq", "tq:worker:*", "tq:processing"]:
        keys = r.keys(pattern)
        if keys:
            r.delete(*keys)
    yield


# ---------------------------------------------------------------------------
# Model tests
# ---------------------------------------------------------------------------

class TestJobModel:
    def test_default_status_is_pending(self):
        job = Job(task_name="add", payload={"a": 1, "b": 2})
        assert job.status == JobStatus.PENDING

    def test_default_priority_is_default(self):
        job = Job(task_name="add")
        assert job.priority == Priority.DEFAULT

    def test_serialise_roundtrip(self):
        job = Job(task_name="sleep", payload={"seconds": 1}, priority=Priority.HIGH)
        restored = Job.from_redis(job.to_redis())
        assert restored.id == job.id
        assert restored.task_name == job.task_name
        assert restored.priority == job.priority


# ---------------------------------------------------------------------------
# Queue manager tests
# ---------------------------------------------------------------------------

class TestQueueManager:
    def test_enqueue_dequeue_sync(self):
        from app.queue import requeue_sync, dequeue_sync
        from app.queue.manager import update_job_sync

        job = Job(task_name="add", payload={"a": 3, "b": 4})
        requeue_sync(job)

        fetched = dequeue_sync()
        assert fetched is not None
        assert fetched.id == job.id

    def test_priority_ordering(self):
        """HIGH priority jobs must be dequeued before DEFAULT and LOW."""
        from app.queue import requeue_sync, dequeue_sync

        low_job = Job(task_name="add", priority=Priority.LOW)
        default_job = Job(task_name="add", priority=Priority.DEFAULT)
        high_job = Job(task_name="add", priority=Priority.HIGH)

        requeue_sync(low_job)
        requeue_sync(default_job)
        requeue_sync(high_job)

        first = dequeue_sync()
        assert first.id == high_job.id

        second = dequeue_sync()
        assert second.id == default_job.id

    def test_dead_letter_queue(self):
        from app.queue import send_to_dlq_sync
        from app.queue.redis_client import get_sync_redis

        job = Job(task_name="failing_task", max_retries=1, retries=1)
        send_to_dlq_sync(job)

        r = get_sync_redis()
        dlq_len = r.llen(settings.dead_letter_queue)
        assert dlq_len == 1

    def test_requeue_increments_correctly(self):
        from app.queue import requeue_sync, dequeue_sync

        job = Job(task_name="flaky_task", retries=1)
        requeue_sync(job)

        fetched = dequeue_sync()
        assert fetched.retries == 1


# ---------------------------------------------------------------------------
# Task registry tests
# ---------------------------------------------------------------------------

class TestTaskRegistry:
    def test_add_task(self):
        from app.worker.tasks import get_task
        fn = get_task("add")
        assert fn is not None
        assert fn({"a": 10, "b": 5}) == 15

    def test_compute_primes(self):
        from app.worker.tasks import get_task
        fn = get_task("compute_primes")
        result = fn({"limit": 50})
        assert result["count"] == 15
        assert result["largest"] == 47

    def test_unknown_task_returns_none(self):
        from app.worker.tasks import get_task
        assert get_task("nonexistent_xyz") is None

    def test_failing_task_raises(self):
        from app.worker.tasks import get_task
        fn = get_task("failing_task")
        with pytest.raises(RuntimeError):
            fn({})

    def test_list_tasks_contains_builtins(self):
        from app.worker.tasks import list_tasks
        tasks = list_tasks()
        for name in ["add", "sleep", "process_data", "send_email", "failing_task", "flaky_task"]:
            assert name in tasks


# ---------------------------------------------------------------------------
# Worker integration test (short, uses real threads)
# ---------------------------------------------------------------------------

class TestWorkerIntegration:
    def test_worker_processes_job(self):
        from app.queue import requeue_sync, dequeue_sync
        from app.queue.manager import update_job_sync, get_sync_redis
        from app.worker.worker import Worker

        job = Job(task_name="add", payload={"a": 7, "b": 8})
        requeue_sync(job)

        worker = Worker(worker_id="test-worker")
        stop = threading.Event()

        def run():
            j = dequeue_sync()
            if j:
                worker._process(j)
            stop.set()

        t = threading.Thread(target=run)
        t.start()
        stop.wait(timeout=5)

        from app.queue.redis_client import get_sync_redis
        r = get_sync_redis()
        import json
        raw = r.get(f"{settings.job_prefix}{job.id}")
        finished = Job.from_redis(raw)
        assert finished.status == JobStatus.SUCCESS
        assert finished.result == 15

    def test_worker_sends_failing_job_to_dlq(self):
        from app.queue import requeue_sync, dequeue_sync
        from app.queue.redis_client import get_sync_redis
        from app.worker.worker import Worker

        job = Job(task_name="failing_task", max_retries=1)
        requeue_sync(job)

        worker = Worker(worker_id="test-worker-dlq")

        def exhaust():
            for _ in range(job.max_retries + 2):
                j = dequeue_sync()
                if j:
                    worker._process(j)

        t = threading.Thread(target=exhaust)
        t.start()
        t.join(timeout=10)

        r = get_sync_redis()
        dlq_len = r.llen(settings.dead_letter_queue)
        assert dlq_len >= 1

    def test_slow_task_times_out(self):
        from app.worker.worker import run_with_timeout
        from app.worker.tasks import get_task

        with pytest.raises(TimeoutError):
            run_with_timeout(get_task("sleep"), {"seconds": 2}, timeout=0.2)
        assert run_with_timeout(get_task("add"), {"a": 2, "b": 3}, timeout=1) == 5


# ---------------------------------------------------------------------------
# Crash recovery (orphaned in-flight jobs)
# ---------------------------------------------------------------------------

class TestCrashRecovery:
    def test_dequeue_marks_job_in_flight_and_completion_clears_it(self):
        from app.queue import requeue_sync, blocking_dequeue_sync, complete_job_sync
        from app.queue.redis_client import get_sync_redis

        job = Job(task_name="add")
        requeue_sync(job)
        fetched = blocking_dequeue_sync(timeout=1, worker_id="w-alive")

        r = get_sync_redis()
        assert r.hget(settings.processing_key, job.id) == "w-alive"
        complete_job_sync(fetched)
        assert r.hget(settings.processing_key, job.id) is None

    def test_job_of_dead_worker_is_requeued(self):
        from app.queue import requeue_sync, blocking_dequeue_sync, dequeue_sync, recover_orphaned_jobs_sync

        job = Job(task_name="add", max_retries=3)
        requeue_sync(job)
        blocking_dequeue_sync(timeout=1, worker_id="w-dead")   # no heartbeat key → "crashed"

        assert recover_orphaned_jobs_sync() == 1
        again = dequeue_sync()
        assert again.id == job.id
        assert again.retries == 1
        assert again.status == JobStatus.PENDING

    def test_job_of_live_worker_is_left_alone(self):
        from app.queue import requeue_sync, blocking_dequeue_sync, recover_orphaned_jobs_sync
        from app.queue.redis_client import get_sync_redis

        r = get_sync_redis()
        r.set(f"{settings.worker_prefix}w-alive", "{}", ex=30)
        requeue_sync(Job(task_name="add"))
        blocking_dequeue_sync(timeout=1, worker_id="w-alive")

        assert recover_orphaned_jobs_sync() == 0

    def test_orphan_out_of_retries_goes_to_dlq(self):
        from app.queue import requeue_sync, blocking_dequeue_sync, recover_orphaned_jobs_sync
        from app.queue.redis_client import get_sync_redis

        job = Job(task_name="add", max_retries=1)
        requeue_sync(job)
        blocking_dequeue_sync(timeout=1, worker_id="w-dead")

        assert recover_orphaned_jobs_sync() == 1
        r = get_sync_redis()
        assert r.llen(settings.dead_letter_queue) == 1
        assert Job.from_redis(r.get(f"{settings.job_prefix}{job.id}")).status == JobStatus.DEAD


# ---------------------------------------------------------------------------
# API tests (using FastAPI TestClient)
# ---------------------------------------------------------------------------

class TestAPI:
    @pytest.fixture
    def client(self):
        from fastapi.testclient import TestClient
        from app.api.server import app
        return TestClient(app)

    def test_health(self, client):
        resp = client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

    def test_submit_job(self, client):
        resp = client.post("/jobs", json={
            "task_name": "add",
            "payload": {"a": 1, "b": 2},
            "priority": "high",
        })
        assert resp.status_code == 202
        data = resp.json()
        assert "job_id" in data
        assert data["status"] == "pending"
        assert "high" in data["queue"]

    def test_get_job_status(self, client):
        submit = client.post("/jobs", json={"task_name": "sleep", "payload": {"seconds": 0}})
        job_id = submit.json()["job_id"]

        resp = client.get(f"/jobs/{job_id}")
        assert resp.status_code == 200
        assert resp.json()["job"]["id"] == job_id

    def test_submit_unknown_task_returns_400(self, client):
        resp = client.post("/jobs", json={"task_name": "no_such_task"})
        assert resp.status_code == 400

    def test_get_missing_job_returns_404(self, client):
        resp = client.get("/jobs/does-not-exist")
        assert resp.status_code == 404

    def test_list_tasks(self, client):
        resp = client.get("/tasks")
        assert resp.status_code == 200
        assert "add" in resp.json()["tasks"]

    def test_queue_stats(self, client):
        client.post("/jobs", json={"task_name": "add", "payload": {"a": 1, "b": 1}})
        resp = client.get("/stats")
        assert resp.status_code == 200
        data = resp.json()
        assert data["total_pending"] >= 1
