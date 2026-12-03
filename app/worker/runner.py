"""
Worker runner — entrypoint for the worker container.

Usage
-----
    python -m app.worker.runner                  # 1 thread
    WORKER_THREADS=4 python -m app.worker.runner # 4 threads
"""

from __future__ import annotations

import logging
import os
import signal
import socket
import threading

from app.config import settings
from app.queue import recover_orphaned_jobs_sync
from app.worker.tasks import list_tasks   # noqa: side-effect registers tasks
from app.worker.worker import Worker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger("runner")

_stop_event = threading.Event()


def _handle_signal(signum, frame):
    logger.info("Received signal %s — shutting down", signum)
    _stop_event.set()


def _reaper_loop():
    """Periodically re-queue jobs left behind by crashed workers."""
    while not _stop_event.is_set():
        try:
            n = recover_orphaned_jobs_sync()
            if n:
                logger.warning("Reaper recovered %d orphaned job(s)", n)
        except Exception:
            logger.exception("Reaper run failed")
        _stop_event.wait(settings.reaper_interval)


def main():
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    n_threads = int(os.environ.get("WORKER_THREADS", "1"))
    # Must be unique per container: every replica shares the same env vars,
    # so default to the hostname (Docker sets it to the container ID).
    base_id = os.environ.get("WORKER_ID") or socket.gethostname()

    logger.info("Registered tasks: %s", list_tasks())
    logger.info("Starting %d worker thread(s)", n_threads)

    workers = []
    threads = []

    for i in range(n_threads):
        wid = f"{base_id}-t{i}"
        w = Worker(worker_id=wid)
        workers.append(w)
        t = threading.Thread(target=w.start, name=wid, daemon=True)
        threads.append(t)
        t.start()

    threading.Thread(target=_reaper_loop, name="reaper", daemon=True).start()

    _stop_event.wait()   # block until SIGINT / SIGTERM

    for w in workers:
        w.stop()
    for t in threads:
        t.join(timeout=5)

    logger.info("All workers stopped. Bye.")


if __name__ == "__main__":
    main()
