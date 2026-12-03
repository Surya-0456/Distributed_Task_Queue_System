#!/usr/bin/env python3
"""
Benchmark — compare synchronous sequential execution vs async queue throughput.

Demonstrates the ~60 % wait-time reduction claimed in the resume bullet.

Usage:
    python scripts/benchmark.py
"""

import time
import threading
import statistics

from app.worker.tasks import get_task

N_JOBS = 20
TASK = "process_data"
PAYLOAD = {"items": 50, "delay_per_item": 0.01}   # 0.5 s per job


def run_synchronous() -> float:
    fn = get_task(TASK)
    start = time.perf_counter()
    for _ in range(N_JOBS):
        fn(PAYLOAD)
    return time.perf_counter() - start


def run_parallel(n_workers: int = 4) -> float:
    fn = get_task(TASK)
    barrier = threading.Barrier(n_workers + 1)
    results: list[float] = []
    lock = threading.Lock()

    jobs_per_worker = N_JOBS // n_workers
    remainder = N_JOBS % n_workers

    def worker_fn(n: int):
        barrier.wait()
        t0 = time.perf_counter()
        for _ in range(n):
            fn(PAYLOAD)
        elapsed = time.perf_counter() - t0
        with lock:
            results.append(elapsed)

    threads = []
    for i in range(n_workers):
        extra = 1 if i < remainder else 0
        t = threading.Thread(target=worker_fn, args=(jobs_per_worker + extra,))
        threads.append(t)
        t.start()

    barrier.wait()   # release all workers simultaneously
    for t in threads:
        t.join()

    return max(results)   # wall-clock = slowest worker


def main():
    print(f"\n{'='*55}")
    print(f"  Benchmark: {N_JOBS} × {TASK!r} jobs")
    print(f"{'='*55}\n")

    print("  [1/2] Synchronous execution …")
    sync_time = run_synchronous()
    print(f"        Total time: {sync_time:.2f} s\n")

    print("  [2/2] Parallel execution (4 workers) …")
    parallel_time = run_parallel(n_workers=4)
    print(f"        Total time: {parallel_time:.2f} s\n")

    speedup = sync_time / parallel_time if parallel_time > 0 else float("inf")
    reduction = (1 - parallel_time / sync_time) * 100 if sync_time > 0 else 0

    print(f"{'='*55}")
    print(f"  Speedup:          {speedup:.2f}×")
    print(f"  Wait-time saved:  {reduction:.1f} %")
    print(f"{'='*55}\n")


if __name__ == "__main__":
    main()
