#!/usr/bin/env python3
"""
Demo script — submits a batch of jobs and polls until all finish.

Usage (with the stack running):
    python scripts/demo.py
"""

import time
import httpx

BASE_URL = "http://localhost:8000"

JOBS = [
    {"task_name": "add",            "payload": {"a": 10, "b": 32},        "priority": "high"},
    {"task_name": "compute_primes", "payload": {"limit": 5000},            "priority": "default"},
    {"task_name": "process_data",   "payload": {"items": 200},             "priority": "low"},
    {"task_name": "send_email",     "payload": {"to": "dev@example.com",
                                                "subject": "Hello"},       "priority": "default"},
    {"task_name": "flaky_task",     "payload": {},                         "priority": "default"},
    {"task_name": "failing_task",   "payload": {},                         "priority": "low"},
    {"task_name": "sleep",          "payload": {"seconds": 0.5},           "priority": "high"},
]


def main():
    client = httpx.Client(base_url=BASE_URL, timeout=10)

    # --- submit ---
    print(f"\n{'='*55}")
    print("  Submitting jobs")
    print(f"{'='*55}")
    job_ids = []
    for job in JOBS:
        resp = client.post("/jobs", json=job)
        resp.raise_for_status()
        data = resp.json()
        job_ids.append(data["job_id"])
        print(f"  [{job['priority'].upper():8s}] {job['task_name']:<20s} → {data['job_id'][:8]}…")

    # --- queue stats ---
    print(f"\n{'='*55}")
    print("  Queue depths (after submit)")
    print(f"{'='*55}")
    stats = client.get("/stats").json()
    for k, v in stats.items():
        print(f"  {k:<20s}: {v}")

    # --- poll until done ---
    print(f"\n{'='*55}")
    print("  Polling until all jobs settle")
    print(f"{'='*55}")
    pending = set(job_ids)
    while pending:
        still_pending = set()
        for jid in pending:
            resp = client.get(f"/jobs/{jid}")
            if resp.status_code != 200:
                continue
            job = resp.json()["job"]
            status = job["status"]
            if status in ("pending", "running"):
                still_pending.add(jid)
            else:
                icon = "✓" if status == "success" else ("☠" if status == "dead" else "✗")
                print(f"  {icon} {job['task_name']:<20s} [{status}]  result={job.get('result')!r}")
        pending = still_pending
        if pending:
            time.sleep(1)

    # --- worker info ---
    print(f"\n{'='*55}")
    print("  Worker health")
    print(f"{'='*55}")
    workers = client.get("/workers").json()["workers"]
    if not workers:
        print("  (no workers reported yet)")
    for w in workers:
        print(f"  {w['worker_id']:<20s} {w['status']:<6s}  processed={w['jobs_processed']}  failed={w['jobs_failed']}")

    print(f"\n{'='*55}\n")


if __name__ == "__main__":
    main()
