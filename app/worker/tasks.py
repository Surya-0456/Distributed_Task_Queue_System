"""
Task registry.

Every callable registered here can be referenced by name when submitting a job.
Add new tasks by decorating a function with @register_task.

Each task receives the job payload dict and must return a JSON-serialisable result.
Raising any exception is treated as a job failure (triggers retry / DLQ logic).
"""

from __future__ import annotations

import logging
import math
import random
import time
from typing import Any, Callable, Dict

logger = logging.getLogger(__name__)

_REGISTRY: Dict[str, Callable[[Dict[str, Any]], Any]] = {}


def register_task(name: str):
    """Decorator to register a function as an executable task."""
    def decorator(fn: Callable):
        _REGISTRY[name] = fn
        logger.debug("Registered task: %s", name)
        return fn
    return decorator


def get_task(name: str) -> Callable[[Dict[str, Any]], Any] | None:
    return _REGISTRY.get(name)


def list_tasks() -> list[str]:
    return list(_REGISTRY.keys())


# ---------------------------------------------------------------------------
# Built-in tasks
# ---------------------------------------------------------------------------

@register_task("add")
def task_add(payload: Dict[str, Any]) -> Any:
    """Add two numbers together."""
    a = payload.get("a", 0)
    b = payload.get("b", 0)
    result = a + b
    logger.info("add(%s, %s) = %s", a, b, result)
    return result


@register_task("sleep")
def task_sleep(payload: Dict[str, Any]) -> Any:
    """Sleep for `seconds` to simulate a slow task."""
    seconds = float(payload.get("seconds", 1))
    time.sleep(seconds)
    return {"slept": seconds}


@register_task("process_data")
def task_process_data(payload: Dict[str, Any]) -> Any:
    """Simulate data processing with a random workload."""
    items = payload.get("items", 100)
    delay_per_item = payload.get("delay_per_item", 0.005)
    time.sleep(items * delay_per_item)
    result = {"processed": items, "checksum": sum(range(items))}
    logger.info("process_data → %s", result)
    return result


@register_task("send_email")
def task_send_email(payload: Dict[str, Any]) -> Any:
    """Simulate sending an email (no actual SMTP)."""
    to = payload.get("to", "unknown@example.com")
    subject = payload.get("subject", "(no subject)")
    time.sleep(0.2)   # simulate network latency
    logger.info("Simulated email to %s: %s", to, subject)
    return {"delivered": True, "to": to}


@register_task("failing_task")
def task_failing(payload: Dict[str, Any]) -> Any:
    """Always fails — useful for testing retry / DLQ behaviour."""
    raise RuntimeError("This task always fails (intentional)")


@register_task("flaky_task")
def task_flaky(payload: Dict[str, Any]) -> Any:
    """Fails ~60 % of the time — tests retry logic."""
    if random.random() < 0.6:
        raise RuntimeError("Flaky failure (random)")
    return {"success": True}


@register_task("compute_primes")
def task_compute_primes(payload: Dict[str, Any]) -> Any:
    """Compute prime numbers up to `limit` (CPU-bound demo)."""
    limit = int(payload.get("limit", 1000))
    sieve = [True] * (limit + 1)
    sieve[0] = sieve[1] = False
    for i in range(2, int(math.isqrt(limit)) + 1):
        if sieve[i]:
            for j in range(i * i, limit + 1, i):
                sieve[j] = False
    primes = [i for i, v in enumerate(sieve) if v]
    return {"count": len(primes), "largest": primes[-1] if primes else None}
