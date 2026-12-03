from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional

from pydantic import BaseModel, Field


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _uuid() -> str:
    return str(uuid.uuid4())


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class Priority(str, Enum):
    HIGH = "high"
    DEFAULT = "default"
    LOW = "low"


class JobStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    DEAD = "dead"           # moved to dead-letter queue


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------

class Job(BaseModel):
    id: str = Field(default_factory=_uuid)
    task_name: str
    payload: Dict[str, Any] = Field(default_factory=dict)
    priority: Priority = Priority.DEFAULT
    status: JobStatus = JobStatus.PENDING
    retries: int = 0
    max_retries: int = 3
    created_at: datetime = Field(default_factory=_now)
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    worker_id: Optional[str] = None
    error: Optional[str] = None
    result: Optional[Any] = None

    def to_redis(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_redis(cls, raw: str) -> "Job":
        return cls.model_validate_json(raw)


# ---------------------------------------------------------------------------
# Worker heartbeat
# ---------------------------------------------------------------------------

class WorkerInfo(BaseModel):
    worker_id: str
    status: str = "idle"          # idle | busy
    current_job_id: Optional[str] = None
    jobs_processed: int = 0
    jobs_failed: int = 0
    started_at: datetime = Field(default_factory=_now)
    last_heartbeat: datetime = Field(default_factory=_now)

    def to_redis(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_redis(cls, raw: str) -> "WorkerInfo":
        return cls.model_validate_json(raw)


# ---------------------------------------------------------------------------
# API request / response schemas
# ---------------------------------------------------------------------------

class JobSubmitRequest(BaseModel):
    task_name: str
    payload: Dict[str, Any] = Field(default_factory=dict)
    priority: Priority = Priority.DEFAULT
    max_retries: int = 3


class JobSubmitResponse(BaseModel):
    job_id: str
    status: JobStatus
    queue: str


class JobStatusResponse(BaseModel):
    job: Job


class WorkerListResponse(BaseModel):
    workers: list[WorkerInfo]


class QueueStatsResponse(BaseModel):
    high: int
    default: int
    low: int
    dead_letter: int
    total_pending: int
