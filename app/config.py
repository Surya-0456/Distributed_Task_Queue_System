from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    redis_url: str = "redis://localhost:6379"
    worker_id: str = "worker-1"

    # Retry / backoff
    max_retries: int = 3
    retry_backoff_base: int = 2          # seconds; delay = base ** attempt

    # Timeouts & TTLs (seconds)
    job_timeout: int = 300               # max execution time per job
    dead_letter_ttl: int = 604_800       # 7 days

    # Queue names
    queue_high: str = "tq:queue:high"
    queue_default: str = "tq:queue:default"
    queue_low: str = "tq:queue:low"
    dead_letter_queue: str = "tq:dlq"

    # In-flight jobs: hash of job_id -> worker_id (used to recover jobs
    # from workers that crash mid-job)
    processing_key: str = "tq:processing"
    reaper_interval: int = 30            # seconds between orphan checks

    # Redis key prefixes
    job_prefix: str = "tq:job:"
    worker_prefix: str = "tq:worker:"

    class Config:
        env_file = ".env"


settings = Settings()
