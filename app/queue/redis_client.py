import redis.asyncio as aioredis
import redis as syncredis

from app.config import settings

# Async client — used by FastAPI
_async_pool: aioredis.Redis | None = None

# Sync client — used by worker threads
_sync_client: syncredis.Redis | None = None


def get_async_redis() -> aioredis.Redis:
    global _async_pool
    if _async_pool is None:
        _async_pool = aioredis.from_url(
            settings.redis_url,
            decode_responses=True,
        )
    return _async_pool


def get_sync_redis() -> syncredis.Redis:
    global _sync_client
    if _sync_client is None:
        _sync_client = syncredis.from_url(
            settings.redis_url,
            decode_responses=True,
        )
    return _sync_client
