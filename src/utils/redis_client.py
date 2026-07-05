import asyncio

import redis.asyncio as aioredis

from src.config import settings


class _LoopLocalRedis:
    """Async Redis connections bind to one event loop, but this app runs a
    fresh loop per Celery task. Recreate the client when the loop changes;
    the old one is garbage-collected with its dead loop."""

    def __init__(self, url: str):
        self._url = url
        self._loop = None
        self._client: aioredis.Redis | None = None

    def _get(self) -> aioredis.Redis:
        loop = asyncio.get_running_loop()
        if self._client is None or self._loop is not loop:
            self._client = aioredis.from_url(self._url, decode_responses=True)
            self._loop = loop
        return self._client

    def __getattr__(self, name):
        return getattr(self._get(), name)


redis_client = _LoopLocalRedis(settings.REDIS_URL)


async def get_redis() -> aioredis.Redis:
    return redis_client._get()
