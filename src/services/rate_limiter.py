"""
Admission control for LLM spend. Every request must acquire budget BEFORE
calling the provider; denial means the caller defers, so a 429 can never be
provoked by our own traffic (AC1, Constraint 2).

Accounting is per fixed 60-second window (the provider's own granularity),
kept in a Redis hash and mutated atomically by a Lua script — many workers
race for the same budget, so check-and-reserve must be one operation.
Reservations are made on an estimate and settled to the provider's actual
usage afterwards, with a safety margin absorbing estimate error in between.
"""

import random
import time
from dataclasses import dataclass

from src.config import settings
from src.utils.redis_client import redis_client

_ACQUIRE_LUA = """
local est = tonumber(ARGV[1])
local rpm_limit = tonumber(ARGV[2])
local tpm_limit = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])
local rpm = tonumber(redis.call('HGET', KEYS[1], 'rpm') or '0')
local tpm = tonumber(redis.call('HGET', KEYS[1], 'tpm') or '0')
if rpm + 1 > rpm_limit then
    return {0, 'rpm_exhausted'}
end
if tpm + est > tpm_limit then
    return {0, 'tpm_exhausted'}
end
redis.call('HINCRBY', KEYS[1], 'rpm', 1)
redis.call('HINCRBY', KEYS[1], 'tpm', est)
redis.call('EXPIRE', KEYS[1], ttl)
return {1, 'ok'}
"""

WINDOW_SECONDS = 60
KEY_TTL = 180  # current window + grace for late settles


@dataclass
class RateLimitDecision:
    allowed: bool
    reason: str
    retry_after: float = 0.0


class RateLimiter:

    def __init__(self, prefix: str = "rl", rpm_limit: int = None, tpm_limit: int = None):
        self.prefix = prefix
        self.rpm_limit = rpm_limit or settings.LLM_REQUESTS_PER_MINUTE
        self.tpm_limit = tpm_limit or settings.LLM_TOKENS_PER_MINUTE

    def _window_key(self) -> str:
        return f"{self.prefix}:{int(time.time() // WINDOW_SECONDS)}:tot"

    def _lane_limits(self, lane: str) -> tuple[float, float]:
        # Cold work only runs while utilisation is below its ceiling — this
        # single number is the now-vs-later mechanism. The TPM margin absorbs
        # token estimate error so a late settle can't push us over the
        # provider's hard limit.
        util = settings.COLD_LANE_MAX_UTIL if lane == "cold" else settings.HOT_LANE_MAX_UTIL
        return self.rpm_limit * util, self.tpm_limit * util * settings.RATE_LIMIT_TPM_MARGIN

    async def acquire(self, estimated_tokens: int, lane: str = "hot") -> RateLimitDecision:
        rpm_limit, tpm_limit = self._lane_limits(lane)
        allowed, reason = await redis_client.eval(
            _ACQUIRE_LUA, 1, self._window_key(),
            estimated_tokens, int(rpm_limit), int(tpm_limit), KEY_TTL,
        )
        if allowed:
            return RateLimitDecision(True, "ok")
        seconds_left = WINDOW_SECONDS - (time.time() % WINDOW_SECONDS)
        return RateLimitDecision(
            False, reason, retry_after=seconds_left + random.uniform(0, 5)
        )

    async def settle(self, estimated_tokens: int, actual_tokens: int) -> None:
        """Adjust the reservation to what the provider actually charged.
        Applied to the current window: a credit frees budget for the next
        caller, an overrun debits headroom the margin already protects."""
        delta = actual_tokens - estimated_tokens
        if delta:
            key = self._window_key()
            await redis_client.hincrby(key, "tpm", delta)
            await redis_client.expire(key, KEY_TTL)

    async def utilisation(self) -> dict:
        """Live usage snapshot for backpressure and alerting."""
        raw = await redis_client.hgetall(self._window_key()) or {}
        tpm, rpm = int(raw.get("tpm", 0)), int(raw.get("rpm", 0))
        return {
            "tpm_used": tpm,
            "rpm_used": rpm,
            "tpm_ratio": tpm / self.tpm_limit if self.tpm_limit else 0.0,
            "rpm_ratio": rpm / self.rpm_limit if self.rpm_limit else 0.0,
        }


rate_limiter = RateLimiter()
