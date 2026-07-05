"""
Admission control for LLM spend. Every request must acquire budget BEFORE
calling the provider; denial means the caller defers, so a 429 can never be
provoked by our own traffic (AC1, Constraint 2).

Accounting is per fixed 60-second window (the provider's own granularity),
kept in Redis hashes and mutated atomically by a Lua script — many workers
race for the same budget, so check-and-reserve must be one operation.

Per-customer budgets (AC2): a customer's first reserved_tpm tokens each
window come from their guaranteed reservation, untouchable by anyone else.
Beyond that they draw from the shared pool (total capacity minus all
reservations) like everyone else. A request is split reserved-first, so a
customer inside their reservation can never be starved by a noisy neighbour.

Reservations are made on an estimate and settled to the provider's actual
usage afterwards, with a safety margin absorbing estimate error in between.
"""

import random
import time
from dataclasses import dataclass
from typing import Awaitable, Callable, Optional

from sqlalchemy import func, select

from src.config import settings
from src.utils.db import async_session_factory
from src.utils.redis_client import redis_client

_ACQUIRE_LUA = """
local est = tonumber(ARGV[1])
local rpm_limit = tonumber(ARGV[2])
local tpm_limit = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])
local customer = ARGV[5]
local reserved = tonumber(ARGV[6])
local shared_pool = tonumber(ARGV[7])

local rpm = tonumber(redis.call('HGET', KEYS[1], 'rpm') or '0')
local tpm = tonumber(redis.call('HGET', KEYS[1], 'tpm') or '0')
local shared = tonumber(redis.call('HGET', KEYS[1], 'shared') or '0')
local cust = tonumber(redis.call('HGET', KEYS[2], customer) or '0')

if rpm + 1 > rpm_limit then
    return {0, 'rpm_exhausted', 0}
end
if tpm + est > tpm_limit then
    return {0, 'tpm_exhausted', 0}
end

local from_reserved = reserved - cust
if from_reserved < 0 then from_reserved = 0 end
if from_reserved > est then from_reserved = est end
local from_shared = est - from_reserved

if shared + from_shared > shared_pool then
    return {0, 'customer_budget_exhausted', 0}
end

redis.call('HINCRBY', KEYS[1], 'rpm', 1)
redis.call('HINCRBY', KEYS[1], 'tpm', est)
if from_shared > 0 then
    redis.call('HINCRBY', KEYS[1], 'shared', from_shared)
end
redis.call('HINCRBY', KEYS[2], customer, est)
redis.call('EXPIRE', KEYS[1], ttl)
redis.call('EXPIRE', KEYS[2], ttl)
return {1, 'ok', from_shared}
"""

WINDOW_SECONDS = 60
KEY_TTL = 180  # current window + grace for late settles
BUDGET_CACHE_SECONDS = 30


@dataclass
class RateLimitDecision:
    allowed: bool
    reason: str
    retry_after: float = 0.0
    estimated_tokens: int = 0
    from_shared: int = 0


class RateLimiter:

    def __init__(
        self,
        prefix: str = "rl",
        rpm_limit: int = None,
        tpm_limit: int = None,
        budget_loader: Optional[Callable[[str], Awaitable[tuple[int, int]]]] = None,
    ):
        self.prefix = prefix
        self.rpm_limit = rpm_limit or settings.LLM_REQUESTS_PER_MINUTE
        self.tpm_limit = tpm_limit or settings.LLM_TOKENS_PER_MINUTE
        self._budget_loader = budget_loader or self._load_budgets_from_db
        self._budget_cache: dict = {}

    def _window(self) -> int:
        return int(time.time() // WINDOW_SECONDS)

    def _keys(self) -> tuple[str, str]:
        win = self._window()
        return f"{self.prefix}:{win}:tot", f"{self.prefix}:{win}:cust"

    async def acquire(
        self, customer_id: str, estimated_tokens: int, lane: str = "hot"
    ) -> RateLimitDecision:
        # Cold work only runs while utilisation is below its ceiling — this
        # single number is the now-vs-later mechanism. The TPM margin absorbs
        # estimate error so a late settle can't breach the hard limit.
        util = settings.COLD_LANE_MAX_UTIL if lane == "cold" else settings.HOT_LANE_MAX_UTIL
        reserved, shared_pool = await self._budgets(customer_id)
        tot_key, cust_key = self._keys()

        allowed, reason, from_shared = await redis_client.eval(
            _ACQUIRE_LUA, 2, tot_key, cust_key,
            estimated_tokens,
            int(self.rpm_limit * util),
            int(self.tpm_limit * util * settings.RATE_LIMIT_TPM_MARGIN),
            KEY_TTL,
            customer_id,
            reserved,
            int(shared_pool * util),
        )
        if allowed:
            return RateLimitDecision(
                True, "ok", estimated_tokens=estimated_tokens, from_shared=int(from_shared)
            )
        seconds_left = WINDOW_SECONDS - (time.time() % WINDOW_SECONDS)
        return RateLimitDecision(
            False, reason,
            retry_after=seconds_left + random.uniform(0, 5),
            estimated_tokens=estimated_tokens,
        )

    async def settle(self, decision: RateLimitDecision, customer_id: str, actual_tokens: int) -> None:
        """Adjust the reservation to what the provider actually charged. The
        shared counter moves by the same fraction the acquire drew from it —
        an approximation (reserve state may have shifted), acceptable because
        the margin, not this counter, protects the hard limit."""
        est = decision.estimated_tokens
        delta = actual_tokens - est
        if not delta:
            return
        tot_key, cust_key = self._keys()
        await redis_client.hincrby(tot_key, "tpm", delta)
        await redis_client.hincrby(cust_key, customer_id, delta)
        if est and decision.from_shared:
            await redis_client.hincrby(tot_key, "shared", round(delta * decision.from_shared / est))
        await redis_client.expire(tot_key, KEY_TTL)
        await redis_client.expire(cust_key, KEY_TTL)

    async def utilisation(self) -> dict:
        """Live usage snapshot for backpressure and alerting."""
        tot_key, _ = self._keys()
        raw = await redis_client.hgetall(tot_key) or {}
        tpm, rpm = int(raw.get("tpm", 0)), int(raw.get("rpm", 0))
        return {
            "tpm_used": tpm,
            "rpm_used": rpm,
            "tpm_ratio": tpm / self.tpm_limit if self.tpm_limit else 0.0,
            "rpm_ratio": rpm / self.rpm_limit if self.rpm_limit else 0.0,
        }

    async def _budgets(self, customer_id: str) -> tuple[int, int]:
        cached = self._budget_cache.get(customer_id)
        if cached and time.time() - cached[2] < BUDGET_CACHE_SECONDS:
            return cached[0], cached[1]
        reserved, shared_pool = await self._budget_loader(customer_id)
        self._budget_cache[customer_id] = (reserved, shared_pool, time.time())
        return reserved, shared_pool

    async def _load_budgets_from_db(self, customer_id: str) -> tuple[int, int]:
        """reserved = this customer's guarantee; shared pool = margin-adjusted
        capacity minus ALL reservations (idle reservations are headroom the
        reserving customer paid for; the pool never includes them)."""
        from src.models import CustomerConfig

        async with async_session_factory() as session:
            reserved = (
                await session.execute(
                    select(CustomerConfig.reserved_tpm).where(
                        CustomerConfig.customer_id == customer_id
                    )
                )
            ).scalar_one_or_none() or 0
            total_reserved = (
                await session.execute(select(func.coalesce(func.sum(CustomerConfig.reserved_tpm), 0)))
            ).scalar_one()
        shared_pool = max(
            int(self.tpm_limit * settings.RATE_LIMIT_TPM_MARGIN) - total_reserved, 0
        )
        return reserved, shared_pool


rate_limiter = RateLimiter()
