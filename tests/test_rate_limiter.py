"""Rate limiter and per-customer budget tests (AC1, AC2, Constraints 2-3).
Require docker-compose Redis + Postgres."""

import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

from src.services.llm_client import RateLimitError
from src.services.pipeline_steps import step_machine
from src.services.rate_limiter import RateLimitDecision, RateLimiter
from src.models import StepStatus
from src.tasks.celery_tasks import execute_step
from tests.test_worker import make_step

CUSTOMER_A = "aaaaaaaa-0000-0000-0000-000000000001"
CUSTOMER_B = "bbbbbbbb-0000-0000-0000-000000000002"


def fresh_limiter(rpm=100, tpm=100, reservations=None) -> RateLimiter:
    """Unique key prefix per test (no window-state bleed) and an injected
    budget loader so tests control reservations without touching the DB."""
    reservations = reservations or {}

    async def loader(customer_id: str):
        shared_pool = max(int(tpm * 0.9) - sum(reservations.values()), 0)
        return reservations.get(customer_id, 0), shared_pool

    return RateLimiter(
        prefix=f"rl-test-{uuid.uuid4().hex[:8]}",
        rpm_limit=rpm, tpm_limit=tpm, budget_loader=loader,
    )


@pytest.mark.asyncio
async def test_acquire_within_limits_allows_and_reserves():
    limiter = fresh_limiter(tpm=10_000)

    decision = await limiter.acquire(CUSTOMER_A, 1_500)

    assert decision.allowed
    usage = await limiter.utilisation()
    assert usage["tpm_used"] == 1_500
    assert usage["rpm_used"] == 1


@pytest.mark.asyncio
async def test_tpm_exhaustion_denies_with_retry_after():
    limiter = fresh_limiter(tpm=4_000)  # margin 0.9 → 3600 usable

    assert (await limiter.acquire(CUSTOMER_A, 1_500)).allowed
    assert (await limiter.acquire(CUSTOMER_A, 1_500)).allowed
    denied = await limiter.acquire(CUSTOMER_A, 1_500)

    assert not denied.allowed
    assert denied.reason == "tpm_exhausted"
    assert 0 < denied.retry_after <= 65


@pytest.mark.asyncio
async def test_rpm_exhaustion_denies():
    limiter = fresh_limiter(rpm=2, tpm=10_000)

    assert (await limiter.acquire(CUSTOMER_A, 10)).allowed
    assert (await limiter.acquire(CUSTOMER_A, 10)).allowed
    denied = await limiter.acquire(CUSTOMER_A, 10)

    assert not denied.allowed
    assert denied.reason == "rpm_exhausted"


@pytest.mark.asyncio
async def test_exhausting_customer_a_does_not_touch_customer_b():
    """AC2 verbatim: A's spend cannot consume B's allocation."""
    # total 100, margin → 90 usable; A reserves 60, B reserves 30, shared = 0
    limiter = fresh_limiter(tpm=100, reservations={CUSTOMER_A: 60, CUSTOMER_B: 30})

    assert (await limiter.acquire(CUSTOMER_A, 60)).allowed        # all of A's reserve
    over = await limiter.acquire(CUSTOMER_A, 10)                  # A wants more
    assert not over.allowed
    assert over.reason == "customer_budget_exhausted"             # A is out, not the system

    assert (await limiter.acquire(CUSTOMER_B, 30)).allowed        # B's guarantee intact


@pytest.mark.asyncio
async def test_customer_over_reserve_borrows_from_shared_pool():
    # A reserves 20 of 100 → shared pool 70. A asking 50 = 20 reserved + 30 shared.
    limiter = fresh_limiter(tpm=100, reservations={CUSTOMER_A: 20})

    decision = await limiter.acquire(CUSTOMER_A, 50)

    assert decision.allowed
    assert decision.from_shared == 30


@pytest.mark.asyncio
async def test_unreserved_customer_uses_headroom_but_never_reservations():
    limiter = fresh_limiter(tpm=100, reservations={CUSTOMER_A: 20})

    big = await limiter.acquire(CUSTOMER_B, 70)     # exactly the shared pool
    assert big.allowed
    more = await limiter.acquire(CUSTOMER_B, 10)    # would need A's reserve
    assert not more.allowed
    assert more.reason == "customer_budget_exhausted"

    assert (await limiter.acquire(CUSTOMER_A, 20)).allowed  # A's guarantee survives


@pytest.mark.asyncio
async def test_settle_returns_overestimated_tokens_to_the_pool():
    limiter = fresh_limiter(tpm=100)  # 90 usable, all shared

    first = await limiter.acquire(CUSTOMER_A, 80)
    assert first.allowed
    assert not (await limiter.acquire(CUSTOMER_A, 35)).allowed  # 80+35 > 90

    await limiter.settle(first, CUSTOMER_A, actual_tokens=30)   # credit 50 back

    assert (await limiter.acquire(CUSTOMER_A, 35)).allowed      # 30+35 fits


@pytest.mark.asyncio
async def test_cold_lane_yields_headroom_hot_can_still_use():
    limiter = fresh_limiter(tpm=10_000)  # cold ceiling: 10000*0.7*0.9 = 6300

    assert (await limiter.acquire(CUSTOMER_A, 6_000, lane="cold")).allowed
    assert not (await limiter.acquire(CUSTOMER_A, 1_000, lane="cold")).allowed
    assert (await limiter.acquire(CUSTOMER_A, 1_000, lane="hot")).allowed


@pytest.mark.asyncio
async def test_budget_denial_defers_step_not_fails():
    step = await make_step()

    with patch(
        "src.tasks.celery_tasks.rate_limiter.acquire",
        new_callable=AsyncMock,
        return_value=RateLimitDecision(False, "tpm_exhausted", retry_after=30.0),
    ):
        outcome = await execute_step(step.id)

    assert outcome == "deferred"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.DEFERRED.value
    assert row.attempt == 0  # deferral consumed no attempt
    assert row.scheduled_at > datetime.now(timezone.utc)


@pytest.mark.asyncio
async def test_unexpected_provider_429_defers_and_releases_reservation():
    step = await make_step()

    with patch(
        "src.tasks.celery_tasks.PostCallProcessor.process_post_call",
        new_callable=AsyncMock,
        side_effect=RateLimitError("upstream limit changed", retry_after=12.0),
    ):
        with patch("src.tasks.celery_tasks.rate_limiter.settle", new_callable=AsyncMock) as settle:
            outcome = await execute_step(step.id)

    assert outcome == "deferred"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.DEFERRED.value
    settle.assert_awaited_once()
    assert settle.await_args.args[2] == 0  # full reservation released
