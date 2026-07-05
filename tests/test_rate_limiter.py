"""Rate limiter tests (AC1, Constraint 2). Require docker-compose Redis."""

import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

from src.services.llm_client import RateLimitError
from src.services.pipeline_steps import step_machine
from src.services.rate_limiter import RateLimiter
from src.models import StepStatus
from src.tasks.celery_tasks import execute_step
from tests.test_worker import make_step


def fresh_limiter(rpm=10, tpm=10_000) -> RateLimiter:
    # unique prefix per test: no window-state bleed between tests or runs
    return RateLimiter(prefix=f"rl-test-{uuid.uuid4().hex[:8]}", rpm_limit=rpm, tpm_limit=tpm)


@pytest.mark.asyncio
async def test_acquire_within_limits_allows_and_reserves():
    limiter = fresh_limiter()

    decision = await limiter.acquire(1_500)

    assert decision.allowed
    usage = await limiter.utilisation()
    assert usage["tpm_used"] == 1_500
    assert usage["rpm_used"] == 1


@pytest.mark.asyncio
async def test_tpm_exhaustion_denies_with_retry_after():
    limiter = fresh_limiter(tpm=4_000)  # margin 0.9 → 3600 usable

    assert (await limiter.acquire(1_500)).allowed
    assert (await limiter.acquire(1_500)).allowed
    denied = await limiter.acquire(1_500)

    assert not denied.allowed
    assert denied.reason == "tpm_exhausted"
    assert 0 < denied.retry_after <= 65


@pytest.mark.asyncio
async def test_rpm_exhaustion_denies():
    limiter = fresh_limiter(rpm=2)

    assert (await limiter.acquire(10)).allowed
    assert (await limiter.acquire(10)).allowed
    denied = await limiter.acquire(10)

    assert not denied.allowed
    assert denied.reason == "rpm_exhausted"


@pytest.mark.asyncio
async def test_settle_returns_overestimated_tokens_to_the_pool():
    limiter = fresh_limiter(tpm=4_000)  # 3600 usable

    assert (await limiter.acquire(2_000)).allowed
    assert not (await limiter.acquire(2_000)).allowed  # 4000 > 3600

    await limiter.settle(estimated_tokens=2_000, actual_tokens=400)  # credit 1600

    assert (await limiter.acquire(2_000)).allowed  # 400 + 2000 fits now


@pytest.mark.asyncio
async def test_cold_lane_yields_headroom_hot_can_still_use():
    limiter = fresh_limiter(tpm=10_000)  # cold ceiling: 10000*0.7*0.9=6300

    assert (await limiter.acquire(6_000, lane="cold")).allowed
    assert not (await limiter.acquire(1_000, lane="cold")).allowed  # over cold ceiling
    assert (await limiter.acquire(1_000, lane="hot")).allowed       # hot still fits


@pytest.mark.asyncio
async def test_budget_denial_defers_step_not_fails():
    step = await make_step()

    from src.services.rate_limiter import RateLimitDecision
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
    assert settle.await_args.args[1] == 0  # full reservation released
