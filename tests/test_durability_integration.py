"""AC3 integration tests: no task is permanently lost when Redis or a Celery
worker dies mid-processing. Require docker-compose Postgres + Redis.

A kill -9'd worker leaves exactly one observable state: a step in 'running'
whose lease is never renewed. The tests produce that state directly (claim,
then expire the lease) — byte-for-byte what a dead worker leaves behind —
then assert the reconciler + executor bring the step to completion.
"""

import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy import select, update

from src.models import AuditEvent, PipelineStep, StepStatus
from src.services.pipeline_steps import step_machine
from src.services.rate_limiter import RateLimitDecision
from src.tasks.celery_tasks import execute_step, reconcile
from src.utils.db import async_session_factory
from src.utils.redis_client import redis_client
from tests.test_worker import make_step


async def _expire_lease(step_id):
    async with async_session_factory() as session:
        await session.execute(
            update(PipelineStep)
            .where(PipelineStep.id == step_id)
            .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5))
        )
        await session.commit()


async def _make_enqueue_stale(step_id):
    async with async_session_factory() as session:
        await session.execute(
            update(PipelineStep)
            .where(PipelineStep.id == step_id)
            .values(updated_at=datetime.now(timezone.utc) - timedelta(minutes=10))
        )
        await session.commit()


@pytest.mark.asyncio
async def test_worker_killed_mid_task_resumes_and_completes():
    """AC3: claim → worker dies (lease never renewed) → reconciler recovers →
    re-execution completes. The interaction loses nothing but time."""
    step = await make_step()

    claimed = await step_machine.claim(step.id)
    assert claimed is not None  # worker took the job...
    await _expire_lease(step.id)  # ...and died without finishing

    fake_task = MagicMock(id="redelivery-1")
    with patch("src.tasks.celery_tasks.process_pipeline_step.apply_async", return_value=fake_task):
        await reconcile()

    row = await step_machine.get(step.id)
    assert row.status == StepStatus.ENQUEUED.value  # back in play

    outcome = await execute_step(step.id)  # the re-delivered task
    assert outcome == "succeeded"

    row = await step_machine.get(step.id)
    assert row.status == StepStatus.SUCCEEDED.value
    assert row.attempt == 2  # first claim + resumed claim

    async with async_session_factory() as session:
        events = (
            await session.execute(
                select(AuditEvent.event_type)
                .where(AuditEvent.interaction_id == step.interaction_id)
                .order_by(AuditEvent.created_at, AuditEvent.id)
            )
        ).scalars().all()
    assert events == [
        "step_claimed",        # doomed worker
        "step_lease_expired",  # reconciler notices the death
        "step_claimed",        # resumed
        "triage_classified",
        "llm_completed",
        "step_succeeded",
    ]


@pytest.mark.asyncio
async def test_redis_wipe_loses_nothing():
    """AC3 + Constraint 1: steps enqueued to Celery, then Redis is wiped
    (restart/failover). Postgres still holds every step; the reconciler
    re-enqueues them all and they complete."""
    steps = [await make_step() for _ in range(5)]
    for s in steps:
        await step_machine.mark_enqueued(s.id, f"lost-task-{s.id}")

    await redis_client.flushdb()  # the broker's memory is gone

    # make the 'enqueued' rows look stale (Celery never picked them up)
    for s in steps:
        await _make_enqueue_stale(s.id)

    enqueued_ids = []
    fake_task = MagicMock(id="recovered")
    with patch(
        "src.tasks.celery_tasks.process_pipeline_step.apply_async", return_value=fake_task
    ) as enq:
        await reconcile()
        enqueued_ids = [c.kwargs.get("args", c.args and c.args[0])[0] for c in enq.call_args_list]

    for s in steps:
        assert str(s.id) in enqueued_ids

    for s in steps:
        assert await execute_step(s.id) == "succeeded"

    async with async_session_factory() as session:
        statuses = (
            await session.execute(
                select(PipelineStep.status).where(
                    PipelineStep.id.in_([s.id for s in steps])
                )
            )
        ).scalars().all()
    assert statuses == [StepStatus.SUCCEEDED.value] * 5


@pytest.mark.asyncio
async def test_rate_limited_step_defers_then_completes():
    """AC1 meets AC3: a budget denial defers the step; when the window has
    budget again the same machinery finishes the job."""
    step = await make_step()

    denied = RateLimitDecision(False, "tpm_exhausted", retry_after=0.0)
    with patch(
        "src.tasks.celery_tasks.rate_limiter.acquire",
        new_callable=AsyncMock,
        return_value=denied,
    ):
        assert await execute_step(step.id) == "deferred"

    row = await step_machine.get(step.id)
    assert row.status == StepStatus.DEFERRED.value

    # next window: budget exists again (real limiter, fresh estimate)
    assert await execute_step(step.id) == "succeeded"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.SUCCEEDED.value
