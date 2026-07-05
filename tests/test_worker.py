"""Step executor and reconciler tests. Require docker-compose Postgres."""

import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy import select, update

from src.models import AuditEvent, PipelineStep, StepName, StepStatus
from src.services.pipeline_steps import step_machine
from src.tasks.celery_tasks import execute_step, reconcile
from src.utils.db import async_session_factory

ANALYSIS_PAYLOAD = {
    "session_id": "b0000000-0000-0000-0000-000000000001",
    "lead_id": "a0000000-0000-0000-0000-000000000001",
    "agent_id": "e0000000-0000-0000-0000-000000000001",
    "call_sid": "exotel-call-001",
    "transcript_text": "agent: Hello\ncustomer: Yes, confirmed for 3 PM\n" * 3,
    "conversation_data": {
        "transcript": [
            {"role": "agent", "content": "Hello, am I speaking with Mr. Sharma?"},
            {"role": "customer", "content": "Yes, speaking."},
            {"role": "agent", "content": "Can we reschedule your evaluation?"},
            {"role": "customer", "content": "Tomorrow 3 PM works."},
            {"role": "agent", "content": "Confirmed for 3 PM tomorrow."},
            {"role": "customer", "content": "Okay, bye."},
        ]
    },
    "additional_data": {},
    "ended_at": datetime.now(timezone.utc).isoformat(),
    "exotel_account_id": "acct-1",
}


async def make_step(step_name=StepName.ANALYSIS.value, payload=None):
    async with async_session_factory() as session:
        created = await step_machine.create_steps(
            session=session,
            interaction_id=uuid.uuid4(),
            customer_id=uuid.uuid4(),
            campaign_id=uuid.uuid4(),
            steps=[step_name],
            payload=payload or ANALYSIS_PAYLOAD,
        )
        await session.commit()
        return created[0]


@pytest.mark.asyncio
async def test_analysis_step_executes_and_succeeds():
    step = await make_step()

    outcome = await execute_step(step.id)

    assert outcome == "succeeded"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.SUCCEEDED.value
    assert row.completed_at is not None

    async with async_session_factory() as session:
        events = (
            await session.execute(
                select(AuditEvent.event_type)
                .where(AuditEvent.interaction_id == step.interaction_id)
                .order_by(AuditEvent.created_at, AuditEvent.id)
            )
        ).scalars().all()
    assert events == ["step_claimed", "triage_classified", "llm_completed", "step_succeeded"]

    # Constraint 3: the call's spend is attributed in llm_usage
    from src.models import LLMUsage
    async with async_session_factory() as session:
        usage = (
            await session.execute(
                select(LLMUsage).where(LLMUsage.interaction_id == step.interaction_id)
            )
        ).scalars().one()
    assert usage.purpose == "analysis"
    assert usage.customer_id == step.customer_id
    assert usage.tokens_used > 0
    assert usage.tokens_estimated > 0


@pytest.mark.asyncio
async def test_duplicate_delivery_is_noop():
    step = await make_step()

    first = await execute_step(step.id)
    second = await execute_step(step.id)

    assert first == "succeeded"
    assert second is None


@pytest.mark.asyncio
async def test_failing_analysis_schedules_retry():
    step = await make_step()

    with patch(
        "src.tasks.celery_tasks.PostCallProcessor.process_post_call",
        new_callable=AsyncMock,
        side_effect=RuntimeError("provider exploded"),
    ):
        outcome = await execute_step(step.id)

    assert outcome == "retry_scheduled"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.PENDING.value
    assert row.last_error == "provider exploded"
    assert row.scheduled_at > datetime.now(timezone.utc)


@pytest.mark.asyncio
async def test_short_transcript_never_touches_llm():
    """AC8: the gate lives in the worker, so replayed/requeued steps skip
    the LLM too — not only fresh webhook traffic."""
    short_payload = dict(
        ANALYSIS_PAYLOAD,
        conversation_data={
            "transcript": [
                {"role": "agent", "content": "Hello, am I—"},
                {"role": "customer", "content": "Wrong number."},
            ]
        },
    )
    step = await make_step(payload=short_payload)

    with patch(
        "src.services.post_call_processor.PostCallProcessor._call_llm",
        new_callable=AsyncMock,
    ) as llm:
        outcome = await execute_step(step.id)

    assert outcome == "succeeded"
    llm.assert_not_called()
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.SUCCEEDED.value


@pytest.mark.asyncio
async def test_queue_routing_by_lane():
    from src.config import settings
    from src.tasks.celery_tasks import queue_for

    analysis = await make_step()
    assert queue_for(analysis) == settings.CELERY_QUEUE_HOT  # unclassified → hot

    await step_machine.set_lane(analysis.id, "cold")
    assert queue_for(await step_machine.get(analysis.id)) == settings.CELERY_QUEUE_COLD

    recording = await make_step(step_name=StepName.RECORDING.value, payload={})
    assert queue_for(recording) == settings.CELERY_QUEUE_RECORDINGS


@pytest.mark.asyncio
async def test_reconciler_routes_cold_step_to_cold_queue():
    from src.config import settings
    from tests.test_pipeline_steps import force_due

    step = await make_step()
    await step_machine.set_lane(step.id, "cold")
    await force_due(step.id)

    fake_task = MagicMock(id="routed")
    with patch("src.tasks.celery_tasks.process_pipeline_step.apply_async", return_value=fake_task) as enq:
        await reconcile()

    ours = [c for c in enq.call_args_list if c.kwargs.get("args") == [str(step.id)]]
    assert ours and ours[0].kwargs["queue"] == settings.CELERY_QUEUE_COLD


@pytest.mark.asyncio
async def test_reconciler_recovers_expired_lease():
    step = await make_step()
    claimed = await step_machine.claim(step.id)
    assert claimed is not None

    async with async_session_factory() as session:
        await session.execute(
            update(PipelineStep)
            .where(PipelineStep.id == step.id)
            .values(lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5))
        )
        await session.commit()

    fake_task = MagicMock(id="celery-task-123")
    with patch("src.tasks.celery_tasks.process_pipeline_step.apply_async", return_value=fake_task) as enq:
        recovered = await reconcile()

    assert recovered >= 1
    assert any(c.kwargs.get("args") == [str(step.id)] for c in enq.call_args_list)
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.ENQUEUED.value
    assert row.celery_task_id == "celery-task-123"

    async with async_session_factory() as session:
        expired_event = (
            await session.execute(
                select(AuditEvent).where(
                    AuditEvent.interaction_id == step.interaction_id,
                    AuditEvent.event_type == "step_lease_expired",
                )
            )
        ).scalars().one()
    assert expired_event.severity == "warning"


@pytest.mark.asyncio
async def test_reconciler_enqueues_due_deferred_step():
    step = await make_step()
    await step_machine.defer(
        step.id,
        retry_at=datetime.now(timezone.utc) - timedelta(seconds=1),
        reason="tpm_exhausted",
    )

    fake_task = MagicMock(id="celery-task-456")
    with patch("src.tasks.celery_tasks.process_pipeline_step.apply_async", return_value=fake_task):
        recovered = await reconcile()

    assert recovered >= 1
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.ENQUEUED.value


@pytest.mark.asyncio
async def test_reconciler_leaves_live_lease_alone():
    step = await make_step()
    await step_machine.claim(step.id)  # lease is fresh (120s)

    with patch("src.tasks.celery_tasks.process_pipeline_step.apply_async") as enq:
        await reconcile()

    assert not any(call.args == ([str(step.id)],) for call in enq.call_args_list)
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.RUNNING.value
