"""Step state machine tests. Require the docker-compose Postgres (Constraint 5)."""

import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from src.models import AuditEvent, DeadLetter, PipelineStep, StepName, StepStatus
from src.services.pipeline_steps import step_machine
from src.utils.db import async_session_factory


async def make_step(**overrides) -> PipelineStep:
    async with async_session_factory() as session:
        created = await step_machine.create_steps(
            session=session,
            interaction_id=overrides.get("interaction_id", uuid.uuid4()),
            customer_id=uuid.uuid4(),
            campaign_id=uuid.uuid4(),
            steps=overrides.get("steps", [StepName.ANALYSIS.value]),
            payload=overrides.get("payload", {"transcript_text": "agent: hi"}),
        )
        await session.commit()
        return created[0]


@pytest.mark.asyncio
async def test_create_steps_is_idempotent():
    interaction_id = uuid.uuid4()
    async with async_session_factory() as session:
        first = await step_machine.create_steps(
            session=session,
            interaction_id=interaction_id,
            customer_id=uuid.uuid4(),
            campaign_id=uuid.uuid4(),
            steps=[StepName.ANALYSIS.value, StepName.RECORDING.value],
            payload={},
        )
        await session.commit()

    async with async_session_factory() as session:
        second = await step_machine.create_steps(
            session=session,
            interaction_id=interaction_id,
            customer_id=uuid.uuid4(),
            campaign_id=uuid.uuid4(),
            steps=[StepName.ANALYSIS.value, StepName.RECORDING.value],
            payload={},
        )
        await session.commit()

    assert len(first) == 2
    assert second == []


@pytest.mark.asyncio
async def test_claim_takes_lease_and_blocks_duplicates():
    step = await make_step()

    claimed = await step_machine.claim(step.id)
    assert claimed is not None
    assert claimed.status == StepStatus.RUNNING.value
    assert claimed.attempt == 1
    assert claimed.lease_expires_at is not None

    assert await step_machine.claim(step.id) is None


@pytest.mark.asyncio
async def test_claim_refuses_step_not_yet_due():
    step = await make_step()
    future = datetime.now(timezone.utc) + timedelta(minutes=5)
    await step_machine.defer(step.id, retry_at=future, reason="tpm_exhausted")

    assert await step_machine.claim(step.id) is None

    row = await step_machine.get(step.id)
    assert row.status == StepStatus.DEFERRED.value
    assert row.attempt == 0


@pytest.mark.asyncio
async def test_succeed_completes_step():
    step = await make_step()
    await step_machine.claim(step.id)
    await step_machine.succeed(step.id, detail={"tokens_used": 1400})

    row = await step_machine.get(step.id)
    assert row.status == StepStatus.SUCCEEDED.value
    assert row.completed_at is not None
    assert row.lease_expires_at is None


@pytest.mark.asyncio
async def test_fail_backs_off_exponentially():
    step = await make_step()

    await step_machine.claim(step.id)
    outcome = await step_machine.fail(step.id, "llm timeout")
    assert outcome == "retry_scheduled"

    row = await step_machine.get(step.id)
    assert row.status == StepStatus.PENDING.value
    delay1 = (row.scheduled_at - datetime.now(timezone.utc)).total_seconds()
    assert 20 < delay1 <= 30

    row_due = await force_due(step.id)
    await step_machine.claim(step.id)
    await step_machine.fail(step.id, "llm timeout again")
    row = await step_machine.get(step.id)
    delay2 = (row.scheduled_at - datetime.now(timezone.utc)).total_seconds()
    assert 50 < delay2 <= 60


@pytest.mark.asyncio
async def test_exhausted_step_is_dead_lettered_with_alert():
    step = await make_step(payload={"transcript_text": "agent: hello"})

    for _ in range(step.max_attempts):
        await force_due(step.id)
        assert await step_machine.claim(step.id) is not None
        outcome = await step_machine.fail(step.id, "provider 500")

    assert outcome == "dead"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.DEAD.value

    async with async_session_factory() as session:
        letter = (
            await session.execute(
                select(DeadLetter).where(DeadLetter.interaction_id == step.interaction_id)
            )
        ).scalars().one()
        alert = (
            await session.execute(
                select(AuditEvent).where(
                    AuditEvent.interaction_id == step.interaction_id,
                    AuditEvent.event_type == "step_dead",
                )
            )
        ).scalars().one()

    from src.services.crypto import decrypt_payload
    assert decrypt_payload(letter.payload) == {"transcript_text": "agent: hello"}
    assert letter.attempts == step.max_attempts
    assert alert.severity == "alert"
    assert alert.detail["dead_letter_id"] == str(letter.id)


async def force_due(step_id) -> None:
    from sqlalchemy import update

    async with async_session_factory() as session:
        await session.execute(
            update(PipelineStep)
            .where(PipelineStep.id == step_id)
            .values(scheduled_at=datetime.now(timezone.utc) - timedelta(seconds=1))
        )
        await session.commit()
