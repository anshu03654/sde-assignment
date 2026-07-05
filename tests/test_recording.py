"""Recording poller tests (AC4, Constraint 4). Require docker-compose Postgres."""

import uuid
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select

from src.models import AuditEvent, DeadLetter, StepName, StepStatus
from src.services.pipeline_steps import step_machine
from src.services.recording import RecordingFetchError
from src.tasks.celery_tasks import execute_step
from src.utils.db import async_session_factory
from tests.test_pipeline_steps import force_due
from tests.test_worker import make_step

RECORDING_PAYLOAD = {"call_sid": "exotel-call-001", "exotel_account_id": "real-acct-1"}


async def make_recording_step():
    return await make_step(step_name=StepName.RECORDING.value, payload=RECORDING_PAYLOAD)


async def events_for(interaction_id):
    async with async_session_factory() as session:
        return (
            await session.execute(
                select(AuditEvent)
                .where(AuditEvent.interaction_id == interaction_id)
                .order_by(AuditEvent.created_at, AuditEvent.id)
            )
        ).scalars().all()


@pytest.mark.asyncio
async def test_ready_recording_uploads_and_succeeds():
    step = await make_recording_step()

    with patch(
        "src.tasks.celery_tasks.fetch_recording_url",
        new_callable=AsyncMock,
        return_value="https://exotel/rec.mp3",
    ):
        outcome = await execute_step(step.id)

    assert outcome == "succeeded"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.SUCCEEDED.value

    types = [e.event_type for e in await events_for(step.interaction_id)]
    assert "recording_stored" in types


@pytest.mark.asyncio
async def test_not_ready_retries_with_backoff_and_audit():
    step = await make_recording_step()

    with patch(
        "src.tasks.celery_tasks.fetch_recording_url",
        new_callable=AsyncMock,
        return_value=None,
    ):
        outcome = await execute_step(step.id)

    assert outcome == "retry_scheduled"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.PENDING.value
    assert "not ready" in row.last_error

    events = await events_for(step.interaction_id)
    not_ready = [e for e in events if e.event_type == "recording_not_ready"]
    assert len(not_ready) == 1
    assert not_ready[0].detail["attempt"] == 1


@pytest.mark.asyncio
async def test_fetch_error_is_distinct_from_not_ready():
    step = await make_recording_step()

    with patch(
        "src.tasks.celery_tasks.fetch_recording_url",
        new_callable=AsyncMock,
        side_effect=RecordingFetchError("exotel returned 503"),
    ):
        outcome = await execute_step(step.id)

    assert outcome == "retry_scheduled"
    events = await events_for(step.interaction_id)
    errors = [e for e in events if e.event_type == "recording_fetch_error"]
    assert len(errors) == 1
    assert errors[0].severity == "warning"
    assert "503" in errors[0].detail["error"]


@pytest.mark.asyncio
async def test_never_ready_recording_dead_letters_with_alert():
    """A recording that never arrives is parked and alerted - not silently
    skipped like the scaffold's 45s sleep did."""
    step = await make_recording_step()

    with patch(
        "src.tasks.celery_tasks.fetch_recording_url",
        new_callable=AsyncMock,
        return_value=None,
    ):
        outcome = None
        for _ in range(step.max_attempts):
            await force_due(step.id)
            outcome = await execute_step(step.id)

    assert outcome == "dead"
    row = await step_machine.get(step.id)
    assert row.status == StepStatus.DEAD.value

    async with async_session_factory() as session:
        letter = (
            await session.execute(
                select(DeadLetter).where(DeadLetter.interaction_id == step.interaction_id)
            )
        ).scalars().one()
    assert letter.source == StepName.RECORDING.value

    events = await events_for(step.interaction_id)
    assert sum(1 for e in events if e.event_type == "recording_not_ready") == step.max_attempts
    dead = [e for e in events if e.event_type == "step_dead"]
    assert len(dead) == 1 and dead[0].severity == "alert"
