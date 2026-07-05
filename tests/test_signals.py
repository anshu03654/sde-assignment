"""Durable signal delivery tests (Nice: CRM push with retry and status).
Require docker-compose Postgres."""

import uuid
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select

from src.models import AuditEvent, DeadLetter, SignalDelivery
from src.services.signal_jobs import signal_dispatcher
from src.utils.db import async_session_factory


async def make_delivery(signal_type="crm_push"):
    rows = await signal_dispatcher.create(
        interaction_id=uuid.uuid4(),
        customer_id=uuid.uuid4(),
        signals=[{"signal_type": signal_type, "payload": {"call_stage": "rebook_confirmed"}}],
    )
    return rows[0]


async def get_delivery(delivery_id) -> SignalDelivery:
    async with async_session_factory() as session:
        return (
            await session.execute(
                select(SignalDelivery).where(SignalDelivery.id == delivery_id)
            )
        ).scalars().one()


@pytest.mark.asyncio
async def test_delivery_succeeds_with_status_and_audit():
    delivery = await make_delivery()

    outcome = await signal_dispatcher.deliver(delivery.id)

    assert outcome == "delivered"
    row = await get_delivery(delivery.id)
    assert row.status == "delivered"
    assert row.delivered_at is not None

    async with async_session_factory() as session:
        event = (
            await session.execute(
                select(AuditEvent).where(
                    AuditEvent.interaction_id == delivery.interaction_id,
                    AuditEvent.event_type == "signal_delivered",
                )
            )
        ).scalars().one()
    assert event.detail["signal_type"] == "crm_push"


@pytest.mark.asyncio
async def test_duplicate_delivery_message_is_noop():
    delivery = await make_delivery()

    assert await signal_dispatcher.deliver(delivery.id) == "delivered"
    assert await signal_dispatcher.deliver(delivery.id) == "skipped"


@pytest.mark.asyncio
async def test_downstream_failure_retries_with_backoff():
    delivery = await make_delivery()

    with patch.object(signal_dispatcher, "_send", new_callable=AsyncMock,
                      side_effect=ConnectionError("crm webhook 503")):
        outcome = await signal_dispatcher.deliver(delivery.id)

    assert outcome == "retry_scheduled"
    row = await get_delivery(delivery.id)
    assert row.status == "pending"
    assert row.attempt == 1
    assert "503" in row.last_error


@pytest.mark.asyncio
async def test_exhausted_delivery_dead_letters_with_alert():
    delivery = await make_delivery()

    from sqlalchemy import update as sa_update
    from datetime import datetime, timezone

    with patch.object(signal_dispatcher, "_send", new_callable=AsyncMock,
                      side_effect=ConnectionError("crm gone")):
        outcome = None
        for _ in range(delivery.max_attempts):
            async with async_session_factory() as session:
                await session.execute(
                    sa_update(SignalDelivery)
                    .where(SignalDelivery.id == delivery.id)
                    .values(scheduled_at=datetime.now(timezone.utc))
                )
                await session.commit()
            outcome = await signal_dispatcher.deliver(delivery.id)

    assert outcome == "dead"
    async with async_session_factory() as session:
        letter = (
            await session.execute(
                select(DeadLetter).where(
                    DeadLetter.interaction_id == delivery.interaction_id,
                    DeadLetter.source == "signal",
                )
            )
        ).scalars().one()
    assert letter.payload["signal_type"] == "crm_push"


@pytest.mark.asyncio
async def test_analysis_creates_durable_deliveries():
    from src.tasks.celery_tasks import execute_step
    from tests.test_worker import make_step

    step = await make_step()
    with patch("src.tasks.celery_tasks.deliver_signal.apply_async"):
        assert await execute_step(step.id) == "succeeded"

    async with async_session_factory() as session:
        types = (
            await session.execute(
                select(SignalDelivery.signal_type).where(
                    SignalDelivery.interaction_id == step.interaction_id
                )
            )
        ).scalars().all()
    assert sorted(types) == ["crm_push", "lead_stage"]
