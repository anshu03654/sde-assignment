"""Webhook intake tests. Require docker-compose Postgres (Constraint 5)."""

import uuid
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from src.app import app
from src.models import AuditEvent, PipelineStep
from src.utils.db import async_session_factory


def _post_end(client, interaction_id, session_id=None):
    sid = session_id or uuid.uuid4()
    return client.post(
        f"/api/v1/session/{sid}/interaction/{interaction_id}/end",
        json={"call_sid": "exotel-call-777", "duration_seconds": 95},
    )


def test_intake_creates_both_steps_and_audit_event():
    interaction_id = uuid.uuid4()
    fake_task = MagicMock(id="task-1")

    with patch("src.api.endpoints.process_pipeline_step.apply_async", return_value=fake_task):
        with TestClient(app) as client:
            resp = _post_end(client, interaction_id)

    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"

    import asyncio

    async def fetch():
        async with async_session_factory() as session:
            steps = (
                await session.execute(
                    select(PipelineStep).where(PipelineStep.interaction_id == interaction_id)
                )
            ).scalars().all()
            events = (
                await session.execute(
                    select(AuditEvent).where(
                        AuditEvent.interaction_id == interaction_id,
                        AuditEvent.event_type == "call_ended",
                    )
                )
            ).scalars().all()
            return steps, events

    steps, events = asyncio.run(fetch())
    assert sorted(s.step for s in steps) == ["analysis", "recording"]
    assert all(s.status == "enqueued" for s in steps)
    assert all(s.celery_task_id == "task-1" for s in steps)
    assert len(events) == 1
    assert events[0].step == "intake"
    assert events[0].detail["steps_created"] == ["analysis", "recording"]


def test_webhook_retry_creates_nothing_new():
    interaction_id = uuid.uuid4()
    fake_task = MagicMock(id="task-2")

    with patch("src.api.endpoints.process_pipeline_step.apply_async", return_value=fake_task) as enq:
        with TestClient(app) as client:
            first = _post_end(client, interaction_id)
            second = _post_end(client, interaction_id)

    assert first.status_code == 200 and second.status_code == 200
    assert "Duplicate" in second.json()["message"]
    assert enq.call_count == 2  # both enqueues from the first request only

    import asyncio

    async def count_steps():
        async with async_session_factory() as session:
            return len(
                (
                    await session.execute(
                        select(PipelineStep).where(PipelineStep.interaction_id == interaction_id)
                    )
                ).scalars().all()
            )

    assert asyncio.run(count_steps()) == 2


def test_intake_survives_broker_outage():
    """Celery down at enqueue time: intake still returns 200 and the steps
    stay pending for the reconciler (Constraint 1)."""
    interaction_id = uuid.uuid4()

    with patch(
        "src.api.endpoints.process_pipeline_step.apply_async",
        side_effect=ConnectionError("redis down"),
    ):
        with TestClient(app) as client:
            resp = _post_end(client, interaction_id)

    assert resp.status_code == 200

    import asyncio

    async def fetch_statuses():
        async with async_session_factory() as session:
            return [
                s.status
                for s in (
                    await session.execute(
                        select(PipelineStep).where(PipelineStep.interaction_id == interaction_id)
                    )
                ).scalars().all()
            ]

    assert asyncio.run(fetch_statuses()) == ["pending", "pending"]


def test_no_signals_fire_from_intake():
    """Premature empty-payload signal dispatch is gone: signals belong to the
    worker, after analysis exists."""
    interaction_id = uuid.uuid4()
    fake_task = MagicMock(id="task-3")

    with patch("src.api.endpoints.process_pipeline_step.apply_async", return_value=fake_task):
        with patch("src.services.signal_jobs.trigger_signal_jobs") as signals:
            with patch("src.services.signal_jobs.update_lead_stage") as lead:
                with TestClient(app) as client:
                    _post_end(client, interaction_id)

    signals.assert_not_called()
    lead.assert_not_called()
