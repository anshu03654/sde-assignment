"""Admin API tests (Nice: runtime per-customer config). Require docker-compose."""

import asyncio
import uuid
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from src.app import app
from src.models import StepStatus
from src.services.pipeline_steps import step_machine
from src.utils.db import async_session_factory


def test_put_and_get_customer_config():
    customer_id = uuid.uuid4()
    with TestClient(app) as client:
        put = client.put(
            f"/api/v1/admin/customers/{customer_id}/config",
            json={"reserved_tpm": 5000, "hot_dispositions": ["callback_requested"]},
        )
        got = client.get(f"/api/v1/admin/customers/{customer_id}/config")

    assert put.status_code == 200
    assert put.json()["effective_within_seconds"] == 30
    assert got.status_code == 200
    assert got.json()["reserved_tpm"] == 5000
    assert got.json()["hot_dispositions"] == ["callback_requested"]


def test_over_reserving_capacity_is_rejected_at_config_time():
    with TestClient(app) as client:
        resp = client.put(
            f"/api/v1/admin/customers/{uuid.uuid4()}/config",
            json={"reserved_tpm": 10_000_000},
        )
    assert resp.status_code == 422
    assert "reservations" in resp.json()["detail"]


def test_audit_trail_endpoint_returns_ordered_events():
    from tests.test_worker import make_step
    from src.tasks.celery_tasks import execute_step

    async def prepare():
        step = await make_step()
        await execute_step(step.id)
        return step

    step = asyncio.run(prepare())

    with TestClient(app) as client:
        resp = client.get(f"/api/v1/admin/interactions/{step.interaction_id}/audit")

    assert resp.status_code == 200
    events = [e["event"] for e in resp.json()]
    assert events == ["step_claimed", "triage_classified", "llm_completed", "step_succeeded"]


def test_dead_letter_replay_puts_step_back_in_play():
    from sqlalchemy import select
    from src.models import DeadLetter
    from tests.test_pipeline_steps import force_due
    from tests.test_worker import make_step

    async def kill_step():
        step = await make_step()
        for _ in range(step.max_attempts):
            await force_due(step.id)
            await step_machine.claim(step.id)
            await step_machine.fail(step.id, "provider down")
        async with async_session_factory() as session:
            letter = (
                await session.execute(
                    select(DeadLetter).where(DeadLetter.interaction_id == step.interaction_id)
                )
            ).scalars().one()
        return step, letter

    step, letter = asyncio.run(kill_step())

    fake_task = MagicMock(id="replay-1")
    with patch("src.tasks.celery_tasks.process_pipeline_step.apply_async", return_value=fake_task):
        with TestClient(app) as client:
            first = client.post(f"/api/v1/admin/dead-letters/{letter.id}/replay")
            second = client.post(f"/api/v1/admin/dead-letters/{letter.id}/replay")

    assert first.status_code == 200
    assert second.status_code == 409  # replay is once, deliberately

    async def check():
        return await step_machine.get(step.id)

    row = asyncio.run(check())
    assert row.status == StepStatus.ENQUEUED.value
    assert row.attempt == 0
