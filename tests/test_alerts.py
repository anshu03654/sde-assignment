"""Alert evaluator tests (Should: thresholds tied to rate-limit utilisation).
Require docker-compose Postgres + Redis."""

import uuid
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select

from src.models import AuditEvent, DeadLetter
from src.services.alerts import SYSTEM_SCOPE, AlertEvaluator
from src.utils.db import async_session_factory


def fresh_evaluator() -> AlertEvaluator:
    return AlertEvaluator(prefix=f"alert-test-{uuid.uuid4().hex[:8]}")


HIGH_USAGE = {"tpm_used": 76_500, "rpm_used": 300, "tpm_ratio": 0.85, "rpm_ratio": 0.6}
LOW_USAGE = {"tpm_used": 900, "rpm_used": 3, "tpm_ratio": 0.01, "rpm_ratio": 0.006}


async def _system_alerts():
    async with async_session_factory() as session:
        return (
            await session.execute(
                select(AuditEvent)
                .where(AuditEvent.interaction_id == SYSTEM_SCOPE,
                       AuditEvent.event_type == "alert_fired")
                .order_by(AuditEvent.id)
            )
        ).scalars().all()


@pytest.mark.asyncio
async def test_high_utilisation_fires_alert_once_per_window():
    evaluator = fresh_evaluator()

    with patch("src.services.alerts.rate_limiter.utilisation",
               new_callable=AsyncMock, return_value=HIGH_USAGE):
        first = await evaluator.evaluate()
        second = await evaluator.evaluate()  # same condition, same window

    assert "rate_limit_utilisation_high" in first
    assert "rate_limit_utilisation_high" not in second  # deduplicated

    alerts = [a for a in await _system_alerts()
              if a.detail.get("alert") == "rate_limit_utilisation_high"]
    assert alerts and alerts[-1].severity == "alert"
    assert alerts[-1].detail["tpm_ratio"] == 0.85


@pytest.mark.asyncio
async def test_low_utilisation_is_quiet():
    evaluator = fresh_evaluator()

    with patch("src.services.alerts.rate_limiter.utilisation",
               new_callable=AsyncMock, return_value=LOW_USAGE):
        fired = await evaluator.evaluate()

    assert "rate_limit_utilisation_high" not in fired


@pytest.mark.asyncio
async def test_stalled_hot_backlog_fires_alert():
    from tests.test_pipeline_steps import force_due
    from tests.test_worker import make_step
    from datetime import datetime, timedelta, timezone
    from sqlalchemy import update
    from src.models import PipelineStep

    step = await make_step()  # hot analysis (lane unset → hot)
    async with async_session_factory() as session:
        await session.execute(
            update(PipelineStep).where(PipelineStep.id == step.id).values(
                scheduled_at=datetime.now(timezone.utc) - timedelta(minutes=10)
            )
        )
        await session.commit()

    evaluator = fresh_evaluator()
    with patch("src.services.alerts.rate_limiter.utilisation",
               new_callable=AsyncMock, return_value=LOW_USAGE):
        fired = await evaluator.evaluate()

    assert "hot_backlog_stalled" in fired
    alerts = [a for a in await _system_alerts()
              if a.detail.get("alert") == "hot_backlog_stalled"]
    assert alerts[-1].detail["oldest_waiting_seconds"] >= 120


@pytest.mark.asyncio
async def test_fresh_dead_letters_fire_alert_with_source_breakdown():
    evaluator = fresh_evaluator()
    async with async_session_factory() as session:
        session.add(DeadLetter(
            interaction_id=uuid.uuid4(), source="recording",
            payload={"call_sid": "x"}, error="never arrived", attempts=6,
        ))
        await session.commit()

    with patch("src.services.alerts.rate_limiter.utilisation",
               new_callable=AsyncMock, return_value=LOW_USAGE):
        fired = await evaluator.evaluate()

    assert "dead_letters_arriving" in fired
    alerts = [a for a in await _system_alerts()
              if a.detail.get("alert") == "dead_letters_arriving"]
    assert alerts[-1].detail["by_source"]["recording"] >= 1
