"""Audit logger tests. Require the docker-compose Postgres (Constraint 5)."""

import logging
import uuid
from unittest.mock import patch

import pytest
from sqlalchemy import select

from src.models import AuditEvent
from src.services.audit import SEVERITY_ALERT, audit_logger
from src.utils.db import async_session_factory


@pytest.mark.asyncio
async def test_emit_persists_row_with_correlation_fields():
    interaction_id = uuid.uuid4()
    customer_id = uuid.uuid4()

    await audit_logger.emit(
        interaction_id=interaction_id,
        event_type="llm_budget_denied",
        step="analysis",
        severity=SEVERITY_ALERT,
        customer_id=customer_id,
        detail={"reason": "tpm_exhausted", "retry_after_s": 30},
    )

    async with async_session_factory() as session:
        row = (
            await session.execute(
                select(AuditEvent).where(AuditEvent.interaction_id == interaction_id)
            )
        ).scalar_one()

    assert row.event_type == "llm_budget_denied"
    assert row.step == "analysis"
    assert row.severity == "alert"
    assert row.customer_id == customer_id
    assert row.detail["reason"] == "tpm_exhausted"
    assert row.created_at is not None


@pytest.mark.asyncio
async def test_emit_can_join_caller_transaction():
    interaction_id = uuid.uuid4()

    async with async_session_factory() as session:
        await audit_logger.emit(
            interaction_id=interaction_id,
            event_type="call_ended",
            session=session,
        )
        await session.rollback()

    async with async_session_factory() as session:
        rows = (
            await session.execute(
                select(AuditEvent).where(AuditEvent.interaction_id == interaction_id)
            )
        ).scalars().all()

    assert rows == []


@pytest.mark.asyncio
async def test_db_failure_never_raises_and_log_line_survives(caplog):
    interaction_id = uuid.uuid4()

    with patch("src.services.audit.async_session_factory", side_effect=RuntimeError("db down")):
        with caplog.at_level(logging.INFO, logger="src.services.audit"):
            await audit_logger.emit(
                interaction_id=interaction_id, event_type="recording_uploaded"
            )

    messages = [r.message for r in caplog.records]
    assert "recording_uploaded" in messages
    assert "audit_persist_failed" in messages
    failed = next(r for r in caplog.records if r.message == "audit_persist_failed")
    assert failed.interaction_id == str(interaction_id)
