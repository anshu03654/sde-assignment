"""
Operational endpoints: per-customer processing config (changeable at runtime,
no deploy), the on-call audit trail, and dead-letter replay. In production
this router sits behind internal auth; the assignment scaffold has no auth
layer to integrate with (noted in SUBMISSION §14).
"""

import logging
from datetime import datetime, timezone
from typing import Any, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import func, select

from src.config import settings
from src.models import AuditEvent, CustomerConfig, DeadLetter, PipelineStep, StepStatus
from src.services.audit import audit_logger
from src.utils.db import async_session_factory

logger = logging.getLogger(__name__)
router = APIRouter()


class CustomerConfigBody(BaseModel):
    reserved_tpm: int = Field(ge=0, default=0)
    hot_dispositions: Optional[list[str]] = None
    config: Optional[dict[str, Any]] = None


@router.put("/customers/{customer_id}/config")
async def put_customer_config(customer_id: UUID, body: CustomerConfigBody):
    async with async_session_factory() as session:
        others_reserved = (
            await session.execute(
                select(func.coalesce(func.sum(CustomerConfig.reserved_tpm), 0)).where(
                    CustomerConfig.customer_id != customer_id
                )
            )
        ).scalar_one()
        capacity = int(settings.LLM_TOKENS_PER_MINUTE * settings.RATE_LIMIT_TPM_MARGIN)
        if others_reserved + body.reserved_tpm > capacity:
            # A4: the sum of guarantees must fit inside capacity, enforced
            # here at configuration time - never discovered at runtime.
            raise HTTPException(
                status_code=422,
                detail=f"total reservations would be {others_reserved + body.reserved_tpm} "
                       f"of {capacity} available tokens/min",
            )

        row = (
            await session.execute(
                select(CustomerConfig).where(CustomerConfig.customer_id == customer_id)
            )
        ).scalars().one_or_none()
        if row is None:
            row = CustomerConfig(customer_id=customer_id)
            session.add(row)
        row.reserved_tpm = body.reserved_tpm
        if body.hot_dispositions is not None:
            row.hot_dispositions = body.hot_dispositions
        if body.config is not None:
            row.config = body.config
        await session.commit()

    return {
        "customer_id": str(customer_id),
        "reserved_tpm": body.reserved_tpm,
        "effective_within_seconds": 30,  # budget/triage caches TTL
    }


@router.get("/customers/{customer_id}/config")
async def get_customer_config(customer_id: UUID):
    async with async_session_factory() as session:
        row = (
            await session.execute(
                select(CustomerConfig).where(CustomerConfig.customer_id == customer_id)
            )
        ).scalars().one_or_none()
    if row is None:
        raise HTTPException(status_code=404, detail="No config for this customer")
    return {
        "customer_id": str(row.customer_id),
        "reserved_tpm": row.reserved_tpm,
        "hot_dispositions": row.hot_dispositions,
        "config": row.config,
        "updated_at": row.updated_at,
    }


@router.get("/interactions/{interaction_id}/audit")
async def get_audit_trail(interaction_id: UUID):
    """The on-call query as an endpoint: everything that happened to one
    interaction, in order."""
    async with async_session_factory() as session:
        events = (
            await session.execute(
                select(AuditEvent)
                .where(AuditEvent.interaction_id == interaction_id)
                .order_by(AuditEvent.created_at, AuditEvent.id)
            )
        ).scalars().all()
    if not events:
        raise HTTPException(status_code=404, detail="No events for this interaction")
    return [
        {
            "at": e.created_at,
            "step": e.step,
            "event": e.event_type,
            "severity": e.severity,
            "detail": e.detail,
        }
        for e in events
    ]


@router.get("/dialler/capacity")
async def dialler_capacity():
    """Proportional backpressure signal: the dialler multiplies its outbound
    rate by dispatch_factor. Replaces the binary circuit breaker (AC7)."""
    from src.services.backpressure import dispatch_capacity

    return await dispatch_capacity()


@router.post("/dead-letters/{dead_letter_id}/replay")
async def replay_dead_letter(dead_letter_id: UUID):
    """Put a dead step back in play after the underlying cause is fixed."""
    from src.services.pipeline_steps import step_machine
    from src.tasks.celery_tasks import process_pipeline_step, queue_for

    now = datetime.now(timezone.utc)
    async with async_session_factory() as session:
        letter = (
            await session.execute(
                select(DeadLetter).where(DeadLetter.id == dead_letter_id).with_for_update()
            )
        ).scalars().one_or_none()
        if letter is None:
            raise HTTPException(status_code=404, detail="Dead letter not found")
        if letter.replayed_at is not None:
            raise HTTPException(status_code=409, detail="Already replayed")

        step = (
            await session.execute(
                select(PipelineStep).where(
                    PipelineStep.interaction_id == letter.interaction_id,
                    PipelineStep.step == letter.source,
                    PipelineStep.status == StepStatus.DEAD.value,
                )
            )
        ).scalars().one_or_none()
        if step is None:
            raise HTTPException(status_code=409, detail="No dead step to replay")

        step.status = StepStatus.PENDING.value
        step.attempt = 0
        step.scheduled_at = now
        step.last_error = None
        letter.replayed_at = now
        await audit_logger.emit(
            interaction_id=letter.interaction_id,
            step=letter.source,
            event_type="step_replayed",
            detail={"dead_letter_id": str(letter.id)},
            session=session,
        )
        await session.commit()
        step_id = step.id
        step_row = step

    try:
        task = process_pipeline_step.apply_async(
            args=[str(step_id)], queue=queue_for(step_row)
        )
        await step_machine.mark_enqueued(step_id, task.id)
    except Exception as e:
        logger.warning("replay_enqueue_failed", extra={"error": str(e)})  # reconciler will pick it up

    return {"status": "replayed", "step_id": str(step_id)}
