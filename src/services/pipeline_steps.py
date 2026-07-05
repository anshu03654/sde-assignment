"""
Durable step state machine. Replaces the Redis retry queue: every unit of
post-call work is a pipeline_steps row, claimed with a lease, retried with
exponential backoff, and dead-lettered (never dropped) when attempts run out.
"""

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional, Union

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.config import settings
from src.models import DeadLetter, PipelineStep, StepStatus
from src.services.audit import SEVERITY_ALERT, SEVERITY_WARNING, audit_logger
from src.services.crypto import encrypt_payload
from src.utils.db import async_session_factory

logger = logging.getLogger(__name__)

CLAIMABLE = (StepStatus.PENDING.value, StepStatus.ENQUEUED.value, StepStatus.DEFERRED.value)


class StepDeferred(Exception):
    """Raised by step handlers to push the step to the future without
    consuming an attempt (e.g. rate-limit denial is not a failure)."""

    def __init__(self, retry_at: datetime, reason: str):
        super().__init__(reason)
        self.retry_at = retry_at
        self.reason = reason


def _now() -> datetime:
    return datetime.now(timezone.utc)


class StepStateMachine:

    async def create_steps(
        self,
        *,
        session: AsyncSession,
        interaction_id: Union[str, uuid.UUID],
        customer_id: Union[str, uuid.UUID],
        campaign_id: Union[str, uuid.UUID],
        steps: list[str],
        payload: dict,
    ) -> list[PipelineStep]:
        """Insert one row per step inside the caller's transaction.
        Idempotent: a webhook retry hits the unique constraint and inserts
        nothing. Transcript fields are encrypted at rest (A8); dead letters
        copy the payload as-is, so they inherit the encryption."""
        payload = encrypt_payload(payload)
        stmt = (
            pg_insert(PipelineStep)
            .values(
                [
                    {
                        "interaction_id": interaction_id,
                        "customer_id": customer_id,
                        "campaign_id": campaign_id,
                        "step": step,
                        "payload": payload,
                        "max_attempts": settings.STEP_MAX_ATTEMPTS,
                    }
                    for step in steps
                ]
            )
            .on_conflict_do_nothing(constraint="uq_pipeline_steps_interaction_step")
            .returning(PipelineStep)
        )
        created = list((await session.execute(stmt)).scalars())
        return created

    async def claim(self, step_id: uuid.UUID) -> Optional[PipelineStep]:
        """Claim a step for execution. Returns None if it is not claimable —
        already running, finished, or not yet due — so duplicate Celery
        deliveries become no-ops."""
        async with async_session_factory() as session:
            now = _now()
            stmt = (
                update(PipelineStep)
                .where(
                    PipelineStep.id == step_id,
                    PipelineStep.status.in_(CLAIMABLE),
                    PipelineStep.scheduled_at <= now,
                )
                .values(
                    status=StepStatus.RUNNING.value,
                    attempt=PipelineStep.attempt + 1,
                    lease_expires_at=now + timedelta(seconds=settings.STEP_LEASE_SECONDS),
                    updated_at=now,
                )
                .returning(PipelineStep)
            )
            step = (await session.execute(stmt)).scalars().one_or_none()
            if step is not None:
                await audit_logger.emit(
                    interaction_id=step.interaction_id,
                    customer_id=step.customer_id,
                    campaign_id=step.campaign_id,
                    step=step.step,
                    event_type="step_claimed",
                    detail={"attempt": step.attempt},
                    session=session,
                )
            await session.commit()
            return step

    async def heartbeat(self, step_id: uuid.UUID) -> None:
        async with async_session_factory() as session:
            await session.execute(
                update(PipelineStep)
                .where(PipelineStep.id == step_id, PipelineStep.status == StepStatus.RUNNING.value)
                .values(lease_expires_at=_now() + timedelta(seconds=settings.STEP_LEASE_SECONDS))
            )
            await session.commit()

    async def succeed(self, step_id: uuid.UUID, detail: Optional[dict] = None) -> None:
        async with async_session_factory() as session:
            step = await self._get_locked(session, step_id)
            now = _now()
            step.status = StepStatus.SUCCEEDED.value
            step.completed_at = now
            step.lease_expires_at = None
            await audit_logger.emit(
                interaction_id=step.interaction_id,
                customer_id=step.customer_id,
                campaign_id=step.campaign_id,
                step=step.step,
                event_type="step_succeeded",
                detail=detail or {},
                session=session,
            )
            await session.commit()

    async def defer(self, step_id: uuid.UUID, retry_at: datetime, reason: str) -> None:
        """Push a step into the future without consuming an attempt
        (rate-limit denial is not a failure)."""
        async with async_session_factory() as session:
            step = await self._get_locked(session, step_id)
            if step.status == StepStatus.RUNNING.value:
                step.attempt = step.attempt - 1  # refund the claim's increment
            step.status = StepStatus.DEFERRED.value
            step.scheduled_at = retry_at
            step.lease_expires_at = None
            await audit_logger.emit(
                interaction_id=step.interaction_id,
                customer_id=step.customer_id,
                campaign_id=step.campaign_id,
                step=step.step,
                event_type="step_deferred",
                detail={"reason": reason, "retry_at": retry_at.isoformat()},
                session=session,
            )
            await session.commit()

    async def fail(self, step_id: uuid.UUID, error: str) -> str:
        """Retry with exponential backoff, or dead-letter when attempts are
        exhausted. Returns 'retry_scheduled' or 'dead'."""
        async with async_session_factory() as session:
            step = await self._get_locked(session, step_id)
            step.last_error = error
            step.lease_expires_at = None

            if step.attempt >= step.max_attempts:
                step.status = StepStatus.DEAD.value
                dead_letter = DeadLetter(
                    interaction_id=step.interaction_id,
                    source=step.step,
                    payload=step.payload,
                    error=error,
                    attempts=step.attempt,
                )
                session.add(dead_letter)
                await session.flush()
                await audit_logger.emit(
                    interaction_id=step.interaction_id,
                    customer_id=step.customer_id,
                    campaign_id=step.campaign_id,
                    step=step.step,
                    event_type="step_dead",
                    severity=SEVERITY_ALERT,
                    detail={
                        "error": error[:500],
                        "attempts": step.attempt,
                        "dead_letter_id": str(dead_letter.id),
                    },
                    session=session,
                )
                await session.commit()
                return "dead"

            backoff = min(
                settings.STEP_BACKOFF_BASE_SECONDS * 2 ** (step.attempt - 1),
                settings.STEP_BACKOFF_CAP_SECONDS,
            )
            retry_at = _now() + timedelta(seconds=backoff)
            step.status = StepStatus.PENDING.value
            step.scheduled_at = retry_at
            await audit_logger.emit(
                interaction_id=step.interaction_id,
                customer_id=step.customer_id,
                campaign_id=step.campaign_id,
                step=step.step,
                event_type="step_retry_scheduled",
                severity=SEVERITY_WARNING,
                detail={
                    "error": error[:500],
                    "attempt": step.attempt,
                    "retry_at": retry_at.isoformat(),
                    "backoff_seconds": backoff,
                },
                session=session,
            )
            await session.commit()
            return "retry_scheduled"

    async def set_lane(self, step_id: uuid.UUID, lane: str) -> None:
        async with async_session_factory() as session:
            await session.execute(
                update(PipelineStep)
                .where(PipelineStep.id == step_id)
                .values(lane=lane, updated_at=_now())
            )
            await session.commit()

    async def mark_enqueued(self, step_id: uuid.UUID, celery_task_id: str) -> None:
        async with async_session_factory() as session:
            await session.execute(
                update(PipelineStep)
                .where(PipelineStep.id == step_id, PipelineStep.status.in_(CLAIMABLE))
                .values(status=StepStatus.ENQUEUED.value, celery_task_id=celery_task_id, updated_at=_now())
            )
            await session.commit()

    async def find_recoverable(self, limit: int = 500) -> list[PipelineStep]:
        """Steps the reconciler must (re-)enqueue: due pending/deferred work,
        expired leases (crashed workers), and enqueues Celery lost."""
        now = _now()
        stale = now - timedelta(seconds=settings.STEP_ENQUEUE_STALE_SECONDS)
        async with async_session_factory() as session:
            rows = (
                await session.execute(
                    select(PipelineStep)
                    .where(
                        (
                            PipelineStep.status.in_(
                                (StepStatus.PENDING.value, StepStatus.DEFERRED.value)
                            )
                            & (PipelineStep.scheduled_at <= now)
                        )
                        | (
                            (PipelineStep.status == StepStatus.RUNNING.value)
                            & (PipelineStep.lease_expires_at < now)
                        )
                        | (
                            (PipelineStep.status == StepStatus.ENQUEUED.value)
                            & (PipelineStep.updated_at < stale)
                        )
                    )
                    .order_by(PipelineStep.scheduled_at)
                    .limit(limit)
                )
            ).scalars().all()
            return list(rows)

    async def release_expired_lease(self, step_id: uuid.UUID) -> bool:
        """Put a crashed worker's step back in play. Returns False if the
        lease turned out to be alive (raced with a heartbeat)."""
        now = _now()
        async with async_session_factory() as session:
            result = await session.execute(
                update(PipelineStep)
                .where(
                    PipelineStep.id == step_id,
                    PipelineStep.status == StepStatus.RUNNING.value,
                    PipelineStep.lease_expires_at < now,
                )
                .values(status=StepStatus.PENDING.value, lease_expires_at=None, updated_at=now)
                .returning(PipelineStep.interaction_id, PipelineStep.customer_id, PipelineStep.campaign_id, PipelineStep.step)
            )
            row = result.one_or_none()
            if row is None:
                await session.commit()
                return False
            await audit_logger.emit(
                interaction_id=row.interaction_id,
                customer_id=row.customer_id,
                campaign_id=row.campaign_id,
                step=row.step,
                event_type="step_lease_expired",
                severity=SEVERITY_WARNING,
                detail={"recovered_by": "reconciler"},
                session=session,
            )
            await session.commit()
            return True

    async def get(self, step_id: uuid.UUID) -> Optional[PipelineStep]:
        async with async_session_factory() as session:
            return (
                await session.execute(select(PipelineStep).where(PipelineStep.id == step_id))
            ).scalars().one_or_none()

    async def _get_locked(self, session: AsyncSession, step_id: uuid.UUID) -> PipelineStep:
        return (
            await session.execute(
                select(PipelineStep).where(PipelineStep.id == step_id).with_for_update()
            )
        ).scalars().one()


step_machine = StepStateMachine()
