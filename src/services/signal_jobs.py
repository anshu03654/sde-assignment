"""
Durable downstream actions. After analysis, each signal (lead stage update,
CRM push, follow-up message) becomes a signal_deliveries row and is delivered
with retry and status tracking — replacing the scaffold's fire-and-forget
asyncio.create_task, which left no record and lost work on restart. Delivery
claims are atomic, so duplicate Celery messages deliver nothing twice.
"""

import logging
import uuid
from datetime import datetime, timedelta, timezone
from typing import Union

from sqlalchemy import select, update

from src.config import settings
from src.models import DeadLetter, SignalDelivery
from src.services.audit import SEVERITY_ALERT, SEVERITY_WARNING, audit_logger
from src.utils.db import async_session_factory

logger = logging.getLogger(__name__)

STALE_RUNNING_SECONDS = 300


def _now() -> datetime:
    return datetime.now(timezone.utc)


class SignalDispatcher:

    async def create(
        self,
        *,
        interaction_id: Union[str, uuid.UUID],
        customer_id: Union[str, uuid.UUID, None],
        signals: list[dict],
    ) -> list[SignalDelivery]:
        async with async_session_factory() as session:
            rows = [
                SignalDelivery(
                    interaction_id=interaction_id,
                    customer_id=customer_id,
                    signal_type=s["signal_type"],
                    payload=s.get("payload", {}),
                )
                for s in signals
            ]
            session.add_all(rows)
            await session.commit()
            return rows

    async def deliver(self, delivery_id: uuid.UUID) -> str:
        delivery = await self._claim(delivery_id)
        if delivery is None:
            return "skipped"  # duplicate message, not due, or already done

        try:
            await self._send(delivery)
        except Exception as e:
            return await self._fail(delivery, str(e))

        async with async_session_factory() as session:
            await session.execute(
                update(SignalDelivery)
                .where(SignalDelivery.id == delivery.id)
                .values(status="delivered", delivered_at=_now(), updated_at=_now())
            )
            await audit_logger.emit(
                interaction_id=delivery.interaction_id,
                customer_id=delivery.customer_id,
                step="signal",
                event_type="signal_delivered",
                detail={"signal_type": delivery.signal_type, "attempt": delivery.attempt},
                session=session,
            )
            await session.commit()
        return "delivered"

    async def find_due(self, limit: int = 500) -> list[SignalDelivery]:
        """Due pending deliveries plus running ones stuck past the stale
        window (worker died mid-delivery); scanned by the reconciler."""
        now = _now()
        stale = now - timedelta(seconds=STALE_RUNNING_SECONDS)
        async with async_session_factory() as session:
            rows = (
                await session.execute(
                    select(SignalDelivery)
                    .where(
                        (
                            (SignalDelivery.status == "pending")
                            & (SignalDelivery.scheduled_at <= now)
                        )
                        | (
                            (SignalDelivery.status == "running")
                            & (SignalDelivery.updated_at < stale)
                        )
                    )
                    .order_by(SignalDelivery.scheduled_at)
                    .limit(limit)
                )
            ).scalars().all()

            stuck = [r.id for r in rows if r.status == "running"]
            if stuck:
                await session.execute(
                    update(SignalDelivery)
                    .where(SignalDelivery.id.in_(stuck))
                    .values(status="pending", updated_at=now)
                )
                await session.commit()
            return list(rows)

    async def _claim(self, delivery_id: uuid.UUID):
        async with async_session_factory() as session:
            row = (
                await session.execute(
                    update(SignalDelivery)
                    .where(
                        SignalDelivery.id == delivery_id,
                        SignalDelivery.status == "pending",
                        SignalDelivery.scheduled_at <= _now(),
                    )
                    .values(status="running", attempt=SignalDelivery.attempt + 1, updated_at=_now())
                    .returning(SignalDelivery)
                )
            ).scalars().one_or_none()
            await session.commit()
            return row

    async def _fail(self, delivery: SignalDelivery, error: str) -> str:
        async with async_session_factory() as session:
            if delivery.attempt >= delivery.max_attempts:
                await session.execute(
                    update(SignalDelivery)
                    .where(SignalDelivery.id == delivery.id)
                    .values(status="dead", last_error=error, updated_at=_now())
                )
                dead_letter = DeadLetter(
                    interaction_id=delivery.interaction_id,
                    source="signal",
                    payload={"signal_type": delivery.signal_type, "payload": delivery.payload},
                    error=error,
                    attempts=delivery.attempt,
                )
                session.add(dead_letter)
                await session.flush()
                await audit_logger.emit(
                    interaction_id=delivery.interaction_id,
                    customer_id=delivery.customer_id,
                    step="signal",
                    event_type="signal_dead",
                    severity=SEVERITY_ALERT,
                    detail={"signal_type": delivery.signal_type, "error": error[:500],
                            "dead_letter_id": str(dead_letter.id)},
                    session=session,
                )
                await session.commit()
                return "dead"

            backoff = min(
                settings.STEP_BACKOFF_BASE_SECONDS * 2 ** (delivery.attempt - 1),
                settings.STEP_BACKOFF_CAP_SECONDS,
            )
            retry_at = _now() + timedelta(seconds=backoff)
            await session.execute(
                update(SignalDelivery)
                .where(SignalDelivery.id == delivery.id)
                .values(status="pending", scheduled_at=retry_at, last_error=error, updated_at=_now())
            )
            await audit_logger.emit(
                interaction_id=delivery.interaction_id,
                customer_id=delivery.customer_id,
                step="signal",
                event_type="signal_retry_scheduled",
                severity=SEVERITY_WARNING,
                detail={"signal_type": delivery.signal_type, "attempt": delivery.attempt,
                        "error": error[:500], "retry_at": retry_at.isoformat()},
                session=session,
            )
            await session.commit()
            return "retry_scheduled"

    async def _send(self, delivery: SignalDelivery) -> None:
        """Mock dispatch (A6). Production: lead_stage → UPDATE leads,
        crm_push → customer webhook with HMAC signature, whatsapp →
        messaging provider API."""
        logger.info(
            "signal_dispatched",
            extra={
                "interaction_id": str(delivery.interaction_id),
                "signal_type": delivery.signal_type,
                "call_stage": delivery.payload.get("call_stage"),
            },
        )


signal_dispatcher = SignalDispatcher()
