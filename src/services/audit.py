"""
Audit logger — every pipeline event goes to two places with the same fields:
a structured log line (real-time visibility) and an audit_events row
(queryable history). A database outage never blocks processing: the DB write
failure is logged and swallowed, the log line always survives.
"""

import logging
import uuid
from typing import Any, Optional, Union

from sqlalchemy.ext.asyncio import AsyncSession

from src.models import AuditEvent
from src.utils.db import async_session_factory

logger = logging.getLogger(__name__)

SEVERITY_INFO = "info"
SEVERITY_WARNING = "warning"
SEVERITY_ALERT = "alert"

_LOG_LEVELS = {
    SEVERITY_INFO: logging.INFO,
    SEVERITY_WARNING: logging.WARNING,
    SEVERITY_ALERT: logging.ERROR,
}


def _to_uuid(value: Union[str, uuid.UUID, None]) -> Optional[uuid.UUID]:
    if value is None or isinstance(value, uuid.UUID):
        return value
    try:
        return uuid.UUID(value)
    except ValueError:
        return None


class AuditLogger:

    async def emit(
        self,
        *,
        interaction_id: Union[str, uuid.UUID],
        event_type: str,
        step: Optional[str] = None,
        severity: str = SEVERITY_INFO,
        customer_id: Union[str, uuid.UUID, None] = None,
        campaign_id: Union[str, uuid.UUID, None] = None,
        detail: Optional[dict[str, Any]] = None,
        session: Optional[AsyncSession] = None,
    ) -> None:
        """Log + persist one event. Pass `session` to join the caller's transaction."""
        detail = detail or {}

        logger.log(
            _LOG_LEVELS.get(severity, logging.INFO),
            event_type,
            extra={
                "interaction_id": str(interaction_id),
                "customer_id": str(customer_id) if customer_id else None,
                "campaign_id": str(campaign_id) if campaign_id else None,
                "step": step,
                "severity": severity,
                "detail": detail,
            },
        )

        event = AuditEvent(
            interaction_id=_to_uuid(interaction_id),
            customer_id=_to_uuid(customer_id),
            campaign_id=_to_uuid(campaign_id),
            step=step,
            event_type=event_type,
            severity=severity,
            detail=detail,
        )

        try:
            if session is not None:
                session.add(event)
                await session.flush()
            else:
                async with async_session_factory() as own_session:
                    own_session.add(event)
                    await own_session.commit()
        except Exception as e:
            logger.error(
                "audit_persist_failed",
                extra={"interaction_id": str(interaction_id), "event_type": event_type, "error": str(e)},
            )


audit_logger = AuditLogger()
