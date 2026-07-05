"""
Alert evaluator, run on Celery beat. Three conditions that mean a human
should look: rate-limit utilisation near the ceiling, hot-lane work waiting
past its SLA, and fresh dead letters. Alerts are audit events (severity
'alert') under a system-scope sentinel interaction id, deduplicated in Redis
so a persisting condition fires once per repeat window, not every beat.
"""

import logging
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select

from src.config import settings
from src.models import DeadLetter, PipelineStep, StepName, StepStatus
from src.services.audit import SEVERITY_ALERT, audit_logger
from src.services.rate_limiter import rate_limiter
from src.utils.db import async_session_factory
from src.utils.redis_client import redis_client

logger = logging.getLogger(__name__)

# System-scope events have no single interaction; the zero UUID marks them.
SYSTEM_SCOPE = uuid.UUID(int=0)

WAITING = (StepStatus.PENDING.value, StepStatus.ENQUEUED.value, StepStatus.DEFERRED.value)


class AlertEvaluator:

    def __init__(self, prefix: str = "alert"):
        self.prefix = prefix

    async def evaluate(self) -> list[str]:
        fired = []
        now = datetime.now(timezone.utc)

        usage = await rate_limiter.utilisation()
        ratio = max(usage["tpm_ratio"], usage["rpm_ratio"])
        if ratio >= settings.ALERT_UTILISATION_THRESHOLD:
            if await self._arm("utilisation"):
                await self._fire("rate_limit_utilisation_high", {
                    "threshold": settings.ALERT_UTILISATION_THRESHOLD, **usage,
                })
                fired.append("rate_limit_utilisation_high")

        async with async_session_factory() as session:
            oldest_due = (
                await session.execute(
                    select(func.min(PipelineStep.scheduled_at)).where(
                        PipelineStep.step == StepName.ANALYSIS.value,
                        PipelineStep.status.in_(WAITING),
                        PipelineStep.scheduled_at <= now,
                        (PipelineStep.lane.is_(None)) | (PipelineStep.lane == "hot"),
                    )
                )
            ).scalar_one_or_none()

            window_start = now - timedelta(seconds=settings.ALERT_DEAD_LETTER_WINDOW_SECONDS)
            dead_rows = (
                await session.execute(
                    select(DeadLetter.source, func.count()).where(
                        DeadLetter.created_at >= window_start
                    ).group_by(DeadLetter.source)
                )
            ).all()

        if oldest_due is not None:
            age = (now - oldest_due).total_seconds()
            if age >= settings.ALERT_HOT_BACKLOG_AGE_SECONDS:
                if await self._arm("hot_backlog"):
                    await self._fire("hot_backlog_stalled", {
                        "oldest_waiting_seconds": round(age),
                        "threshold_seconds": settings.ALERT_HOT_BACKLOG_AGE_SECONDS,
                    })
                    fired.append("hot_backlog_stalled")

        if dead_rows:
            if await self._arm("dead_letters"):
                await self._fire("dead_letters_arriving", {
                    "window_seconds": settings.ALERT_DEAD_LETTER_WINDOW_SECONDS,
                    "by_source": {source: count for source, count in dead_rows},
                })
                fired.append("dead_letters_arriving")

        return fired

    async def _fire(self, alert: str, detail: dict) -> None:
        await audit_logger.emit(
            interaction_id=SYSTEM_SCOPE,
            step="alerts",
            event_type="alert_fired",
            severity=SEVERITY_ALERT,
            detail={"alert": alert, **detail},
        )

    async def _arm(self, name: str) -> bool:
        """True if this alert should fire now; re-arms after the repeat window."""
        return bool(
            await redis_client.set(
                f"{self.prefix}:{name}:armed", "1",
                nx=True, ex=settings.ALERT_REPEAT_SECONDS,
            )
        )


alert_evaluator = AlertEvaluator()
