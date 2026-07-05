"""
Proportional dialler backpressure. Replaces the circuit breaker's 89%-fine /
90%-frozen-for-30-minutes cliff with a smooth dispatch factor the dialler
multiplies into its outbound rate: full speed below 60% pressure, linear
slowdown to 95%, stop at 95%+. No trip state, no freeze timer — the factor
recomputes from live signals every call, so recovery is immediate when
pressure drops. Pressure is the worst of token utilisation, request
utilisation, and hot-lane backlog, so the dialler slows for whichever
constraint actually binds.
"""

from sqlalchemy import func, select

from src.config import settings
from src.models import PipelineStep, StepName, StepStatus
from src.services.rate_limiter import rate_limiter
from src.utils.db import async_session_factory

WAITING = (StepStatus.PENDING.value, StepStatus.ENQUEUED.value, StepStatus.DEFERRED.value)


async def dispatch_capacity() -> dict:
    usage = await rate_limiter.utilisation()

    async with async_session_factory() as session:
        hot_backlog = (
            await session.execute(
                select(func.count()).select_from(PipelineStep).where(
                    PipelineStep.step == StepName.ANALYSIS.value,
                    PipelineStep.status.in_(WAITING),
                    (PipelineStep.lane.is_(None)) | (PipelineStep.lane == "hot"),
                )
            )
        ).scalar_one()

    backlog_ratio = hot_backlog / settings.BACKPRESSURE_BACKLOG_CEILING
    pressure = max(usage["tpm_ratio"], usage["rpm_ratio"], backlog_ratio)

    full, stop = settings.BACKPRESSURE_FULL_SPEED_UTIL, settings.BACKPRESSURE_STOP_UTIL
    if pressure < full:
        factor = 1.0
    elif pressure >= stop:
        factor = 0.0
    else:
        factor = (stop - pressure) / (stop - full)

    return {
        "dispatch_factor": round(factor, 3),
        "pressure": round(pressure, 3),
        "tpm_ratio": round(usage["tpm_ratio"], 3),
        "rpm_ratio": round(usage["rpm_ratio"], 3),
        "hot_backlog": hot_backlog,
        "backlog_ratio": round(backlog_ratio, 3),
    }
