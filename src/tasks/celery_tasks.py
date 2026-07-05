"""
Celery workers for the durable post-call pipeline. Tasks are thin executors:
the pipeline_steps row is the source of truth, and analysis and recording run
as independent steps in parallel — the LLM reads the transcript, not the audio.
"""

import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Optional

from src.config import settings
from src.tasks.celery_app import celery_app
from src.services.audit import SEVERITY_ALERT, SEVERITY_WARNING, audit_logger
from src.services.crypto import decrypt_payload
from src.services.llm_client import RateLimitError
from src.services.pipeline_steps import StepDeferred, step_machine
from src.services.post_call_processor import PostCallProcessor, PostCallContext
from src.services.rate_limiter import rate_limiter
from src.services import triage
from src.services.recording import RecordingFetchError, RecordingNotReady, fetch_recording_url, upload_to_s3
from src.services.signal_jobs import signal_dispatcher
from src.services.metrics import metrics_tracker
from src.models import PipelineStep, StepName

logger = logging.getLogger(__name__)


# ── Durable step execution ────────────────────────────────────────────────────
# One Celery task per pipeline_steps row. The row is the source of truth;
# this task is just the executor. Claim → run → succeed/fail; every outcome
# lands back in Postgres, so a lost or duplicated Celery message is harmless.

@celery_app.task(name="process_pipeline_step", acks_late=True)
def process_pipeline_step(step_id: str):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(execute_step(uuid.UUID(step_id)))
    finally:
        loop.close()


@celery_app.task(name="reconcile_pipeline_steps")
def reconcile_pipeline_steps():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(reconcile())
    finally:
        loop.close()


@celery_app.task(name="deliver_signal", acks_late=True)
def deliver_signal(delivery_id: str):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(signal_dispatcher.deliver(uuid.UUID(delivery_id)))
    finally:
        loop.close()


@celery_app.task(name="evaluate_alerts")
def evaluate_alerts():
    from src.services.alerts import alert_evaluator

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(alert_evaluator.evaluate())
    finally:
        loop.close()


async def execute_step(step_id: uuid.UUID) -> Optional[str]:
    step = await step_machine.claim(step_id)
    if step is None:
        return None  # duplicate delivery, not due, or already done

    try:
        payload = decrypt_payload(step.payload)
        async with _lease_heartbeat(step.id):
            if step.step == StepName.ANALYSIS.value:
                detail = await _run_analysis(step, payload)
            elif step.step == StepName.RECORDING.value:
                detail = await _run_recording(step, payload)
            else:
                raise ValueError(f"unknown step type: {step.step}")
    except StepDeferred as d:
        await step_machine.defer(step.id, d.retry_at, d.reason)
        return "deferred"
    except Exception as e:
        logger.exception(
            "step_execution_failed",
            extra={"interaction_id": str(step.interaction_id), "step": step.step, "error": str(e)},
        )
        return await step_machine.fail(step.id, str(e))

    await step_machine.succeed(step.id, detail=detail)
    return "succeeded"


async def _run_analysis(step: PipelineStep, payload: dict) -> dict:
    # Triage runs in the worker, not just at intake: a requeued or replayed
    # step re-classifies, so the short gate can never be bypassed (AC8) and
    # lane assignment survives crash recovery.
    transcript = payload.get("conversation_data", {}).get("transcript", [])
    decision = await triage.classify(
        transcript, payload.get("transcript_text", ""), step.customer_id,
        interaction_id=step.interaction_id, campaign_id=step.campaign_id,
    )
    await audit_logger.emit(
        interaction_id=step.interaction_id,
        customer_id=step.customer_id,
        campaign_id=step.campaign_id,
        step=step.step,
        event_type="triage_classified",
        detail={"lane": decision.lane, "disposition": decision.disposition,
                "source": decision.source},
    )

    if decision.lane == triage.LANE_SKIP:
        await _dispatch_downstream(step, payload, call_stage="short_call",
                                   analysis_result={"call_stage": "short_call"})
        return {"call_stage": "short_call", "tokens_used": 0, "llm_skipped": True}

    if step.lane != decision.lane:
        await step_machine.set_lane(step.id, decision.lane)

    ctx = PostCallContext(
        interaction_id=str(step.interaction_id),
        session_id=payload.get("session_id", ""),
        lead_id=payload.get("lead_id", ""),
        campaign_id=str(step.campaign_id),
        customer_id=str(step.customer_id),
        agent_id=payload.get("agent_id", ""),
        call_sid=payload.get("call_sid") or "",
        transcript_text=payload.get("transcript_text", ""),
        conversation_data=payload.get("conversation_data", {}),
        additional_data=payload.get("additional_data", {}),
        ended_at=datetime.fromisoformat(payload["ended_at"]),
        exotel_account_id=payload.get("exotel_account_id"),
    )

    # Admission control BEFORE the provider sees anything (AC1). Denial is a
    # deferral, not a failure: the step re-runs when the window has budget.
    estimate = len(ctx.transcript_text) // 4 + settings.LLM_COMPLETION_TOKEN_ALLOWANCE
    lane = decision.lane
    customer_id = str(step.customer_id)
    decision = await rate_limiter.acquire(customer_id, estimate, lane=lane)
    if not decision.allowed:
        retry_at = datetime.now(timezone.utc) + timedelta(seconds=decision.retry_after)
        await audit_logger.emit(
            interaction_id=step.interaction_id,
            customer_id=step.customer_id,
            campaign_id=step.campaign_id,
            step=step.step,
            event_type="llm_budget_denied",
            severity=SEVERITY_WARNING,
            detail={"reason": decision.reason, "lane": lane,
                    "estimated_tokens": estimate,
                    "retry_after_s": round(decision.retry_after, 1)},
        )
        raise StepDeferred(retry_at, decision.reason)

    await metrics_tracker.track_processing_started(str(step.interaction_id))
    processor = PostCallProcessor()
    try:
        result = await processor.process_post_call(ctx, single_prompt=True)
    except RateLimitError as e:
        # Shouldn't happen with admission control; if the provider 429s
        # anyway (limit changed upstream?), release the reservation, alert,
        # and honour their Retry-After. Never surfaces as an unhandled error.
        await rate_limiter.settle(decision, customer_id, 0)
        await audit_logger.emit(
            interaction_id=step.interaction_id,
            customer_id=step.customer_id,
            campaign_id=step.campaign_id,
            step=step.step,
            event_type="llm_provider_429",
            severity=SEVERITY_ALERT,
            detail={"retry_after_s": e.retry_after},
        )
        raise StepDeferred(
            datetime.now(timezone.utc) + timedelta(seconds=e.retry_after),
            "provider_429",
        )
    except Exception:
        await rate_limiter.settle(decision, customer_id, 0)  # failed call spent nothing
        raise

    await rate_limiter.settle(decision, customer_id, result.tokens_used)
    await metrics_tracker.record_llm_usage(
        interaction_id=step.interaction_id,
        customer_id=step.customer_id,
        campaign_id=step.campaign_id,
        purpose="analysis",
        tokens_estimated=estimate,
        tokens_used=result.tokens_used,
        latency_ms=result.latency_ms,
    )
    await audit_logger.emit(
        interaction_id=step.interaction_id,
        customer_id=step.customer_id,
        campaign_id=step.campaign_id,
        step=step.step,
        event_type="llm_completed",
        detail={"tokens_estimated": estimate, "tokens_used": result.tokens_used,
                "call_stage": result.call_stage, "lane": lane},
    )
    await metrics_tracker.track_processing_completed(
        str(step.interaction_id), result.tokens_used, result.latency_ms
    )

    await _dispatch_downstream(step, payload, call_stage=result.call_stage,
                               analysis_result=result.raw_response)
    return {"call_stage": result.call_stage, "tokens_used": result.tokens_used}


async def _dispatch_downstream(step: PipelineStep, payload: dict, *,
                               call_stage: str, analysis_result: dict) -> None:
    # Downstream actions fire only after analysis, with the real result in
    # hand — and each one is a durable signal_deliveries row with retry, not
    # a fire-and-forget coroutine.
    deliveries = await signal_dispatcher.create(
        interaction_id=step.interaction_id,
        customer_id=step.customer_id,
        signals=[
            {"signal_type": "lead_stage",
             "payload": {"call_stage": call_stage, "lead_id": payload.get("lead_id", "")}},
            {"signal_type": "crm_push",
             "payload": {"call_stage": call_stage, "analysis_result": analysis_result,
                         "campaign_id": str(step.campaign_id)}},
        ],
    )
    for delivery in deliveries:
        try:
            deliver_signal.apply_async(
                args=[str(delivery.id)], queue=settings.CELERY_QUEUE_SIGNALS
            )
        except Exception as e:
            # rows are pending; the reconciler will enqueue them
            logger.warning("signal_enqueue_failed", extra={
                "interaction_id": str(step.interaction_id), "error": str(e)})


async def _run_recording(step: PipelineStep, payload: dict) -> dict:
    call_sid = payload.get("call_sid") or ""
    account_id = payload.get("exotel_account_id") or ""

    try:
        url = await fetch_recording_url(call_sid, account_id)
    except RecordingFetchError as e:
        await audit_logger.emit(
            interaction_id=step.interaction_id,
            customer_id=step.customer_id,
            campaign_id=step.campaign_id,
            step=step.step,
            event_type="recording_fetch_error",
            severity=SEVERITY_WARNING,
            detail={"attempt": step.attempt, "error": str(e)},
        )
        raise

    if url is None:
        # Expected while Exotel processes the audio (10-120s under load).
        # Distinct event from a genuine error; retried via step backoff.
        await audit_logger.emit(
            interaction_id=step.interaction_id,
            customer_id=step.customer_id,
            campaign_id=step.campaign_id,
            step=step.step,
            event_type="recording_not_ready",
            detail={"attempt": step.attempt},
        )
        raise RecordingNotReady(f"not ready on attempt {step.attempt}")

    s3_key = await upload_to_s3(url, str(step.interaction_id))
    await audit_logger.emit(
        interaction_id=step.interaction_id,
        customer_id=step.customer_id,
        campaign_id=step.campaign_id,
        step=step.step,
        event_type="recording_stored",
        detail={"s3_key": s3_key, "attempt": step.attempt},
    )
    return {"s3_key": s3_key}


def queue_for(step: PipelineStep) -> str:
    """Route by work type and lane. Unclassified analyses go hot: treating an
    unknown call as urgent until triage says otherwise is the safe default."""
    if step.step == StepName.RECORDING.value:
        return settings.CELERY_QUEUE_RECORDINGS
    if step.lane == "cold":
        return settings.CELERY_QUEUE_COLD
    return settings.CELERY_QUEUE_HOT


async def reconcile() -> int:
    """Re-enqueue work that fell through: due pending/deferred steps, expired
    leases (crashed workers), and enqueues Celery lost. Runs on beat."""
    recovered = 0
    for step in await step_machine.find_recoverable():
        if step.lease_expires_at is not None:
            if not await step_machine.release_expired_lease(step.id):
                continue  # heartbeat raced us; worker is alive
        task = process_pipeline_step.apply_async(
            args=[str(step.id)], queue=queue_for(step)
        )
        await step_machine.mark_enqueued(step.id, task.id)
        recovered += 1

    for delivery in await signal_dispatcher.find_due():
        deliver_signal.apply_async(
            args=[str(delivery.id)], queue=settings.CELERY_QUEUE_SIGNALS
        )
        recovered += 1

    if recovered:
        logger.info("reconciler_recovered_steps", extra={"count": recovered})
    return recovered


@asynccontextmanager
async def _lease_heartbeat(step_id: uuid.UUID):
    async def beat():
        while True:
            await asyncio.sleep(settings.STEP_LEASE_SECONDS / 3)
            await step_machine.heartbeat(step_id)

    task = asyncio.get_event_loop().create_task(beat())
    try:
        yield
    finally:
        task.cancel()
