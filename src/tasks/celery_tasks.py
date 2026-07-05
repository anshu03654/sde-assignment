"""
Celery tasks for post-call processing.

This is the main background processing pipeline. Every completed interaction
with a long transcript ends up here.

The task runs five steps sequentially:
    1. Wait 45s, try to fetch recording from Exotel → upload to S3
    2. Run full LLM analysis on the transcript
    3. Write result to interaction_metadata (dashboard cache)
    4. Trigger signal jobs (downstream actions: WhatsApp, callbacks, etc.)
    5. Update lead stage

A few things worth understanding before you start changing things:

WHY CELERY + REDIS?
  We needed a task queue and Celery was already in the stack. Redis was already
  in the stack. It worked fine at 1K calls/day. At 100K calls/campaign the cracks
  show: broker restarts lose tasks, queue depth is invisible, and there's no way
  to see which step a given interaction is stuck on.

WHY ONE QUEUE?
  Originally there was only one customer. One queue was fine. We never revisited
  it when the platform became multi-customer. Now a campaign for Customer A can
  fill the queue and delay Customer B's results by hours.

WHY DOES RECORDING BLOCK ANALYSIS?
  It shouldn't. Recording upload and LLM analysis are completely independent —
  the LLM reads the transcript, not the audio file. But they're sequential here
  because that's how the task was originally written and nobody had a reason to
  split them until the 45-second sleep became a visible SLA problem.

  Think about what "run them in parallel" would require at the infrastructure level.
"""

import asyncio
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, Optional

from src.config import settings
from src.tasks.celery_app import celery_app
from src.services.pipeline_steps import step_machine
from src.services.post_call_processor import PostCallProcessor, PostCallContext
from src.services.recording import fetch_and_upload_recording
from src.services.signal_jobs import trigger_signal_jobs, update_lead_stage
from src.services.retry_queue import retry_queue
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


async def execute_step(step_id: uuid.UUID) -> Optional[str]:
    step = await step_machine.claim(step_id)
    if step is None:
        return None  # duplicate delivery, not due, or already done

    try:
        async with _lease_heartbeat(step.id):
            if step.step == StepName.ANALYSIS.value:
                detail = await _run_analysis(step)
            elif step.step == StepName.RECORDING.value:
                detail = await _run_recording(step)
            else:
                raise ValueError(f"unknown step type: {step.step}")
    except Exception as e:
        logger.exception(
            "step_execution_failed",
            extra={"interaction_id": str(step.interaction_id), "step": step.step, "error": str(e)},
        )
        return await step_machine.fail(step.id, str(e))

    await step_machine.succeed(step.id, detail=detail)
    return "succeeded"


async def _run_analysis(step: PipelineStep) -> dict:
    payload = step.payload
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

    await metrics_tracker.track_processing_started(str(step.interaction_id))
    processor = PostCallProcessor()
    result = await processor.process_post_call(ctx, single_prompt=True)
    await metrics_tracker.track_processing_completed(
        str(step.interaction_id), result.tokens_used, result.latency_ms
    )

    # Downstream actions fire only now, with the real analysis in hand —
    # never before it exists. Durable delivery arrives with signal_deliveries.
    try:
        await trigger_signal_jobs(
            interaction_id=str(step.interaction_id),
            session_id=payload.get("session_id", ""),
            campaign_id=str(step.campaign_id),
            analysis_result=result.raw_response,
        )
    except Exception as e:
        logger.warning("signal_jobs_failed", extra={"interaction_id": str(step.interaction_id), "error": str(e)})
    try:
        await update_lead_stage(
            lead_id=payload.get("lead_id", ""),
            interaction_id=str(step.interaction_id),
            call_stage=result.call_stage,
        )
    except Exception as e:
        logger.warning("lead_stage_update_failed", extra={"interaction_id": str(step.interaction_id), "error": str(e)})

    return {"call_stage": result.call_stage, "tokens_used": result.tokens_used}


async def _run_recording(step: PipelineStep) -> dict:
    payload = step.payload
    s3_key = await fetch_and_upload_recording(
        interaction_id=str(step.interaction_id),
        call_sid=payload.get("call_sid") or "",
        exotel_account_id=payload.get("exotel_account_id") or "",
    )
    return {"s3_key": s3_key}


async def reconcile() -> int:
    """Re-enqueue work that fell through: due pending/deferred steps, expired
    leases (crashed workers), and enqueues Celery lost. Runs on beat."""
    recovered = 0
    for step in await step_machine.find_recoverable():
        if step.lease_expires_at is not None:
            if not await step_machine.release_expired_lease(step.id):
                continue  # heartbeat raced us; worker is alive
        task = process_pipeline_step.apply_async(args=[str(step.id)])
        await step_machine.mark_enqueued(step.id, task.id)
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


@celery_app.task(
    name="process_interaction_end_background_task",
    bind=True,
    max_retries=3,
    default_retry_delay=60,  # Fixed 60s — no exponential backoff
    acks_late=True,           # Task only acked after completion, not on receipt.
                              # This means a worker crash causes redelivery — good.
                              # But "redelivery" goes to the back of the queue,
                              # which at 100K depth means hours of extra wait.
    queue="postcall_processing",
)
def process_interaction_end_background_task(self, payload: Dict[str, Any]):
    """
    Main Celery task. Called for every long-transcript interaction.

    Celery workers are synchronous by default, so we spin up an event loop
    per task to run the async processing code. This means each Celery worker
    process handles one interaction at a time — no concurrency within a worker.

    At 100K interactions/campaign with ~3,500ms LLM latency per call:
        100,000 × 3.5s = 350,000 worker-seconds needed
        With 10 workers: ~9.7 hours to drain the queue

    If your campaign window is 8 hours, you're already behind before you start.
    """
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    try:
        loop.run_until_complete(_process_interaction(self, payload))
    except Exception as e:
        logger.exception(
            "celery_task_failed",
            extra={
                "interaction_id": payload.get("interaction_id"),
                "error": str(e),
                "attempt": self.request.retries,
            },
        )
        # Failed tasks go into PostCallRetryQueue (Redis) AND Celery retries.
        # Two retry mechanisms that don't know about each other. An interaction
        # can end up being processed twice if both fire.
        loop.run_until_complete(
            retry_queue.enqueue_retry(
                interaction_id=payload["interaction_id"],
                error=str(e),
                payload=payload,
            )
        )
        raise self.retry(exc=e)
    finally:
        loop.close()


async def _process_interaction(task, payload: Dict[str, Any]):
    interaction_id = payload["interaction_id"]

    await metrics_tracker.track_processing_started(interaction_id)

    ctx = PostCallContext(
        interaction_id=interaction_id,
        session_id=payload["session_id"],
        lead_id=payload["lead_id"],
        campaign_id=payload["campaign_id"],
        customer_id=payload["customer_id"],
        agent_id=payload["agent_id"],
        call_sid=payload.get("call_sid", ""),
        transcript_text=payload.get("transcript_text", ""),
        conversation_data=payload.get("conversation_data", {}),
        additional_data=payload.get("additional_data", {}),
        ended_at=datetime.fromisoformat(payload["ended_at"]),
        exotel_account_id=payload.get("exotel_account_id"),
    )

    # ── Step 1: Recording ─────────────────────────────────────────────────────
    # Blocks here for ~45 seconds waiting for Exotel to make the recording
    # available. The LLM analysis (step 2) cannot start until this completes,
    # even though it has zero dependency on the recording.
    #
    # Under load, recordings often arrive in 10–15s. We wait 45s anyway.
    # Sometimes they arrive after 60s. We've already given up by then.
    recording_s3_key = await fetch_and_upload_recording(
        interaction_id=ctx.interaction_id,
        call_sid=ctx.call_sid,
        exotel_account_id=ctx.exotel_account_id or "",
    )

    if recording_s3_key:
        logger.info(
            "recording_uploaded",
            extra={"interaction_id": interaction_id, "s3_key": recording_s3_key},
        )
    # If recording_s3_key is None, we continue silently. No alert, no retry,
    # no flag on the interaction. The recording is just gone.

    # ── Step 2: LLM analysis ──────────────────────────────────────────────────
    # Full analysis on every call. 1,500 tokens average. No pre-screening.
    # A call where the customer said "wrong number" after one sentence gets the
    # same treatment as a confirmed rebook.
    #
    # The LLM rate limit (settings.LLM_TOKENS_PER_MINUTE) is not checked before
    # this call. If we're over the limit, the provider returns a 429 and this
    # raises an exception, which triggers Celery retry — which goes to the back
    # of the 100K-item queue and makes the problem worse.
    processor = PostCallProcessor()
    result = await processor.process_post_call(ctx, single_prompt=True)

    await metrics_tracker.track_processing_completed(
        interaction_id, result.tokens_used, result.latency_ms
    )

    # ── Step 3: Signal jobs ───────────────────────────────────────────────────
    # Downstream actions: send a WhatsApp follow-up, book a callback slot,
    # push to the customer's CRM. These depend on knowing the analysis result.
    #
    # If this raises, we log a warning and continue — the lead stage still
    # updates. But the downstream action (WhatsApp, callback, CRM push) is lost.
    try:
        await trigger_signal_jobs(
            interaction_id=ctx.interaction_id,
            session_id=ctx.session_id,
            campaign_id=ctx.campaign_id,
            analysis_result=result.raw_response,
        )
    except Exception as e:
        logger.warning("signal_jobs_failed", extra={"error": str(e)})

    # ── Step 4: Lead stage update ─────────────────────────────────────────────
    # Updates the lead's stage in the leads table based on call_stage.
    # e.g., "rebook_confirmed" → lead moves to "booked" stage.
    # Same fire-and-forget risk as signal_jobs above.
    try:
        await update_lead_stage(
            lead_id=ctx.lead_id,
            interaction_id=ctx.interaction_id,
            call_stage=result.call_stage,
        )
    except Exception as e:
        logger.warning("lead_stage_update_failed", extra={"error": str(e)})
