"""
POST /session/{session_id}/interaction/{interaction_id}/end

Called by Exotel when a call disconnects; must respond inside their 5s
timeout and may be retried. Intake is therefore minimal and idempotent:
mark the interaction ended, create the durable pipeline steps and the
call_ended audit event in one transaction, hand the step ids to Celery,
return. All real work happens in the workers against pipeline_steps rows.
"""

import logging
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from uuid import UUID

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from src.models import StepName
from src.services.audit import audit_logger
from src.services.pipeline_steps import step_machine
from src.tasks.celery_tasks import process_pipeline_step, queue_for
from src.utils.db import async_session_factory

logger = logging.getLogger(__name__)
router = APIRouter()


class InteractionEndRequest(BaseModel):
    call_sid: Optional[str] = None
    duration_seconds: Optional[int] = None
    call_status: Optional[str] = None
    additional_data: Optional[Dict[str, Any]] = None


class InteractionEndResponse(BaseModel):
    status: str
    interaction_id: str
    message: str


@router.post(
    "/session/{session_id}/interaction/{interaction_id}/end",
    response_model=InteractionEndResponse,
)
async def end_interaction(
    session_id: UUID,
    interaction_id: UUID,
    request: InteractionEndRequest,
):
    try:
        interaction = await _load_interaction(interaction_id)
        if not interaction:
            raise HTTPException(status_code=404, detail="Interaction not found")

        ended_at = datetime.now(timezone.utc)
        transcript = interaction.get("conversation_data", {}).get("transcript", [])
        payload = {
            "session_id": str(session_id),
            "lead_id": interaction["lead_id"],
            "agent_id": interaction["agent_id"],
            "call_sid": request.call_sid,
            "transcript_text": "\n".join(
                f"{turn.get('role', 'unknown')}: {turn.get('content', '')}"
                for turn in transcript
            ),
            "conversation_data": interaction.get("conversation_data", {}),
            "additional_data": request.additional_data or {},
            "ended_at": ended_at.isoformat(),
            "exotel_account_id": interaction.get("exotel_account_id"),
        }

        # One transaction: status update, both pipeline steps, audit event.
        # A webhook retry re-enters here and creates nothing (unique per
        # interaction+step), so retries are safe by construction.
        async with async_session_factory() as session:
            await _update_interaction_status(
                interaction_id=str(interaction_id),
                status="ENDED",
                ended_at=ended_at,
                duration=request.duration_seconds,
                call_sid=request.call_sid,
            )
            created = await step_machine.create_steps(
                session=session,
                interaction_id=interaction_id,
                customer_id=interaction["customer_id"],
                campaign_id=interaction["campaign_id"],
                steps=[StepName.ANALYSIS.value, StepName.RECORDING.value],
                payload=payload,
            )
            if created:
                await audit_logger.emit(
                    interaction_id=interaction_id,
                    customer_id=interaction["customer_id"],
                    campaign_id=interaction["campaign_id"],
                    step="intake",
                    event_type="call_ended",
                    detail={
                        "call_sid": request.call_sid,
                        "duration_seconds": request.duration_seconds,
                        "transcript_turns": len(transcript),
                        "steps_created": [s.step for s in created],
                    },
                    session=session,
                )
            await session.commit()

        if not created:
            return InteractionEndResponse(
                status="ok",
                interaction_id=str(interaction_id),
                message="Duplicate webhook, processing already scheduled",
            )

        # Enqueue is best-effort: if Celery/Redis is down or loses the
        # message, the reconciler re-enqueues from the pending rows.
        for step in created:
            try:
                task = process_pipeline_step.apply_async(
                    args=[str(step.id)], queue=queue_for(step)
                )
                await step_machine.mark_enqueued(step.id, task.id)
            except Exception as e:
                logger.warning(
                    "step_enqueue_failed",
                    extra={
                        "interaction_id": str(interaction_id),
                        "step": step.step,
                        "error": str(e),
                    },
                )

        return InteractionEndResponse(
            status="ok",
            interaction_id=str(interaction_id),
            message="Interaction ended, processing scheduled",
        )

    except HTTPException:
        raise
    except Exception as e:
        logger.exception(
            "end_interaction_failed",
            extra={"interaction_id": str(interaction_id), "error": str(e)},
        )
        raise HTTPException(status_code=500, detail="Internal server error")


async def _load_interaction(interaction_id: UUID) -> Optional[Dict[str, Any]]:
    """Mock (assumption A6). Returns the demo entities seeded by
    data/schema.sql so downstream rows carry valid UUIDs."""
    return {
        "id": str(interaction_id),
        "lead_id": "a0000000-0000-0000-0000-000000000001",
        "campaign_id": "c0000000-0000-0000-0000-000000000001",
        "customer_id": "d0000000-0000-0000-0000-000000000001",
        "agent_id": "e0000000-0000-0000-0000-000000000001",
        "exotel_account_id": "mock-exotel-account",
        "conversation_data": {
            "transcript": [
                {"role": "agent", "content": "Hello, am I speaking with Mr. Sharma?"},
                {"role": "customer", "content": "Yes, speaking."},
                {"role": "agent", "content": "I'm calling from XYZ about your recent inquiry."},
                {"role": "customer", "content": "Oh yes, I was looking at the product."},
                {"role": "agent", "content": "Would you like to schedule a demo?"},
                {"role": "customer", "content": "Sure, let's do tomorrow at 3 PM."},
                {"role": "agent", "content": "Perfect, I've booked a demo for tomorrow at 3 PM."},
                {"role": "customer", "content": "Thank you, bye."},
            ]
        },
    }


async def _update_interaction_status(
    interaction_id: str,
    status: str,
    ended_at: datetime,
    duration: Optional[int],
    call_sid: Optional[str],
) -> None:
    """Mock (assumption A6). In production:
    UPDATE interactions SET status=$2, ended_at=$3, duration_seconds=$4,
    call_sid=$5 WHERE id=$1 — inside the same transaction as step creation."""
    logger.info(
        "interaction_status_updated",
        extra={
            "interaction_id": interaction_id,
            "status": status,
            "ended_at": ended_at.isoformat(),
        },
    )
