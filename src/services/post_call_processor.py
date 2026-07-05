"""
PostCallProcessor — Runs LLM analysis on a completed call transcript.

This is where the LLM quota gets spent. Every call that reaches this class
consumes ~1,500 tokens on average (see settings.LLM_AVG_TOKENS_PER_CALL).

The prompt extracts three things in a single LLM call (single_prompt=True):
  - call_stage: the outcome/disposition ("rebook_confirmed", "not_interested", etc.)
  - entities: structured data mentioned in the call (dates, amounts, names)
  - summary: a human-readable summary for the dashboard

One design observation: call_stage is usually detectable with high confidence
from just a few sentences of the transcript — sometimes from a single phrase.
Full entity extraction and summarisation are only useful if the call had a
meaningful outcome. Whether that distinction is worth acting on is a question
worth thinking about.

Another observation: the LLM response includes a `usage` field with the exact
token count. We log it per call. We don't aggregate it anywhere. We can't
currently answer "how many tokens did Customer X use this hour?" without
scanning logs.
"""

import json
import logging
from datetime import datetime
from typing import Any, Dict, Optional
from dataclasses import dataclass

from src.config import settings
from src.services.llm_client import LLMClient, get_llm_client

logger = logging.getLogger(__name__)


@dataclass
class PostCallContext:
    """Everything needed to process one completed call."""
    interaction_id: str
    session_id: str
    lead_id: str
    campaign_id: str
    customer_id: str  # The business using the platform (not the person called)
    agent_id: str
    call_sid: str     # Exotel's identifier for the call
    transcript_text: str
    conversation_data: dict
    additional_data: dict  # Arbitrary metadata from the dialler (campaign config, etc.)
    ended_at: datetime
    exotel_account_id: Optional[str] = None


@dataclass
class AnalysisResult:
    call_stage: str          # Disposition: rebook_confirmed, not_interested, etc.
    entities: Dict[str, Any] # Structured entities extracted from the transcript
    summary: str             # Human-readable summary for dashboard display
    raw_response: Dict[str, Any]
    tokens_used: int         # Actual tokens consumed — source of truth for billing
    latency_ms: float
    provider: str
    model: str


class PostCallProcessor:
    """Runs full LLM analysis on a transcript. Admission control (rate
    limits, budgets, triage) happens in the worker before this is called."""

    def __init__(self, llm_client: Optional[LLMClient] = None):
        self._llm_client = llm_client or get_llm_client()

    async def process_post_call(
        self, ctx: PostCallContext, single_prompt: bool = True
    ) -> AnalysisResult:
        """Single-prompt analysis (classification + entities + summary in one
        call — the cheaper trade-off) written to interaction_metadata."""
        try:
            prompt = self._build_analysis_prompt(
                ctx.transcript_text,
                ctx.additional_data,
                single_prompt,
            )

            start_time = datetime.utcnow()
            response = await self._call_llm(prompt)
            elapsed_ms = (datetime.utcnow() - start_time).total_seconds() * 1000

            result = self._parse_response(response, elapsed_ms)
            await self._update_interaction_metadata(ctx.interaction_id, result)

            logger.info(
                "postcall_analysis_complete",
                extra={
                    "interaction_id": ctx.interaction_id,
                    "customer_id": ctx.customer_id,
                    "campaign_id": ctx.campaign_id,
                    "call_stage": result.call_stage,
                    "tokens_used": result.tokens_used,
                    "latency_ms": result.latency_ms,
                },
            )

            return result

        except Exception as e:
            logger.exception(
                "postcall_analysis_failed",
                extra={"interaction_id": ctx.interaction_id, "error": str(e)},
            )
            raise

    def _build_analysis_prompt(
        self,
        transcript: str,
        additional_data: dict,
        single_prompt: bool,
    ) -> str:
        """
        Build the LLM prompt.

        The system prompt asks for three outputs in one JSON object.
        call_stage is the most important — everything downstream depends on it.
        entities and summary are useful but secondary.

        If you were thinking about a cheaper "just classify the call_stage" step
        before the full analysis, this is the prompt you'd be splitting.
        """
        system_prompt = """You are a call analysis assistant. Analyze the following
call transcript and extract:
1. call_stage: The outcome/disposition of the call
2. entities: Key information mentioned (dates, times, amounts, names, preferences)
3. summary: A brief summary of what happened in the call

Respond in JSON format:
{
    "call_stage": "...",
    "entities": {...},
    "summary": "..."
}"""

        return (
            f"{system_prompt}\n\n"
            f"Transcript:\n{transcript}\n\n"
            f"Additional context:\n{json.dumps(additional_data)}"
        )

    async def _call_llm(self, prompt: str) -> dict:
        """Delegates to the configured LLMClient (mock locally, real in prod)."""
        return await self._llm_client.complete(prompt)

    def _parse_response(self, response: dict, latency_ms: float) -> AnalysisResult:
        return AnalysisResult(
            call_stage=response.get("call_stage", "unknown"),
            entities=response.get("entities", {}),
            summary=response.get("summary", ""),
            raw_response=response,
            tokens_used=response.get("usage", {}).get("total_tokens", 0),
            latency_ms=latency_ms,
            provider=settings.LLM_PROVIDER,
            model=settings.LLM_MODEL,
        )

    async def _update_interaction_metadata(
        self, interaction_id: str, result: AnalysisResult
    ) -> None:
        """
        Write analysis results into the interaction_metadata JSONB column.

        In production:
            UPDATE interactions
            SET interaction_metadata = interaction_metadata || $2::jsonb,
                updated_at = NOW()
            WHERE id = $1

        The dashboard reads interaction_metadata directly. There is no separate
        results table — this JSONB column is the only record of the analysis.
        If it gets overwritten by a retry, the previous result is gone.
        """
        logger.info(
            "metadata_updated",
            extra={
                "interaction_id": interaction_id,
                "call_stage": result.call_stage,
            },
        )


post_call_processor = PostCallProcessor()
