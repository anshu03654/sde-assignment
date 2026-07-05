"""Triage tests: every fixture transcript lands in its labelled lane (AC8,
Should: differentiated processing). Require docker-compose Postgres."""

import uuid
from unittest.mock import AsyncMock, patch

import pytest

from src.services import triage


def _text(transcript):
    return "\n".join(f"{t['role']}: {t['content']}" for t in transcript)


async def classify_fixture(sample_transcripts, key, customer_id=None):
    transcript = sample_transcripts[key]["transcript"]
    return await triage.classify(
        transcript, _text(transcript), customer_id or uuid.uuid4()
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("key", [
    "rebook_confirmed", "not_interested", "callback_requested", "demo_booked",
    "already_purchased", "short_call_hangup", "escalation_needed",
])
async def test_fixture_lands_in_labelled_lane(sample_transcripts, key):
    expected_lane = sample_transcripts[key]["expected_lane"]

    decision = await classify_fixture(sample_transcripts, key)

    assert decision.lane == expected_lane


@pytest.mark.asyncio
async def test_ambiguous_hinglish_falls_through_to_cheap_llm(sample_transcripts):
    """The fixture planted to defeat keyword matching: rules must NOT claim
    a disposition; the cheap-LLM fallback classifies it instead."""
    decision = await classify_fixture(sample_transcripts, "hinglish_ambiguous")

    assert decision.source == "llm"
    assert decision.disposition == "considering"
    assert decision.lane == sample_transcripts["hinglish_ambiguous"]["expected_lane"]


@pytest.mark.asyncio
async def test_triage_llm_denied_budget_degrades_to_cold(sample_transcripts):
    """No budget even for the tiny classifier: degrade to cold, never block."""
    from src.services.rate_limiter import RateLimitDecision

    with patch(
        "src.services.triage.rate_limiter.acquire",
        new_callable=AsyncMock,
        return_value=RateLimitDecision(False, "tpm_exhausted", retry_after=10.0),
    ):
        decision = await classify_fixture(sample_transcripts, "hinglish_ambiguous")

    assert decision.source == "fallback_no_budget"
    assert decision.lane == triage.LANE_COLD


@pytest.mark.asyncio
async def test_triage_llm_spend_is_attributed(sample_transcripts):
    """Constraint 3 covers triage tokens too: purpose='triage' usage row."""
    from sqlalchemy import select
    from src.models import LLMUsage
    from src.utils.db import async_session_factory

    interaction_id, campaign_id = uuid.uuid4(), uuid.uuid4()
    transcript = sample_transcripts["hinglish_ambiguous"]["transcript"]

    decision = await triage.classify(
        transcript, _text(transcript), uuid.uuid4(),
        interaction_id=interaction_id, campaign_id=campaign_id,
    )

    assert decision.source == "llm"
    async with async_session_factory() as session:
        row = (
            await session.execute(
                select(LLMUsage).where(LLMUsage.interaction_id == interaction_id)
            )
        ).scalars().one()
    assert row.purpose == "triage"
    assert 0 < row.tokens_used < 500  # ~20x cheaper than a full analysis


@pytest.mark.asyncio
async def test_short_call_skips_llm_entirely(sample_transcripts):
    decision = await classify_fixture(sample_transcripts, "short_call_hangup")

    assert decision.lane == triage.LANE_SKIP
    assert decision.source == "short_gate"


@pytest.mark.asyncio
async def test_hot_dispositions_are_per_customer(sample_transcripts):
    """A customer that marks callbacks as urgent gets them in the hot lane —
    business context is configuration, not code."""
    with patch(
        "src.services.triage._hot_dispositions",
        new_callable=AsyncMock,
        return_value=["callback_requested"],
    ):
        decision = await classify_fixture(sample_transcripts, "callback_requested")

    assert decision.disposition == "callback_requested"
    assert decision.lane == triage.LANE_HOT
