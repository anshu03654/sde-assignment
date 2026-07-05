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
async def test_ambiguous_hinglish_defeats_rules_and_defaults_cold(sample_transcripts):
    """The fixture planted to defeat keyword matching: rules must NOT claim
    a disposition; until the cheap-LLM fallback lands, ambiguity → cold."""
    decision = await classify_fixture(sample_transcripts, "hinglish_ambiguous")

    assert decision.source == "fallback_default"
    assert decision.disposition is None
    assert decision.lane == triage.LANE_COLD
    assert decision.lane == sample_transcripts["hinglish_ambiguous"]["expected_lane"]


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
