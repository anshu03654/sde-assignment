"""Mock LLM client tests: deterministic, fixture-faithful, no API key needed."""

import pytest

from src.services.llm_client import MockLLMClient, RateLimitError

CLEAR_FIXTURES = {
    "rebook_confirmed": "rebook_confirmed",
    "not_interested": "not_interested",
    "demo_booked": "demo_booked",
    "already_purchased": "already_done",
    "escalation_needed": "escalation_needed",
    "callback_requested": "callback_requested",
    "hinglish_ambiguous": "considering",
    "short_call_hangup": "short_call",
}


def _prompt_for(transcript: list[dict]) -> str:
    text = "\n".join(f"{t['role']}: {t['content']}" for t in transcript)
    return f"Analyze this call transcript:\n{text}"


@pytest.mark.asyncio
@pytest.mark.parametrize("fixture_key,expected", CLEAR_FIXTURES.items())
async def test_mock_classifies_fixture_transcripts(sample_transcripts, fixture_key, expected):
    client = MockLLMClient()
    prompt = _prompt_for(sample_transcripts[fixture_key]["transcript"])

    result = await client.complete(prompt)

    assert result["call_stage"] == expected
    assert result["usage"]["total_tokens"] > 0


@pytest.mark.asyncio
async def test_mock_is_deterministic(sample_transcripts):
    client = MockLLMClient()
    prompt = _prompt_for(sample_transcripts["rebook_confirmed"]["transcript"])

    first = await client.complete(prompt)
    second = await client.complete(prompt)

    assert first == second


@pytest.mark.asyncio
async def test_mock_extracts_time_entities(sample_transcripts):
    client = MockLLMClient()
    prompt = _prompt_for(sample_transcripts["rebook_confirmed"]["transcript"])

    result = await client.complete(prompt)

    assert any("3" in t for t in result["entities"]["times"])


@pytest.mark.asyncio
async def test_mock_injects_429_then_recovers():
    client = MockLLMClient(fail_429_times=2, retry_after=7.5)

    with pytest.raises(RateLimitError) as first:
        await client.complete("hello")
    assert first.value.retry_after == 7.5
    with pytest.raises(RateLimitError):
        await client.complete("hello")

    result = await client.complete("hello")
    assert result["call_stage"] == "unknown"
    assert client.calls == 3
