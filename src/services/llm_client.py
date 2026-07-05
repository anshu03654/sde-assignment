"""
LLM client abstraction. The processor talks to LLMClient; which one it gets
is decided by configuration. MockLLMClient is deterministic and keyword-driven
so tests can assert real routing behaviour with no API key (Constraint 5),
and can inject 429s and latency to simulate an overloaded provider.
"""

import asyncio
import json
import re
from typing import Optional

import httpx

from src.config import settings


class RateLimitError(Exception):
    """Provider returned 429. retry_after is their Retry-After in seconds."""

    def __init__(self, message: str, retry_after: float = 1.0):
        super().__init__(message)
        self.retry_after = retry_after


class LLMClient:
    async def complete(self, prompt: str) -> dict:
        """Returns the provider-shaped response dict:
        {"call_stage": ..., "entities": {...}, "summary": ..., "usage": {"total_tokens": N}}"""
        raise NotImplementedError


# Ordered: first match wins. Mirrors the outcome taxonomy of the sample
# transcripts, including Hinglish phrasings, so the mock behaves like a
# competent model rather than a canned string.
_DISPOSITION_RULES = [
    ("short_call", r"wrong number"),
    ("not_interested", r"not interested|don'?t call|dont call"),
    ("already_done", r"already (booked|purchased|bought|done|took)"),
    ("escalation_needed", r"manager|complaint|unacceptable|escalat"),
    ("demo_booked", r"demo.{0,200}(booked|thursday|calendar|see you)"),
    ("rebook_confirmed", r"(confirm|confirmed).{0,120}(visit|slot|pm|am|tomorrow|kal)|book(ed)? your slot"),
    ("callback_requested", r"call (me |you )?back|baad mein call|after \d|shaam ko"),
    ("considering", r"soch(na|ta|\b)|dekh(ta|enge)|think about|let me think|budget tight"),
]

_TIME_RE = re.compile(r"\b\d{1,2}(:\d{2})?\s*(am|pm)\b", re.IGNORECASE)
_EMAIL_RE = re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")


class MockLLMClient(LLMClient):
    def __init__(self, latency_ms: float = 0.0, fail_429_times: int = 0,
                 retry_after: float = 1.0):
        self.latency_ms = latency_ms
        self.fail_429_times = fail_429_times
        self.retry_after = retry_after
        self.calls = 0

    async def complete(self, prompt: str) -> dict:
        self.calls += 1
        if self.fail_429_times > 0:
            self.fail_429_times -= 1
            raise RateLimitError("mock 429", retry_after=self.retry_after)
        if self.latency_ms:
            await asyncio.sleep(self.latency_ms / 1000)

        # Classify from the transcript lines only, like a real model would —
        # never from the prompt's own instructions (which may name the labels).
        transcript_lines = [
            line for line in prompt.splitlines()
            if re.match(r"^(agent|customer):", line, re.IGNORECASE)
        ]
        text = ("\n".join(transcript_lines) if transcript_lines else prompt).lower()
        call_stage = "unknown"
        for stage, pattern in _DISPOSITION_RULES:
            if re.search(pattern, text):
                call_stage = stage
                break

        entities: dict = {}
        times = [m.group(0) for m in _TIME_RE.finditer(prompt)]
        if times:
            entities["times"] = times
        emails = _EMAIL_RE.findall(prompt)
        if emails:
            entities["emails"] = emails

        prompt_tokens = len(prompt) // 4
        completion_tokens = 150
        return {
            "call_stage": call_stage,
            "entities": entities,
            "summary": f"Mock analysis: outcome classified as {call_stage}.",
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
        }


class OpenAIClient(LLMClient):
    """Production client. Not exercised by tests (Constraint 5); shape kept
    honest so swapping the mock out is a config change, not a code change."""

    async def complete(self, prompt: str) -> dict:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {settings.LLM_API_KEY}"},
                json={
                    "model": settings.LLM_MODEL,
                    "messages": [{"role": "user", "content": prompt}],
                    "response_format": {"type": "json_object"},
                },
            )
        if resp.status_code == 429:
            raise RateLimitError(
                "provider rate limited",
                retry_after=float(resp.headers.get("Retry-After", 1)),
            )
        resp.raise_for_status()
        data = resp.json()
        parsed = json.loads(data["choices"][0]["message"]["content"])
        parsed["usage"] = {"total_tokens": data["usage"]["total_tokens"]}
        return parsed


def get_llm_client(latency_ms: float = 0.0) -> LLMClient:
    if settings.LLM_API_KEY.startswith("sk-mock"):
        return MockLLMClient(latency_ms=latency_ms)
    return OpenAIClient()
