"""AC1 load test: a burst of 1,000 call-ends against real provider limits.

The strict provider below IS the assertion: it enforces the true 500 rpm /
90k tpm limits and fails the test on any call that would have 429'd. The
system must absorb the burst by admitting what fits and deferring the rest —
never by provoking the provider.

Requires docker-compose Postgres + Redis. Deliberately not mocked thin: every
step runs the full claim → triage → acquire → LLM → settle path.
"""

import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from unittest.mock import patch

import pytest
from sqlalchemy import select

from src.config import settings
from src.models import AuditEvent, PipelineStep, StepName, StepStatus
from src.services.llm_client import MockLLMClient
from src.services.pipeline_steps import step_machine
from src.services.rate_limiter import rate_limiter
from src.tasks.celery_tasks import execute_step
from src.utils.db import async_session_factory

BURST = 1000
HOT_CALLS = 50  # confirmed rebookings — must all process despite the flood

HOT_CUSTOMER = "d0000000-0000-0000-0000-000000000001"  # seeded, 20k reserved


class StrictProvider(MockLLMClient):
    """Fails the test on any request the real provider would have 429'd."""

    def __init__(self):
        super().__init__()
        self.windows = defaultdict(lambda: {"tokens": 0, "requests": 0})

    async def complete(self, prompt: str) -> dict:
        window = self.windows[int(time.time() // 60)]
        window["requests"] += 1
        assert window["requests"] <= settings.LLM_REQUESTS_PER_MINUTE, \
            "provider would have returned 429 (rpm) — admission control failed"
        result = await super().complete(prompt)
        window["tokens"] += result["usage"]["total_tokens"]
        assert window["tokens"] <= settings.LLM_TOKENS_PER_MINUTE, \
            "provider would have returned 429 (tpm) — admission control failed"
        return result


def _payload(transcript_key, sample_transcripts):
    transcript = sample_transcripts[transcript_key]["transcript"]
    return {
        "session_id": str(uuid.uuid4()),
        "lead_id": str(uuid.uuid4()),
        "agent_id": str(uuid.uuid4()),
        "call_sid": f"burst-{uuid.uuid4().hex[:8]}",
        "transcript_text": "\n".join(f"{t['role']}: {t['content']}" for t in transcript),
        "conversation_data": {"transcript": transcript},
        "additional_data": {},
        "ended_at": datetime.now(timezone.utc).isoformat(),
        "exotel_account_id": "mock-exotel-account",
    }


@pytest.mark.asyncio
async def test_1000_call_burst_never_provokes_429(sample_transcripts):
    provider = StrictProvider()

    # isolate this test's rate-limit window from the rest of the suite
    original_prefix = rate_limiter.prefix
    rate_limiter.prefix = f"rl-burst-{uuid.uuid4().hex[:8]}"

    # one campaign: 50 urgent rebookings, 950 "not interested" bookkeeping calls
    cold_customer = str(uuid.uuid4())
    async with async_session_factory() as session:
        steps = []
        for i in range(BURST):
            hot = i < HOT_CALLS
            created = await step_machine.create_steps(
                session=session,
                interaction_id=uuid.uuid4(),
                customer_id=HOT_CUSTOMER if hot else cold_customer,
                campaign_id=uuid.uuid4(),
                steps=[StepName.ANALYSIS.value],
                payload=_payload("rebook_confirmed" if hot else "not_interested",
                                 sample_transcripts),
            )
            steps.extend(created)
        await session.commit()

    step_ids = [s.id for s in steps]
    try:
        with patch("src.services.post_call_processor.get_llm_client", return_value=provider):
            with patch("src.services.triage.get_llm_client", return_value=provider):
                outcomes = defaultdict(int)
                for step in steps:
                    outcomes[await execute_step(step.id)] += 1

        # The strict provider not having raised IS the core AC1 assertion.
        # Beyond that: the burst must be fully accounted for — every call
        # either processed or deferred with a schedule, none failed, none lost.
        assert outcomes["succeeded"] + outcomes["deferred"] == BURST
        assert outcomes[None] == 0

        async with async_session_factory() as session:
            rows = (
                await session.execute(
                    select(PipelineStep.status, PipelineStep.customer_id).where(
                        PipelineStep.id.in_(step_ids)
                    )
                )
            ).all()
        by_status = defaultdict(int)
        hot_statuses = []
        for status, customer_id in rows:
            by_status[status] += 1
            if str(customer_id) == HOT_CUSTOMER:
                hot_statuses.append(status)

        assert by_status[StepStatus.DEAD.value] == 0
        assert by_status[StepStatus.DEFERRED.value] > 0      # burst > capacity, provably deferred
        assert all(s == StepStatus.SUCCEEDED.value for s in hot_statuses), \
            "every urgent call must process in the first window"

        # deferred calls are scheduled, not dropped: spot-check the audit trail
        deferred_step = next(s for s in steps if str(s.customer_id) == cold_customer)
        async with async_session_factory() as session:
            sample = (
                await session.execute(
                    select(PipelineStep).where(PipelineStep.id == deferred_step.id)
                )
            ).scalars().one()
            if sample.status == StepStatus.DEFERRED.value:
                denied = (
                    await session.execute(
                        select(AuditEvent).where(
                            AuditEvent.interaction_id == sample.interaction_id,
                            AuditEvent.event_type == "llm_budget_denied",
                        )
                    )
                ).scalars().all()
                assert denied and sample.scheduled_at > datetime.now(timezone.utc)
    finally:
        rate_limiter.prefix = original_prefix
        # the 950 deferred steps become due a minute later and would flood
        # every later test's reconciler scan — this test cleans up after itself
        async with async_session_factory() as session:
            await session.execute(
                PipelineStep.__table__.delete().where(PipelineStep.id.in_(step_ids))
            )
            await session.commit()
