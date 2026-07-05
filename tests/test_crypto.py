"""Encryption-at-rest tests (AC10). Require docker-compose Postgres."""

import uuid

import pytest
from sqlalchemy import select

from src.models import DeadLetter, PipelineStep, StepName
from src.services.crypto import decrypt_payload, encrypt_payload
from src.services.pipeline_steps import step_machine
from src.utils.db import async_session_factory
from tests.test_pipeline_steps import force_due

PII_NAME = "Mr. Sharma"
PAYLOAD = {
    "call_sid": "sec-001",
    "transcript_text": f"agent: Hello {PII_NAME}\ncustomer: my number is +919876543210",
    "conversation_data": {"transcript": [{"role": "agent", "content": f"Hello {PII_NAME}"}]},
}


def test_round_trip_restores_payload():
    assert decrypt_payload(encrypt_payload(PAYLOAD)) == PAYLOAD


def test_plaintext_payload_passes_through():
    plain = {"call_sid": "x", "transcript_text": "agent: hi"}
    assert decrypt_payload(plain) == plain


def test_ciphertext_contains_no_pii():
    encrypted = encrypt_payload(PAYLOAD)
    flat = str(encrypted)
    assert PII_NAME not in flat
    assert "+919876543210" not in flat
    assert "transcript_text" not in encrypted  # replaced by _enc field


@pytest.mark.asyncio
async def test_payload_is_ciphertext_at_rest_in_pipeline_steps():
    async with async_session_factory() as session:
        created = await step_machine.create_steps(
            session=session,
            interaction_id=uuid.uuid4(),
            customer_id=uuid.uuid4(),
            campaign_id=uuid.uuid4(),
            steps=[StepName.ANALYSIS.value],
            payload=dict(PAYLOAD),
        )
        await session.commit()
        step_id = created[0].id

    async with async_session_factory() as session:
        raw = (
            await session.execute(select(PipelineStep.payload).where(PipelineStep.id == step_id))
        ).scalar_one()

    assert PII_NAME not in str(raw)
    assert decrypt_payload(raw)["transcript_text"] == PAYLOAD["transcript_text"]


@pytest.mark.asyncio
async def test_dead_letters_inherit_encryption():
    async with async_session_factory() as session:
        created = await step_machine.create_steps(
            session=session,
            interaction_id=uuid.uuid4(),
            customer_id=uuid.uuid4(),
            campaign_id=uuid.uuid4(),
            steps=[StepName.ANALYSIS.value],
            payload=dict(PAYLOAD),
        )
        await session.commit()
        step = created[0]

    for _ in range(step.max_attempts):
        await force_due(step.id)
        await step_machine.claim(step.id)
        outcome = await step_machine.fail(step.id, "boom")
    assert outcome == "dead"

    async with async_session_factory() as session:
        letter = (
            await session.execute(
                select(DeadLetter).where(DeadLetter.interaction_id == step.interaction_id)
            )
        ).scalars().one()

    assert PII_NAME not in str(letter.payload)
    assert decrypt_payload(letter.payload)["transcript_text"] == PAYLOAD["transcript_text"]
