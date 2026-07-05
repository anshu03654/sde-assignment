import json
import os
import subprocess
import sys

from cryptography.fernet import Fernet

# Ephemeral per-run encryption key, set before any src import evaluates
# settings. Nothing committed, nothing persisted (Constraint 5).
os.environ.setdefault("ENCRYPTION_KEY", Fernet.generate_key().decode())

import pytest
import pytest_asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from src.services.post_call_processor import PostCallContext
from datetime import datetime


FIXTURES_DIR = Path(__file__).parent / "fixtures"
REPO_ROOT = Path(__file__).parent.parent


@pytest.fixture(scope="session", autouse=True)
def migrated_database():
    """Tests that touch Postgres assume the schema is at head (Constraint 5:
    docker-compose up + pytest, nothing else). Pipeline state starts empty so
    leftovers from previous runs can't pollute reconciler scans."""
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        check=True,
        cwd=REPO_ROOT,
        capture_output=True,
    )

    import asyncio
    from sqlalchemy import text
    from src.utils.db import async_session_factory

    async def _clean():
        async with async_session_factory() as session:
            await session.execute(
                text("TRUNCATE pipeline_steps, audit_events, dead_letters, llm_usage, signal_deliveries")
            )
            await session.commit()

    asyncio.run(_clean())


@pytest.fixture
def sample_transcripts():
    with open(FIXTURES_DIR / "sample_transcripts.json") as f:
        return json.load(f)["transcripts"]


@pytest.fixture
def make_post_call_context(sample_transcripts):
    def _factory(transcript_key: str = "rebook_confirmed", **overrides):
        transcript_data = sample_transcripts[transcript_key]
        transcript = transcript_data["transcript"]
        transcript_text = "\n".join(
            f"{turn['role']}: {turn['content']}" for turn in transcript
        )

        defaults = {
            "interaction_id": "test-interaction-001",
            "session_id": "test-session-001",
            "lead_id": "test-lead-001",
            "campaign_id": "test-campaign-001",
            "customer_id": "test-customer-001",
            "agent_id": "test-agent-001",
            "call_sid": "test-call-sid-001",
            "transcript_text": transcript_text,
            "conversation_data": {"transcript": transcript},
            "additional_data": {},
            "ended_at": datetime.utcnow(),
            "exotel_account_id": "test-exotel-account",
        }
        defaults.update(overrides)
        return PostCallContext(**defaults)

    return _factory


@pytest.fixture
def mock_redis():
    redis = AsyncMock()
    redis.get = AsyncMock(return_value=None)
    redis.set = AsyncMock()
    redis.incr = AsyncMock(return_value=1)
    redis.decr = AsyncMock(return_value=0)
    redis.expire = AsyncMock()
    redis.rpush = AsyncMock()
    redis.lpop = AsyncMock(return_value=None)
    redis.llen = AsyncMock(return_value=0)
    redis.hset = AsyncMock()
    redis.hget = AsyncMock(return_value=None)
    redis.pipeline = MagicMock()
    return redis
