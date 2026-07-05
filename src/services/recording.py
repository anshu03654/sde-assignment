"""
Recording pipeline: poll Exotel until the recording is ready, then upload to
S3. One poll per step execution — retries ride the step machine's persisted
backoff, so polling progress survives restarts and every attempt is audited.
Replaces the blind 45-second sleep and single silent attempt.
"""

import logging
from typing import Optional

import httpx

from src.config import settings

logger = logging.getLogger(__name__)


class RecordingNotReady(Exception):
    """Exotel has not produced the recording yet (their 404). Expected for
    the first ~10-120s after call end; retried with backoff."""


class RecordingFetchError(Exception):
    """Genuine failure: network error or unexpected status from Exotel."""


async def fetch_recording_url(call_sid: str, exotel_account_id: str) -> Optional[str]:
    """Returns the recording URL, or None if Exotel isn't ready yet (404).
    Raises RecordingFetchError for anything that is not a clean yes/not-yet."""
    if exotel_account_id.startswith("mock"):
        # Local/demo mode (assumption A6, Constraint 5): no real telephony
        # account, recording is "ready" immediately.
        return f"https://mock.exotel.test/recordings/{call_sid}.mp3"

    url = f"https://api.exotel.com/v1/Accounts/{exotel_account_id}/Calls/{call_sid}/Recording"
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(url)
    except httpx.HTTPError as e:
        raise RecordingFetchError(f"exotel request failed: {e}") from e

    if resp.status_code == 200:
        return resp.json().get("recording_url")
    if resp.status_code == 404:
        return None
    raise RecordingFetchError(f"exotel returned {resp.status_code}")


async def upload_to_s3(recording_url: str, interaction_id: str) -> str:
    """Mock (assumption A6). Production: stream recording_url → boto3 →
    settings.S3_BUCKET with server-side encryption, then write
    recording_s3_key on the interaction row."""
    s3_key = f"recordings/{interaction_id}.mp3"
    logger.info(
        "recording_uploaded",
        extra={"interaction_id": interaction_id, "s3_key": s3_key},
    )
    return s3_key
