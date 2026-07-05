"""
Triage: decide per call whether analysis runs now (hot), waits for headroom
(cold), or skips the LLM entirely (short calls). Rules are deliberately
high-precision: they only claim a disposition on unambiguous signals, and
everything they can't confidently classify falls through to the fallback.
Which dispositions count as hot is per-customer config, not a platform
constant.
"""

import logging
import re
import time
import uuid
from dataclasses import dataclass
from typing import Optional, Union

from sqlalchemy import select

from src.models.customer_config import DEFAULT_HOT_DISPOSITIONS
from src.utils.db import async_session_factory

logger = logging.getLogger(__name__)

LANE_SKIP = "skip"
LANE_HOT = "hot"
LANE_COLD = "cold"

SHORT_TRANSCRIPT_TURNS = 4
CONFIG_CACHE_SECONDS = 30

# High-precision signals only. Order matters: refusals and escalations first,
# confirmations after. Hinglish phrasings included; genuinely ambiguous calls
# (the hinglish_ambiguous fixture) match nothing here by design.
_RULES = [
    ("not_interested", re.compile(r"not interested|don'?t call|dont call|stop calling", re.I)),
    ("already_done", re.compile(r"already (booked|purchased|bought|done|took)", re.I)),
    ("escalation_needed", re.compile(r"speak to a manager|complaint|unacceptable|escalat", re.I)),
    ("demo_booked", re.compile(r"demo is booked|booked for \w+day|demo.{0,80}(thursday|calendar invite)", re.I)),
    ("rebook_confirmed", re.compile(r"book(ed)? your slot|confirmed[,.].{0,60}(visit|executive|tomorrow|kal)|(haan|yes).{0,20}confirmed", re.I)),
    ("callback_requested", re.compile(r"call (me |you )?back|baad mein call|call karo|after \d ?pm|shaam ko", re.I)),
]


@dataclass
class TriageDecision:
    lane: str
    disposition: Optional[str]
    source: str  # short_gate | rules | llm | fallback_default


async def classify(
    transcript: list,
    transcript_text: str,
    customer_id: Union[str, uuid.UUID],
) -> TriageDecision:
    if len(transcript) < SHORT_TRANSCRIPT_TURNS:
        return TriageDecision(LANE_SKIP, "short_call", "short_gate")

    for disposition, pattern in _RULES:
        if pattern.search(transcript_text):
            lane = await _lane_for(disposition, customer_id)
            return TriageDecision(lane, disposition, "rules")

    # No rule fired: ambiguous transcript. Cheap-LLM fallback lands in the
    # next commit; until then ambiguity defaults to cold — the safe direction
    # (a mis-deferred urgent call is delayed; a mis-hotted flood burns the
    # budget urgent calls need).
    return TriageDecision(LANE_COLD, None, "fallback_default")


async def _lane_for(disposition: str, customer_id: Union[str, uuid.UUID]) -> str:
    hot = await _hot_dispositions(customer_id)
    return LANE_HOT if disposition in hot else LANE_COLD


_config_cache: dict = {}


async def _hot_dispositions(customer_id: Union[str, uuid.UUID]) -> list[str]:
    key = str(customer_id)
    cached = _config_cache.get(key)
    if cached and time.time() - cached[1] < CONFIG_CACHE_SECONDS:
        return cached[0]

    from src.models import CustomerConfig

    async with async_session_factory() as session:
        row = (
            await session.execute(
                select(CustomerConfig.hot_dispositions).where(
                    CustomerConfig.customer_id == key
                )
            )
        ).scalar_one_or_none()
    value = row if row is not None else list(DEFAULT_HOT_DISPOSITIONS)
    _config_cache[key] = (value, time.time())
    return value
