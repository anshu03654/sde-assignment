"""Proportional backpressure tests (AC7): no freeze state, instant recovery.
Require docker-compose Postgres + Redis."""

from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from src.app import app
from src.services.backpressure import dispatch_capacity


def usage(tpm_ratio: float, rpm_ratio: float = 0.0) -> dict:
    return {"tpm_used": 0, "rpm_used": 0, "tpm_ratio": tpm_ratio, "rpm_ratio": rpm_ratio}


async def factor_at(tpm_ratio: float) -> float:
    with patch("src.services.backpressure.rate_limiter.utilisation",
               new_callable=AsyncMock, return_value=usage(tpm_ratio)):
        return (await dispatch_capacity())["dispatch_factor"]


@pytest.mark.asyncio
async def test_factor_curve_is_proportional_not_binary():
    assert await factor_at(0.10) == 1.0
    assert await factor_at(0.59) == 1.0     # scaffold froze here at 0.90; we don't even slow down
    mid = await factor_at(0.80)
    assert 0.3 < mid < 0.6                  # proportional middle gear
    assert await factor_at(0.89) > 0.0      # scaffold: full speed; us: slowed but moving
    assert await factor_at(0.90) > 0.0      # scaffold: 30-minute total freeze; us: still dispatching
    assert await factor_at(0.96) == 0.0


@pytest.mark.asyncio
async def test_recovery_is_instant_no_freeze_timer():
    assert await factor_at(0.97) == 0.0
    assert await factor_at(0.30) == 1.0     # next reading, full speed — no 1800s penalty box


@pytest.mark.asyncio
async def test_hot_backlog_alone_applies_pressure():
    from src.config import settings

    with patch("src.services.backpressure.rate_limiter.utilisation",
               new_callable=AsyncMock, return_value=usage(0.0)):
        with patch("src.services.backpressure.settings.BACKPRESSURE_BACKLOG_CEILING", 1):
            snapshot = await dispatch_capacity()

    # any waiting hot step vs ceiling 1 → pressure ≥ 1 → stopped
    if snapshot["hot_backlog"] > 0:
        assert snapshot["dispatch_factor"] == 0.0
    assert "backlog_ratio" in snapshot


def test_dialler_capacity_endpoint():
    with TestClient(app) as client:
        resp = client.get("/api/v1/admin/dialler/capacity")

    assert resp.status_code == 200
    body = resp.json()
    assert 0.0 <= body["dispatch_factor"] <= 1.0
    assert {"pressure", "tpm_ratio", "rpm_ratio", "hot_backlog"} <= set(body)
