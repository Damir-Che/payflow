from __future__ import annotations

import random
import uuid
from decimal import Decimal

import pytest

from app.domain.payment import Currency
from app.integrations.gateway import EmulatedGateway
from app.services.ports import GatewayUnavailableError


def gateway(**overrides) -> EmulatedGateway:
    options = {"delay_min": 0, "delay_max": 0, "success_rate": 0.9, "rng": random.Random(1)}
    return EmulatedGateway(**(options | overrides))


async def charge(gw: EmulatedGateway, payment_id: uuid.UUID):
    return await gw.charge(payment_id=payment_id, amount=Decimal("1.00"), currency=Currency.RUB)


async def test_result_for_a_payment_never_changes():
    ids = [uuid.UUID(int=n) for n in range(50)]

    first = [await charge(gateway(rng=random.Random(1)), payment_id) for payment_id in ids]
    second = [await charge(gateway(rng=random.Random(2)), payment_id) for payment_id in ids]

    assert first == second
    assert {result.succeeded for result in first} == {True, False}


async def test_success_rate_is_respected():
    gw = gateway()
    results = [await charge(gw, uuid.UUID(int=n)) for n in range(2_000)]

    assert sum(result.succeeded for result in results) / len(results) == pytest.approx(0.9, abs=0.03)


async def test_decline_has_a_reason():
    result = await charge(gateway(success_rate=0), uuid.uuid4())

    assert not result.succeeded
    assert result.failure_reason == "declined by gateway"


async def test_unavailable_gateway_raises():
    with pytest.raises(GatewayUnavailableError):
        await charge(gateway(unavailable_rate=1), uuid.uuid4())


async def test_delay_stays_within_configured_range(monkeypatch):
    delays: list[float] = []

    async def record(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr("app.integrations.gateway.asyncio.sleep", record)
    gw = gateway(delay_min=2, delay_max=5)
    for n in range(50):
        await charge(gw, uuid.UUID(int=n))

    assert all(2 <= delay <= 5 for delay in delays)
    assert max(delays) - min(delays) > 1
