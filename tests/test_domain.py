from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from app.domain.payment import Currency, InvalidStatusTransitionError, Payment, PaymentStatus

CREATED_AT = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
PROCESSED_AT = datetime(2026, 12, 18, 12, 0, 5, tzinfo=UTC)

PENDING = Payment(
    id=uuid.UUID(int=1),
    amount=Decimal("1500.00"),
    currency=Currency.RUB,
    description="",
    metadata={},
    webhook_url="http://client.example/webhook",
    idempotency_key="k1",
    request_hash="hash",
    status=PaymentStatus.PENDING,
    created_at=CREATED_AT,
)


def test_pending_payment_succeeds():
    paid = PENDING.complete(succeeded=True, at=PROCESSED_AT)

    assert paid == replace(PENDING, status=PaymentStatus.SUCCEEDED, processed_at=PROCESSED_AT)
    assert PENDING.status == PaymentStatus.PENDING


def test_pending_payment_fails_with_reason():
    declined = PENDING.complete(succeeded=False, at=PROCESSED_AT, failure_reason="нет средств")

    assert declined.status == PaymentStatus.FAILED
    assert declined.processed_at == PROCESSED_AT
    assert declined.failure_reason == "нет средств"


def test_successful_payment_has_no_failure_reason():
    assert PENDING.complete(succeeded=True, at=PROCESSED_AT, failure_reason="лишнее").failure_reason is None


@pytest.mark.parametrize("first", [True, False])
@pytest.mark.parametrize("second", [True, False])
def test_completed_payment_never_changes_status(first, second):
    completed = PENDING.complete(succeeded=first, at=PROCESSED_AT)

    with pytest.raises(InvalidStatusTransitionError):
        completed.complete(succeeded=second, at=PROCESSED_AT)
