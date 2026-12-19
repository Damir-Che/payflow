from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any


class Currency(StrEnum):
    RUB = "RUB"
    USD = "USD"
    EUR = "EUR"


class PaymentStatus(StrEnum):
    PENDING = "pending"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class InvalidStatusTransitionError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class NewPayment:
    id: uuid.UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    idempotency_key: str
    request_hash: str


@dataclass(frozen=True, slots=True)
class Payment:
    id: uuid.UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    webhook_url: str
    idempotency_key: str
    request_hash: str
    status: PaymentStatus
    created_at: datetime
    failure_reason: str | None = None
    processed_at: datetime | None = None
    webhook_delivered_at: datetime | None = None
    webhook_attempts: int = 0
    webhook_last_error: str | None = None

    def complete(self, *, succeeded: bool, at: datetime, failure_reason: str | None = None) -> Payment:
        """Единственный допустимый переход: pending -> succeeded | failed."""
        if self.status != PaymentStatus.PENDING:
            raise InvalidStatusTransitionError(f"платёж {self.id} уже в статусе {self.status}")
        return replace(
            self,
            status=PaymentStatus.SUCCEEDED if succeeded else PaymentStatus.FAILED,
            processed_at=at,
            failure_reason=None if succeeded else failure_reason,
        )
