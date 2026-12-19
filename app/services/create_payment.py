from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from app.core.logging import get_logger
from app.domain.payment import Currency, NewPayment, Payment
from app.services.ports import UnitOfWorkFactory

PAYMENT_CREATED_EVENT = "payment.created"

log = get_logger(__name__)


class IdempotencyConflictError(Exception):
    def __init__(self, idempotency_key: str) -> None:
        super().__init__(f"ключ идемпотентности {idempotency_key!r} уже использован для другого запроса")


@dataclass(frozen=True, slots=True)
class PaymentRequest:
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    webhook_url: str


@dataclass(frozen=True, slots=True)
class CreatePaymentResult:
    payment: Payment
    replayed: bool  # платёж уже был создан запросом с тем же ключом


def request_fingerprint(data: PaymentRequest) -> str:
    # по нормализованным данным, а не по сырым байтам: "10" и 10.0 - один запрос
    canonical = json.dumps(
        {
            "amount": f"{data.amount:.2f}",
            "currency": data.currency,
            "description": data.description,
            "metadata": data.metadata,
            "webhook_url": data.webhook_url,
        },
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


async def create_payment(
    uow_factory: UnitOfWorkFactory, data: PaymentRequest, idempotency_key: str
) -> CreatePaymentResult:
    """Платёж + событие в outbox одной транзакцией."""
    fingerprint = request_fingerprint(data)
    new_payment = NewPayment(
        id=uuid.uuid4(),
        amount=data.amount,
        currency=data.currency,
        description=data.description,
        metadata=data.metadata,
        webhook_url=data.webhook_url,
        idempotency_key=idempotency_key,
        request_hash=fingerprint,
    )

    async with uow_factory() as uow:
        created = await uow.payments.add_if_absent(new_payment)
        if created is None:
            existing = await uow.payments.get_by_idempotency_key(idempotency_key)
        else:
            event_id = await uow.outbox.add(
                event_type=PAYMENT_CREATED_EVENT, payload={"payment_id": str(created.id)}
            )

    if created is not None:
        # после коммита: до него платежа ещё нет
        log.info("payment.created", payment_id=str(created.id), event_id=event_id)
        log.info(
            "outbox.event_created",
            payment_id=str(created.id),
            event_id=event_id,
            event_type=PAYMENT_CREATED_EVENT,
        )
        return CreatePaymentResult(payment=created, replayed=False)

    if existing is None:
        # платежи не удаляются, так что это сбой, а не сценарий
        raise RuntimeError(f"Платёж с ключом {idempotency_key!r} исчез между INSERT и SELECT")
    if existing.request_hash != fingerprint:
        raise IdempotencyConflictError(idempotency_key)
    return CreatePaymentResult(payment=existing, replayed=True)
