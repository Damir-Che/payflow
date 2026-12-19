"""Что сценариям нужно от внешнего мира.

Хранилище реализовано в app/repositories, шлюз и webhook - в app/integrations.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Protocol

from app.domain.payment import Currency, NewPayment, Payment


@dataclass(frozen=True, slots=True)
class ClaimedEvent:
    id: int
    event_type: str
    payload: dict[str, Any]
    publish_attempts: int  # с учётом текущей


class PaymentRepository(Protocol):
    async def add_if_absent(self, payment: NewPayment) -> Payment | None:
        """None, если idempotency_key уже занят."""
        ...

    async def get(self, payment_id: uuid.UUID) -> Payment | None: ...

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None: ...

    async def save_result(self, payment: Payment) -> bool:
        """Записать итог, только если в базе ещё pending. False - платёж уже провёл другой consumer."""
        ...

    async def mark_webhook_delivered(self, payment_id: uuid.UUID, delivered_at: datetime) -> None: ...

    async def record_webhook_failure(self, payment_id: uuid.UUID, error: str) -> None: ...


class OutboxRepository(Protocol):
    async def add(self, *, event_type: str, payload: dict[str, Any]) -> int: ...

    async def claim(self, *, limit: int, lease: timedelta) -> Sequence[ClaimedEvent]:
        """Забрать готовые события, отодвинув next_attempt_at на lease: упавший relay их не потеряет."""
        ...

    async def mark_published(self, event_ids: Sequence[int], published_at: datetime) -> None: ...

    async def reschedule(self, event_ids: Sequence[int], *, delay: timedelta, error: str | None) -> None: ...


@dataclass(frozen=True, slots=True)
class UnitOfWork:
    payments: PaymentRepository
    outbox: OutboxRepository


# async with uow_factory() as uow: одна транзакция, commit на выходе, rollback при исключении
type UnitOfWorkFactory = Callable[[], AbstractAsyncContextManager[UnitOfWork]]


class GatewayUnavailableError(Exception):
    """Шлюз не ответил, исход неизвестен, нужен retry."""


@dataclass(frozen=True, slots=True)
class GatewayResult:
    succeeded: bool
    failure_reason: str | None = None


class PaymentGateway(Protocol):
    async def charge(self, *, payment_id: uuid.UUID, amount: Decimal, currency: Currency) -> GatewayResult:
        """Повтор с тем же payment_id не списывает второй раз и отдаёт прежний результат."""
        ...


class WebhookDeliveryError(Exception):
    """Получатель временно недоступен, есть смысл повторить."""


class WebhookRejectedError(Exception):
    """Получатель отказался принимать уведомление, повтор не поможет."""


class WebhookSender(Protocol):
    async def send(self, payment: Payment, *, attempt: int) -> int:
        """Уведомить клиента об итоге. Возвращает HTTP-статус ответа."""
        ...
