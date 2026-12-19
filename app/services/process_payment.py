"""Обработка платежа: шлюз -> статус в базе -> webhook.

Стадии определяются по состоянию в базе, поэтому повтор сообщения продолжает
с первой незавершённой. Гарантия at-least-once: упав между действием и его отметкой,
стадию выполним ещё раз.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from app.core.logging import get_logger
from app.domain.payment import Payment, PaymentStatus
from app.services.ports import (
    PaymentGateway,
    UnitOfWorkFactory,
    WebhookDeliveryError,
    WebhookRejectedError,
    WebhookSender,
)

log = get_logger(__name__)


class PaymentNotFoundError(Exception):
    pass


class PaymentTakenOverError(Exception):
    """Платёж провёл другой consumer, но клиент ещё не уведомлён."""


# с этими ошибками повторять бессмысленно
PERMANENT_ERRORS = (PaymentNotFoundError, WebhookRejectedError)


class Outcome(StrEnum):
    PROCESSED = "processed"
    ALREADY_DONE = "already_done"  # повтор, ничего не менялось
    TAKEN_OVER = "taken_over"  # платёж провёл и довёл до конца другой consumer


@dataclass(slots=True)
class ProcessingDeps:
    uow_factory: UnitOfWorkFactory
    gateway: PaymentGateway
    webhooks: WebhookSender


async def process_payment(payment_id: uuid.UUID, *, attempt: int, deps: ProcessingDeps) -> Outcome:
    """Любое исключение = попытка не удалась. Шлюз и webhook - только вне транзакций."""
    async with deps.uow_factory() as uow:
        payment = await uow.payments.get(payment_id)
    if payment is None:
        raise PaymentNotFoundError(str(payment_id))

    if payment.status != PaymentStatus.PENDING and payment.webhook_delivered_at is not None:
        return Outcome.ALREADY_DONE

    if payment.status == PaymentStatus.PENDING:
        completed = await _charge(payment, deps)
        if completed is None:
            return await _leave_to_other_consumer(payment_id, deps)
        payment = completed

    await _notify(payment, attempt=attempt, deps=deps)
    return Outcome.PROCESSED


async def _charge(payment: Payment, deps: ProcessingDeps) -> Payment | None:
    """None - пока ждали шлюз, платёж провёл другой consumer."""
    result = await deps.gateway.charge(
        payment_id=payment.id, amount=payment.amount, currency=payment.currency
    )
    completed = payment.complete(
        succeeded=result.succeeded, at=datetime.now(UTC), failure_reason=result.failure_reason
    )
    async with deps.uow_factory() as uow:
        saved = await uow.payments.save_result(completed)
    if not saved:
        return None
    log.info("payment.gateway_result", status=completed.status, reason=completed.failure_reason)
    return completed


async def _leave_to_other_consumer(payment_id: uuid.UUID, deps: ProcessingDeps) -> Outcome:
    async with deps.uow_factory() as uow:
        payment = await uow.payments.get(payment_id)
    delivered = payment is not None and payment.webhook_delivered_at is not None
    log.warning("payment.taken_over", webhook_delivered=delivered)
    if delivered:
        return Outcome.TAKEN_OVER
    # Подтвердить сообщение нельзя: тот consumer мог потерять связь с брокером, и тогда оно последнее.
    # Повтор либо увидит доставку, либо отправит webhook сам; возможный дубль допустим
    raise PaymentTakenOverError("платёж провёл другой consumer, webhook ещё не доставлен")


async def _notify(payment: Payment, *, attempt: int, deps: ProcessingDeps) -> None:
    try:
        http_status = await deps.webhooks.send(payment, attempt=attempt)
    except (WebhookDeliveryError, WebhookRejectedError) as exc:
        log.warning("payment.webhook_failed", error=str(exc), permanent=isinstance(exc, WebhookRejectedError))
        async with deps.uow_factory() as uow:
            await uow.payments.record_webhook_failure(payment.id, str(exc))
        raise
    async with deps.uow_factory() as uow:
        await uow.payments.mark_webhook_delivered(payment.id, datetime.now(UTC))
    log.info("payment.webhook_delivered", http_status=http_status)
