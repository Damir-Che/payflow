"""Сценарий обработки на хранилище в памяти: проверяем порядок стадий и сбои между ними."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import pytest

from app.domain.payment import Payment, PaymentStatus
from app.services.ports import (
    GatewayUnavailableError,
    UnitOfWork,
    WebhookDeliveryError,
    WebhookRejectedError,
)
from app.services.process_payment import Outcome, PaymentNotFoundError, ProcessingDeps, process_payment
from tests.conftest import FakeGateway, WebhookReceiver
from tests.test_webhook import make_payment


class InMemoryPayments:
    def __init__(self, *payments: Payment) -> None:
        self.rows = {payment.id: payment for payment in payments}
        self.in_transaction = False
        self.fail_next: str | None = None  # имя метода, на котором база "упадёт" один раз

    @asynccontextmanager
    async def uow(self) -> AsyncIterator[UnitOfWork]:
        assert not self.in_transaction
        before, self.in_transaction = dict(self.rows), True
        try:
            yield UnitOfWork(payments=self, outbox=None)
        except BaseException:
            self.rows = before
            raise
        finally:
            self.in_transaction = False

    def _maybe_fail(self, method: str) -> None:
        if self.fail_next == method:
            self.fail_next = None
            raise ConnectionError("база недоступна")

    async def get(self, payment_id: UUID) -> Payment | None:
        return self.rows.get(payment_id)

    async def save_result(self, payment: Payment) -> bool:
        self._maybe_fail("save_result")
        if self.rows[payment.id].status != PaymentStatus.PENDING:
            return False
        self.rows[payment.id] = payment
        return True

    async def mark_webhook_delivered(self, payment_id: UUID, delivered_at: datetime) -> None:
        self._maybe_fail("mark_webhook_delivered")
        self._update(payment_id, webhook_delivered_at=delivered_at)

    async def record_webhook_failure(self, payment_id: UUID, error: str) -> None:
        self._update(payment_id, webhook_last_error=error)

    def _update(self, payment_id: UUID, **changes: Any) -> None:
        row = self.rows[payment_id]
        self.rows[payment_id] = replace(row, webhook_attempts=row.webhook_attempts + 1, **changes)


def pending_payment() -> Payment:
    return make_payment(status=PaymentStatus.PENDING, processed_at=None)


def deps_for(store: InMemoryPayments, gateway: FakeGateway, receiver: WebhookReceiver) -> ProcessingDeps:
    return ProcessingDeps(uow_factory=store.uow, gateway=gateway, webhooks=receiver.sender())


@pytest.mark.parametrize(
    ("succeeded", "status", "reason"),
    [(True, PaymentStatus.SUCCEEDED, None), (False, PaymentStatus.FAILED, "declined by gateway")],
)
async def test_happy_path(succeeded, status, reason):
    payment = pending_payment()
    store, receiver = InMemoryPayments(payment), WebhookReceiver(200)

    outcome = await process_payment(
        payment.id, attempt=1, deps=deps_for(store, FakeGateway(succeeded=succeeded), receiver)
    )

    saved = store.rows[payment.id]
    assert outcome == Outcome.PROCESSED
    assert (saved.status, saved.failure_reason) == (status, reason)
    assert saved.processed_at is not None
    assert saved.webhook_delivered_at is not None
    assert saved.webhook_attempts == 1
    assert len(receiver.requests) == 1


async def test_unknown_payment():
    gateway = FakeGateway()

    with pytest.raises(PaymentNotFoundError):
        await process_payment(
            uuid4(), attempt=1, deps=deps_for(InMemoryPayments(), gateway, WebhookReceiver())
        )

    assert gateway.calls == []


async def test_finished_payment_is_left_alone():
    payment = make_payment(webhook_delivered_at=datetime.now().astimezone())
    gateway, receiver = FakeGateway(), WebhookReceiver(200)

    outcome = await process_payment(
        payment.id, attempt=1, deps=deps_for(InMemoryPayments(payment), gateway, receiver)
    )

    assert outcome == Outcome.ALREADY_DONE
    assert gateway.calls == []
    assert receiver.requests == []


async def test_gateway_outage_keeps_payment_pending():
    payment = pending_payment()
    store, receiver = InMemoryPayments(payment), WebhookReceiver(200)
    gateway = FakeGateway(error=GatewayUnavailableError("timeout"))

    with pytest.raises(GatewayUnavailableError):
        await process_payment(payment.id, attempt=1, deps=deps_for(store, gateway, receiver))

    assert store.rows[payment.id] == payment
    assert receiver.requests == []


async def test_database_failure_on_status_update_sends_nothing_to_client():
    # клиент не должен узнать о результате, которого нет в базе
    payment = pending_payment()
    store, receiver = InMemoryPayments(payment), WebhookReceiver(200)
    store.fail_next = "save_result"
    deps = deps_for(store, FakeGateway(), receiver)

    with pytest.raises(ConnectionError):
        await process_payment(payment.id, attempt=1, deps=deps)
    assert store.rows[payment.id].status == PaymentStatus.PENDING
    assert receiver.requests == []

    assert await process_payment(payment.id, attempt=2, deps=deps) == Outcome.PROCESSED
    assert store.rows[payment.id].status == PaymentStatus.SUCCEEDED
    assert len(receiver.requests) == 1


@pytest.mark.parametrize(("status", "error"), [(503, WebhookDeliveryError), (410, WebhookRejectedError)])
async def test_webhook_failure_is_recorded_and_does_not_touch_the_result(status, error):
    payment = pending_payment()
    store, gateway = InMemoryPayments(payment), FakeGateway()

    with pytest.raises(error):
        await process_payment(payment.id, attempt=1, deps=deps_for(store, gateway, WebhookReceiver(status)))

    saved = store.rows[payment.id]
    assert saved.status == PaymentStatus.SUCCEEDED
    assert saved.webhook_delivered_at is None
    assert saved.webhook_attempts == 1
    assert str(status) in saved.webhook_last_error

    await process_payment(payment.id, attempt=2, deps=deps_for(store, gateway, WebhookReceiver(200)))
    assert len(gateway.calls) == 1
    assert store.rows[payment.id].webhook_attempts == 2


async def test_lost_delivery_mark_repeats_only_the_webhook():
    payment = pending_payment()
    store, gateway, receiver = InMemoryPayments(payment), FakeGateway(), WebhookReceiver(200)
    store.fail_next = "mark_webhook_delivered"
    deps = deps_for(store, gateway, receiver)

    with pytest.raises(ConnectionError):
        await process_payment(payment.id, attempt=1, deps=deps)
    await process_payment(payment.id, attempt=2, deps=deps)

    assert len(gateway.calls) == 1
    assert len(receiver.requests) == 2  # at-least-once
    assert store.rows[payment.id].webhook_delivered_at is not None


async def test_network_calls_happen_outside_transactions():
    payment = pending_payment()
    store = InMemoryPayments(payment)
    seen: list[bool] = []

    class Gateway(FakeGateway):
        async def charge(self, **kwargs):
            seen.append(store.in_transaction)
            return await super().charge(**kwargs)

    class Receiver(WebhookReceiver):
        def handler(self, request):
            seen.append(store.in_transaction)
            return super().handler(request)

    await process_payment(payment.id, attempt=1, deps=deps_for(store, Gateway(), Receiver(200)))

    assert seen == [False, False]
