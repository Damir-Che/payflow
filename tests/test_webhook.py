from __future__ import annotations

import asyncio
import json
import uuid
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest

from app.domain.payment import Currency, Payment, PaymentStatus
from app.integrations.webhook import HttpWebhookSender, make_http_client
from app.services.ports import WebhookDeliveryError, WebhookRejectedError
from tests.conftest import WebhookReceiver


def make_payment(**overrides) -> Payment:
    fields = {
        "id": uuid.uuid4(),
        "amount": Decimal("1500.00"),
        "currency": Currency.RUB,
        "description": "Заказ #1042",
        "metadata": {"order_id": 1042},
        "webhook_url": "http://client.example/webhook",
        "idempotency_key": "key-1",
        "request_hash": "hash",
        "status": PaymentStatus.SUCCEEDED,
        "created_at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        "processed_at": datetime(2026, 1, 2, 3, 4, 9, tzinfo=UTC),
    }
    return Payment(**(fields | overrides))


async def test_payload_and_headers():
    payment, receiver = make_payment(), WebhookReceiver(200)

    assert await receiver.sender().send(payment, attempt=2) == 200

    request = receiver.requests[0]
    assert request.method == "POST"
    assert str(request.url) == payment.webhook_url
    assert request.headers["Content-Type"] == "application/json"
    assert request.headers["X-Payment-Id"] == str(payment.id)
    assert request.headers["X-Attempt"] == "2"
    assert json.loads(request.content) == {
        "event": "payment.processed",
        "payment_id": str(payment.id),
        "status": "succeeded",
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Заказ #1042",
        "metadata": {"order_id": 1042},
        "failure_reason": None,
        "created_at": "2026-01-02T03:04:05Z",
        "processed_at": "2026-01-02T03:04:09Z",
    }


@pytest.mark.parametrize("status", [200, 201, 202, 204, 299])
async def test_any_2xx_is_delivered(status):
    assert await WebhookReceiver(status).sender().send(make_payment(), attempt=1) == status


@pytest.mark.parametrize("status", [408, 425, 429, 500, 502, 503, 504])
async def test_temporary_statuses_are_retryable(status):
    with pytest.raises(WebhookDeliveryError, match=str(status)):
        await WebhookReceiver(status).sender().send(make_payment(), attempt=1)


@pytest.mark.parametrize("status", [301, 302, 400, 401, 403, 404, 410, 422])
async def test_other_statuses_are_permanent(status):
    receiver = WebhookReceiver(status)

    with pytest.raises(WebhookRejectedError, match=str(status)):
        await receiver.sender().send(make_payment(), attempt=1)

    assert len(receiver.requests) == 1  # по редиректу не пошли


@pytest.mark.parametrize(
    "error", [httpx.ConnectError("refused"), httpx.ReadTimeout("slow"), httpx.RemoteProtocolError("broken")]
)
async def test_network_errors_are_retryable(error):
    with pytest.raises(WebhookDeliveryError, match=type(error).__name__):
        await WebhookReceiver(error=error).sender().send(make_payment(), attempt=1)


@pytest.mark.parametrize("url", ["ftp://client.example/hook", "http://client.example:port/hook"])
async def test_unusable_url_is_permanent(url):
    sender = HttpWebhookSender(make_http_client(1.0))
    try:
        with pytest.raises(WebhookRejectedError):
            await sender.send(make_payment(webhook_url=url), attempt=1)
    finally:
        await sender.client.aclose()


async def test_receiver_that_never_answers_is_cut_by_deadline():
    async def hang(_request: httpx.Request) -> httpx.Response:
        await asyncio.Event().wait()
        raise AssertionError("недостижимо")

    # таймаут httpx MockTransport не соблюдает, так что срабатывает именно общий предел
    sender = HttpWebhookSender(make_http_client(60.0, httpx.MockTransport(hang)), deadline_seconds=0.02)

    with pytest.raises(WebhookDeliveryError, match="TimeoutError"):
        await sender.send(make_payment(), attempt=1)


async def test_unreadable_response_body_does_not_spoil_delivery():
    def broken_gzip(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers={"Content-Encoding": "gzip"}, stream=httpx.ByteStream(b"not gzip"))

    sender = HttpWebhookSender(make_http_client(1.0, httpx.MockTransport(broken_gzip)))

    assert await sender.send(make_payment(), attempt=1) == 200
