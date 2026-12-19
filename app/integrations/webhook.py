from __future__ import annotations

import asyncio
import socket
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

import httpx
from pydantic import BaseModel

from app.core.addresses import is_internal_ip
from app.domain.payment import Currency, Payment, PaymentStatus
from app.services.ports import WebhookDeliveryError, WebhookRejectedError

# остальные 3xx и 4xx от повтора не изменятся
RETRYABLE_STATUSES = frozenset({408, 425, 429})

DEADLINE_SECONDS = 15.0  # на всю отправку, входит в бюджет GRACEFUL_TIMEOUT_SECONDS


class InternalAddressError(Exception):
    pass


class WebhookPayload(BaseModel):
    """Тело уведомления на webhook_url."""

    event: str = "payment.processed"
    payment_id: uuid.UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any]
    failure_reason: str | None
    created_at: datetime
    processed_at: datetime | None

    @classmethod
    def from_payment(cls, payment: Payment) -> WebhookPayload:
        return cls(
            payment_id=payment.id,
            status=payment.status,
            amount=payment.amount,
            currency=payment.currency,
            description=payment.description,
            metadata=payment.metadata,
            failure_reason=payment.failure_reason,
            created_at=payment.created_at,
            processed_at=payment.processed_at,
        )


class HttpWebhookSender:
    def __init__(self, client: httpx.AsyncClient, *, deadline_seconds: float = DEADLINE_SECONDS) -> None:
        self.client = client
        self.deadline_seconds = deadline_seconds

    async def send(self, payment: Payment, *, attempt: int) -> int:
        """Доставлено = любой 2xx. X-Attempt - номер попытки обработки, не только доставки."""
        headers = {"X-Payment-Id": str(payment.id), "X-Attempt": str(attempt)}
        content = WebhookPayload.from_payment(payment).model_dump_json()
        try:
            # таймаут httpx - на каждое чтение; получатель, отвечающий по байту, занял бы слот навсегда
            async with (
                asyncio.timeout(self.deadline_seconds),
                # stream: тело ответа не нужно, битое или огромное не должно испортить доставку
                self.client.stream("POST", payment.webhook_url, content=content, headers=headers) as response,
            ):
                status = response.status_code
        except (httpx.InvalidURL, httpx.UnsupportedProtocol, InternalAddressError) as exc:
            raise WebhookRejectedError(_describe(exc)) from exc
        except (httpx.HTTPError, TimeoutError) as exc:
            raise WebhookDeliveryError(_describe(exc)) from exc

        if 200 <= status < 300:
            return status
        message = f"получатель ответил {status}"
        if status >= 500 or status in RETRYABLE_STATUSES:
            raise WebhookDeliveryError(message)
        raise WebhookRejectedError(message)


def _describe(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"


class PublicAddressTransport(httpx.AsyncBaseTransport):
    """Не даёт имени из webhook_url увести запрос во внутреннюю сеть (SSRF).

    Соединяемся с тем же IP, который проверили: если отдать имя дальше, оно разрешилось бы
    ещё раз, и DNS мог бы ответить иначе.
    """

    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self.inner = inner

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if request.url.scheme not in ("http", "https"):
            raise httpx.UnsupportedProtocol(f"схема {request.url.scheme}://", request=request)
        addresses = await _resolve(request)
        if any(is_internal_ip(address) for address in addresses):
            raise InternalAddressError("webhook_url ведёт на внутренний адрес")

        *others, last = addresses
        for address in others:
            try:
                return await self._send(request, address)
            except (httpx.ConnectError, httpx.ConnectTimeout):
                continue  # соединения не было, значит запрос никто не получил
        return await self._send(request, last)

    async def _send(self, request: httpx.Request, address: str) -> httpx.Response:
        pinned = httpx.Request(
            request.method,
            request.url.copy_with(host=address),
            headers=request.headers,  # Host остаётся исходным
            stream=request.stream,
            extensions={**request.extensions, "sni_hostname": request.url.raw_host.decode("ascii")},
        )
        return await self.inner.handle_async_request(pinned)

    async def aclose(self) -> None:
        await self.inner.aclose()


async def _resolve(request: httpx.Request) -> list[str]:
    host = request.url.raw_host.decode("ascii")
    try:
        found = await asyncio.get_running_loop().getaddrinfo(host, request.url.port, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError) as exc:
        raise httpx.ConnectError(str(exc), request=request) from exc
    return list(dict.fromkeys(str(sockaddr[0]) for *_, sockaddr in found))


def make_http_client(
    timeout_seconds: float,
    transport: httpx.AsyncBaseTransport | None = None,
    *,
    allow_internal_addresses: bool = False,
) -> httpx.AsyncClient:
    if transport is None:
        # Без keep-alive: соединения в пуле различаются по IP, и запрос к одному клиенту
        # ушёл бы по TLS-соединению, где проверен сертификат другого
        transport = httpx.AsyncHTTPTransport(limits=httpx.Limits(max_keepalive_connections=0))
        if not allow_internal_addresses:
            transport = PublicAddressTransport(transport)
    return httpx.AsyncClient(
        transport=transport,
        timeout=httpx.Timeout(timeout_seconds),
        headers={"Content-Type": "application/json", "User-Agent": "payflow/1.0"},
        # шлём ровно на тот адрес, что дал клиент
        follow_redirects=False,
    )
