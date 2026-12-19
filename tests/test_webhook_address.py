"""Куда на самом деле уходит webhook, когда в адресе имя, а не IP."""

from __future__ import annotations

import asyncio
import socket

import httpx
import pytest

from app.integrations.webhook import HttpWebhookSender, PublicAddressTransport, make_http_client
from app.services.ports import WebhookDeliveryError, WebhookRejectedError
from tests.test_webhook import make_payment


class Network:
    """Подменяет DNS и запоминает, куда пошли соединения. unreachable - адреса, которые не отвечают."""

    def __init__(self) -> None:
        self.dns: dict[str, list[str]] = {}
        self.unreachable: set[str] = set()
        self.requests: list[httpx.Request] = []

    async def getaddrinfo(self, host, port, **_kwargs):
        host = host.decode() if isinstance(host, bytes) else host  # httpcore передаёт байты
        if host not in self.dns:
            raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, port)) for ip in self.dns[host]]

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.host in self.unreachable:
            raise httpx.ConnectError("refused", request=request)
        return httpx.Response(200)


@pytest.fixture
async def network(monkeypatch) -> Network:
    network = Network()
    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", network.getaddrinfo)
    return network


@pytest.fixture
def sender(network) -> HttpWebhookSender:
    transport = PublicAddressTransport(httpx.MockTransport(network.handle))
    return HttpWebhookSender(make_http_client(1.0, transport))


@pytest.mark.parametrize(
    "addresses",
    [["127.0.0.1"], ["169.254.169.254"], ["10.0.0.5"], ["::1"], ["::ffff:10.0.0.5"], ["8.8.8.8", "10.0.0.5"]],
)
async def test_name_pointing_inside_is_refused_without_a_request(network, sender, addresses):
    network.dns["evil.example"] = addresses

    with pytest.raises(WebhookRejectedError) as refused:
        await sender.send(make_payment(webhook_url="http://evil.example/hook"), attempt=1)

    assert network.requests == []
    # причину клиент видит в GET, внутренние адреса ему знать незачем
    assert not any(address in str(refused.value) for address in addresses)


async def test_connection_goes_to_the_checked_address(network, sender):
    # второй раз имя не разрешается: иначе DNS мог бы ответить по-другому уже после проверки
    network.dns["client.example"] = ["8.8.8.8"]

    await sender.send(make_payment(webhook_url="https://client.example:8443/hook?a=1"), attempt=1)

    [request] = network.requests
    assert str(request.url) == "https://8.8.8.8:8443/hook?a=1"
    assert request.headers["Host"] == "client.example:8443"
    assert request.extensions["sni_hostname"] == "client.example"  # по нему же проверяется сертификат


async def test_next_address_is_tried_when_first_is_unreachable(network, sender):
    network.dns["client.example"] = ["2606:4700::1111", "8.8.8.8"]
    network.unreachable = {"2606:4700::1111"}

    assert await sender.send(make_payment(), attempt=1) == 200
    assert [request.url.host for request in network.requests] == ["2606:4700::1111", "8.8.8.8"]


async def test_all_addresses_unreachable_is_retryable(network, sender):
    network.dns["client.example"] = ["8.8.8.8"]
    network.unreachable = {"8.8.8.8"}

    with pytest.raises(WebhookDeliveryError, match="ConnectError"):
        await sender.send(make_payment(), attempt=1)


async def test_unknown_name_is_retryable(sender):
    with pytest.raises(WebhookDeliveryError, match="ConnectError"):
        await sender.send(make_payment(webhook_url="http://missing.example/hook"), attempt=1)


async def test_consumer_client_refuses_internal_names_unless_allowed(network):
    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"}")
        writer.write(b"HTTP/1.1 204 No Content\r\n\r\n")
        writer.close()

    server = await asyncio.start_server(answer, "127.0.0.1", 0)
    network.dns["inside.example"] = ["127.0.0.1"]
    payment = make_payment(webhook_url=f"http://inside.example:{server.sockets[0].getsockname()[1]}/hook")
    strict, trusting = make_http_client(1.0), make_http_client(1.0, allow_internal_addresses=True)
    try:
        with pytest.raises(WebhookRejectedError):
            await HttpWebhookSender(strict).send(payment, attempt=1)
        assert await HttpWebhookSender(trusting).send(payment, attempt=1) == 204
    finally:
        await strict.aclose()
        await trusting.aclose()
        server.close()
