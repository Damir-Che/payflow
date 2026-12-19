"""Стенд: настоящие RabbitMQ и Postgres, consumer и relay отдельными процессами, как в проде."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from decimal import Decimal
from typing import Any
from uuid import uuid4

import aio_pika
import pytest
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage

from app.core.config import Settings, get_settings
from app.core.uow import sql_unit_of_work
from app.domain.payment import Currency
from app.services.create_payment import PaymentRequest, create_payment
from tests.conftest import PROJECT_DIR

WAIT_SECONDS = 15.0

FAST_SETTINGS = {
    "ENV": "test",  # JSON-логи
    "LOG_LEVEL": "INFO",
    "GATEWAY_DELAY_MIN_SECONDS": "0",
    "GATEWAY_DELAY_MAX_SECONDS": "0",
    "GATEWAY_SUCCESS_RATE": "1",
    "RETRY_BASE_DELAY_SECONDS": "0.2",
    "OUTBOX_POLL_INTERVAL_SECONDS": "0.05",
    "WEBHOOK_ALLOW_INTERNAL_ADDRESSES": "true",  # получатель слушает на 127.0.0.1
}
CONSUMER = ("-m", "faststream", "run", "app.consumer.main:app")
RELAY = ("-m", "app.outbox.relay")


async def eventually(check: Callable[[], Awaitable[Any]], what: str, timeout: float = WAIT_SECONDS) -> Any:
    """Ждёт, пока check вернёт истину, и отдаёт его результат."""
    deadline = time.monotonic() + timeout
    while not (result := await check()):
        if time.monotonic() > deadline:
            raise AssertionError(f"не дождались: {what}")
        await asyncio.sleep(0.03)
    return result


@pytest.fixture(scope="session")
def rabbitmq_url() -> str:
    # очереди payments.* удаляются перед каждым тестом, поэтому адрес только явный
    if "RABBITMQ_URL" not in os.environ:
        pytest.fail(
            "Задайте RABBITMQ_URL отдельного тестового RabbitMQ: его очереди payments.* будут удалены"
        )
    return os.environ["RABBITMQ_URL"]


@pytest.fixture(scope="session")
def fast_settings(rabbitmq_url) -> Settings:
    return get_settings().model_copy(update={"rabbitmq_url": rabbitmq_url, "retry_base_delay_seconds": 0.2})


class Rabbit:
    def __init__(self, channel: AbstractChannel) -> None:
        self.channel = channel

    async def publish(self, body: bytes, *, message_id: str | None = None) -> None:
        exchange = await self.channel.get_exchange("payments", ensure=False)
        message = aio_pika.Message(
            body,
            content_type="application/json",
            message_id=message_id,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await exchange.publish(message, routing_key="payments.new")

    async def depth(self, queue: str) -> int:
        declared = await self.channel.declare_queue(queue, passive=True)
        return declared.declaration_result.message_count or 0

    async def pop(self, queue: str) -> AbstractIncomingMessage | None:
        declared = await self.channel.get_queue(queue, ensure=False)
        message = await declared.get(fail=False, no_ack=True)
        return message

    async def wait_for(self, queue: str) -> AbstractIncomingMessage:
        return await eventually(lambda: self.pop(queue), f"сообщение в {queue}")


@pytest.fixture
async def rabbit(rabbitmq_url, fast_settings) -> AsyncIterator[Rabbit]:
    connection = await aio_pika.connect(rabbitmq_url)
    try:
        channel = await connection.channel()
        retries = [f"payments.retry.{delay:g}s" for delay in fast_settings.retry_delays_seconds()]
        for queue in ("payments.new", "payments.dlq", *retries):
            await channel.queue_delete(queue)
        yield Rabbit(channel)
    finally:
        await connection.close()


class Process:
    """Процесс приложения и его журнал."""

    def __init__(self, process: asyncio.subprocess.Process) -> None:
        self.process = process
        self.logs: list[dict[str, Any]] = []
        self.output: list[str] = []
        self._reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        assert self.process.stdout is not None
        async for line in self.process.stdout:
            text = line.decode().rstrip()
            self.output.append(text)
            try:
                entry = json.loads(text)
            except ValueError:
                continue
            if isinstance(entry, dict):
                self.logs.append(entry)

    def events(self, name: str) -> list[dict[str, Any]]:
        return [entry for entry in self.logs if entry.get("event") == name]

    async def wait_log(self, name: str, count: int = 1) -> dict[str, Any]:
        async def enough() -> bool:
            return len(self.events(name)) >= count

        try:
            await eventually(enough, f"запись {name!r} x{count}")
        except AssertionError as exc:
            raise AssertionError(f"{exc}\n" + "\n".join(self.output[-40:])) from None
        return self.events(name)[count - 1]

    async def kill(self) -> None:
        await self._finish(signal.SIGKILL)

    async def terminate(self) -> int:
        await self._finish(signal.SIGTERM)
        assert self.process.returncode is not None
        return self.process.returncode

    async def shut_down(self) -> None:
        try:
            await self.terminate()
        except TimeoutError:
            await self.kill()

    async def _finish(self, sig: signal.Signals) -> None:
        if self.process.returncode is None:
            self.process.send_signal(sig)
        await asyncio.wait_for(self.process.wait(), WAIT_SECONDS)
        await self._reader


type Start = Callable[..., Awaitable[Process]]


@pytest.fixture
async def start(rabbit, rabbitmq_url, tmp_path) -> AsyncIterator[Start]:
    running: list[Process] = []

    async def _start(command: tuple[str, ...], *, ready: str, **env: str) -> Process:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            *command,
            cwd=PROJECT_DIR,
            # TMPDIR: отметка heartbeat у каждого теста своя
            env=os.environ
            | FAST_SETTINGS
            | {"RABBITMQ_URL": rabbitmq_url, "DATABASE_URL": get_settings().database_url}
            | {"TMPDIR": str(tmp_path)}
            | env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        running.append(Process(process))
        await running[-1].wait_log(ready)
        return running[-1]

    yield _start
    await asyncio.gather(*(process.shut_down() for process in running))


@pytest.fixture
def start_consumer(start) -> Start:
    return lambda **env: start(CONSUMER, ready="consumer.started", **env)


@pytest.fixture
def start_relay(start) -> Start:
    return lambda **env: start(RELAY, ready="relay.started", **env)


class WebhookServer:
    """HTTP-получатель. Отвечает кодами из statuses по очереди, последний повторяется."""

    def __init__(self) -> None:
        self.statuses = [200]
        self.requests: list[dict[str, Any]] = []
        self.url = ""

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = (await reader.readuntil(b"\r\n\r\n")).decode()
        headers = dict(line.lower().split(": ", 1) for line in head.split("\r\n")[1:] if line)
        body = await reader.readexactly(int(headers["content-length"]))
        status = self.statuses[min(len(self.requests), len(self.statuses) - 1)]
        self.requests.append({"headers": headers, "body": json.loads(body), "at": time.monotonic()})
        writer.write(f"HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".encode())
        await writer.drain()
        writer.close()


@pytest.fixture
async def webhook() -> AsyncIterator[WebhookServer]:
    receiver = WebhookServer()
    server = await asyncio.start_server(receiver.handle, "127.0.0.1", 0)
    receiver.url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/hook"
    yield receiver
    server.close()
    await server.wait_closed()


@pytest.fixture
def new_payment(webhook) -> Callable[[], Awaitable[str]]:
    """Платёж и событие outbox. Через сервис: API не примет webhook_url на 127.0.0.1."""

    async def _create() -> str:
        request = PaymentRequest(
            amount=Decimal("1500.00"),
            currency=Currency.RUB,
            description="Заказ #1042",
            metadata={"order_id": 1042},
            webhook_url=webhook.url,
        )
        result = await create_payment(sql_unit_of_work, request, str(uuid4()))
        return str(result.payment.id)

    return _create


class BrokerProxy:
    """TCP-прокси перед RabbitMQ: рвёт связь и придерживает данные в любую сторону."""

    def __init__(self, host: str, port: int) -> None:
        self.target = (host, port)
        self.port = 0
        self.to_broker = asyncio.Event()
        self.to_client = asyncio.Event()
        self.to_broker.set()
        self.to_client.set()
        self._silent = False
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._broker_writers: set[asyncio.StreamWriter] = set()
        self._tasks: set[asyncio.Task[None]] = set()

    async def up(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def down(self) -> None:
        if self._server is not None:
            self._server.close()
            self._server = None
        for writer in self._writers:
            writer.transport.abort()
        self._writers.clear()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def lose_client_silently(self) -> None:
        """Брокер видит обрыв и возвращает сообщения в очередь, а клиент ничего не замечает."""
        self._silent = True
        for writer in self._broker_writers:
            writer.transport.abort()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        broker_reader, broker_writer = await asyncio.open_connection(*self.target)
        self._writers |= {writer, broker_writer}
        self._broker_writers.add(broker_writer)
        for source, target, gate in (
            (reader, broker_writer, self.to_broker),
            (broker_reader, writer, self.to_client),
        ):
            task = asyncio.create_task(self._pump(source, target, gate))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _pump(
        self, source: asyncio.StreamReader, target: asyncio.StreamWriter, gate: asyncio.Event
    ) -> None:
        try:
            while data := await source.read(65536):
                await gate.wait()
                target.write(data)
                await target.drain()
        except ConnectionError:
            pass
        finally:
            if not self._silent:
                target.transport.abort()


@pytest.fixture
async def proxy(rabbitmq_url) -> AsyncIterator[tuple[BrokerProxy, str]]:
    url = aio_pika.connection.make_url(rabbitmq_url)
    proxy = BrokerProxy(url.host or "localhost", url.port or 5672)
    await proxy.up()
    yield proxy, str(url.with_host("127.0.0.1").with_port(proxy.port))
    await proxy.down()
