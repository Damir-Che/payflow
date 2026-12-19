from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import AsyncIterator

import aio_pika
import pytest
from aio_pika.abc import AbstractChannel
from aio_pika.exceptions import DeliveryError

from app.broker.connection import make_broker
from app.broker.topology import build_topology, declare_topology
from app.core.config import get_settings
from app.tools.dlq_replay import extract_payment_id, replay


def test_payment_id_is_taken_only_from_valid_message():
    payment_id = str(uuid.uuid4())
    assert extract_payment_id(json.dumps({"payment_id": payment_id, "attempt": 3}).encode()) == payment_id
    for body in (b"not json", b"\xff", b"[]", b"{}", b'{"payment_id": 1}', b'{"payment_id": "abc"}'):
        assert extract_payment_id(body) is None


@pytest.fixture
async def channel() -> AsyncIterator[AbstractChannel]:
    """Пустые очереди под боевыми именами: адрес брокера только явный, consumer должен быть остановлен."""
    if "RABBITMQ_URL" not in os.environ:
        pytest.fail(
            "Задайте RABBITMQ_URL отдельного тестового RabbitMQ: его очереди payments.* будут очищены"
        )
    settings = get_settings()
    broker = make_broker(settings)
    await broker.connect()
    await declare_topology(broker, build_topology(settings))
    await broker.stop()

    async with await aio_pika.connect(settings.rabbitmq_url) as connection:
        channel = await connection.channel()
        for name in ("payments.new", "payments.dlq"):
            await (await channel.get_queue(name)).purge()
        yield channel


async def put_in_dlq(channel: AbstractChannel, body: bytes) -> None:
    message = aio_pika.Message(body, message_id="42")
    await channel.default_exchange.publish(message, routing_key="payments.dlq")


@pytest.mark.integration
async def test_valid_messages_return_to_main_queue_and_broken_stay_in_dlq(channel):
    payment_id = str(uuid.uuid4())
    await put_in_dlq(channel, b"broken")
    await put_in_dlq(
        channel, json.dumps({"payment_id": payment_id, "attempt": 3, "last_error": "HTTP 500"}).encode()
    )

    assert await replay(get_settings().rabbitmq_url) == ([payment_id], 1)

    returned = await (await channel.get_queue("payments.new")).get()
    await returned.ack()
    assert json.loads(returned.body) == {"payment_id": payment_id, "attempt": 1}
    assert returned.message_id == "42"
    assert returned.delivery_mode == aio_pika.DeliveryMode.PERSISTENT

    dlq = await channel.get_queue("payments.dlq")
    left = await dlq.get()
    await left.ack()
    assert left.body == b"broken"
    assert await dlq.get(fail=False) is None


@pytest.mark.integration
async def test_message_stays_in_dlq_when_publication_fails(channel):
    body = json.dumps({"payment_id": str(uuid.uuid4()), "attempt": 3}).encode()
    await put_in_dlq(channel, body)

    # без привязки брокер вернёт публикацию как недоставляемую
    new = await channel.get_queue("payments.new")
    await new.unbind("payments", routing_key="payments.new")
    try:
        with pytest.raises(DeliveryError):
            await replay(get_settings().rabbitmq_url)
    finally:
        await new.bind("payments", routing_key="payments.new")

    # неподтверждённое возвращается в очередь после закрытия соединения, не мгновенно
    dlq = await channel.get_queue("payments.dlq")
    async with asyncio.timeout(5):
        while (left := await dlq.get(fail=False)) is None:
            await asyncio.sleep(0.05)
    await left.ack()
    assert left.body == body
