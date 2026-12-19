"""Возвращает сообщения из payments.dlq в payments.new с attempt=1. Запуск: python -m app.tools.dlq_replay

Нужен после того, как причина сбоя устранена. Сообщение уходит из DLQ только после confirm
новой публикации: при обрыве между ними оно задвоится, но не потеряется. Сообщения без
payment_id остаются в DLQ, повтор им не поможет.
"""

from __future__ import annotations

import asyncio
import json
import uuid

import aio_pika
from aio_pika.abc import AbstractIncomingMessage

from app.broker.connection import PUBLISH_TIMEOUT_SECONDS
from app.broker.topology import DLQ_QUEUE, NEW_ROUTING_KEY, PAYMENTS_EXCHANGE
from app.core.config import get_settings


def extract_payment_id(body: bytes) -> str | None:
    try:
        return str(uuid.UUID(json.loads(body)["payment_id"]))
    except (ValueError, KeyError, TypeError, AttributeError):
        return None


async def replay(rabbitmq_url: str) -> tuple[list[str], int]:
    """Возвращает id переложенных платежей и число оставленных в DLQ сообщений."""
    replayed: list[str] = []
    skipped: list[AbstractIncomingMessage] = []
    async with await aio_pika.connect(rabbitmq_url) as connection:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        exchange = await channel.get_exchange(PAYMENTS_EXCHANGE.name)
        dlq = await channel.get_queue(DLQ_QUEUE.name)

        # не дольше, чем было на старте: вернувшееся в DLQ за это время не берём по кругу
        for _ in range(dlq.declaration_result.message_count or 0):
            message = await dlq.get(fail=False)
            if message is None:
                break
            payment_id = extract_payment_id(message.body)
            if payment_id is None:
                skipped.append(message)
                continue
            await exchange.publish(
                aio_pika.Message(
                    json.dumps({"payment_id": payment_id, "attempt": 1}).encode(),
                    content_type="application/json",
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    message_id=message.message_id,  # id события outbox, по нему связаны логи
                    headers={"x-attempt": "1"},
                ),
                routing_key=NEW_ROUTING_KEY,
                timeout=PUBLISH_TIMEOUT_SECONDS,
            )
            await message.ack()
            replayed.append(payment_id)

        for message in skipped:
            await message.reject(requeue=True)
    return replayed, len(skipped)


def main() -> None:
    replayed, skipped = asyncio.run(replay(get_settings().rabbitmq_url))
    for payment_id in replayed:
        print(payment_id)
    print(f"переложено: {len(replayed)}, оставлено в DLQ без payment_id: {skipped}")


if __name__ == "__main__":
    main()
