"""Топология RabbitMQ.

payments (direct) --payments.new--> [payments.new] --> consumer
                                        | reject или x-delivery-limit
                                        v
                                    payments.dlx --payments.dlq--> [payments.dlq]
[payments.retry.1s], [payments.retry.2s]: без потребителей, по x-message-ttl
уходят обратно в payments/payments.new.

Retry-очередь на каждую задержку, а не одна с per-message TTL: RabbitMQ смотрит TTL
только у головы очереди. Объявляют топологию и consumer, и relay, чтобы порядок
старта не имел значения.

Все очереди quorum. Только они считают доставки (x-delivery-count), в том числе оборванные
смертью процесса, и только они переносят сообщения по dead-letter с подтверждением
(at-least-once): у classic сообщение при переносе может потеряться.
"""

from __future__ import annotations

from dataclasses import dataclass

from faststream.rabbit import ExchangeType, QueueType, RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.schemas.queue import QuorumQueueArgs

from app.core.config import Settings

PAYMENTS_EXCHANGE = RabbitExchange("payments", type=ExchangeType.DIRECT, durable=True)
DLX_EXCHANGE = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)

NEW_ROUTING_KEY = "payments.new"
DLQ_ROUTING_KEY = "payments.dlq"

# Страховка на случай, когда процесс гибнет раньше обработчика: сам обработчик отсекает лишние
# попытки точнее (см. consumer). Не зависит от CONSUMER_MAX_ATTEMPTS, но не меньше его максимума:
# аргументы существующей очереди поменять нельзя, смена настройки ломала бы старт.
DELIVERY_LIMIT = 10


def _queue(
    name: str, *, dead_letter_to: RabbitExchange, dead_letter_key: str, limits: QuorumQueueArgs
) -> RabbitQueue:
    return RabbitQueue(
        name,
        queue_type=QueueType.QUORUM,
        durable=True,
        routing_key=name,
        arguments={
            "x-dead-letter-exchange": dead_letter_to.name,
            # без него сообщение придёт в exchange со старым ключом и потеряется
            "x-dead-letter-routing-key": dead_letter_key,
            "x-dead-letter-strategy": "at-least-once",
            "x-overflow": "reject-publish",  # at-least-once без него не включается
            **limits,
        },
    )


NEW_QUEUE = _queue(
    NEW_ROUTING_KEY,
    dead_letter_to=DLX_EXCHANGE,
    dead_letter_key=DLQ_ROUTING_KEY,
    limits={"x-delivery-limit": DELIVERY_LIMIT},
)
DLQ_QUEUE = RabbitQueue(
    DLQ_ROUTING_KEY,
    queue_type=QueueType.QUORUM,
    durable=True,
    routing_key=DLQ_ROUTING_KEY,
    # Без лимита. По умолчанию в RabbitMQ 4 он равен 20, а отсюда сообщению уходить некуда: каждый
    # просмотр с возвратом прибавляет единицу, и после двадцати брокер молча удалил бы его
    arguments={"x-delivery-limit": -1},
)


def retry_queue(delay_seconds: float) -> RabbitQueue:
    return _queue(
        f"payments.retry.{delay_seconds:g}s",
        dead_letter_to=PAYMENTS_EXCHANGE,
        dead_letter_key=NEW_ROUTING_KEY,
        limits={"x-message-ttl": int(delay_seconds * 1000)},
    )


@dataclass(frozen=True, slots=True)
class Topology:
    new: RabbitQueue
    dlq: RabbitQueue
    retries: tuple[RabbitQueue, ...]  # retries[0] - задержка перед второй попыткой и т.д.


def build_topology(settings: Settings) -> Topology:
    return Topology(
        new=NEW_QUEUE,
        dlq=DLQ_QUEUE,
        retries=tuple(retry_queue(delay) for delay in settings.retry_delays_seconds()),
    )


async def declare_topology(broker: RabbitBroker, topology: Topology) -> None:
    payments = await broker.declare_exchange(PAYMENTS_EXCHANGE)
    dlx = await broker.declare_exchange(DLX_EXCHANGE)

    for queue, exchange in [
        (topology.new, payments),
        (topology.dlq, dlx),
        *((retry, payments) for retry in topology.retries),
    ]:
        declared = await broker.declare_queue(queue)
        await declared.bind(exchange, routing_key=queue.routing_key)
