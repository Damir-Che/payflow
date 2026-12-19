"""Consumer очереди payments.new. Запуск: faststream run app.consumer.main:app

REJECT_ON_ERROR: вернулись - ack, исключение - reject без requeue, брокер уводит
сообщение в DLQ. Исключение наружу выходит, если тело не разобрать или handler
не смог сам опубликовать retry/DLQ.

Сообщение: {"payment_id", "attempt", "last_error"}. Попытка и ошибка дублируются
в заголовках, чтобы их было видно в management UI без разбора тела.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import Annotated, Any

import httpx
from aio_pika.abc import AbstractIncomingMessage
from faststream import AckPolicy, BaseMiddleware, Context, ContextRepo, FastStream
from faststream.message import StreamMessage
from faststream.rabbit import RabbitBroker, RabbitMessage
from pydantic import BaseModel, Field
from sqlalchemy.exc import DBAPIError
from structlog.contextvars import bound_contextvars

from app.broker.connection import PUBLISH_TIMEOUT_SECONDS, make_broker
from app.broker.topology import DLX_EXCHANGE, PAYMENTS_EXCHANGE, build_topology, declare_topology
from app.core.config import get_settings
from app.core.db import dispose_engine
from app.core.heartbeat import beat
from app.core.logging import configure_logging, get_logger
from app.core.uow import sql_unit_of_work
from app.integrations.gateway import EmulatedGateway
from app.integrations.webhook import HttpWebhookSender, make_http_client
from app.services.process_payment import PERMANENT_ERRORS, ProcessingDeps, process_payment

log = get_logger(__name__)

HEARTBEAT_INTERVAL_SECONDS = 5.0
MAX_ERROR_LENGTH = 500  # ошибка едет в заголовке, а они ограничены размером кадра AMQP


class MessageLogMiddleware(BaseMiddleware[Any, AbstractIncomingMessage]):
    """Пишет о каждом сообщении, даже если до обработчика оно не дойдёт."""

    async def consume_scope(
        self,
        call_next: Callable[[StreamMessage[AbstractIncomingMessage]], Awaitable[Any]],
        msg: StreamMessage[AbstractIncomingMessage],
    ) -> Any:
        # message_id ставит relay: это id события outbox, retry и DLQ его сохраняют
        with bound_contextvars(event_id=msg.raw_message.message_id):
            log.info("message.received", deliveries=delivery_count(msg.headers) + 1)
            try:
                return await call_next(msg)
            except Exception as exc:
                log.error("message.rejected_to_dlq", error=describe(exc))
                raise


settings = get_settings()
broker = make_broker(settings)
broker.add_middleware(MessageLogMiddleware)
topology = build_topology(settings)
app = FastStream(broker)


class PaymentMessage(BaseModel):
    payment_id: uuid.UUID
    attempt: int = Field(default=1, ge=1)
    last_error: str | None = None


# retry_publishers[n] - куда класть сообщение после неудачной попытки n+1
retry_publishers = [
    broker.publisher(
        exchange=PAYMENTS_EXCHANGE,
        routing_key=queue.routing_key,
        persist=True,
        title=f"Повтор через {queue.name.rsplit('.', 1)[-1]}",
    )
    for queue in topology.retries
]
dlq_publisher = broker.publisher(
    exchange=DLX_EXCHANGE,
    routing_key=topology.dlq.routing_key,
    persist=True,
    title="Dead letter queue",
)


@app.on_startup
async def startup(context: ContextRepo) -> None:
    configure_logging(settings.log_level, json_output=settings.env != "development")
    http_client = make_http_client(
        settings.webhook_timeout_seconds, allow_internal_addresses=settings.webhook_allow_internal_addresses
    )
    deps = ProcessingDeps(
        uow_factory=sql_unit_of_work,
        gateway=EmulatedGateway(
            delay_min=settings.gateway_delay_min_seconds,
            delay_max=settings.gateway_delay_max_seconds,
            success_rate=settings.gateway_success_rate,
            unavailable_rate=settings.gateway_unavailable_rate,
        ),
        webhooks=HttpWebhookSender(http_client),
    )
    context.set_global("deps", deps)
    context.set_global("http_client", http_client)
    # retry-очереди должны существовать до первого сообщения
    await broker.connect()
    await declare_topology(broker, topology)
    # FastStream 0.7 подписывается на очередь раньше, чем ставит running, а всё полученное до этого
    # молча бросает без ack: накопившиеся сообщения зависли бы до следующего перезапуска
    for subscriber in broker.subscribers:
        subscriber.running = True
    context.set_global("heartbeat", asyncio.create_task(heartbeat(broker)))
    log.info(
        "consumer.started",
        max_attempts=settings.consumer_max_attempts,
        retry_queues=[q.name for q in topology.retries],
    )


# именно after: on_shutdown срабатывает раньше, чем брокер дождётся текущих обработчиков,
# и они остались бы без HTTP-клиента и базы
@app.after_shutdown
async def shutdown(context: ContextRepo) -> None:
    heartbeat_task: asyncio.Task[None] | None = context.get("heartbeat")
    if heartbeat_task is not None:
        heartbeat_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat_task
    http_client: httpx.AsyncClient | None = context.get("http_client")
    if http_client is not None:
        await http_client.aclose()
    await dispose_engine()


async def heartbeat(broker: RabbitBroker, interval: float = HEARTBEAT_INTERVAL_SECONDS) -> None:
    """Отметка для healthcheck: процесс жив и брокер отвечает."""
    while True:
        if await broker.ping(timeout=interval):
            beat()
        await asyncio.sleep(interval)


@broker.subscriber(
    topology.new,
    PAYMENTS_EXCHANGE,
    ack_policy=AckPolicy.REJECT_ON_ERROR,
    title="Обработка платежа",
    description="Проводит платёж через шлюз, сохраняет статус и уведомляет клиента.",
)
async def handle_new_payment(
    body: PaymentMessage,
    message: RabbitMessage,
    deps: Annotated[ProcessingDeps, Context()],
) -> None:
    # Доставка, оборванная смертью процесса или соединения, - тоже потраченная попытка. Иначе
    # сообщение, роняющее процесс, крутилось бы вечно: attempt в теле при этом не меняется
    crashed = delivery_count(message.headers)
    attempt = body.attempt + crashed
    event_id = message.raw_message.message_id
    with bound_contextvars(payment_id=str(body.payment_id), attempt=attempt):
        if attempt > settings.consumer_max_attempts:
            error = body.last_error or f"обработка оборвалась, не подтвердив сообщение: {crashed} раз"
            await send_to_dlq(body, attempt=attempt - 1, error=error, event_id=event_id)
            return

        log.info("payment.processing_started")
        try:
            outcome = await process_payment(body.payment_id, attempt=attempt, deps=deps)
        except PERMANENT_ERRORS as exc:
            await send_to_dlq(body, attempt=attempt, error=describe(exc), event_id=event_id)
        except Exception as exc:
            await schedule_retry_or_dlq(body, attempt=attempt, error=describe(exc), event_id=event_id)
        else:
            log.info("payment.processing_finished", outcome=outcome)


def delivery_count(headers: Mapping[str, Any]) -> int:
    """Сколько доставок остались без подтверждения. Считает quorum-очередь, на первой заголовка нет."""
    return int(headers.get("x-delivery-count") or 0)


def describe(exc: Exception) -> str:
    text = str(exc)
    if isinstance(exc, DBAPIError):
        # дальше первой строки SQLAlchemy дописывает текст запроса, в заголовке сообщения он не нужен
        text = text.partition("\n")[0]
    return f"{type(exc).__name__}: {text}"[:MAX_ERROR_LENGTH]


async def schedule_retry_or_dlq(
    body: PaymentMessage, *, attempt: int, error: str, event_id: str | None
) -> None:
    index = attempt - 1
    if index >= len(retry_publishers):
        await send_to_dlq(body, attempt=attempt, error=error, event_id=event_id)
        return

    next_attempt = attempt + 1
    # свой timeout здесь и в send_to_dlq: ожидание переподключения параметром publish не ограничено
    async with asyncio.timeout(PUBLISH_TIMEOUT_SECONDS):
        await retry_publishers[index].publish(
            PaymentMessage(payment_id=body.payment_id, attempt=next_attempt, last_error=error),
            headers={"x-attempt": str(next_attempt), "x-last-error": error},
            message_id=event_id,
        )
    log.warning(
        "payment.retry_scheduled", error=error, next_attempt=next_attempt, queue=topology.retries[index].name
    )


async def send_to_dlq(body: PaymentMessage, *, attempt: int, error: str, event_id: str | None) -> None:
    async with asyncio.timeout(PUBLISH_TIMEOUT_SECONDS):
        await dlq_publisher.publish(
            PaymentMessage(payment_id=body.payment_id, attempt=attempt, last_error=error),
            headers={"x-attempt": str(attempt), "x-last-error": error},
            message_id=event_id,
        )
    log.error("payment.sent_to_dlq", error=error, attempts=attempt)
