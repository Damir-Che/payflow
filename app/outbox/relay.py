"""Outbox relay: переносит события из таблицы outbox в RabbitMQ. Запуск: python -m app.outbox.relay

Проход: забрать пачку в аренду и закоммитить -> опубликовать с confirm -> отметить результат.
На время сети транзакций нет, от второго relay строки закрывает аренда (next_attempt_at).
At-least-once: упав между confirm и отметкой, отправим событие ещё раз, когда аренда кончится.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
from datetime import UTC, datetime, timedelta

from aio_pika.exceptions import DeliveryError
from faststream.rabbit import RabbitBroker

from app.broker.connection import PUBLISH_TIMEOUT_SECONDS, make_broker
from app.broker.topology import NEW_ROUTING_KEY, PAYMENTS_EXCHANGE, build_topology, declare_topology
from app.core.config import Settings, get_settings
from app.core.db import dispose_engine
from app.core.heartbeat import beat
from app.core.logging import configure_logging, get_logger
from app.core.uow import sql_unit_of_work
from app.services.ports import ClaimedEvent, UnitOfWorkFactory

log = get_logger(__name__)


async def publish_event(broker: RabbitBroker, event: ClaimedEvent, *, timeout: float) -> None:
    # свой timeout: ожидание переподключения в aio-pika параметром publish не ограничено
    async with asyncio.timeout(timeout):
        await broker.publish(
            event.payload,
            exchange=PAYMENTS_EXCHANGE,
            routing_key=NEW_ROUTING_KEY,
            persist=True,
            mandatory=True,  # нет очереди - исключение, см. on_return_raises
            message_id=str(event.id),
            message_type=event.event_type,
            headers={"x-attempt": "1"},
        )


def retry_delay(settings: Settings, publish_attempts: int) -> timedelta:
    exponent = min(publish_attempts - 1, 30)  # дальше всё равно упрёмся в max
    seconds = min(settings.outbox_retry_base_seconds * 2**exponent, settings.outbox_retry_max_seconds)
    return timedelta(seconds=seconds)


async def relay_once(
    broker: RabbitBroker,
    settings: Settings,
    *,
    uow_factory: UnitOfWorkFactory = sql_unit_of_work,
    stop: asyncio.Event | None = None,
) -> int:
    """Один проход. Возвращает число опубликованных событий."""
    lease = settings.outbox_lease_seconds
    publish_timeout = min(PUBLISH_TIMEOUT_SECONDS, lease / 3)
    loop = asyncio.get_running_loop()
    # последний publish начинаем так, чтобы до конца аренды остался запас и на отметку
    last_start = loop.time() + lease - 2 * publish_timeout

    async with uow_factory() as uow:
        events = await uow.outbox.claim(limit=settings.outbox_batch_size, lease=timedelta(seconds=lease))

    published: list[int] = []
    failed: list[tuple[ClaimedEvent, str]] = []
    handled = 0
    for event in events:
        if loop.time() > last_start or (stop is not None and stop.is_set()):
            break
        handled += 1
        context = {"event_id": event.id, "payment_id": event.payload.get("payment_id")}
        try:
            await publish_event(broker, event, timeout=publish_timeout)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            failed.append((event, error))
            log.error("outbox.publish_failed", **context, error=error, attempts=event.publish_attempts)
            if isinstance(exc, DeliveryError):
                continue  # брокер на связи и отверг именно это событие
            break  # связи нет, остальные ждали бы того же таймаута
        published.append(event.id)
        log.info("outbox.published", **context)

    untouched = [event.id for event in events[handled:]]
    if events:
        async with uow_factory() as uow:
            if published:
                await uow.outbox.mark_published(published, datetime.now(UTC))
            for event, error in failed:
                delay = retry_delay(settings, event.publish_attempts)
                await uow.outbox.reschedule([event.id], delay=delay, error=error)
            if untouched:
                await uow.outbox.reschedule(untouched, delay=timedelta(0), error=None)
    return len(published)


async def run(stop: asyncio.Event) -> None:
    settings = get_settings()
    broker = make_broker(settings)
    try:
        await broker.connect()
        await declare_topology(broker, build_topology(settings))
        log.info("relay.started", poll_interval=settings.outbox_poll_interval_seconds)
        while not stop.is_set():
            beat()
            try:
                count = await relay_once(broker, settings, stop=stop)
            except Exception as exc:
                log.error("relay.tick_failed", error=f"{type(exc).__name__}: {exc}")
                count = 0
            if count < settings.outbox_batch_size:
                # полная пачка = есть ещё, идём сразу
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop.wait(), timeout=settings.outbox_poll_interval_seconds)
    finally:
        await broker.stop()
        await dispose_engine()
        log.info("relay.stopped")


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, json_output=settings.env != "development")

    async def _main() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        await run(stop)

    asyncio.run(_main())


if __name__ == "__main__":
    main()
