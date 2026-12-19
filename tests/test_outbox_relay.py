from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

import pytest
from aio_pika.exceptions import DeliveryError
from faststream.rabbit import RabbitBroker, TestRabbitBroker
from pamqp.commands import Basic

from app.broker.connection import make_broker
from app.broker.topology import NEW_QUEUE, PAYMENTS_EXCHANGE
from app.core.config import get_settings
from app.core.uow import sql_unit_of_work
from app.outbox import relay
from tests.conftest import create_payment_via_api, execute, fetch_one, scalar


def broker_with_listener(settings=None) -> tuple[RabbitBroker, list[dict]]:
    # без слушателя publish в TestRabbitBroker падает (SubscriberNotFound)
    broker = make_broker(settings or get_settings())
    received: list[dict] = []

    @broker.subscriber(NEW_QUEUE, PAYMENTS_EXCHANGE)
    async def listen(body: dict) -> None:
        received.append(body)

    return broker, received


async def test_creating_payment_writes_outbox_event_in_same_transaction(client):
    created = await create_payment_via_api(client, "k1")

    event = await fetch_one("SELECT event_type, payload, published_at, publish_attempts FROM outbox")
    assert event.event_type == "payment.created"
    assert event.payload == {"payment_id": created["payment_id"]}
    assert event.published_at is None
    assert event.publish_attempts == 0


async def test_relay_publishes_and_marks_events(client):
    first = await create_payment_via_api(client, "k1")
    second = await create_payment_via_api(client, "k2")
    broker, received = broker_with_listener()

    async with TestRabbitBroker(broker):
        published = await relay.relay_once(broker, get_settings())
        again = await relay.relay_once(broker, get_settings())

    assert published == 2
    assert again == 0
    assert received == [{"payment_id": first["payment_id"]}, {"payment_id": second["payment_id"]}]
    assert await scalar("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0


async def test_publish_error_leaves_event_unpublished(client):
    # здесь ошибку даёт отсутствие подписчика; настоящий NO_ROUTE проверяет tests/integration
    await create_payment_via_api(client, "k1")
    broker = make_broker(get_settings())

    async with TestRabbitBroker(broker):
        published = await relay.relay_once(broker, get_settings())

    assert published == 0
    event = await fetch_one("SELECT published_at, publish_attempts FROM outbox")
    assert event.published_at is None
    assert event.publish_attempts == 1


async def test_failed_publish_keeps_event_and_counts_attempt(client, monkeypatch):
    await create_payment_via_api(client, "k1")
    broker = make_broker(get_settings())

    async def broken_publish(*_args, **_kwargs):
        raise ConnectionError("broker is down")

    monkeypatch.setattr(relay, "publish_event", broken_publish)
    async with TestRabbitBroker(broker):
        published = await relay.relay_once(broker, get_settings())

    assert published == 0
    event = await fetch_one("SELECT published_at, publish_attempts, last_error FROM outbox")
    assert event.published_at is None
    assert event.publish_attempts == 1
    assert "broker is down" in event.last_error


async def test_partial_batch_failure_keeps_confirmed_events(client, monkeypatch):
    for key in ("k1", "k2", "k3"):
        await create_payment_via_api(client, key)
    broker, _received = broker_with_listener()
    real_publish = relay.publish_event

    async def flaky_publish(broker_, event, **kwargs):
        if event.id == 2:
            raise ConnectionError("broker hiccup")
        await real_publish(broker_, event, **kwargs)

    monkeypatch.setattr(relay, "publish_event", flaky_publish)
    async with TestRabbitBroker(broker):
        published = await relay.relay_once(broker, get_settings())

    assert published == 1
    rows = await fetch_one(
        "SELECT array_agg(id ORDER BY id) FILTER (WHERE published_at IS NOT NULL) AS done, "
        "array_agg(id ORDER BY id) FILTER (WHERE published_at IS NULL) AS pending FROM outbox"
    )
    assert rows.done == [1]
    assert rows.pending == [2, 3]
    # до третьего не дошло: попытка не засчитана, следующий проход возьмёт его сразу
    untouched = await fetch_one(
        "SELECT publish_attempts, last_error, next_attempt_at <= now() AS due FROM outbox WHERE id = 3"
    )
    assert (untouched.publish_attempts, untouched.last_error, untouched.due) == (0, None, True)


@pytest.mark.parametrize("batch_size", [1, 2])
async def test_relay_respects_batch_size(client, monkeypatch, batch_size):
    for key in ("k1", "k2", "k3"):
        await create_payment_via_api(client, key)
    settings = get_settings().model_copy(update={"outbox_batch_size": batch_size})
    broker, _received = broker_with_listener(settings)

    async with TestRabbitBroker(broker):
        first = await relay.relay_once(broker, settings)

    assert first == batch_size
    assert await scalar("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 3 - batch_size


async def test_relay_skips_already_published(client):
    await create_payment_via_api(client, "k1")
    await execute("UPDATE outbox SET published_at = now()")
    broker, received = broker_with_listener()

    async with TestRabbitBroker(broker):
        assert await relay.relay_once(broker, get_settings()) == 0

    assert received == []
    event = await fetch_one("SELECT publish_attempts, last_error FROM outbox")
    assert (event.publish_attempts, event.last_error) == (0, None)


async def test_rejected_event_does_not_block_the_rest(client, monkeypatch):
    for key in ("k1", "k2", "k3"):
        await create_payment_via_api(client, key)
    sent: list[int] = []

    async def publish(_broker, event, **_kwargs):
        if event.id == 1:
            raise DeliveryError(None, Basic.Nack())
        sent.append(event.id)

    monkeypatch.setattr(relay, "publish_event", publish)

    assert await relay.relay_once(make_broker(get_settings()), get_settings()) == 2
    assert await relay.relay_once(make_broker(get_settings()), get_settings()) == 0
    assert sent == [2, 3]
    stuck = await fetch_one(
        "SELECT published_at, next_attempt_at > now() AS postponed FROM outbox WHERE id = 1"
    )
    assert (stuck.published_at, stuck.postponed) == (None, True)


async def test_no_transaction_is_open_while_publishing(client, monkeypatch):
    await create_payment_via_api(client, "k1")
    open_now = 0
    seen: list[int] = []

    @asynccontextmanager
    async def counting_uow():
        nonlocal open_now
        open_now += 1
        try:
            async with sql_unit_of_work() as uow:
                yield uow
        finally:
            open_now -= 1

    async def publish(*_args, **_kwargs):
        seen.append(open_now)

    monkeypatch.setattr(relay, "publish_event", publish)

    await relay.relay_once(make_broker(get_settings()), get_settings(), uow_factory=counting_uow)

    assert seen == [0]


async def test_lost_mark_means_second_publication_after_lease(client, monkeypatch):
    await create_payment_via_api(client, "k1")
    sent: list[int] = []
    calls = 0

    async def publish(_broker, event, **_kwargs):
        sent.append(event.id)

    @asynccontextmanager
    async def uow_dying_on_mark():
        nonlocal calls
        calls += 1
        if calls == 2:
            raise ConnectionError("база недоступна")
        async with sql_unit_of_work() as uow:
            yield uow

    monkeypatch.setattr(relay, "publish_event", publish)
    broker, settings = make_broker(get_settings()), get_settings()

    with pytest.raises(ConnectionError):
        await relay.relay_once(broker, settings, uow_factory=uow_dying_on_mark)
    assert await relay.relay_once(broker, settings) == 0  # аренда ещё держится

    await execute("UPDATE outbox SET next_attempt_at = now()")
    assert await relay.relay_once(broker, settings) == 1
    assert sent == [1, 1]


async def test_batch_stops_before_lease_runs_out(client, monkeypatch):
    for key in ("k1", "k2", "k3"):
        await create_payment_via_api(client, key)
    settings = get_settings().model_copy(update={"outbox_lease_seconds": 0.3})
    sent: list[int] = []

    async def slow_publish(_broker, event, **_kwargs):
        sent.append(event.id)
        await asyncio.sleep(0.15)  # после первого события для второго времени уже мало

    monkeypatch.setattr(relay, "publish_event", slow_publish)

    assert await relay.relay_once(make_broker(settings), settings) == 1
    assert sent == [1]
    assert await scalar("SELECT sum(publish_attempts) FROM outbox WHERE id > 1") == 0


async def test_stop_returns_the_rest_of_the_batch(client, monkeypatch):
    for key in ("k1", "k2", "k3"):
        await create_payment_via_api(client, key)
    stop = asyncio.Event()

    async def publish(*_args, **_kwargs):
        stop.set()

    monkeypatch.setattr(relay, "publish_event", publish)

    assert await relay.relay_once(make_broker(get_settings()), get_settings(), stop=stop) == 1
    due = "SELECT count(*) FROM outbox WHERE published_at IS NULL AND next_attempt_at <= now()"
    assert await scalar(due) == 2


def test_retry_delay_grows_and_is_capped():
    settings = get_settings()

    delays = [relay.retry_delay(settings, attempts).total_seconds() for attempts in (1, 2, 3, 7, 5_000)]

    assert delays == [1, 2, 4, 60, 60]


async def test_failed_tick_does_not_stop_the_relay(monkeypatch):
    stop = asyncio.Event()
    batch = get_settings().outbox_batch_size
    ticks = iter([ConnectionError("база недоступна"), batch, 0])
    seen: list[str] = []
    beats: list[int] = []

    async def tick(*_args, **_kwargs):
        result = next(ticks)
        seen.append(type(result).__name__)
        if len(seen) == 3:
            stop.set()
        if isinstance(result, Exception):
            raise result
        return result

    async def skip(*_args) -> None: ...

    monkeypatch.setattr(relay, "relay_once", tick)
    monkeypatch.setattr(relay, "declare_topology", skip)
    monkeypatch.setattr(relay, "dispose_engine", skip)  # пул общий на весь прогон
    monkeypatch.setattr(relay, "beat", lambda: beats.append(1))
    monkeypatch.setattr(RabbitBroker, "connect", skip)

    await asyncio.wait_for(relay.run(stop), timeout=5)

    assert seen == ["ConnectionError", "int", "int"]
    assert len(beats) == 3  # и на упавшем проходе: иначе healthcheck погасит живой relay


async def test_hanging_publish_is_cut_and_event_is_kept(client, monkeypatch):
    await create_payment_via_api(client, "k1")
    settings = get_settings().model_copy(update={"outbox_lease_seconds": 0.3})

    async def hang(*_args, **_kwargs):
        await asyncio.Event().wait()

    broker = make_broker(settings)
    monkeypatch.setattr(broker, "publish", hang)

    assert await asyncio.wait_for(relay.relay_once(broker, settings), timeout=5) == 0

    event = await fetch_one("SELECT published_at, last_error FROM outbox")
    assert event.published_at is None
    assert "TimeoutError" in event.last_error
