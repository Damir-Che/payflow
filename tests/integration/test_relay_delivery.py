from __future__ import annotations

import json

import pytest

from app.broker.connection import make_broker
from app.broker.topology import build_topology, declare_topology
from app.outbox.relay import relay_once
from tests.conftest import execute, fetch_one, scalar
from tests.integration.conftest import eventually

pytestmark = pytest.mark.integration


@pytest.fixture
async def broker(rabbit, fast_settings):
    broker = make_broker(fast_settings)
    await broker.connect()
    await declare_topology(broker, build_topology(fast_settings))
    yield broker
    await broker.stop()


async def all_published() -> bool:
    return await scalar("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0


async def claimed() -> bool:
    return bool(await scalar("SELECT publish_attempts = 1 FROM outbox"))


async def test_confirmed_event_is_in_the_queue(rabbit, broker, new_payment, fast_settings):
    payment_id = await new_payment()

    assert await relay_once(broker, fast_settings) == 1

    message = await rabbit.wait_for("payments.new")
    assert json.loads(message.body) == {"payment_id": payment_id}
    assert message.message_id == str(await scalar("SELECT id FROM outbox"))
    assert message.type == "payment.created"
    assert message.delivery_mode == 2
    assert await all_published()


async def test_unroutable_event_is_not_marked_published(rabbit, broker, new_payment, fast_settings):
    await new_payment()
    await rabbit.channel.queue_delete("payments.new")

    assert await relay_once(broker, fast_settings) == 0
    event = await fetch_one("SELECT published_at, publish_attempts, last_error FROM outbox")
    assert (event.published_at, event.publish_attempts) == (None, 1)
    assert "NO_ROUTE" in event.last_error

    await rabbit.channel.close()
    # очередь вернулась - событие уходит со следующей попытки
    fresh = make_broker(fast_settings)
    await fresh.connect()
    try:
        await declare_topology(fresh, build_topology(fast_settings))
        await execute("UPDATE outbox SET next_attempt_at = now()")
        assert await relay_once(fresh, fast_settings) == 1
    finally:
        await fresh.stop()


async def test_events_survive_broker_outage(rabbit, proxy, new_payment, start_relay):
    broker_proxy, url = proxy
    relay = await start_relay(RABBITMQ_URL=url, OUTBOX_LEASE_SECONDS="1.5", OUTBOX_RETRY_MAX_SECONDS="1")
    await broker_proxy.down()
    await new_payment()
    await new_payment()

    await relay.wait_log("outbox.publish_failed", count=2)
    assert await scalar("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL") == 0
    assert await scalar("SELECT max(last_error) FROM outbox") is not None

    await broker_proxy.up()
    await eventually(all_published, "события опубликованы после возвращения брокера")
    assert relay.process.returncode is None  # тот же процесс, без перезапуска
    assert await rabbit.depth("payments.new") >= 2


async def test_relay_killed_before_publication(rabbit, proxy, new_payment, start_relay):
    broker_proxy, url = proxy
    doomed = await start_relay(RABBITMQ_URL=url, OUTBOX_LEASE_SECONDS="3")
    broker_proxy.to_broker.clear()  # событие забрано, но до брокера не дойдёт
    payment_id = await new_payment()
    await eventually(claimed, "событие забрано")

    await doomed.kill()
    assert await rabbit.depth("payments.new") == 0
    await start_relay()

    await eventually(all_published, "событие отправил второй relay")
    assert json.loads((await rabbit.wait_for("payments.new")).body) == {"payment_id": payment_id}
    assert await rabbit.depth("payments.new") == 0


async def test_relay_killed_between_publication_and_mark(
    rabbit, proxy, webhook, new_payment, start_relay, start_consumer
):
    broker_proxy, url = proxy
    doomed = await start_relay(RABBITMQ_URL=url, OUTBOX_LEASE_SECONDS="3")
    broker_proxy.to_client.clear()  # брокер примет событие, а confirm до relay не дойдёт
    await new_payment()

    async def in_queue() -> bool:
        return await rabbit.depth("payments.new") == 1

    await eventually(in_queue, "событие в очереди")
    await doomed.kill()
    assert not await all_published()

    await start_relay()
    await eventually(all_published, "событие отправлено повторно")
    consumer = await start_consumer()

    # дубль дошёл до consumer, но провёл платёж только один из двух
    await consumer.wait_log("payment.processing_finished", count=2)
    assert len(consumer.events("payment.gateway_result")) == 1
    assert len(webhook.requests) >= 1


async def test_sigterm_stops_relay_cleanly(start_relay):
    relay = await start_relay()

    assert await relay.terminate() == 0
    assert relay.events("relay.stopped")
