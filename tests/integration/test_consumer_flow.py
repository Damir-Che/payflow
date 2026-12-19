from __future__ import annotations

import json

import aio_pika
import pytest

from app.broker.connection import make_broker
from app.broker.topology import build_topology, declare_topology
from tests.conftest import create_payment_via_api, execute, fetch_one, scalar
from tests.integration.conftest import eventually

pytestmark = pytest.mark.integration


async def delivered() -> bool:
    return bool(await scalar("SELECT bool_and(webhook_delivered_at IS NOT NULL) FROM payments"))


def message(payment_id: str, **extra) -> bytes:
    return json.dumps({"payment_id": payment_id, **extra}).encode()


async def test_payment_travels_from_api_to_webhook(client, webhook, rabbit, start_consumer, start_relay):
    created = await create_payment_via_api(client)
    await execute("UPDATE payments SET webhook_url = :url", url=webhook.url)
    consumer, relay = await start_consumer(), await start_relay()

    await eventually(delivered, "webhook доставлен")

    body = (await client.get(f"/api/v1/payments/{created['payment_id']}")).json()
    assert body["status"] == "succeeded"
    assert body["processed_at"] is not None
    assert len(webhook.requests) == 1
    assert webhook.requests[0]["body"]["payment_id"] == created["payment_id"]
    assert webhook.requests[0]["body"]["amount"] == "1500.00"

    # одно событие прослеживается по обоим процессам
    published = await relay.wait_log("outbox.published")
    finished = await consumer.wait_log("payment.processing_finished")
    assert published["payment_id"] == finished["payment_id"] == created["payment_id"]
    assert str(published["event_id"]) == finished["event_id"]
    assert await rabbit.depth("payments.dlq") == 0


async def test_webhook_is_retried_through_ttl_queues(webhook, new_payment, start_consumer, start_relay):
    webhook.statuses = [500, 429, 200]
    await new_payment()
    consumer = await start_consumer()
    await start_relay()

    await eventually(delivered, "webhook доставлен с третьей попытки")

    first, second, third = webhook.requests
    assert [request["headers"]["x-attempt"] for request in webhook.requests] == ["1", "2", "3"]
    assert second["at"] - first["at"] >= 0.2
    assert third["at"] - second["at"] >= 0.4
    assert len(consumer.events("payment.gateway_result")) == 1
    row = await fetch_one("SELECT webhook_attempts, webhook_last_error FROM payments")
    assert row.webhook_attempts == 3
    assert "429" in row.webhook_last_error


async def test_dlq_after_three_attempts(webhook, rabbit, new_payment, start_consumer, start_relay):
    webhook.statuses = [503]
    payment_id = await new_payment()
    consumer = await start_consumer()
    await start_relay()

    dead = await rabbit.wait_for("payments.dlq")

    body = json.loads(dead.body)
    assert (body["payment_id"], body["attempt"]) == (payment_id, 3)
    assert "503" in body["last_error"]
    assert dead.message_id == str(await scalar("SELECT id FROM outbox"))
    assert len(webhook.requests) == 3
    assert len(consumer.events("payment.gateway_result")) == 1
    assert (await fetch_one("SELECT status FROM payments")).status == "succeeded"


async def test_permanent_webhook_error_skips_retries(
    webhook, rabbit, new_payment, start_consumer, start_relay
):
    webhook.statuses = [410]
    await new_payment()
    consumer = await start_consumer()
    await start_relay()

    dead = await rabbit.wait_for("payments.dlq")

    assert json.loads(dead.body)["attempt"] == 1
    assert len(webhook.requests) == 1
    assert consumer.events("payment.retry_scheduled") == []


async def test_webhook_to_internal_network_is_never_sent(
    webhook, rabbit, new_payment, start_consumer, start_relay
):
    await new_payment()
    await start_consumer(WEBHOOK_ALLOW_INTERNAL_ADDRESSES="false")
    await start_relay()

    dead = await rabbit.wait_for("payments.dlq")

    assert json.loads(dead.body)["attempt"] == 1
    assert webhook.requests == []
    row = await fetch_one("SELECT status, webhook_last_error FROM payments")
    assert row.status == "succeeded"
    assert "внутренний адрес" in row.webhook_last_error


async def test_broken_messages_reach_dlq_untouched(webhook, rabbit, new_payment, start_consumer):
    consumer = await start_consumer()
    broken = [b"not json", b'{"payment_id": "42"}', b"{}", b'"text"']

    for body in broken:
        await rabbit.publish(body)
    dead = [await rabbit.wait_for("payments.dlq") for _ in broken]

    assert sorted(item.body for item in dead) == sorted(broken)
    assert {str(item.headers["x-first-death-reason"]) for item in dead} == {"rejected"}
    assert len(consumer.events("message.rejected_to_dlq")) == len(broken)

    # consumer после них жив
    await rabbit.publish(message(await new_payment()))
    await eventually(delivered, "обычный платёж обработан")


async def test_messages_queued_before_start_are_all_processed(webhook, rabbit, new_payment, start_consumer):
    first = await start_consumer()  # создаёт топологию
    await first.terminate()
    for _ in range(5):
        await rabbit.publish(message(await new_payment()))

    consumer = await start_consumer()

    await eventually(delivered, "обработаны все сообщения, ждавшие consumer")
    assert {entry["deliveries"] for entry in consumer.events("message.received")} == {1}
    assert len(webhook.requests) == 5


async def test_redelivered_message_changes_nothing(webhook, rabbit, new_payment, start_consumer):
    payment_id = await new_payment()
    consumer = await start_consumer()

    await rabbit.publish(message(payment_id))
    await consumer.wait_log("payment.processing_finished")
    before = await fetch_one("SELECT * FROM payments")
    await rabbit.publish(message(payment_id))
    repeated = await consumer.wait_log("payment.processing_finished", count=2)

    assert repeated["outcome"] == "already_done"
    assert await fetch_one("SELECT * FROM payments") == before
    assert len(consumer.events("payment.gateway_result")) == 1
    assert len(webhook.requests) == 1


async def test_consumer_killed_in_the_middle_of_processing(webhook, rabbit, new_payment, start_consumer):
    payment_id = await new_payment()
    doomed = await start_consumer(GATEWAY_DELAY_MIN_SECONDS="60", GATEWAY_DELAY_MAX_SECONDS="60")
    await rabbit.publish(message(payment_id))
    await doomed.wait_log("payment.processing_started")

    await doomed.kill()
    assert (await fetch_one("SELECT status FROM payments")).status == "pending"
    survivor = await start_consumer()

    await eventually(delivered, "платёж доведён вторым consumer")
    assert (await survivor.wait_log("message.received"))["deliveries"] == 2
    assert webhook.requests[0]["headers"]["x-attempt"] == "2"
    assert len(webhook.requests) == 1


async def test_message_that_kills_consumer_every_time_ends_in_dlq(
    webhook, rabbit, new_payment, start_consumer
):
    payment_id = await new_payment()
    slow = {"GATEWAY_DELAY_MIN_SECONDS": "60", "GATEWAY_DELAY_MAX_SECONDS": "60"}
    for attempt in (1, 2, 3):
        doomed = await start_consumer(**slow)
        if attempt == 1:
            await rabbit.publish(message(payment_id))
        assert (await doomed.wait_log("payment.processing_started"))["attempt"] == attempt
        await doomed.kill()

    survivor = await start_consumer()
    dead = await rabbit.wait_for("payments.dlq")

    body = json.loads(dead.body)
    assert (body["payment_id"], body["attempt"]) == (payment_id, 3)
    assert "обработка оборвалась" in body["last_error"]
    assert survivor.events("payment.processing_started") == []
    assert webhook.requests == []


async def test_webhook_survives_silent_loss_of_the_first_consumer(
    webhook, rabbit, proxy, new_payment, start_consumer
):
    """A сохранил статус, но webhook не доставил и связи с брокером уже не имеет. Довести должен B."""
    broker_proxy, url = proxy
    webhook.statuses = [500, 200]
    payment_id = await new_payment()
    # пока A ждёт шлюз, B должен успеть запуститься, в том числе на загруженной машине
    first = await start_consumer(
        RABBITMQ_URL=url, GATEWAY_DELAY_MIN_SECONDS="10", GATEWAY_DELAY_MAX_SECONDS="10"
    )
    await rabbit.publish(message(payment_id))
    await first.wait_log("payment.processing_started")
    second = await start_consumer(GATEWAY_DELAY_MIN_SECONDS="11", GATEWAY_DELAY_MAX_SECONDS="11")

    broker_proxy.lose_client_silently()
    await second.wait_log("payment.processing_started")
    await first.wait_log("payment.webhook_failed")
    await second.wait_log("payment.taken_over")

    await eventually(delivered, "webhook доставил второй consumer", timeout=5)
    assert len(webhook.requests) == 2
    assert await rabbit.depth("payments.dlq") == 0
    await first.kill()


async def test_sigterm_lets_consumer_finish_current_payment(webhook, rabbit, new_payment, start_consumer):
    payment_id = await new_payment()
    consumer = await start_consumer(GATEWAY_DELAY_MIN_SECONDS="1", GATEWAY_DELAY_MAX_SECONDS="1")
    await rabbit.publish(message(payment_id))
    await consumer.wait_log("payment.processing_started")

    assert await consumer.terminate() == 0

    assert await delivered()
    assert await rabbit.depth("payments.new") == 0


async def test_dlq_never_drops_messages_returned_to_it(rabbit, fast_settings):
    # у quorum-очереди без явного лимита RabbitMQ 4 удаляет сообщение после 20 возвратов
    broker = make_broker(fast_settings)
    await broker.connect()
    await declare_topology(broker, build_topology(fast_settings))
    await broker.stop()
    await rabbit.channel.default_exchange.publish(aio_pika.Message(b"broken"), routing_key="payments.dlq")
    dlq = await rabbit.channel.get_queue("payments.dlq", ensure=False)

    for _ in range(30):
        returned = await eventually(lambda: dlq.get(fail=False), "сообщение всё ещё в DLQ", timeout=3)
        await returned.reject(requeue=True)

    assert (await rabbit.wait_for("payments.dlq")).body == b"broken"
