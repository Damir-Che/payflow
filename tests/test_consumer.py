from __future__ import annotations

import asyncio
import json
import logging
import uuid

import httpx
import pytest
import structlog
from faststream.rabbit import TestRabbitBroker
from sqlalchemy.exc import DBAPIError

from app.broker.topology import NEW_QUEUE, PAYMENTS_EXCHANGE
from app.consumer import main as consumer
from app.core.uow import sql_unit_of_work
from app.services.ports import GatewayUnavailableError
from app.services.process_payment import ProcessingDeps
from tests.conftest import FakeGateway, WebhookReceiver, create_payment_via_api, execute, fetch_one, scalar

RETRY_1S, RETRY_2S = consumer.retry_publishers


@pytest.fixture
async def running_consumer():
    async with TestRabbitBroker(consumer.broker) as broker:
        for publisher in (*consumer.retry_publishers, consumer.dlq_publisher):
            publisher.mock.reset_mock()
        yield broker


def use(gateway: FakeGateway, receiver: WebhookReceiver) -> None:
    deps = ProcessingDeps(uow_factory=sql_unit_of_work, gateway=gateway, webhooks=receiver.sender())
    consumer.broker.context.set_global("deps", deps)


async def deliver(broker, payment_id: str, attempt: int = 1, *, crashed: int = 0) -> None:
    """crashed - сколько прошлых доставок оборвалось, как это показывает quorum-очередь."""
    await broker.publish(
        {"payment_id": payment_id, "attempt": attempt},
        queue=NEW_QUEUE,
        exchange=PAYMENTS_EXCHANGE,
        headers={"x-delivery-count": crashed} if crashed else None,
        message_id="77",
    )


@pytest.fixture
def logs(monkeypatch) -> list[dict]:
    # capture_logs не видит логгеры, закешированные после configure_logging
    capture = structlog.testing.LogCapture()
    logger = structlog.wrap_logger(
        None,
        processors=[structlog.contextvars.merge_contextvars, capture],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )
    monkeypatch.setattr(consumer, "log", logger)
    monkeypatch.setattr("app.services.process_payment.log", logger)
    return capture.entries


def sent_to(publisher) -> dict | None:
    if not publisher.mock.called:
        return None
    publisher.mock.assert_called_once()
    return publisher.mock.call_args.args[0]


async def test_success_updates_status_and_delivers_webhook(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    gateway, receiver = FakeGateway(succeeded=True), WebhookReceiver(200)
    use(gateway, receiver)

    await deliver(running_consumer, created["payment_id"])

    row = await fetch_one("SELECT status, processed_at, webhook_delivered_at, failure_reason FROM payments")
    assert row.status == "succeeded"
    assert row.processed_at is not None
    assert row.webhook_delivered_at is not None
    assert row.failure_reason is None

    assert gateway.calls == [uuid.UUID(created["payment_id"])]
    assert len(receiver.requests) == 1
    request = receiver.requests[0]
    assert str(request.url) == "http://client.example/webhook"
    assert request.headers["X-Payment-Id"] == created["payment_id"]
    assert request.headers["X-Attempt"] == "1"
    payload = json.loads(request.content)
    assert payload["event"] == "payment.processed"
    assert payload["status"] == "succeeded"
    assert payload["amount"] == "1500.00"
    assert payload["metadata"] == {"order_id": 1042}
    assert payload["processed_at"] is not None

    assert sent_to(consumer.dlq_publisher) is None
    assert all(sent_to(p) is None for p in consumer.retry_publishers)


async def test_gateway_decline_is_failed_status_not_retry(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    receiver = WebhookReceiver(200)
    use(FakeGateway(succeeded=False), receiver)

    await deliver(running_consumer, created["payment_id"])

    row = await fetch_one("SELECT status, failure_reason, webhook_delivered_at FROM payments")
    assert row.status == "failed"
    assert row.failure_reason == "declined by gateway"
    assert row.webhook_delivered_at is not None
    assert json.loads(receiver.requests[0].content)["status"] == "failed"
    assert all(sent_to(p) is None for p in consumer.retry_publishers)
    assert sent_to(consumer.dlq_publisher) is None


async def test_webhook_failure_schedules_retry_without_recharging(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    gateway = FakeGateway(succeeded=True)
    use(gateway, WebhookReceiver(500))

    await deliver(running_consumer, created["payment_id"], attempt=1)

    row = await fetch_one("SELECT status, webhook_delivered_at FROM payments")
    assert row.status == "succeeded"
    assert row.webhook_delivered_at is None

    retry = sent_to(RETRY_1S)
    assert retry["payment_id"] == created["payment_id"]
    assert retry["attempt"] == 2
    assert "500" in retry["last_error"]
    assert sent_to(RETRY_2S) is None
    assert sent_to(consumer.dlq_publisher) is None

    # вторая попытка: шлюз не трогаем, только webhook
    receiver = WebhookReceiver(200)
    use(gateway, receiver)
    await deliver(running_consumer, created["payment_id"], attempt=2)

    assert len(gateway.calls) == 1
    assert receiver.requests[0].headers["X-Attempt"] == "2"
    assert (await fetch_one("SELECT webhook_delivered_at FROM payments")).webhook_delivered_at is not None


async def test_second_attempt_failure_goes_to_longer_delay(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(succeeded=True), WebhookReceiver(0))

    await deliver(running_consumer, created["payment_id"], attempt=2)

    assert sent_to(RETRY_1S) is None
    retry = sent_to(RETRY_2S)
    assert retry["attempt"] == 3
    assert "ConnectError" in retry["last_error"]


async def test_last_attempt_failure_goes_to_dlq(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(succeeded=True), WebhookReceiver(503))

    await deliver(running_consumer, created["payment_id"], attempt=3)

    dead = sent_to(consumer.dlq_publisher)
    assert dead["payment_id"] == created["payment_id"]
    assert dead["attempt"] == 3
    assert "503" in dead["last_error"]
    assert all(sent_to(p) is None for p in consumer.retry_publishers)
    row = await fetch_one("SELECT status, webhook_delivered_at FROM payments")
    assert (row.status, row.webhook_delivered_at) == ("succeeded", None)


async def test_gateway_outage_is_retried_and_payment_stays_pending(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    receiver = WebhookReceiver(200)
    use(FakeGateway(error=GatewayUnavailableError("timeout")), receiver)

    await deliver(running_consumer, created["payment_id"])

    assert (await fetch_one("SELECT status FROM payments")).status == "pending"
    assert receiver.requests == []
    retry = sent_to(RETRY_1S)
    assert retry["attempt"] == 2
    assert "GatewayUnavailableError" in retry["last_error"]


async def test_gateway_outage_on_last_attempt_goes_to_dlq_with_pending_payment(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(error=GatewayUnavailableError("timeout")), WebhookReceiver(200))

    await deliver(running_consumer, created["payment_id"], attempt=3)

    assert (await fetch_one("SELECT status FROM payments")).status == "pending"
    dead = sent_to(consumer.dlq_publisher)
    assert dead["attempt"] == 3
    assert "GatewayUnavailableError" in dead["last_error"]


async def test_webhook_timeout_is_a_delivery_error(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(succeeded=True), WebhookReceiver(error=httpx.ReadTimeout("slow receiver")))

    await deliver(running_consumer, created["payment_id"])

    retry = sent_to(RETRY_1S)
    assert "ReadTimeout" in retry["last_error"]
    assert (await fetch_one("SELECT webhook_delivered_at FROM payments")).webhook_delivered_at is None


async def test_duplicate_message_does_not_repeat_finished_stages(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    gateway, receiver = FakeGateway(succeeded=True), WebhookReceiver(200)
    use(gateway, receiver)

    await deliver(running_consumer, created["payment_id"])
    await deliver(running_consumer, created["payment_id"])

    assert len(gateway.calls) == 1
    assert len(receiver.requests) == 1
    assert sent_to(consumer.dlq_publisher) is None


@pytest.mark.parametrize("already_notified", [False, True])
async def test_payment_taken_over_by_other_consumer(client, running_consumer, already_notified):
    # пока шлюз "думал", платёж провёл другой consumer: его результат остаётся
    created = await create_payment_via_api(client, "k1")
    gateway, receiver = FakeGateway(succeeded=True), WebhookReceiver(200)

    class RacingGateway(FakeGateway):
        async def charge(self, **kwargs):
            await execute(
                "UPDATE payments SET status = 'failed', failure_reason = 'other consumer', "
                "processed_at = now(), webhook_delivered_at = CASE WHEN :notified THEN now() END",
                notified=already_notified,
            )
            return await super().charge(**kwargs)

    use(RacingGateway(succeeded=True), receiver)
    await deliver(running_consumer, created["payment_id"])

    row = await fetch_one("SELECT status, failure_reason FROM payments")
    assert (row.status, row.failure_reason) == ("failed", "other consumer")
    assert receiver.requests == []
    assert sent_to(consumer.dlq_publisher) is None
    if already_notified:
        assert sent_to(RETRY_1S) is None
        return

    # тот consumer мог потерять своё сообщение, поэтому своё не подтверждаем, а проверяем ещё раз
    assert sent_to(RETRY_1S)["attempt"] == 2
    use(gateway, receiver)
    await deliver(running_consumer, created["payment_id"], attempt=2)
    assert gateway.calls == []
    assert json.loads(receiver.requests[0].content)["status"] == "failed"
    assert await scalar("SELECT webhook_delivered_at IS NOT NULL FROM payments")


@pytest.mark.parametrize(("attempt", "publisher"), [(1, RETRY_1S), (3, consumer.dlq_publisher)])
async def test_hanging_publish_does_not_hold_the_handler(
    client, running_consumer, monkeypatch, attempt, publisher
):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(), WebhookReceiver(500))

    async def hang(*_args, **_kwargs):
        await asyncio.Event().wait()

    monkeypatch.setattr(publisher, "publish", hang)
    monkeypatch.setattr(consumer, "PUBLISH_TIMEOUT_SECONDS", 0.05)

    # исключение наружу = сообщение не подтверждено
    async with asyncio.timeout(5) as guard:
        with pytest.raises(TimeoutError):
            await deliver(running_consumer, created["payment_id"], attempt=attempt)
    assert not guard.expired()


async def test_unknown_payment_goes_straight_to_dlq(running_consumer):
    use(FakeGateway(), WebhookReceiver(200))
    missing = str(uuid.uuid4())

    await deliver(running_consumer, missing)

    dead = sent_to(consumer.dlq_publisher)
    assert dead["payment_id"] == missing
    assert "PaymentNotFoundError" in dead["last_error"]
    assert all(sent_to(p) is None for p in consumer.retry_publishers)


async def test_permanent_webhook_error_goes_straight_to_dlq(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    receiver = WebhookReceiver(410)
    use(FakeGateway(succeeded=True), receiver)

    await deliver(running_consumer, created["payment_id"])

    dead = sent_to(consumer.dlq_publisher)
    assert dead["attempt"] == 1
    assert "410" in dead["last_error"]
    assert all(sent_to(p) is None for p in consumer.retry_publishers)
    row = await fetch_one("SELECT status, webhook_attempts, webhook_last_error FROM payments")
    assert (row.status, row.webhook_attempts) == ("succeeded", 1)
    assert "410" in row.webhook_last_error


async def test_crashed_deliveries_count_as_attempts(client, running_consumer):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(error=GatewayUnavailableError("timeout")), WebhookReceiver(200))

    await deliver(running_consumer, created["payment_id"], attempt=1, crashed=1)

    assert sent_to(RETRY_1S) is None
    assert sent_to(RETRY_2S)["attempt"] == 3


@pytest.mark.parametrize(("attempt", "crashed"), [(1, 3), (2, 2), (3, 1)])
async def test_message_that_keeps_killing_consumer_is_not_processed_again(
    client, running_consumer, attempt, crashed
):
    created = await create_payment_via_api(client, "k1")
    gateway = FakeGateway()
    use(gateway, WebhookReceiver(200))

    await deliver(running_consumer, created["payment_id"], attempt=attempt, crashed=crashed)

    assert gateway.calls == []
    dead = sent_to(consumer.dlq_publisher)
    assert dead["attempt"] == 3
    assert "обработка оборвалась" in dead["last_error"]
    assert all(sent_to(p) is None for p in consumer.retry_publishers)


async def test_invalid_message_is_rejected_and_logged(running_consumer, logs):
    gateway = FakeGateway()
    use(gateway, WebhookReceiver(200))

    with pytest.raises(Exception, match="payment_id"):  # TestRabbitBroker пробрасывает ошибку наружу
        await deliver(running_consumer, "not-a-uuid")

    assert gateway.calls == []
    assert [entry["event"] for entry in logs] == ["message.received", "message.rejected_to_dlq"]
    assert logs[1]["event_id"] == "77"
    assert "payment_id" in logs[1]["error"]


async def test_log_tells_the_whole_story(client, running_consumer, logs):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(succeeded=True), WebhookReceiver(500))
    await deliver(running_consumer, created["payment_id"], attempt=1)
    await deliver(running_consumer, created["payment_id"], attempt=3)
    use(FakeGateway(succeeded=True), WebhookReceiver(200))
    await deliver(running_consumer, created["payment_id"], attempt=1)

    # message.received TestRabbitBroker пишет и за фиктивных подписчиков retry и DLQ
    in_handler = [entry for entry in logs if entry["event"] != "message.received"]
    assert [entry["event"] for entry in in_handler] == [
        "payment.processing_started", "payment.gateway_result", "payment.webhook_failed",
        "payment.retry_scheduled",
        "payment.processing_started", "payment.webhook_failed", "payment.sent_to_dlq",
        "payment.processing_started", "payment.webhook_delivered", "payment.processing_finished",
    ]  # fmt: skip
    assert {entry["event_id"] for entry in logs} == {"77"}
    assert {entry["payment_id"] for entry in in_handler} == {created["payment_id"]}


async def test_event_id_survives_retry_and_dlq(client, running_consumer, monkeypatch):
    created = await create_payment_via_api(client, "k1")
    use(FakeGateway(succeeded=True), WebhookReceiver(500))
    sent: list[str | None] = []

    for publisher in (RETRY_1S, consumer.dlq_publisher):
        original = publisher.publish

        async def spy(*args, _original=original, **kwargs):
            sent.append(kwargs["message_id"])
            return await _original(*args, **kwargs)

        monkeypatch.setattr(publisher, "publish", spy)

    await deliver(running_consumer, created["payment_id"], attempt=1)
    await deliver(running_consumer, created["payment_id"], attempt=3)

    assert sent == ["77", "77"]


def test_long_error_is_cut_to_fit_message_headers():
    assert len(consumer.describe(ValueError("x" * 10_000))) == consumer.MAX_ERROR_LENGTH


async def test_heartbeat_beats_only_while_broker_answers(monkeypatch):
    answers = iter([True, False, True])
    beats: list[int] = []

    class Broker:
        async def ping(self, timeout):
            try:
                return next(answers)
            except StopIteration:
                raise asyncio.CancelledError from None

    monkeypatch.setattr(consumer, "beat", lambda: beats.append(1))

    with pytest.raises(asyncio.CancelledError):
        await consumer.heartbeat(Broker(), interval=0)

    assert len(beats) == 2


async def test_database_error_is_described_without_values():
    with pytest.raises(DBAPIError) as caught:
        await scalar("SELECT 1 / 0 WHERE CAST(:token AS text) <> ''", token="secret-token")

    described = consumer.describe(caught.value)

    assert "division by zero" in described
    assert "secret-token" not in described
    assert "SELECT" not in described


async def test_failing_row_from_postgres_detail_is_not_described(client):
    await create_payment_via_api(client, "k1", webhook_url="http://client.example/hook?token=secret-token")
    with pytest.raises(DBAPIError) as caught:
        await execute("UPDATE payments SET amount = -1")

    described = consumer.describe(caught.value)
    assert "ck_payments_amount_positive" in described
    assert "secret-token" not in described
