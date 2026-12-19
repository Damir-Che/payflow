from __future__ import annotations

import json
import uuid
from contextlib import asynccontextmanager
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
import structlog
from sqlalchemy import text

from app.core.config import get_settings
from app.core.db import get_engine
from app.core.uow import sql_unit_of_work
from app.domain.payment import Currency, NewPayment
from app.repositories.outbox import SqlOutboxRepository
from app.services import create_payment as create_payment_module
from app.services.create_payment import PaymentRequest, create_payment, request_fingerprint
from app.services.ports import UnitOfWork
from tests.conftest import create_payment_via_api, fetch_one, payment_body, scalar


async def test_accepts_payment_and_records_it_as_pending(client):
    response = await client.post("/api/v1/payments", json=payment_body(), headers={"Idempotency-Key": "k1"})

    assert response.status_code == 202, response.text
    body = response.json()
    assert body["status"] == "pending"
    assert "payment_id" in body and "created_at" in body

    row = await fetch_one("SELECT amount, currency, status, metadata, webhook_url FROM payments")
    assert str(row.amount) == "1500.00"
    assert row.currency == "RUB"
    assert row.status == "pending"
    assert row.metadata == {"order_id": 1042}
    assert row.webhook_url == "http://client.example/webhook"


async def test_webhook_url_is_stored_as_sent(client):
    created = await create_payment_via_api(client, "k1", webhook_url="http://client.example")

    response = await client.get(f"/api/v1/payments/{created['payment_id']}")

    assert response.json()["webhook_url"] == "http://client.example"


async def test_amount_is_kept_exact(client):
    await create_payment_via_api(client, "s", amount="0.10")
    await create_payment_via_api(client, "n", amount=19.99)

    amounts = await fetch_one("SELECT array_agg(amount::text ORDER BY amount) AS a FROM payments")
    assert amounts.a == ["0.10", "19.99"]


async def test_get_returns_full_details(client):
    created = await create_payment_via_api(client, "k1")

    response = await client.get(f"/api/v1/payments/{created['payment_id']}")

    assert response.status_code == 200
    details = response.json()
    assert details["payment_id"] == created["payment_id"]
    assert details["amount"] == "1500.00"
    assert details["currency"] == "RUB"
    assert details["description"] == "Заказ #1042"
    assert details["metadata"] == {"order_id": 1042}
    assert details["idempotency_key"] == "k1"
    assert details["status"] == "pending"
    assert details["processed_at"] is None
    assert details["webhook_delivered_at"] is None
    assert details["failure_reason"] is None
    assert details["webhook_attempts"] == 0
    assert details["webhook_last_error"] is None


async def test_get_shows_why_webhook_is_not_delivered(client):
    created = await create_payment_via_api(client, "k1")
    async with sql_unit_of_work() as uow:
        for error in ("ConnectError: нет связи", "получатель ответил 503"):
            await uow.payments.record_webhook_failure(uuid.UUID(created["payment_id"]), error)

    details = (await client.get(f"/api/v1/payments/{created['payment_id']}")).json()

    assert details["webhook_attempts"] == 2
    assert details["webhook_last_error"] == "получатель ответил 503"
    assert details["webhook_delivered_at"] is None


@pytest.mark.parametrize("payment_id", ["00000000-0000-0000-0000-000000000000", "not-a-uuid", "42"])
async def test_get_unknown_payment_is_404(client, payment_id):
    response = await client.get(f"/api/v1/payments/{payment_id}")

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "payment_not_found"


@pytest.mark.parametrize(
    ("override", "field"),
    [
        ({"amount": "0"}, "amount"),
        ({"amount": "-5"}, "amount"),
        ({"amount": "1.005"}, "amount"),
        ({"amount": "abc"}, "amount"),
        ({"amount": "99999999999999.99"}, "amount"),
        ({"amount": "1_000.00"}, "amount"),
        ({"amount": "１５"}, "amount"),
        ({"amount": "1e3"}, "amount"),
        ({"currency": "GBP"}, "currency"),
        ({"webhook_url": "not a url"}, "webhook_url"),
        ({"webhook_url": "ftp://host/x"}, "webhook_url"),
        ({"webhook_url": "http://localhost:9000/hook"}, "webhook_url"),
        ({"webhook_url": "http://127.0.0.1/hook"}, "webhook_url"),
        ({"webhook_url": "http://10.0.0.5/hook"}, "webhook_url"),
        ({"webhook_url": "http://169.254.169.254/latest/meta-data"}, "webhook_url"),
        ({"webhook_url": "http://localhost./hook"}, "webhook_url"),
        ({"webhook_url": "http://[::1]/hook"}, "webhook_url"),
        ({"webhook_url": "http://[::ffff:127.0.0.1]/hook"}, "webhook_url"),
        ({"webhook_url": "http://[::ffff:8.8.8.8]/hook"}, "webhook_url"),
        ({"webhook_url": "http://[64:ff9b::7f00:1]/hook"}, "webhook_url"),
        ({"webhook_url": "http://[2002:7f00:1::]/hook"}, "webhook_url"),
        ({"webhook_url": "http://[fec0::1]/hook"}, "webhook_url"),
        ({"webhook_url": "http://100.64.0.1/hook"}, "webhook_url"),
        ({"webhook_url": "http://224.0.0.1/hook"}, "webhook_url"),
        ({"webhook_url": "http://127.1/hook"}, "webhook_url"),
        ({"webhook_url": "http://0x7f000001/hook"}, "webhook_url"),
        ({"webhook_url": "http://foo.LOCALHOST/hook"}, "webhook_url"),
        ({"webhook_url": "http://user@127.0.0.1/hook"}, "webhook_url"),
        # Pydantic видит здесь example.com, а httpx - то, что после @
        ({"webhook_url": "http://example.com\\@127.0.0.1/hook"}, "webhook_url"),
        ({"webhook_url": "http://example.com:80\\@10.0.0.1/hook"}, "webhook_url"),
        ({"webhook_url": " http://client.example/hook"}, "webhook_url"),
        ({"webhook_url": "http://client.example/a b"}, "webhook_url"),
        ({"webhook_url": "http://client.example/a\tb"}, "webhook_url"),
        ({"webhook_url": "http://client.example/a\x7fb"}, "webhook_url"),
        ({"webhook_url": "http://client.example:99999/hook"}, "webhook_url"),
        # Pydantic такой хост принимает, а httpx отправить не сможет
        ({"webhook_url": "http://☃.example/hook"}, "webhook_url"),
        ({"webhook_url": "http://client.example/\0"}, "webhook_url"),
        ({"metadata": {"nested": [{"key": "a\0b"}]}}, "metadata"),
        ({"metadata": {"a\0b": 1}}, "metadata"),
        ({"description": "a\0b"}, "description"),
        ({"metadata": ["list"]}, "metadata"),
        ({"metadata": {"blob": "x" * 20_000}}, "metadata"),
        ({"description": "d" * 1_001}, "description"),
        ({"unexpected": 1}, "unexpected"),
    ],
)
async def test_invalid_body_is_422_with_field_names(client, override, field):
    response = await client.post(
        "/api/v1/payments", json=payment_body(**override), headers={"Idempotency-Key": "k"}
    )

    assert response.status_code == 422, response.text
    error = response.json()["error"]
    assert error["code"] == "validation_failed"
    assert field in error["fields"]
    assert await scalar("SELECT count(*) FROM payments") == 0


async def test_nan_in_metadata_is_422(client):
    # в JSON такого числа нет, но парсер Python его принимает
    response = await client.post(
        "/api/v1/payments",
        content=json.dumps(payment_body(metadata={"a": float("nan")})),
        headers={"Idempotency-Key": "k", "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    assert list(response.json()["error"]["fields"]) == ["metadata"]


@pytest.mark.parametrize(
    "url",
    [
        "http://webhook-sink:9000/webhook",
        "https://user:secret@client.example:8443/hook?token=a%20b#part",
        "http://8.8.8.8/hook",
        "http://[2606:4700::1111]/hook",
        "http://клиент.рф/hook",
        "http://localhost.example/hook",
    ],
)
async def test_external_webhook_url_is_accepted_and_kept_verbatim(client, url):
    await create_payment_via_api(client, "k1", webhook_url=url)

    assert await scalar("SELECT webhook_url FROM payments") == url


def nested_metadata(levels: int) -> str:
    return '{"a":' * levels + "1" + "}" * levels


async def post_raw(client, content):
    return await client.post(
        "/api/v1/payments",
        content=content,
        headers={"Idempotency-Key": "k", "Content-Type": "application/json"},
    )


@pytest.mark.parametrize(("levels", "status_code"), [(32, 202), (33, 422), (600, 422), (2_000, 422)])
async def test_metadata_nesting_is_limited(client, levels, status_code):
    body = json.dumps(payment_body(metadata="@")).replace('"@"', nested_metadata(levels))

    response = await post_raw(client, body)

    assert response.status_code == status_code, response.text
    if status_code == 422:
        assert list(response.json()["error"]["fields"]) == ["metadata"]


@pytest.mark.parametrize(
    "body", ["[" * 200_000, '{"a":' * 40_000, nested_metadata(40_000)], ids=["list", "unclosed", "object"]
)
async def test_absurdly_nested_body_is_a_client_error(client, body):
    response = await post_raw(client, body)

    # до наших проверок не доходит: сдаётся сам парсер JSON
    assert response.status_code == 400, response.text
    assert response.json()["error"]["code"] == "malformed_body"


async def test_missing_required_fields_are_listed(client):
    response = await client.post("/api/v1/payments", json={}, headers={"Idempotency-Key": "k"})

    assert response.status_code == 422
    assert set(response.json()["error"]["fields"]) == {"amount", "currency", "webhook_url"}


async def test_malformed_json_is_422_and_points_at_body(client):
    response = await client.post(
        "/api/v1/payments",
        content=b"{not json",
        headers={"Idempotency-Key": "k", "Content-Type": "application/json"},
    )

    assert response.status_code == 422
    error = response.json()["error"]
    assert error["code"] == "validation_failed"
    assert list(error["fields"]) == ["body"]


async def test_oversized_body_is_413(client):
    huge = payment_body(description="x" * 300_000)
    response = await client.post("/api/v1/payments", json=huge, headers={"Idempotency-Key": "k"})

    assert response.status_code == 413
    assert response.json()["error"]["code"] == "body_too_large"


async def test_oversized_chunked_body_is_413_without_reading_it_all(client):
    chunk = b"x" * 64 * 1024
    sent = 0

    async def endless_body():
        nonlocal sent
        for _ in range(1_000):
            sent += len(chunk)
            yield chunk

    response = await client.post(
        "/api/v1/payments",
        content=endless_body(),
        headers={"Idempotency-Key": "k", "X-API-Key": "wrong", "X-Request-Id": "trace-1"},
    )

    assert response.status_code == 413, response.text
    assert response.json()["error"]["code"] == "body_too_large"
    assert response.headers["X-Request-Id"] == "trace-1"
    assert sent <= get_settings().max_body_bytes + len(chunk)


async def test_chunked_body_within_limit_is_accepted(client):
    encoded = json.dumps(payment_body()).encode()

    async def chunks():
        yield encoded[:20]
        yield encoded[20:]

    response = await post_raw(client, chunks())

    assert response.status_code == 202, response.text


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "wrong"}, {"X-API-Key": ""}])
async def test_every_endpoint_requires_api_key(client, headers):
    client.headers.pop("X-API-Key")

    post = await client.post(
        "/api/v1/payments", json=payment_body(), headers={"Idempotency-Key": "k", **headers}
    )
    get = await client.get("/api/v1/payments/00000000-0000-0000-0000-000000000000", headers=headers)
    health = await client.get("/health", headers=headers)

    for response in (post, get, health):
        assert response.status_code == 401, response.text
        assert response.json()["error"]["code"] == "unauthorized"
    assert await scalar("SELECT count(*) FROM payments") == 0


async def test_openapi_describes_required_header_and_errors(client):
    schema = (await client.get("/openapi.json")).json()
    post = schema["paths"]["/api/v1/payments"]["post"]

    [header] = post["parameters"]
    assert (header["name"], header["in"], header["required"]) == ("Idempotency-Key", "header", True)
    assert header["schema"]["pattern"] == "^[A-Za-z0-9_.:-]{1,128}$"
    for status_code in ("400", "401", "409", "413", "422"):
        body = post["responses"][status_code]["content"]["application/json"]["schema"]
        assert body == {"$ref": "#/components/schemas/ErrorResponse"}
    # GET на любой неверный id отвечает 404
    assert "422" not in schema["paths"]["/api/v1/payments/{payment_id}"]["get"]["responses"]


async def test_header_problem_is_reported_before_body_problems(client):
    response = await client.post("/api/v1/payments", json={})

    assert response.status_code == 400
    assert response.json()["error"]["code"] == "idempotency_key_missing"


async def test_unknown_path_uses_same_error_envelope(client):
    response = await client.get("/api/v1/nothing")

    assert response.status_code == 404
    assert response.json() == {"error": {"code": "not_found", "message": "Not Found"}}


async def test_unexpected_failure_is_500_in_same_envelope_with_request_id(client, monkeypatch):
    from app.api.routers import payments as payments_router

    async def broken(*_args, **_kwargs):
        raise RuntimeError("база взорвалась")

    monkeypatch.setattr(payments_router, "create_payment", broken)

    response = await client.post("/api/v1/payments", json=payment_body(), headers={"Idempotency-Key": "k"})

    assert response.status_code == 500
    assert response.json() == {"error": {"code": "internal_error", "message": "внутренняя ошибка сервиса"}}
    assert response.headers["X-Request-Id"]
    assert await scalar("SELECT count(*) FROM payments") == 0


async def test_database_error_does_not_put_request_data_in_logs(client, monkeypatch, caplog):
    monkeypatch.setattr(get_settings(), "lock_timeout_ms", 100)
    body = payment_body(
        description="секретное-описание",
        metadata={"email": "ivan@example.com"},
        webhook_url="http://user:hunter2@client.example/hook",
    )

    async with sql_unit_of_work() as uow:
        # ключ занят незавершённой транзакцией: INSERT из запроса ждёт её и падает по lock_timeout
        await uow.payments.add_if_absent(
            NewPayment(
                id=uuid.uuid4(),
                amount=Decimal("1.00"),
                currency=Currency.RUB,
                description="",
                metadata={},
                webhook_url="http://client.example",
                idempotency_key="k",
                request_hash="hash",
            )
        )
        response = await client.post("/api/v1/payments", json=body, headers={"Idempotency-Key": "k"})

    assert response.status_code == 500
    assert "lock timeout" in caplog.text
    for secret in ("секретное-описание", "ivan@example.com", "hunter2"):
        assert secret not in caplog.text


async def test_constraint_violation_does_not_put_the_row_in_logs(client, monkeypatch, caplog):
    async def break_constraint(self, **_kwargs):
        await self.session.execute(text("UPDATE payments SET amount = 0"))

    monkeypatch.setattr(SqlOutboxRepository, "add", break_constraint)
    body = payment_body(
        description="первая строка\nсекретная-строка",
        metadata={"email": "ivan@example.com"},
        webhook_url="http://user:hunter2@client.example/hook",
    )

    response = await client.post("/api/v1/payments", json=body, headers={"Idempotency-Key": "k"})

    assert response.status_code == 500
    assert "ck_payments_amount_positive" in caplog.text
    for secret in ("Failing row", "секретная-строка", "ivan@example.com", "hunter2"):
        assert secret not in caplog.text


async def test_health_is_503_when_database_is_down(client, monkeypatch, caplog):
    from app.api.routers import health as health_router

    def no_database():
        raise ConnectionError("нет базы")

    monkeypatch.setattr(health_router, "session_scope", no_database)

    response = await client.get("/health")

    assert response.status_code == 503
    assert response.json() == {"error": {"code": "database_unavailable", "message": "база недоступна"}}
    assert "health.database_unavailable" in caplog.text
    assert "нет базы" in caplog.text


async def test_health_reports_ok_and_request_id(client):
    response = await client.get("/health", headers={"X-Request-Id": "trace-1"})

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert response.headers["X-Request-Id"] == "trace-1"


REQUEST = PaymentRequest(
    amount=Decimal("1500.00"),
    currency=Currency.RUB,
    description="Заказ #1042",
    metadata={"order_id": 1042},
    webhook_url="http://client.example/webhook",
)


@pytest.fixture
def logs(monkeypatch):
    capture = structlog.testing.LogCapture()
    logger = structlog.wrap_logger(None, processors=[capture], wrapper_class=structlog.BoundLogger)
    monkeypatch.setattr(create_payment_module, "log", logger)
    return capture.entries


async def test_payment_and_event_are_logged_with_their_ids(logs):
    first = await create_payment(sql_unit_of_work, REQUEST, "k1")
    await create_payment(sql_unit_of_work, REQUEST, "k1")

    event = await fetch_one("SELECT id, event_type, payload FROM outbox")
    assert event.event_type == "payment.created"
    assert event.payload == {"payment_id": str(first.payment.id)}
    assert [(e["event"], e["payment_id"], e["event_id"]) for e in logs] == [
        ("payment.created", str(first.payment.id), event.id),
        ("outbox.event_created", str(first.payment.id), event.id),
    ]


async def test_outbox_failure_rolls_the_payment_back(client, monkeypatch, logs):
    async def broken_add(self, **_kwargs):
        # платёж к этому моменту уже вставлен в той же транзакции
        assert await self.session.scalar(text("SELECT count(*) FROM payments")) == 1
        raise RuntimeError("outbox недоступен")

    with monkeypatch.context() as patch:
        patch.setattr(SqlOutboxRepository, "add", broken_add)
        response = await client.post(
            "/api/v1/payments", json=payment_body(), headers={"Idempotency-Key": "k1"}
        )
    assert response.status_code == 500
    assert await scalar("SELECT count(*) FROM payments") == 0
    assert logs == []

    # ключ не сгорел: повтор клиента создаёт платёж
    await create_payment_via_api(client, "k1")
    assert await scalar("SELECT count(*) FROM outbox") == 1


async def test_nothing_is_logged_when_commit_fails(logs):
    @asynccontextmanager
    async def commit_fails():
        async with sql_unit_of_work() as uow:
            yield uow
            raise ConnectionError("соединение оборвалось на commit")

    with pytest.raises(ConnectionError):
        await create_payment(commit_fails, REQUEST, "k1")

    assert logs == []
    assert await scalar("SELECT count(*) FROM payments") == 0


async def test_payment_missing_after_key_conflict_is_an_error_not_a_new_payment():
    payments = AsyncMock()
    payments.add_if_absent.return_value = None
    payments.get_by_idempotency_key.return_value = None
    outbox = AsyncMock()

    @asynccontextmanager
    async def uow_factory():
        yield UnitOfWork(payments=payments, outbox=outbox)

    with pytest.raises(RuntimeError, match="исчез"):
        await create_payment(uow_factory, REQUEST, "k1")
    outbox.add.assert_not_awaited()


def test_fingerprint_is_stable_between_releases():
    # отпечатки лежат в базе: сменится алгоритм - повторы старых запросов станут 409
    assert request_fingerprint(REQUEST) == "e353ccac631a416ef33eef87e94fc4192921f28a03dbeb6379d281c55537b426"


async def test_database_pool_is_closed_on_shutdown():
    from app.main import app

    async with app.router.lifespan_context(app):
        engine = get_engine()
        assert await scalar("SELECT 1") == 1

    assert get_engine() is not engine
