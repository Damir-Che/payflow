"""Документация: страницы, схема OpenAPI и совпадение примеров с настоящими ответами."""

from __future__ import annotations

import json
import re
from typing import Any

import httpx
import pytest

from app.api.docs import SCALAR_JS_URL, SWAGGER_UI_URL
from app.api.openapi import (
    PAYMENT_DETAILS_EXAMPLES,
    PAYMENT_REQUEST,
    PAYMENT_REQUEST_EXAMPLES,
    WEBHOOK_EXAMPLE,
)
from app.core.config import get_settings
from app.integrations.webhook import WebhookPayload
from app.main import create_app
from app.schemas.payments import PaymentDetails
from tests.conftest import API_KEY_HEADER, execute

PAYMENTS = "/api/v1/payments"
SECRET = "key-only-for-docs-test"


@pytest.fixture
async def open_page(monkeypatch):
    """Открывает страницу без ключа у приложения с нужным DOCS_PREAUTHORIZE_API_KEY."""

    async def get(path: str, *, preauthorize: bool) -> str:
        monkeypatch.setattr(get_settings(), "api_key", SECRET)
        monkeypatch.setattr(get_settings(), "docs_preauthorize_api_key", preauthorize)
        transport = httpx.ASGITransport(app=create_app())
        async with httpx.AsyncClient(transport=transport, base_url="http://pay.example:8002") as http:
            response = await http.get(path)
        assert response.status_code == 200
        return response.text

    return get


def scalar_config(page: str) -> dict[str, Any]:
    start = page.index('createApiReference("#app", ') + len('createApiReference("#app", ')
    config, _ = json.JSONDecoder().raw_decode(page[start:])
    return config


@pytest.fixture
async def schema(client) -> dict[str, Any]:
    return (await client.get("/openapi.json")).json()


def error_examples(operation: dict[str, Any]) -> dict[str, tuple[int, Any]]:
    return {
        code: (int(status), example["value"])
        for status, response in operation["responses"].items()
        if status.isdigit() and int(status) >= 400
        for code, example in response["content"]["application/json"]["examples"].items()
    }


@pytest.mark.parametrize("path", ["/docs", "/swagger"])
async def test_pages_hide_key_and_ask_for_it_by_default(open_page, path):
    page = await open_page(path, preauthorize=False)

    assert SECRET not in page
    assert (
        "Введите ключ"
        in json.loads(await open_page("/openapi.json", preauthorize=False))["info"]["description"]
    )


async def test_scalar_prefills_key_and_says_so(open_page):
    config = scalar_config(await open_page("/docs", preauthorize=True))

    assert config["authentication"]["securitySchemes"] == {"ApiKeyAuth": {"value": SECRET}}
    assert "подставлен демо-ключ" in config["content"]["info"]["description"]


async def test_swagger_prefills_key(open_page):
    page = await open_page("/swagger", preauthorize=True)

    assert f'const preauthorizedKey = "{SECRET}"' in page
    assert 'preauthorizeApiKey("ApiKeyAuth", preauthorizedKey)' in page


async def test_openapi_json_never_contains_key(open_page):
    assert SECRET not in await open_page("/openapi.json", preauthorize=True)


async def test_scalar_sends_requests_directly_and_calls_no_third_party(open_page):
    page = await open_page("/docs", preauthorize=True)
    config = scalar_config(page)

    assert "proxyUrl" not in config
    assert config["telemetry"] is False
    assert config["agent"] == {"disabled": True}
    assert config["mcp"] == {"disabled": True}
    assert config["content"]["servers"] == [{"url": "http://pay.example:8002"}]
    assert re.findall(r'(?:src|href)="(https?://[^"]+)"', page) == [SCALAR_JS_URL]


def test_cdn_versions_are_exact():
    for url in (SCALAR_JS_URL, SWAGGER_UI_URL):
        assert re.search(r"@\d+\.\d+\.\d+(/|$)", url), url


async def test_every_page_view_gets_its_own_valid_idempotency_key(open_page):
    keys = set()
    for _ in range(2):
        content = scalar_config(await open_page("/docs", preauthorize=True))["content"]
        [header] = content["paths"][PAYMENTS]["post"]["parameters"]
        key = header["example"]
        assert re.fullmatch(header["schema"]["pattern"], key)
        keys.add(key)
    assert len(keys) == 2


async def test_operations_are_named_grouped_and_protected(schema):
    operations = {
        (path, method): operation
        for path, methods in schema["paths"].items()
        for method, operation in methods.items()
    }

    assert {key: op["operationId"] for key, op in operations.items()} == {
        (PAYMENTS, "post"): "create_payment",
        (f"{PAYMENTS}/{{payment_id}}", "get"): "get_payment",
        ("/health", "get"): "get_health",
    }
    tags = {tag["name"] for tag in schema["tags"]}
    for operation in operations.values():
        assert operation["security"] == [{"ApiKeyAuth": []}]
        assert operation["summary"] and operation["description"]
        assert set(operation["tags"]) <= tags
    scheme = schema["components"]["securitySchemes"]["ApiKeyAuth"]
    assert (scheme["type"], scheme["in"], scheme["name"]) == ("apiKey", "header", "X-API-Key")


async def test_documented_status_codes(schema):
    documented = {
        path: set(operation["responses"])
        for path, methods in schema["paths"].items()
        for operation in methods.values()
    }

    assert documented == {
        PAYMENTS: {"202", "400", "401", "409", "413", "422", "500"},
        # 422 нет: на любой неверный id ответ 404
        f"{PAYMENTS}/{{payment_id}}": {"200", "401", "404", "500", "default"},
        "/health": {"200", "401", "503"},
    }


@pytest.mark.parametrize("name", PAYMENT_REQUEST_EXAMPLES)
async def test_request_examples_are_accepted(client, schema, name):
    body = schema["paths"][PAYMENTS]["post"]["requestBody"]["content"]["application/json"]
    example = body["examples"][name]["value"]

    response = await client.post(PAYMENTS, json=example, headers={"Idempotency-Key": "order-1042"})

    assert response.status_code == 202
    accepted = schema["paths"][PAYMENTS]["post"]["responses"]["202"]["content"]["application/json"]["example"]
    assert response.json().keys() == accepted.keys()


async def test_payment_examples_have_real_shape(client, schema):
    created = await client.post(PAYMENTS, json=PAYMENT_REQUEST, headers={"Idempotency-Key": "order-1042"})
    real = (await client.get(f"{PAYMENTS}/{created.json()['payment_id']}")).json()

    ok = schema["paths"][f"{PAYMENTS}/{{payment_id}}"]["get"]["responses"]["200"]
    examples = ok["content"]["application/json"]["examples"]

    assert examples == PAYMENT_DETAILS_EXAMPLES
    for example in examples.values():
        # поля со значением null тоже на месте
        assert example["value"].keys() == real.keys()
        PaymentDetails.model_validate({**example["value"], "id": example["value"]["payment_id"]})
    changing = {"payment_id", "created_at"}
    pending = examples["pending"]["value"]
    assert {k: v for k, v in real.items() if k not in changing} == {
        k: v for k, v in pending.items() if k not in changing
    }


async def test_webhook_example_matches_payload(schema):
    body = schema["webhooks"]["payment.processed"]["post"]["requestBody"]["content"]["application/json"]

    assert body["example"] == WEBHOOK_EXAMPLE
    assert WebhookPayload.model_validate(WEBHOOK_EXAMPLE).model_dump(mode="json") == WEBHOOK_EXAMPLE


async def test_error_examples_match_real_responses(client, schema, monkeypatch):
    post = error_examples(schema["paths"][PAYMENTS]["post"])
    get = error_examples(schema["paths"][f"{PAYMENTS}/{{payment_id}}"]["get"])
    health = error_examples(schema["paths"]["/health"]["get"])
    payment_id = PAYMENT_DETAILS_EXAMPLES["pending"]["value"]["payment_id"]
    key = {"Idempotency-Key": "order-1042"}
    json_type = {"Content-Type": "application/json"}

    await client.post(PAYMENTS, json=PAYMENT_REQUEST, headers=key)
    real = {
        "idempotency_key_missing": await client.post(PAYMENTS, json=PAYMENT_REQUEST),
        "idempotency_key_invalid": await client.post(
            PAYMENTS, json=PAYMENT_REQUEST, headers={"Idempotency-Key": "a b"}
        ),
        "malformed_body": await client.post(PAYMENTS, content=b'{"a": "\xff"}', headers=key | json_type),
        "unauthorized": await client.post(PAYMENTS, json=PAYMENT_REQUEST, headers=key | {"X-API-Key": "no"}),
        "idempotency_conflict": await client.post(
            PAYMENTS, json=PAYMENT_REQUEST | {"amount": "1.00"}, headers=key
        ),
        "body_too_large": await client.post(PAYMENTS, content=b"x" * 300_000, headers=key | json_type),
        "validation_failed": await client.post(
            PAYMENTS, json=PAYMENT_REQUEST | {"amount": "-5", "currency": "GBP"}, headers=key
        ),
    }
    missing = await client.get(f"{PAYMENTS}/{payment_id}")

    assert post.keys() == real.keys() | {"internal_error"}
    for code, response in real.items():
        assert (response.status_code, response.json()) == post[code]
    assert (missing.status_code, missing.json()) == get["payment_not_found"]
    assert get["unauthorized"] == health["unauthorized"] == post["unauthorized"]

    # база "сломалась": 500 у платежа, 503 у /health
    await execute("ALTER TABLE payments RENAME TO payments_away")
    try:
        broken = await client.get(f"{PAYMENTS}/{payment_id}")
    finally:
        await execute("ALTER TABLE payments_away RENAME TO payments")
    assert (broken.status_code, broken.json()) == get["internal_error"] == post["internal_error"]

    def no_database():
        raise OSError("нет базы")

    monkeypatch.setattr("app.api.routers.health.session_scope", no_database)
    down = await client.get("/health", headers=API_KEY_HEADER)
    assert (down.status_code, down.json()) == health["database_unavailable"]
