"""Тексты и примеры для OpenAPI. На поведение API не влияют.

Примеры описывают один и тот же платёж; что они совпадают с настоящими ответами, проверяет tests/test_docs.py.
"""

from __future__ import annotations

import copy
import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Body, FastAPI, Header, Response, status
from fastapi.openapi.models import Example

from app.api.errors import IDEMPOTENCY_KEY_HEADER
from app.integrations.webhook import WebhookPayload
from app.schemas.payments import ErrorResponse

_DESCRIPTION = """
Payflow принимает платежи и обрабатывает их асинхронно: сразу отвечает `202`, проводит платёж
через шлюз (эмуляция) и присылает результат на ваш `webhook_url`.

## Авторизация

{authorization}

## Быстрый старт

1. **Создайте платёж**: `POST /api/v1/payments`. В ответе будут `payment_id` и статус `pending`.
2. **Подождите 2-5 секунд**, пока отвечает шлюз.
3. **Получите результат**: `GET /api/v1/payments/{{payment_id}}`. Статус станет `succeeded` или,
   примерно в 10% случаев, `failed`.

## Webhook

Тот же результат приходит `POST`-запросом на `webhook_url`. В примерах указан демонстрационный
приёмник: полученное видно на порту 9000 этого же хоста, `/received`.

## Ошибки

Формат один: `{{"error": {{"code": "...", "message": "..."}}}}`. Опирайтесь на `code`, текст `message`
может измениться. Коды перечислены у каждого метода. Общие для всех: `404 not_found`, если нет такого
пути, и `405 method_not_allowed`.
"""

_KEY_REQUIRED = (
    "Авторизация через `X-API-Key` обязательна. Введите ключ один раз в блоке авторизации, "
    "он подставится во все запросы."
)
_KEY_PREFILLED = (
    "Авторизация через `X-API-Key` обязательна. Здесь подставлен демо-ключ, "
    "чтобы можно было сразу отправлять запросы."
)


def api_description(*, key_prefilled: bool) -> str:
    return _DESCRIPTION.format(authorization=_KEY_PREFILLED if key_prefilled else _KEY_REQUIRED)


TAGS = [
    {"name": "Платежи", "description": "Создание платежа и получение результата."},
    {"name": "Служебное", "description": "Состояние сервиса."},
]

PAYMENT_ID = "387f3d06-e0a9-417a-8b01-e0692283517b"
IDEMPOTENCY_KEY = "order-1042"
CREATED_AT = "2026-12-18T14:08:42.209374Z"
PROCESSED_AT = "2026-12-18T14:08:45.731902Z"
DELIVERED_AT = "2026-12-18T14:08:45.768415Z"

PAYMENT_REQUEST: dict[str, Any] = {
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Заказ #1042",
    "metadata": {"order_id": 1042},
    "webhook_url": "http://webhook-sink:9000/webhook",
}
PAYMENT_REQUEST_EXAMPLES: dict[str, Example] = {
    "webhook_accepted": {"summary": "Webhook принят", "value": PAYMENT_REQUEST},
    "webhook_failing": {
        "summary": "Webhook отвечает 500",
        "description": "Три попытки доставки, затем DLQ. Нужен новый `Idempotency-Key`.",
        "value": PAYMENT_REQUEST | {"webhook_url": "http://webhook-sink:9000/fail"},
    },
}

PAYMENT_ACCEPTED = {"payment_id": PAYMENT_ID, "status": "pending", "created_at": CREATED_AT}

_PENDING: dict[str, Any] = {
    "payment_id": PAYMENT_ID,
    **PAYMENT_REQUEST,
    "status": "pending",
    "idempotency_key": IDEMPOTENCY_KEY,
    "failure_reason": None,
    "created_at": CREATED_AT,
    "processed_at": None,
    "webhook_delivered_at": None,
    "webhook_attempts": 0,
    "webhook_last_error": None,
}
_SUCCEEDED = _PENDING | {
    "status": "succeeded",
    "processed_at": PROCESSED_AT,
    "webhook_delivered_at": DELIVERED_AT,
    "webhook_attempts": 1,
}
PAYMENT_DETAILS_EXAMPLES: dict[str, Example] = {
    "succeeded": {"summary": "Оплачен", "value": _SUCCEEDED},
    "pending": {"summary": "В обработке", "value": _PENDING},
    "failed": {
        "summary": "Отказ шлюза",
        "value": _SUCCEEDED | {"status": "failed", "failure_reason": "declined by gateway"},
    },
    "webhook_undelivered": {
        "summary": "Оплачен, webhook не доставлен",
        "value": _SUCCEEDED
        | {
            "webhook_url": "http://webhook-sink:9000/fail",
            "webhook_delivered_at": None,
            "webhook_attempts": 3,
            "webhook_last_error": "получатель ответил 500",
        },
    },
}


def json_examples(examples: dict[str, Example]) -> dict[str, Any]:
    return {"application/json": {"examples": examples}}


def _error(description: str, *errors: tuple[str, str, str], **extra: Any) -> dict[str, Any]:
    """Описание ответа с ошибкой: по примеру (code, message, когда возникает) на каждый код."""
    return {
        "model": ErrorResponse,
        "description": description,
        "content": json_examples(
            {
                code: {"summary": when, "value": {"error": {"code": code, "message": message, **extra}}}
                for code, message, when in errors
            }
        ),
    }


Responses = dict[int | str, dict[str, Any]]

UNAUTHORIZED: Responses = {
    status.HTTP_401_UNAUTHORIZED: _error(
        "Нет заголовка `X-API-Key` или ключ неверный",
        ("unauthorized", "неверный или отсутствующий X-API-Key", "Нет ключа или он неверный"),
    )
}
INTERNAL_ERROR: Responses = {
    status.HTTP_500_INTERNAL_SERVER_ERROR: _error(
        "Непредвиденный сбой. Для обращения в поддержку сохраните `X-Request-Id` из заголовков ответа",
        ("internal_error", "внутренняя ошибка сервиса", "Непредвиденный сбой"),
    )
}

CREATE_PAYMENT_RESPONSES: Responses = {
    status.HTTP_202_ACCEPTED: {
        "content": {"application/json": {"example": PAYMENT_ACCEPTED}},
        "headers": {
            "Idempotent-Replayed": {
                "description": "`true`, если платёж с этим ключом уже был. Иначе заголовка нет",
                "schema": {"type": "string", "enum": ["true"]},
            }
        },
    },
    status.HTTP_400_BAD_REQUEST: _error(
        "Нет `Idempotency-Key`, он не по формату или тело не прочитать",
        ("idempotency_key_missing", "нужен заголовок Idempotency-Key", "Нет заголовка Idempotency-Key"),
        (
            "idempotency_key_invalid",
            "Idempotency-Key: до 128 символов из A-Za-z0-9_.:-",
            "Idempotency-Key не по формату",
        ),
        ("malformed_body", "There was an error parsing the body", "Тело в битой кодировке"),
    ),
    **UNAUTHORIZED,
    status.HTTP_409_CONFLICT: _error(
        "`Idempotency-Key` уже использован с другим телом",
        (
            "idempotency_conflict",
            f"ключ идемпотентности {IDEMPOTENCY_KEY!r} уже использован для другого запроса",
            "Тот же ключ, другое тело",
        ),
    ),
    status.HTTP_413_CONTENT_TOO_LARGE: _error(
        "Тело больше 256 КБ (`MAX_BODY_BYTES`)",
        ("body_too_large", "тело запроса слишком большое", "Тело слишком большое"),
    ),
    status.HTTP_422_UNPROCESSABLE_CONTENT: _error(
        "Тело не прошло проверку, причины по полям в `fields`",
        ("validation_failed", "проверка данных не пройдена", "Неверная сумма и валюта"),
        fields={
            "amount": ["Input should be greater than 0"],
            "currency": ["Input should be 'RUB', 'USD' or 'EUR'"],
        },
    ),
    **INTERNAL_ERROR,
}

GET_PAYMENT_RESPONSES: Responses = {
    **UNAUTHORIZED,
    status.HTTP_404_NOT_FOUND: _error(
        "Платежа с таким `payment_id` нет, в том числе если это не UUID",
        ("payment_not_found", f"платёж {PAYMENT_ID} не найден", "Платёж не найден"),
    ),
    **INTERNAL_ERROR,
    # иначе FastAPI допишет сюда 422, которого этот метод не возвращает
    "default": {"model": ErrorResponse, "description": "Другая ошибка в том же формате"},
}

HEALTH_RESPONSES: Responses = {
    **UNAUTHORIZED,
    status.HTTP_503_SERVICE_UNAVAILABLE: _error(
        "База данных не отвечает",
        ("database_unavailable", "база недоступна", "База не отвечает"),
    ),
}

WEBHOOK_EXAMPLE = {
    "event": "payment.processed",
    "payment_id": PAYMENT_ID,
    "status": "succeeded",
    "amount": "1500.00",
    "currency": "RUB",
    "description": "Заказ #1042",
    "metadata": {"order_id": 1042},
    "failure_reason": None,
    "created_at": CREATED_AT,
    "processed_at": PROCESSED_AT,
}

# запрос, который отправляем мы: в OpenAPI это раздел webhooks, маршрута у приложения нет
webhooks = APIRouter()


@webhooks.post(
    "payment.processed",
    response_class=Response,
    operation_id="payment_processed",
    tags=["Платежи"],
    summary="Результат платежа",
    description=(
        "Payflow отправляет этот запрос на `webhook_url`, когда шлюз ответил.\n\n"
        "- Доставлено, если получатель ответил любым `2xx`.\n"
        "- При сетевой ошибке, таймауте, `408`, `425`, `429` и `5xx` запрос повторяется: всего три "
        "попытки с паузами 1 и 2 секунды.\n"
        "- При остальных ответах повторов нет.\n"
        "- Уведомление может прийти дважды, различайте повторы по `X-Payment-Id`."
    ),
    response_description="Уведомление принято, подойдёт любой `2xx`",
    responses={"default": {"description": "Уведомление не принято"}},
)
def payment_processed(
    payload: Annotated[WebhookPayload, Body()],
    x_payment_id: Annotated[
        str, Header(alias="X-Payment-Id", description="Тот же `payment_id`", examples=[PAYMENT_ID])
    ],
    x_attempt: Annotated[
        int, Header(alias="X-Attempt", description="Номер попытки обработки, с 1", examples=[1])
    ],
) -> None: ...


class DocumentedAPI(FastAPI):
    def openapi(self) -> dict[str, Any]:
        """FastAPI вырезает из схемы все None, а в этих примерах null - часть ответа: добавляем после."""
        if self.openapi_schema is None:
            schema = super().openapi()
            details = schema["paths"]["/api/v1/payments/{payment_id}"]["get"]["responses"]["200"]
            details["content"]["application/json"]["examples"] = PAYMENT_DETAILS_EXAMPLES
            webhook = schema["webhooks"]["payment.processed"]["post"]["requestBody"]
            webhook["content"]["application/json"]["example"] = WEBHOOK_EXAMPLE
            # модель общая с разбором, но отправляем сумму всегда строкой
            amount = schema["components"]["schemas"]["WebhookPayload"]["properties"]["amount"]
            amount.pop("anyOf")
            amount.update(type="string", format="decimal")
        return super().openapi()


def schema_for_page(schema: dict[str, Any], *, base_url: str) -> dict[str, Any]:
    """Копия схемы для страницы документации, чтобы запрос из неё работал сразу.

    Idempotency-Key каждый раз новый: с постоянным второй посетитель получил бы чужой платёж.
    Адрес сервера нужен, чтобы curl из примеров можно было скопировать целиком.
    """
    schema = copy.deepcopy(schema)
    schema["servers"] = [{"url": base_url.rstrip("/")}]
    for parameter in schema["paths"]["/api/v1/payments"]["post"]["parameters"]:
        if parameter["name"] == IDEMPOTENCY_KEY_HEADER:
            key = f"{IDEMPOTENCY_KEY}-{uuid.uuid4().hex[:12]}"
            # example, а не schema.examples: из второго Scalar делает список, а Swagger UI его не видит
            parameter["schema"].pop("examples")
            parameter["example"] = key
    return schema
