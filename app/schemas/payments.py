"""Схемы API."""

from __future__ import annotations

import json
import re
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any

import httpx
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, HttpUrl, TypeAdapter, field_validator
from pydantic.json_schema import SkipJsonSchema, WithJsonSchema

from app.core.addresses import is_internal_ip
from app.domain.payment import Currency, PaymentStatus

# NUMERIC(18,2): предел ниже, чтобы получать 422, а не ошибку базы
MAX_AMOUNT = Decimal("9999999999999.99")
MAX_DESCRIPTION_LENGTH = 1_000
MAX_METADATA_BYTES = 16 * 1024
MAX_METADATA_DEPTH = 32

_http_url = TypeAdapter(HttpUrl)
# Decimal принимает ещё "1_000", "１５" и "1e3"
_PLAIN_DECIMAL = re.compile(r"[+-]?[0-9]*\.?[0-9]*")
# пробелы, управляющие символы и обратная черта: разные библиотеки разбирают их по-разному
_AMBIGUOUS_IN_URL = re.compile(r"[\s\\\x00-\x1f\x7f-\x9f]")

# для OpenAPI: вместо anyOf со служебной регуляркой pydantic. Проверку задают Field и валидаторы ниже
_AMOUNT_IN_SCHEMA = WithJsonSchema(
    {"type": ["string", "number"], "exclusiveMinimum": 0, "maximum": float(MAX_AMOUNT)}, mode="validation"
)
_AMOUNT_OUT_SCHEMA = WithJsonSchema({"type": "string", "format": "decimal"}, mode="serialization")


def _refuse_nul(text: str) -> str:
    # PostgreSQL не хранит U+0000 ни в text, ни в jsonb: без проверки был бы 500
    if "\0" in text:
        raise ValueError("символ U+0000 недопустим")
    return text


def _check_json(value: Any, *, depth: int = 0) -> None:
    match value:
        case str():
            _refuse_nul(value)
        case dict() | list() if depth == MAX_METADATA_DEPTH:
            raise ValueError(f"вложенность metadata не должна превышать {MAX_METADATA_DEPTH}")
        case dict():
            for key, item in value.items():
                _refuse_nul(key)
                _check_json(item, depth=depth + 1)
        case list():
            for item in value:
                _check_json(item, depth=depth + 1)


class PaymentCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    amount: Annotated[Decimal, _AMOUNT_IN_SCHEMA] = Field(
        gt=0,
        le=MAX_AMOUNT,
        decimal_places=2,
        examples=["1500.00"],
        description="Сумма больше нуля, до двух знаков после точки. Лучше строкой",
    )
    currency: Currency = Field(description="Валюта платежа")
    description: Annotated[str, AfterValidator(_refuse_nul)] = Field(
        default="", max_length=MAX_DESCRIPTION_LENGTH, description="Назначение платежа"
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict, description="Произвольные данные клиента, до 16 КБ в JSON"
    )
    webhook_url: str = Field(
        examples=["http://webhook-sink:9000/webhook"],
        description="Куда прислать результат, http или https. Внутренние адреса запрещены",
    )

    @field_validator("webhook_url")
    @classmethod
    def check_webhook_url(cls, value: str) -> str:
        """Храним как прислали, поэтому проверяем и хост, который увидит httpx при отправке."""
        if _AMBIGUOUS_IN_URL.search(value):
            raise ValueError("webhook_url не должен содержать пробелы, управляющие символы и обратную черту")
        normalized = _http_url.validate_python(value)
        try:
            requested = httpx.URL(value)
        except httpx.InvalidURL as exc:
            raise ValueError(f"webhook_url не разобрать: {exc}") from exc
        # нормализованный хост нужен для записей вроде http://2130706433 и http://0x7f.1
        if _is_internal_host(normalized.host or "") or _is_internal_host(requested.host):
            raise ValueError("webhook_url не может указывать на локальный или внутренний адрес")
        return value

    @field_validator("amount", mode="before")
    @classmethod
    def check_amount_format(cls, value: Any) -> Any:
        if isinstance(value, str) and not _PLAIN_DECIMAL.fullmatch(value):
            raise ValueError("сумма записывается цифрами и точкой, например 1500.00")
        return value

    @field_validator("amount")
    @classmethod
    def normalize_amount(cls, value: Decimal) -> Decimal:
        # 1500, 1500.0 и "1500.00" должны давать один отпечаток для идемпотентности
        return value.quantize(Decimal("0.01"))

    @field_validator("metadata")
    @classmethod
    def check_metadata(cls, value: dict[str, Any]) -> dict[str, Any]:
        _check_json(value)
        try:
            encoded = json.dumps(value, ensure_ascii=False, allow_nan=False).encode()
        except ValueError as exc:
            raise ValueError("metadata нельзя представить в JSON (NaN, Infinity или битый Unicode)") from exc
        if len(encoded) > MAX_METADATA_BYTES:
            raise ValueError(f"metadata не должно превышать {MAX_METADATA_BYTES} байт в JSON")
        return value


def _is_internal_host(host: str) -> bool:
    # localhost. с точкой на конце - тот же localhost
    name = host.strip("[]").rstrip(".").lower()
    if name == "localhost" or name.endswith(".localhost"):
        return True
    try:
        return is_internal_ip(name)
    except ValueError:
        return False  # имя: куда оно ведёт, проверяется при отправке (app/integrations/webhook.py)


class ErrorInfo(BaseModel):
    code: str = Field(description="Постоянный код ошибки, по нему принимается решение")
    message: str = Field(description="Пояснение для человека")
    # в ответе поля нет совсем, если оно не нужно, поэтому null в схеме не показываем
    fields: dict[str, list[str]] | SkipJsonSchema[None] = Field(
        default=None, description="Ошибки по полям, только у `validation_failed`"
    )


class ErrorResponse(BaseModel):
    """Единый формат ошибки."""

    # только для OpenAPI, сами ответы собирает app/api/errors.py
    error: ErrorInfo


class PaymentAccepted(BaseModel):
    """Платёж принят, обработка идёт асинхронно."""

    payment_id: uuid.UUID = Field(description="Идентификатор платежа")
    status: PaymentStatus = Field(description="У нового платежа `pending`")
    created_at: datetime = Field(description="Когда создан")


class PaymentDetails(BaseModel):
    """Платёж и состояние его обработки."""

    model_config = ConfigDict(from_attributes=True)

    payment_id: uuid.UUID = Field(validation_alias="id", description="Идентификатор платежа")
    amount: Annotated[Decimal, _AMOUNT_OUT_SCHEMA] = Field(description="Сумма, строкой", examples=["1500.00"])
    currency: Currency = Field(description="Валюта платежа")
    description: str = Field(description="Назначение платежа")
    metadata: dict[str, Any] = Field(description="Данные клиента из запроса")
    status: PaymentStatus = Field(
        description="`pending` - в обработке, `succeeded` - оплачен, `failed` - отказ шлюза"
    )
    idempotency_key: str = Field(description="Ключ, с которым платёж создан")
    webhook_url: str = Field(description="Куда отправляется результат")
    failure_reason: str | None = Field(description="Причина отказа шлюза, только у `failed`")
    created_at: datetime = Field(description="Когда создан")
    processed_at: datetime | None = Field(description="Когда ответил шлюз")
    webhook_delivered_at: datetime | None = Field(description="Когда webhook доставлен")
    webhook_attempts: int = Field(description="Сколько раз отправляли webhook")
    webhook_last_error: str | None = Field(description="Ошибка последней неудачной отправки")
