from __future__ import annotations

import hmac
from typing import Annotated

from fastapi import Depends, Header, Security, status
from fastapi.security import APIKeyHeader

from app.api.docs import SECURITY_SCHEME_NAME
from app.api.errors import IDEMPOTENCY_KEY_HEADER, ApiError
from app.api.openapi import IDEMPOTENCY_KEY
from app.core.config import get_settings
from app.core.uow import sql_unit_of_work
from app.services.ports import UnitOfWorkFactory

# auto_error=False: ответ в общем формате ошибок, а не 403 от FastAPI
api_key_header = APIKeyHeader(
    name="X-API-Key",
    scheme_name=SECURITY_SCHEME_NAME,
    auto_error=False,
    description="Статический ключ доступа к API.",
)


async def require_api_key(api_key: Annotated[str | None, Security(api_key_header)]) -> None:
    expected = get_settings().api_key
    if not api_key or not hmac.compare_digest(api_key.encode(), expected.encode()):
        raise ApiError(status.HTTP_401_UNAUTHORIZED, "unauthorized", "неверный или отсутствующий X-API-Key")


def get_uow_factory() -> UnitOfWorkFactory:
    return sql_unit_of_work


UowFactoryDep = Annotated[UnitOfWorkFactory, Depends(get_uow_factory)]
# не прошёл проверку - 400, а не общий 422: см. handle_validation_error
IdempotencyKeyDep = Annotated[
    str,
    Header(
        alias=IDEMPOTENCY_KEY_HEADER,
        pattern=r"^[A-Za-z0-9_.:-]{1,128}$",
        description="Уникальный ключ платежа, защищает от дублей. До 128 символов из `A-Za-z0-9_.:-`",
        examples=[IDEMPOTENCY_KEY],
    ),
]
