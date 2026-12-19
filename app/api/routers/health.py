from __future__ import annotations

from fastapi import APIRouter, Depends, status
from fastapi.responses import JSONResponse
from sqlalchemy import text

from app.api.deps import require_api_key
from app.api.errors import ApiError
from app.api.openapi import HEALTH_RESPONSES
from app.core.db import session_scope, transaction
from app.core.logging import get_logger
from app.schemas.health import HealthStatus

log = get_logger(__name__)

# ключ нужен и тут (по ТЗ на всех эндпоинтах), healthcheck в compose его передаёт
router = APIRouter(prefix="/health", tags=["Служебное"], dependencies=[Depends(require_api_key)])


@router.get(
    "",
    operation_id="get_health",
    response_model=HealthStatus,
    summary="Проверить состояние",
    description="Проверяет, что сервис запущен и база данных отвечает.",
    response_description="Сервис работает",
    responses=HEALTH_RESPONSES,
)
async def health() -> JSONResponse:
    try:
        async with session_scope() as session, transaction(session):
            await session.execute(text("SELECT 1"))
    except Exception as exc:
        log.error("health.database_unavailable", error=f"{type(exc).__name__}: {exc}")
        raise ApiError(
            status.HTTP_503_SERVICE_UNAVAILABLE, "database_unavailable", "база недоступна"
        ) from exc
    return JSONResponse(content={"status": "ok"})
