from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse
from starlette.exceptions import HTTPException
from starlette.middleware.base import RequestResponseEndpoint

from app.api.body_limit import BodyLimitMiddleware
from app.api.docs import scalar_html, swagger_ui_html
from app.api.errors import (
    ApiError,
    error_response,
    handle_api_error,
    handle_http_exception,
    handle_idempotency_conflict,
    handle_validation_error,
)
from app.api.openapi import TAGS, DocumentedAPI, api_description, schema_for_page, webhooks
from app.api.routers import health, payments
from app.core.config import get_settings
from app.core.db import dispose_engine
from app.core.logging import configure_logging, get_logger
from app.services.create_payment import IdempotencyConflictError


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level, json_output=settings.env != "development")
    get_logger(__name__).info("api.started", env=settings.env)
    yield
    await dispose_engine()


def create_app() -> FastAPI:
    settings = get_settings()

    app = DocumentedAPI(
        title="Payflow",
        description=api_description(key_prefilled=settings.docs_preauthorize_api_key),
        version="1.0.0",
        lifespan=lifespan,
        # свои страницы /docs и /swagger ниже
        docs_url=None,
        redoc_url=None,
        openapi_tags=TAGS,
        webhooks=webhooks,
    )

    app.exception_handler(ApiError)(handle_api_error)
    app.exception_handler(IdempotencyConflictError)(handle_idempotency_conflict)
    app.exception_handler(HTTPException)(handle_http_exception)
    app.exception_handler(RequestValidationError)(handle_validation_error)

    # добавлен раньше attach_request_id, значит внутри него: у 413 тоже есть X-Request-Id
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_body_bytes)

    @app.middleware("http")
    async def attach_request_id(request: Request, call_next: RequestResponseEndpoint) -> Response:
        # 500 ловим здесь, а не в exception_handler: тот снаружи middleware и потерял бы X-Request-Id
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
        structlog.contextvars.bind_contextvars(request_id=request_id)
        try:
            response = await call_next(request)
        except Exception as exc:
            get_logger(__name__).error("api.unhandled_error", error=str(exc), exc_info=exc)
            response = error_response(
                status.HTTP_500_INTERNAL_SERVER_ERROR, "internal_error", "внутренняя ошибка сервиса"
            )
        finally:
            structlog.contextvars.unbind_contextvars("request_id")
        response.headers["X-Request-Id"] = request_id
        return response

    docs_key = settings.api_key if settings.docs_preauthorize_api_key else None

    @app.get("/docs", include_in_schema=False)
    async def docs(request: Request) -> HTMLResponse:
        schema = schema_for_page(app.openapi(), base_url=str(request.base_url))
        return scalar_html(schema, title="Payflow API", preauthorized_key=docs_key)

    @app.get("/swagger", include_in_schema=False)
    async def swagger(request: Request) -> HTMLResponse:
        schema = schema_for_page(app.openapi(), base_url=str(request.base_url))
        return swagger_ui_html(schema, title="Payflow API - Swagger UI", preauthorized_key=docs_key)

    app.include_router(payments.router)
    app.include_router(health.router)

    return app


app = create_app()
