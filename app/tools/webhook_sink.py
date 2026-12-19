"""Приёмник вебхуков для демо (профиль compose demo). Хранит всё в памяти.

POST /webhook -> 200, /fail -> всегда 500 (повторяется), /reject -> всегда 410 (сразу в DLQ),
GET /received -> что пришло.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from app.api.body_limit import BodyLimitMiddleware

KEEP_LAST = 500
MAX_BODY_BYTES = 64 * 1024
MAX_DEPTH = 40  # с запасом: metadata у платежа не глубже 32

app = FastAPI(title="Webhook sink", docs_url=None, redoc_url=None)
app.add_middleware(BodyLimitMiddleware, max_bytes=MAX_BODY_BYTES)
received: list[dict[str, Any]] = []


def _parse(raw: bytes) -> Any:
    """Что нельзя вернуть в JSON (NaN, битый Unicode, большая вложенность), хранится текстом.

    Иначе одно такое тело ломало бы весь /received.
    """
    try:
        body = json.loads(raw)
        if _depth_exceeds(body, MAX_DEPTH):
            raise ValueError("слишком большая вложенность")
        json.dumps(body, ensure_ascii=False, allow_nan=False).encode()
    except (ValueError, RecursionError):
        return raw.decode(errors="replace")
    return body


def _depth_exceeds(value: Any, limit: int) -> bool:
    if not isinstance(value, dict | list):
        return False
    items = value.values() if isinstance(value, dict) else value
    return limit == 0 or any(_depth_exceeds(item, limit - 1) for item in items)


async def _remember(request: Request, path: str) -> None:
    body = _parse(await request.body())
    received.insert(
        0,
        {
            "received_at": datetime.now(UTC).isoformat(),
            "path": path,
            "headers": {k: v for k, v in request.headers.items() if k.startswith("x-")},
            "body": body,
        },
    )
    del received[KEEP_LAST:]


@app.post("/webhook")
async def accept(request: Request) -> dict[str, str]:
    await _remember(request, "/webhook")
    return {"status": "received"}


@app.post("/fail")
async def refuse(request: Request) -> JSONResponse:
    await _remember(request, "/fail")
    return JSONResponse(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, content={"status": "boom"})


@app.post("/reject")
async def reject(request: Request) -> JSONResponse:
    await _remember(request, "/reject")
    return JSONResponse(status_code=status.HTTP_410_GONE, content={"status": "gone"})


@app.get("/received")
async def list_received() -> list[dict[str, Any]]:
    return received
