from __future__ import annotations

from fastapi import status
from starlette.exceptions import HTTPException
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.errors import error_response


class BodyLimitMiddleware:
    """Тело читается до проверки ключа, поэтому предел действует по мере чтения, а не после."""

    def __init__(self, app: ASGIApp, *, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        declared = dict(scope["headers"]).get(b"content-length", b"")
        if declared.isdigit() and int(declared) > self.max_bytes:
            refusal = error_response(
                status.HTTP_413_CONTENT_TOO_LARGE, "body_too_large", "тело запроса слишком большое"
            )
            await refusal(scope, receive, send)
            return

        received = 0

        async def limited_receive() -> Message:
            nonlocal received
            message = await receive()
            received += len(message.get("body", b""))
            if received > self.max_bytes:
                # HTTPException FastAPI при чтении тела пропускает как есть, остальное превращает в 400
                raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, "тело запроса слишком большое")
            return message

        await self.app(scope, limited_receive, send)
