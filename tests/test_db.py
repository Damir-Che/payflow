from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import make_url

from app.core import db
from app.core.config import get_settings
from app.core.uow import sql_unit_of_work


class DatabaseProxy:
    """vanish() - как при отказе сервера: старые соединения молчат, новые не проходят."""

    def __init__(self, host: str, port: int) -> None:
        self.target = (host, port)
        self.port = 0
        self._server: asyncio.Server | None = None
        self._tasks: list[asyncio.Task[None]] = []
        self._writers: list[asyncio.StreamWriter] = []

    async def up(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    def vanish(self) -> None:
        assert self._server is not None
        self._server.close()
        for task in self._tasks:
            task.cancel()

    def close(self) -> None:
        self.vanish()
        for writer in self._writers:
            writer.close()

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        up_reader, up_writer = await asyncio.open_connection(*self.target)
        self._writers += [writer, up_writer]
        self._tasks += [
            asyncio.create_task(self._pump(reader, up_writer)),
            asyncio.create_task(self._pump(up_reader, writer)),
        ]

    async def _pump(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while data := await reader.read(65536):
            writer.write(data)


@pytest.fixture
async def database(monkeypatch) -> AsyncIterator[DatabaseProxy]:
    url = make_url(get_settings().database_url)
    proxy = DatabaseProxy(url.host or "localhost", url.port or 5432)
    await proxy.up()
    proxied = url.set(host="127.0.0.1", port=proxy.port).render_as_string(hide_password=False)
    settings = get_settings().model_copy(update={"database_url": proxied, "statement_timeout_ms": 100})
    monkeypatch.setattr(db, "get_settings", lambda: settings)
    monkeypatch.setattr(db, "CLIENT_TIMEOUT_MARGIN_SECONDS", 0.2)
    # общий пул не трогаем, у теста свой
    monkeypatch.setattr(db, "_engine", None)
    monkeypatch.setattr(db, "_session_factory", None)
    yield proxy
    await db.dispose_engine()
    proxy.close()


async def read_payment() -> None:
    async with sql_unit_of_work() as uow:
        assert await uow.payments.get(uuid.uuid4()) is None


async def test_vanished_database_fails_the_query_and_pool_recovers(database):
    await read_payment()
    database.vanish()

    # wait, а не timeout: зависший запрос отмену не пропускает
    query = asyncio.create_task(read_payment())
    done, _ = await asyncio.wait([query], timeout=5)
    assert done, "запрос к пропавшей базе завис"
    assert isinstance(query.exception(), Exception)

    await database.up()
    await asyncio.wait_for(read_payment(), timeout=5)
