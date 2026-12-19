from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg  # type: ignore[import-untyped]  # пакет без аннотаций
from sqlalchemy import event, text
from sqlalchemy.engine import ExceptionContext
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import get_settings

# произвольное число, одно на все миграции этого сервиса
MIGRATION_LOCK_KEY = 7_204_118

# Серверные таймауты не сработают, если пропала сеть или сам сервер: обработчик ждал бы ответа вечно.
# Запас - чтобы при живой базе первым срабатывал statement_timeout с внятной ошибкой
CONNECT_TIMEOUT_SECONDS = 5.0
CLIENT_TIMEOUT_MARGIN_SECONDS = 2.0

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def _drop_row_from_error(context: ExceptionContext) -> None:
    """При нарушении ограничения Postgres кладёт в DETAIL всю строку таблицы: "Failing row contains (...)".

    Убираем здесь, а не при записи в лог: текст ошибки уходит ещё и в сообщения брокера.
    """
    database_error = context.original_exception.__cause__
    if not isinstance(database_error, asyncpg.PostgresError) or not database_error.detail:
        return
    for error in (context.sqlalchemy_exception, context.original_exception):
        if error is not None:
            # текст уже собран при создании исключения
            error.args = tuple(
                str(arg).replace(f"\nDETAIL:  {database_error.detail}", "") for arg in error.args
            )
    database_error.detail = None


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        settings = get_settings()
        _engine = create_async_engine(
            settings.database_url,
            connect_args={
                "timeout": CONNECT_TIMEOUT_SECONDS,
                "command_timeout": settings.statement_timeout_ms / 1000 + CLIENT_TIMEOUT_MARGIN_SECONDS,
            },
            pool_pre_ping=True,
            pool_size=10,
            max_overflow=20,
            # иначе текст ошибки базы несёт в лог metadata, описание и адрес webhook
            hide_parameters=True,
        )
        event.listen(_engine.sync_engine, "handle_error", _drop_row_from_error)
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(get_engine(), expire_on_commit=False, autoflush=False)
    return _session_factory


async def dispose_engine() -> None:
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
    _engine = None
    _session_factory = None


@asynccontextmanager
async def session_scope() -> AsyncIterator[AsyncSession]:
    factory = get_session_factory()
    async with factory() as session:
        yield session


@asynccontextmanager
async def transaction(session: AsyncSession) -> AsyncIterator[AsyncSession]:
    """Транзакция с таймаутами. Единственный способ открыть транзакцию в проекте.

    Внутри блока не должно быть сетевых вызовов: они держат соединение и блокировки.
    """
    settings = get_settings()
    if session.in_transaction():
        # autobegin: первое же чтение до блока открыло бы транзакцию без таймаутов
        raise RuntimeError("На сессии уже открыта транзакция, перенесите чтение внутрь transaction().")
    async with session.begin():
        # SET LOCAL не принимает bind-параметры
        await session.execute(text(f"SET LOCAL statement_timeout = {int(settings.statement_timeout_ms)}"))
        await session.execute(text(f"SET LOCAL lock_timeout = {int(settings.lock_timeout_ms)}"))
        idle_timeout = int(settings.idle_in_transaction_timeout_ms)
        await session.execute(text(f"SET LOCAL idle_in_transaction_session_timeout = {idle_timeout}"))
        yield session
