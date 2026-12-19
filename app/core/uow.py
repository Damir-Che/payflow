from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from app.core.db import session_scope, transaction
from app.repositories.outbox import SqlOutboxRepository
from app.repositories.payments import SqlPaymentRepository
from app.services.ports import UnitOfWork


@asynccontextmanager
async def sql_unit_of_work() -> AsyncIterator[UnitOfWork]:
    async with session_scope() as session, transaction(session):
        yield UnitOfWork(payments=SqlPaymentRepository(session), outbox=SqlOutboxRepository(session))
