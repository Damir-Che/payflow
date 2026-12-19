from __future__ import annotations

import uuid
from datetime import datetime

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.payment import NewPayment, Payment, PaymentStatus
from app.models import Payment as PaymentRow
from app.repositories import MAX_ERROR_LENGTH


class SqlPaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add_if_absent(self, payment: NewPayment) -> Payment | None:
        stmt = (
            pg_insert(PaymentRow)
            .values(
                id=payment.id,
                amount=payment.amount,
                currency=payment.currency,
                description=payment.description,
                metadata_=payment.metadata,
                webhook_url=payment.webhook_url,
                idempotency_key=payment.idempotency_key,
                request_hash=payment.request_hash,
            )
            .on_conflict_do_nothing(index_elements=[PaymentRow.idempotency_key])
            .returning(PaymentRow)
        )
        row = (await self.session.execute(stmt)).scalar_one_or_none()
        return _to_domain(row) if row is not None else None

    async def get(self, payment_id: uuid.UUID) -> Payment | None:
        return await self._find(PaymentRow.id == payment_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        return await self._find(PaymentRow.idempotency_key == idempotency_key)

    async def save_result(self, payment: Payment) -> bool:
        stmt = (
            sa.update(PaymentRow)
            .where(PaymentRow.id == payment.id, PaymentRow.status == PaymentStatus.PENDING)
            .values(
                status=payment.status,
                processed_at=payment.processed_at,
                failure_reason=payment.failure_reason,
            )
            .returning(PaymentRow.id)
        )
        return (await self.session.execute(stmt)).scalar_one_or_none() is not None

    async def mark_webhook_delivered(self, payment_id: uuid.UUID, delivered_at: datetime) -> None:
        """Удачная отправка - тоже попытка. webhook_last_error остаётся: видно, почему дошло не сразу."""
        stmt = (
            sa.update(PaymentRow)
            .where(PaymentRow.id == payment_id, PaymentRow.webhook_delivered_at.is_(None))
            .values(webhook_delivered_at=delivered_at, webhook_attempts=PaymentRow.webhook_attempts + 1)
        )
        await self.session.execute(stmt)

    async def record_webhook_failure(self, payment_id: uuid.UUID, error: str) -> None:
        stmt = (
            sa.update(PaymentRow)
            .where(PaymentRow.id == payment_id)
            .values(
                webhook_attempts=PaymentRow.webhook_attempts + 1,
                webhook_last_error=error[:MAX_ERROR_LENGTH],
            )
        )
        await self.session.execute(stmt)

    async def _find(self, condition: sa.ColumnElement[bool]) -> Payment | None:
        stmt = sa.select(PaymentRow).where(condition)
        row = (await self.session.execute(stmt)).scalar_one_or_none()
        return _to_domain(row) if row is not None else None


def _to_domain(row: PaymentRow) -> Payment:
    return Payment(
        id=row.id,
        amount=row.amount,
        currency=row.currency,
        description=row.description,
        metadata=row.metadata_,
        webhook_url=row.webhook_url,
        idempotency_key=row.idempotency_key,
        request_hash=row.request_hash,
        status=row.status,
        created_at=row.created_at,
        failure_reason=row.failure_reason,
        processed_at=row.processed_at,
        webhook_delivered_at=row.webhook_delivered_at,
        webhook_attempts=row.webhook_attempts,
        webhook_last_error=row.webhook_last_error,
    )
