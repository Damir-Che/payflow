from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import OutboxEvent
from app.repositories import MAX_ERROR_LENGTH
from app.services.ports import ClaimedEvent


class SqlOutboxRepository:
    """Аренда и паузы считаются по часам базы: у relay на разных машинах часы могут расходиться.

    published_at приходит от relay и нужен только для справки, на выбор событий его значение не влияет.
    """

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def add(self, *, event_type: str, payload: dict[str, Any]) -> int:
        stmt = sa.insert(OutboxEvent).values(event_type=event_type, payload=payload).returning(OutboxEvent.id)
        return (await self.session.execute(stmt)).scalar_one()

    async def claim(self, *, limit: int, lease: timedelta) -> Sequence[ClaimedEvent]:
        # CTE, а не IN (SELECT ...): подзапрос с LIMIT планировщик может выполнить повторно и взять лишнее
        due = (
            sa.select(OutboxEvent.id)
            .where(OutboxEvent.published_at.is_(None), OutboxEvent.next_attempt_at <= sa.func.now())
            # порядок индекса: с сортировкой по id планировщик на большой очереди идёт
            # по первичному ключу через все давно опубликованные события
            .order_by(OutboxEvent.next_attempt_at, OutboxEvent.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .cte("due")
        )
        stmt = (
            sa.update(OutboxEvent)
            .where(OutboxEvent.id == due.c.id)
            .values(
                publish_attempts=OutboxEvent.publish_attempts + 1,
                next_attempt_at=sa.func.now() + lease,
            )
            .returning(
                OutboxEvent.id, OutboxEvent.event_type, OutboxEvent.payload, OutboxEvent.publish_attempts
            )
        )
        rows = (await self.session.execute(stmt)).all()
        events = [
            ClaimedEvent(
                id=row.id,
                event_type=row.event_type,
                payload=row.payload,
                publish_attempts=row.publish_attempts,
            )
            for row in rows
        ]
        # UPDATE ... RETURNING порядок строк не гарантирует
        return sorted(events, key=lambda event: event.id)

    async def mark_published(self, event_ids: Sequence[int], published_at: datetime) -> None:
        stmt = (
            sa.update(OutboxEvent)
            .where(OutboxEvent.id.in_(event_ids), OutboxEvent.published_at.is_(None))
            .values(published_at=published_at)
        )
        await self.session.execute(stmt)

    async def reschedule(self, event_ids: Sequence[int], *, delay: timedelta, error: str | None) -> None:
        """error=None - до отправки не дошло: claim засчитал попытку, возвращаем её."""
        stmt = sa.update(OutboxEvent).where(OutboxEvent.id.in_(event_ids), OutboxEvent.published_at.is_(None))
        if error is None:
            stmt = stmt.values(publish_attempts=OutboxEvent.publish_attempts - 1)
        else:
            stmt = stmt.values(last_error=error[:MAX_ERROR_LENGTH])
        await self.session.execute(stmt.values(next_attempt_at=sa.func.now() + delay))
