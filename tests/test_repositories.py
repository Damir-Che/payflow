from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy.exc import DBAPIError, IntegrityError

from app.core.config import get_settings
from app.core.db import session_scope, transaction
from app.core.uow import sql_unit_of_work
from app.domain.payment import Currency, NewPayment, Payment, PaymentStatus
from tests.conftest import execute, fetch_one, scalar

LEASE = timedelta(seconds=60)
PROCESSED_AT = datetime(2026, 12, 18, 12, 0, 5, tzinfo=UTC)


def new_payment(key: str = "k1") -> NewPayment:
    return NewPayment(
        id=uuid.uuid4(),
        amount=Decimal("19.99"),
        currency=Currency.EUR,
        description="Заказ",
        metadata={"order": {"id": 1}},
        webhook_url="http://client.example/webhook",
        idempotency_key=key,
        request_hash="hash",
    )


async def add_payment(key: str = "k1") -> Payment:
    async with sql_unit_of_work() as uow:
        payment = await uow.payments.add_if_absent(new_payment(key))
    assert payment is not None
    return payment


async def get_payment(payment_id: uuid.UUID) -> Payment:
    async with sql_unit_of_work() as uow:
        payment = await uow.payments.get(payment_id)
    assert payment is not None
    return payment


async def add_events(count: int) -> list[int]:
    async with sql_unit_of_work() as uow:
        return [await uow.outbox.add(event_type="payment.created", payload={"n": n}) for n in range(count)]


async def claim_ids(limit: int = 100) -> list[int]:
    async with sql_unit_of_work() as uow:
        return [event.id for event in await uow.outbox.claim(limit=limit, lease=LEASE)]


async def expire_lease() -> None:
    await execute("UPDATE outbox SET next_attempt_at = now() - interval '1 second'")


# платежи


async def test_payment_survives_round_trip_as_domain_object():
    new = new_payment()
    async with sql_unit_of_work() as uow:
        added = await uow.payments.add_if_absent(new)

    assert added == await get_payment(new.id)
    assert isinstance(added, Payment)
    assert (added.id, added.amount, added.currency, added.metadata) == (
        new.id,
        Decimal("19.99"),
        Currency.EUR,
        {"order": {"id": 1}},
    )
    assert added.status == PaymentStatus.PENDING
    assert added.created_at.tzinfo is not None
    assert (added.processed_at, added.webhook_attempts, added.webhook_last_error) == (None, 0, None)


async def test_taken_idempotency_key_returns_none_and_keeps_first_payment():
    first = await add_payment("k1")

    async with sql_unit_of_work() as uow:
        assert await uow.payments.add_if_absent(new_payment("k1")) is None
        assert await uow.payments.get_by_idempotency_key("k1") == first
        assert await uow.payments.get_by_idempotency_key("k2") is None


async def test_unknown_payment_is_none():
    async with sql_unit_of_work() as uow:
        assert await uow.payments.get(uuid.uuid4()) is None


async def test_only_the_first_result_is_saved():
    payment = await add_payment()
    succeeded = payment.complete(succeeded=True, at=PROCESSED_AT)
    failed = payment.complete(succeeded=False, at=PROCESSED_AT, failure_reason="отказ")

    async with sql_unit_of_work() as uow:
        assert await uow.payments.save_result(succeeded) is True
    async with sql_unit_of_work() as uow:
        assert await uow.payments.save_result(failed) is False

    assert await get_payment(payment.id) == succeeded


async def test_changes_are_visible_inside_the_same_unit_of_work():
    payment = await add_payment()
    failed = payment.complete(succeeded=False, at=PROCESSED_AT, failure_reason="отказ")

    async with sql_unit_of_work() as uow:
        await uow.payments.get(payment.id)
        await uow.payments.save_result(failed)
        assert await uow.payments.get(payment.id) == failed


async def test_webhook_attempts_are_counted_until_delivery():
    payment = await add_payment()
    async with sql_unit_of_work() as uow:
        await uow.payments.record_webhook_failure(payment.id, "получатель ответил 500")
        await uow.payments.record_webhook_failure(payment.id, "x" * 5_000)
    failed = await get_payment(payment.id)
    assert (failed.webhook_attempts, failed.webhook_delivered_at) == (2, None)
    assert failed.webhook_last_error == "x" * 1_000

    async with sql_unit_of_work() as uow:
        await uow.payments.mark_webhook_delivered(payment.id, PROCESSED_AT)
        await uow.payments.mark_webhook_delivered(payment.id, PROCESSED_AT + timedelta(hours=1))

    delivered = await get_payment(payment.id)
    assert (delivered.webhook_attempts, delivered.webhook_delivered_at) == (3, PROCESSED_AT)


# outbox


async def test_claim_returns_events_in_order_and_counts_the_attempt():
    ids = await add_events(5)
    # физический порядок строк больше не совпадает с id
    await execute("UPDATE outbox SET last_error = 'x' WHERE id = :id", id=ids[0])

    async with sql_unit_of_work() as uow:
        events = await uow.outbox.claim(limit=3, lease=LEASE)

    assert [event.id for event in events] == ids[:3]
    assert [event.payload for event in events] == [{"n": 0}, {"n": 1}, {"n": 2}]
    assert {event.event_type for event in events} == {"payment.created"}
    assert {event.publish_attempts for event in events} == {1}
    assert await claim_ids() == ids[3:]


async def test_claim_takes_the_longest_waiting_event_first():
    # тот же порядок, что у ix_outbox_unpublished: сортировка по id читала бы всю историю outbox
    ids = await add_events(2)
    await execute("UPDATE outbox SET next_attempt_at = now() - interval '1 minute' WHERE id = :id", id=ids[1])

    assert await claim_ids(limit=1) == ids[1:]
    assert await claim_ids(limit=1) == ids[:1]


async def test_parallel_claims_skip_rows_locked_by_each_other():
    ids = await add_events(5)

    async with sql_unit_of_work() as first, sql_unit_of_work() as second:
        # обе транзакции открыты: без SKIP LOCKED второй claim упал бы по lock_timeout
        taken_first = await first.outbox.claim(limit=2, lease=LEASE)
        taken_second = await second.outbox.claim(limit=10, lease=LEASE)

    assert [event.id for event in taken_first] == ids[:2]
    assert [event.id for event in taken_second] == ids[2:]


async def test_claimed_event_comes_back_only_after_lease_expires():
    ids = await add_events(1)
    assert await claim_ids() == ids
    assert await claim_ids() == []
    assert await scalar("SELECT next_attempt_at - now() BETWEEN '50 s' AND '60 s' FROM outbox")

    await expire_lease()

    async with sql_unit_of_work() as uow:
        [event] = await uow.outbox.claim(limit=1, lease=LEASE)
    assert (event.id, event.publish_attempts) == (ids[0], 2)


async def test_claim_rolled_back_leaves_event_available():
    ids = await add_events(1)

    with pytest.raises(RuntimeError):
        async with sql_unit_of_work() as uow:
            await uow.outbox.claim(limit=1, lease=LEASE)
            raise RuntimeError("relay упал до commit")

    assert await claim_ids() == ids


async def test_published_event_is_never_claimed_or_rescheduled():
    ids = await add_events(2)
    await claim_ids()
    async with sql_unit_of_work() as uow:
        await uow.outbox.mark_published(ids[:1], PROCESSED_AT)
        # опоздавший relay, у которого истекла аренда
        await uow.outbox.mark_published(ids[:1], PROCESSED_AT + timedelta(hours=1))
        await uow.outbox.reschedule(ids[:1], delay=timedelta(0), error="поздно")
    await expire_lease()

    assert await claim_ids() == ids[1:]
    row = await fetch_one("SELECT published_at, last_error FROM outbox WHERE id = :id", id=ids[0])
    assert (row.published_at, row.last_error) == (PROCESSED_AT, None)


async def test_failed_event_waits_for_its_delay_and_does_not_block_others():
    ids = await add_events(2)
    await claim_ids()
    async with sql_unit_of_work() as uow:
        await uow.outbox.reschedule(ids[:1], delay=timedelta(seconds=30), error="e" * 5_000)
        await uow.outbox.reschedule(ids[1:], delay=timedelta(0), error="нет связи")

    assert await claim_ids() == ids[1:]
    row = await fetch_one(
        "SELECT publish_attempts, last_error, next_attempt_at - now() BETWEEN '20 s' AND '30 s' AS waits"
        " FROM outbox WHERE id = :id",
        id=ids[0],
    )
    assert (row.publish_attempts, row.last_error, row.waits) == (1, "e" * 1_000, True)


async def test_event_returned_without_sending_does_not_spend_an_attempt():
    ids = await add_events(1)
    await claim_ids()
    async with sql_unit_of_work() as uow:
        await uow.outbox.reschedule(ids, delay=timedelta(0), error=None)

    async with sql_unit_of_work() as uow:
        [event] = await uow.outbox.claim(limit=1, lease=LEASE)
    assert event.publish_attempts == 1


# транзакции и ограничения


async def test_unit_of_work_rolls_everything_back_on_error():
    with pytest.raises(RuntimeError):
        async with sql_unit_of_work() as uow:
            await uow.payments.add_if_absent(new_payment())
            await uow.outbox.add(event_type="payment.created", payload={})
            raise RuntimeError("сбой")

    assert await scalar("SELECT (SELECT count(*) FROM payments) + (SELECT count(*) FROM outbox)") == 0


async def test_transaction_refuses_session_with_open_transaction():
    async with session_scope() as session, transaction(session):
        with pytest.raises(RuntimeError, match="уже открыта транзакция"):
            async with transaction(session):
                pass


async def test_waiting_for_a_lock_is_cut_by_lock_timeout(monkeypatch):
    monkeypatch.setattr(get_settings(), "lock_timeout_ms", 100)

    async with sql_unit_of_work() as holder:
        await holder.payments.add_if_absent(new_payment("k1"))
        # именно lock timeout: statement_timeout тоже оборвал бы ожидание, но на секунды позже
        with pytest.raises(DBAPIError, match="lock timeout"):
            async with sql_unit_of_work() as waiting:
                await waiting.payments.add_if_absent(new_payment("k1"))

    assert await scalar("SELECT count(*) FROM payments") == 1


@pytest.mark.parametrize(
    ("change", "constraint"),
    [
        ("amount = 0", "ck_payments_amount_positive"),
        ("amount = -1", "ck_payments_amount_positive"),
        ("status = 'succeeded'", "ck_payments_processed_at_matches_status"),
        ("status = 'failed'", "ck_payments_processed_at_matches_status"),
        ("processed_at = now()", "ck_payments_processed_at_matches_status"),
    ],
)
async def test_database_rejects_inconsistent_payment(change, constraint):
    await add_payment()

    with pytest.raises(IntegrityError, match=constraint):
        await execute(f"UPDATE payments SET {change}")


async def test_database_rejects_duplicate_idempotency_key():
    await add_payment("k1")
    await add_payment("k2")

    with pytest.raises(IntegrityError, match="payments_idempotency_key_key"):
        await execute("UPDATE payments SET idempotency_key = 'k1'")
