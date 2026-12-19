"""Миграции на отдельной базе, через CLI alembic, как их запускает entrypoint."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from urllib.parse import urlsplit

import asyncpg
import pytest

from app.core.config import get_settings
from app.core.db import MIGRATION_LOCK_KEY
from tests.conftest import PROJECT_DIR

WAITING_MIGRATIONS = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"


def alembic(database_url: str, *args: str) -> None:
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=PROJECT_DIR,
        env={**os.environ, "DATABASE_URL": database_url},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.fixture
async def empty_database():
    url = get_settings().database_url
    name = urlsplit(url).path.lstrip("/") + "_migrations"
    server = url.rsplit("/", 1)[0]
    admin = await asyncpg.connect(server.replace("+asyncpg", "") + "/postgres")
    try:
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}"')
        await admin.execute(f'CREATE DATABASE "{name}"')
        yield f"{server}/{name}"
        await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    finally:
        await admin.close()


@pytest.fixture
async def connection(empty_database):
    conn = await asyncpg.connect(empty_database.replace("+asyncpg", ""))
    yield conn
    await conn.close()


async def test_upgrade_matches_models_and_downgrade_leaves_nothing(empty_database, connection):
    alembic(empty_database, "upgrade", "head")
    alembic(empty_database, "check")

    alembic(empty_database, "downgrade", "base")
    leftovers = await connection.fetch(
        "SELECT relname AS name FROM pg_class WHERE relnamespace = 'public'::regnamespace"
        " AND relname NOT LIKE 'alembic_version%'"
        " UNION ALL SELECT typname FROM pg_type WHERE typnamespace = 'public'::regnamespace AND typtype = 'e'"
    )
    assert leftovers == []

    alembic(empty_database, "upgrade", "head")


async def test_existing_rows_survive_0002_in_both_directions(empty_database, connection):
    alembic(empty_database, "upgrade", "0001")
    await connection.execute(
        """
        INSERT INTO payments (id, amount, currency, description, status, idempotency_key, request_hash,
                              webhook_url, processed_at)
        VALUES (gen_random_uuid(), 1, 'RUB', '', 'pending', 'a', 'h', 'http://c.example', NULL),
               (gen_random_uuid(), 2, 'USD', '', 'succeeded', 'b', 'h', 'http://c.example', now());
        INSERT INTO outbox (event_type, payload) VALUES ('payment.created', '{}');
        """
    )

    alembic(empty_database, "upgrade", "0002")
    assert await connection.fetchval("SELECT sum(webhook_attempts) FROM payments") == 0
    # неопубликованное событие готово к отправке сразу
    assert await connection.fetchval("SELECT next_attempt_at <= now() FROM outbox")
    index = await connection.fetchval(
        "SELECT indexdef FROM pg_indexes WHERE indexname = 'ix_outbox_unpublished'"
    )
    assert "(next_attempt_at, id) WHERE (published_at IS NULL)" in index

    alembic(empty_database, "downgrade", "0001")
    assert await connection.fetchval("SELECT count(*) FROM payments") == 2
    index = await connection.fetchval(
        "SELECT indexdef FROM pg_indexes WHERE indexname = 'ix_outbox_unpublished'"
    )
    assert "(id) WHERE (published_at IS NULL)" in index


async def test_instances_starting_together_migrate_in_turn(empty_database, connection):
    async with asyncio.timeout(30):
        async with connection.transaction():
            await connection.execute(f"SELECT pg_advisory_xact_lock({MIGRATION_LOCK_KEY})")
            upgrades = [
                asyncio.create_task(asyncio.to_thread(alembic, empty_database, "upgrade", "head"))
                for _ in range(2)
            ]
            while await connection.fetchval(WAITING_MIGRATIONS) < 2:
                assert not any(upgrade.done() for upgrade in upgrades), "миграция не дождалась блокировки"
                await asyncio.sleep(0.05)
        await asyncio.gather(*upgrades)

    assert await connection.fetchval("SELECT version_num FROM alembic_version") == "0002"


async def test_database_url_with_percent_encoded_password(empty_database):
    password = urlsplit(empty_database).password
    encoded = "".join(f"%{byte:02X}" for byte in password.encode())

    alembic(empty_database.replace(f":{password}@", f":{encoded}@", 1), "upgrade", "head")
