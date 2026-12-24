"""The SQL migrations and the SQLAlchemy models must describe the same schema."""

from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped, unused-ignore]
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

pytestmark = pytest.mark.integration

MIGRATIONS = sorted((Path(__file__).parents[2] / "migrations").glob("*.sql"))

COLUMNS = """
    SELECT table_name, column_name, data_type, character_maximum_length, is_nullable, column_default
    FROM information_schema.columns
    WHERE table_name IN ('outbox_events', 'inbox_events') ORDER BY 1, 2
"""
INDEXES = """
    SELECT tablename, regexp_replace(indexdef, 'INDEX \\S+_pkey|INDEX pk_\\S+', 'INDEX pk')
    FROM pg_indexes WHERE tablename IN ('outbox_events', 'inbox_events') ORDER BY 1, 2
"""
CHECKS = "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conname LIKE 'chk_%'"


async def _describe(conn: Any) -> list[list[tuple[Any, ...]]]:
    return [[tuple(r) for r in await conn.fetch(q)] for q in (COLUMNS, INDEXES, CHECKS)]


async def test_migrations_match_models(engine: AsyncEngine, db_url: str) -> None:
    dsn = db_url.replace("+asyncpg", "")
    admin = await asyncpg.connect(dsn)
    await admin.execute("CREATE DATABASE from_migrations")
    migrated = await asyncpg.connect(dsn, database="from_migrations")
    try:
        for path in MIGRATIONS:
            await migrated.execute(path.read_text())
        assert await _describe(migrated) == await _describe(admin)
    finally:
        await migrated.close()
        await admin.execute("DROP DATABASE from_migrations")
        await admin.close()
