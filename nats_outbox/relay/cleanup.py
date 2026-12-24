"""
Retention cleanup for published outbox events and processed inbox rows.

Kept separate from the relay loop: cleanup only needs the database, so it can
run as a cron job even while NATS is unavailable.

Rows are deleted in bounded batches, each in its own short transaction, so a
large backlog never turns into one long-running DELETE holding locks and
generating a burst of dead tuples.
"""

import logging
from datetime import UTC, datetime, timedelta
from typing import Any, cast

from sqlalchemy import ColumnElement, delete, select
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..core.inbox import InboxEvent
from ..core.models import OutboxEvent

logger = logging.getLogger(__name__)


async def purge_published_events(
    session_factory: async_sessionmaker[AsyncSession],
    retention_days: int,
    *,
    batch_size: int = 1000,
) -> int:
    """
    Delete published events whose published_at is older than retention_days.

    Pending and failed events are never touched. Returns the number of rows
    deleted.
    """
    cutoff = datetime.now(tz=UTC) - timedelta(days=retention_days)
    total = await _delete_in_batches(
        session_factory,
        OutboxEvent,
        (OutboxEvent.status == "published", OutboxEvent.published_at < cutoff),
        batch_size,
    )
    logger.info("Cleanup: deleted %d published event(s) older than %d days", total, retention_days)
    return total


async def purge_inbox_events(
    session_factory: async_sessionmaker[AsyncSession],
    retention_days: int,
    *,
    batch_size: int = 1000,
) -> int:
    """
    Delete inbox rows whose processed_at is older than retention_days.

    Once its row is gone, a redelivered event is processed again: keep rows for
    longer than an event can stay in the stream. Returns the number of rows
    deleted.
    """
    cutoff = datetime.now(tz=UTC) - timedelta(days=retention_days)
    total = await _delete_in_batches(
        session_factory, InboxEvent, (InboxEvent.processed_at < cutoff,), batch_size
    )
    logger.info("Cleanup: deleted %d inbox row(s) older than %d days", total, retention_days)
    return total


async def _delete_in_batches(
    session_factory: async_sessionmaker[AsyncSession],
    model: type[OutboxEvent] | type[InboxEvent],
    conditions: tuple[ColumnElement[bool], ...],
    batch_size: int,
) -> int:
    expired_ids = (
        select(model.id)
        .where(*conditions)
        .limit(batch_size)
        .with_for_update(skip_locked=True)
        .scalar_subquery()
    )
    total = 0
    while True:
        async with session_factory() as session, session.begin():
            result = await session.execute(delete(model).where(model.id.in_(expired_ids)))
            deleted = cast(CursorResult[Any], result).rowcount
        total += deleted
        if deleted < batch_size:
            return total
