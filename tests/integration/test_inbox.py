"""Integration tests for InboxDeduplicator (consumer-side deduplication)."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nats_outbox.core.inbox import InboxDeduplicator, InboxEvent
from nats_outbox.relay.cleanup import purge_inbox_events

pytestmark = pytest.mark.integration


async def test_second_delivery_is_duplicate(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event_id = uuid.uuid4()

    for expected in (False, True):
        async with session_factory() as session, session.begin():
            dedup = InboxDeduplicator(session, consumer_group="billing")
            assert await dedup.is_duplicate(event_id) is expected


async def test_consumer_groups_deduplicate_independently(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event_id = uuid.uuid4()

    async with session_factory() as session, session.begin():
        assert not await InboxDeduplicator(session, "billing").is_duplicate(event_id)
        assert not await InboxDeduplicator(session, "analytics").is_duplicate(event_id)


async def test_rolled_back_processing_is_not_recorded(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """If the business transaction fails, the event must be processed again."""
    event_id = uuid.uuid4()

    with pytest.raises(RuntimeError):
        async with session_factory() as session, session.begin():
            assert not await InboxDeduplicator(session, "billing").is_duplicate(event_id)
            raise RuntimeError("business logic failed")

    async with session_factory() as session, session.begin():
        assert not await InboxDeduplicator(session, "billing").is_duplicate(event_id)


async def test_purge_inbox_events_keeps_recent_rows(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    old = datetime.now(tz=UTC) - timedelta(days=60)
    recent = uuid.uuid4()
    async with session_factory() as session, session.begin():
        session.add_all(
            InboxEvent(event_id=uuid.uuid4(), consumer_group="billing", processed_at=old)
            for _ in range(5)
        )
        session.add(InboxEvent(event_id=recent, consumer_group="billing"))

    assert await purge_inbox_events(session_factory, retention_days=30, batch_size=2) == 5

    async with session_factory() as session:
        assert (await session.scalars(select(InboxEvent.event_id))).all() == [recent]
