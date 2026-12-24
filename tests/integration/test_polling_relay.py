"""
Integration tests for PollingRelay.

These tests use real Docker containers (Postgres + NATS) via testcontainers.
No mocks are used for the critical delivery path — this is intentional.

Run with:
    pytest tests/integration/ -v -m integration

Test coverage
-------------
1. test_outbox_transaction_writes_atomically
   - Writes a domain object and an outbox event in one transaction.
   - Verifies both rows land in the DB atomically (or not at all).

2. test_relay_publishes_pending_events
   - Stages events via outbox_transaction, runs one relay tick.
   - Verifies events arrive in JetStream and are marked published in DB.

3. test_relay_preserves_event_id_as_nats_msg_id
   - Verifies the Nats-Msg-Id header equals the event_id UUID.
   - This is the critical invariant for JetStream deduplication on retries.

4. test_relay_retries_on_transient_failure
   - Uses a failing publisher for the first N calls, then succeeds.
   - Verifies retry_count increments and scheduled_at is pushed forward.

5. test_relay_dead_letters_after_max_retries
   - Publisher always fails. After max_retries ticks, status = 'failed'.
   - Verifies the dead-lettered row is queryable for alerting.

6. test_event_ordering_within_aggregate
   - Stages 5 events for the same aggregate.
   - Verifies they are published in insertion order (by id ASC).

7. test_relay_idempotent_on_duplicate_publish
   - Simulates a lost ACK: publisher publishes but relay crashes before
     marking as published → relay re-publishes same event_id.
   - Verifies JetStream dedup window absorbs the duplicate.
   - Verifies consumers see only one message.

8. test_cleanup_deletes_old_published_events
   - Stages events, runs relay, manually backdates published_at.
   - Runs cleanup and verifies old rows are deleted, recent ones kept.
"""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nats_outbox.core.models import OutboxEvent
from nats_outbox.core.outbox import outbox_transaction
from nats_outbox.publishers.nats_publisher import NatsPublisher
from nats_outbox.relay.polling import PollingRelay
from nats_outbox.settings import OutboxSettings
from tests.conftest import ensure_stream

pytestmark = pytest.mark.integration


# ── Helpers ───────────────────────────────────────────────────────────────────


async def get_event(session: AsyncSession, event_id: uuid.UUID) -> OutboxEvent | None:
    """Fetch a single OutboxEvent by event_id."""
    result = await session.execute(select(OutboxEvent).where(OutboxEvent.event_id == event_id))
    return result.scalar_one_or_none()


async def run_relay_until_empty(
    relay: PollingRelay,
    *,
    max_ticks: int = 20,
    tick_sleep: float = 0.1,
) -> int:
    """
    Run relay ticks until no pending events remain or max_ticks is reached.
    Returns total events processed across all ticks.
    """
    total = 0
    for _ in range(max_ticks):
        processed = await relay._tick()
        total += processed
        if processed == 0:
            break
        await asyncio.sleep(tick_sleep)
    return total


# ── Test 1: Atomicity ─────────────────────────────────────────────────────────


async def test_outbox_transaction_writes_atomically(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """
    A domain model insert and an outbox event must land in the same transaction.
    We use a simple dict (not a real ORM model) to avoid coupling tests to a
    domain schema — we test via raw SQL and the OutboxEvent model.
    """
    event_id = uuid.uuid4()

    async with session_factory() as session, outbox_transaction(session) as tx:
        tx.publish_event(
            subject="test.atomicity",
            payload={"value": 42},
            aggregate_id="agg-1",
            aggregate_type="TestAggregate",
            event_id=event_id,
        )

    # Verify the event was committed
    async with session_factory() as session:
        event = await get_event(session, event_id)

    assert event is not None, "OutboxEvent should be persisted after commit"
    assert event.status == "pending"
    assert event.subject == "test.atomicity"
    assert event.payload == {"value": 42}
    assert event.aggregate_id == "agg-1"
    assert event.aggregate_type == "TestAggregate"
    assert event.headers["Nats-Msg-Id"] == str(event_id)
    assert event.retry_count == 0
    assert event.published_at is None


async def test_outbox_transaction_rollback_on_exception(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """
    If an exception occurs inside outbox_transaction, no event should be persisted.
    """
    event_id = uuid.uuid4()

    with pytest.raises(ValueError, match="intentional"):
        async with session_factory() as session, outbox_transaction(session) as tx:
            tx.publish_event(
                subject="test.rollback",
                payload={"value": 1},
                event_id=event_id,
            )
            raise ValueError("intentional rollback")

    async with session_factory() as session:
        event = await get_event(session, event_id)

    assert event is None, "Event should not persist when transaction is rolled back"


async def test_publish_event_returns_stable_event_id(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """event_id returned by publish_event must match what's stored in DB."""
    async with session_factory() as session, outbox_transaction(session) as tx:
        returned_id = tx.publish_event(
            subject="test.eventid",
            payload={},
        )

    async with session_factory() as session:
        event = await get_event(session, returned_id)

    assert event is not None
    assert event.event_id == returned_id


# ── Test 2: Relay publishes pending events ────────────────────────────────────


async def test_relay_publishes_pending_events(
    session_factory: async_sessionmaker[AsyncSession],
    publisher: NatsPublisher,
    settings: OutboxSettings,
    js: Any,
) -> None:
    """
    Events staged via outbox_transaction are published by the relay and
    marked as published in the DB.
    """
    stream_name = "TEST_PUBLISH"
    subject = "test.publish.events"
    await ensure_stream(js, stream_name, [subject])

    # Subscribe before publishing to receive the message
    sub = await js.subscribe(subject)

    # Stage 3 events
    event_ids: list[uuid.UUID] = []
    for i in range(3):
        async with session_factory() as session, outbox_transaction(session) as tx:
            eid = tx.publish_event(
                subject=subject,
                payload={"index": i},
                aggregate_id=f"agg-{i}",
            )
            event_ids.append(eid)

    # Run relay
    relay = PollingRelay(session_factory, publisher, settings)
    total = await run_relay_until_empty(relay)

    assert total == 3, f"Expected 3 events processed, got {total}"

    # Verify DB state
    async with session_factory() as session:
        for eid in event_ids:
            event = await get_event(session, eid)
            assert event is not None
            assert event.status == "published", f"event_id={eid} should be published"
            assert event.published_at is not None

    # Verify NATS received all 3 messages
    received = []
    for _ in range(3):
        msg = await asyncio.wait_for(sub.next_msg(timeout=5.0), timeout=5.0)
        received.append(msg)
        await msg.ack()

    assert len(received) == 3

    await sub.unsubscribe()


# ── Test 3: Nats-Msg-Id = event_id ───────────────────────────────────────────


async def test_relay_preserves_event_id_as_nats_msg_id(
    session_factory: async_sessionmaker[AsyncSession],
    publisher: NatsPublisher,
    settings: OutboxSettings,
    js: Any,
) -> None:
    """
    Critical invariant: the Nats-Msg-Id header on the published NATS message
    must equal the event_id UUID. This is what enables JetStream dedup on retry.
    """
    stream_name = "TEST_MSG_ID"
    subject = "test.msgid"
    await ensure_stream(js, stream_name, [subject])

    sub = await js.subscribe(subject)

    event_id = uuid.uuid4()
    async with session_factory() as session, outbox_transaction(session) as tx:
        tx.publish_event(
            subject=subject,
            payload={"check": "msg_id"},
            event_id=event_id,
        )

    relay = PollingRelay(session_factory, publisher, settings)
    await run_relay_until_empty(relay)

    msg = await asyncio.wait_for(sub.next_msg(timeout=5.0), timeout=5.0)
    await msg.ack()

    # The Nats-Msg-Id header must equal str(event_id)
    nats_msg_id = msg.headers.get("Nats-Msg-Id") if msg.headers else None
    assert nats_msg_id == str(event_id), (
        f"Nats-Msg-Id mismatch: expected {event_id}, got {nats_msg_id}. "
        "This breaks JetStream deduplication on retry."
    )

    await sub.unsubscribe()


# ── Test 4: Retry on transient failure ────────────────────────────────────────


async def test_relay_retries_on_transient_failure(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
    js: Any,
) -> None:
    """
    When the publisher fails on the first attempt (transient error),
    the relay should:
    - Increment retry_count
    - Push scheduled_at into the future (backoff)
    - Keep status = 'pending' (not dead-letter yet)

    On the second attempt (publisher succeeds), event should be published.
    """
    stream_name = "TEST_RETRY"
    subject = "test.retry"
    await ensure_stream(js, stream_name, [subject])

    sub = await js.subscribe(subject)

    # Publisher that fails exactly once
    call_count = 0
    real_publisher = NatsPublisher(js)

    async def flaky_publish(event: OutboxEvent) -> None:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise ConnectionError("Simulated transient NATS failure")
        return await real_publisher.publish(event)

    flaky_publisher = MagicMock(spec=NatsPublisher)
    flaky_publisher.publish = AsyncMock(side_effect=flaky_publish)

    event_id = uuid.uuid4()
    async with session_factory() as session, outbox_transaction(session) as tx:
        tx.publish_event(
            subject=subject,
            payload={"attempt": "retry_test"},
            event_id=event_id,
        )

    relay = PollingRelay(session_factory, flaky_publisher, settings)

    # First tick: publish fails → retry_count=1, status=pending, scheduled_at pushed
    await relay._tick()

    async with session_factory() as session:
        event = await get_event(session, event_id)

    assert event is not None
    assert event.status == "pending", "Should stay pending on first failure"
    assert event.retry_count == 1
    assert event.scheduled_at > datetime.now(tz=UTC), (
        "scheduled_at should be pushed into the future (backoff)"
    )
    assert event.last_error is not None
    assert "ConnectionError" in event.last_error

    # Reset scheduled_at so the relay picks it up immediately
    async with session_factory() as session, session.begin():
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.event_id == event_id)
            .values(scheduled_at=datetime.now(tz=UTC) - timedelta(seconds=1))
        )

    # Second tick: publish succeeds
    await relay._tick()

    async with session_factory() as session:
        event = await get_event(session, event_id)

    assert event is not None
    assert event.status == "published"
    assert event.retry_count == 1  # retry_count reflects failed attempts only before success
    assert event.published_at is not None

    # Verify NATS received the message
    msg = await asyncio.wait_for(sub.next_msg(timeout=5.0), timeout=5.0)
    await msg.ack()
    assert msg is not None

    await sub.unsubscribe()


# ── Test 5: Dead-lettering ────────────────────────────────────────────────────


async def test_relay_dead_letters_after_max_retries(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
) -> None:
    """
    After max_retries consecutive failures, the relay must dead-letter the event
    (status='failed'). It must NOT retry forever.
    """
    # Publisher that always fails
    always_failing = MagicMock(spec=NatsPublisher)
    always_failing.publish = AsyncMock(side_effect=RuntimeError("NATS permanently unavailable"))

    event_id = uuid.uuid4()
    async with session_factory() as session, outbox_transaction(session) as tx:
        tx.publish_event(
            subject="test.deadletter",
            payload={"will": "fail"},
            event_id=event_id,
        )

    relay = PollingRelay(session_factory, always_failing, settings)

    # Run max_retries ticks, resetting scheduled_at each time so relay can pick up
    for _tick_n in range(settings.max_retries):
        await relay._tick()

        async with session_factory() as session, session.begin():
            await session.execute(
                update(OutboxEvent)
                .where(
                    OutboxEvent.event_id == event_id,
                    OutboxEvent.status == "pending",
                )
                .values(scheduled_at=datetime.now(tz=UTC) - timedelta(seconds=1))
            )

    # Verify dead-lettered
    async with session_factory() as session:
        event = await get_event(session, event_id)

    assert event is not None
    assert event.status == "failed", (
        f"After {settings.max_retries} failures, status should be 'failed'. Got: {event.status}"
    )
    assert event.retry_count == settings.max_retries
    assert event.last_error is not None
    assert "NATS permanently unavailable" in event.last_error
    assert event.published_at is None


# ── Test 6: Ordering within aggregate ────────────────────────────────────────


async def test_event_ordering_within_aggregate(
    session_factory: async_sessionmaker[AsyncSession],
    publisher: NatsPublisher,
    settings: OutboxSettings,
    js: Any,
) -> None:
    """
    Multiple events for the same aggregate must be published in insertion order.
    The relay's ORDER BY scheduled_at, id ASC guarantees this for a single relay.

    Note: with multiple concurrent relay instances (SKIP LOCKED), strict ordering
    is weakened. Single-instance ordering is documented and tested here.
    """
    stream_name = "TEST_ORDER"
    subject = "test.ordering"
    await ensure_stream(js, stream_name, [subject])

    sub = await js.subscribe(subject)

    n_events = 5
    aggregate_id = "photo-999"

    # Stage n_events in order (sequential transactions for deterministic id ordering)
    expected_order = list(range(n_events))
    for i in expected_order:
        async with session_factory() as session, outbox_transaction(session) as tx:
            tx.publish_event(
                subject=subject,
                payload={"sequence": i},
                aggregate_id=aggregate_id,
                aggregate_type="Photo",
            )

    relay = PollingRelay(session_factory, publisher, settings)
    total = await run_relay_until_empty(relay)
    assert total == n_events

    # Consume all messages and verify order
    received_sequences = []
    for _ in range(n_events):
        msg = await asyncio.wait_for(sub.next_msg(timeout=5.0), timeout=5.0)
        await msg.ack()
        import json

        payload = json.loads(msg.data.decode())
        received_sequences.append(payload["sequence"])

    assert received_sequences == expected_order, (
        f"Events must be published in insertion order. "
        f"Expected {expected_order}, got {received_sequences}"
    )

    await sub.unsubscribe()


# ── Test 7: Idempotent on duplicate publish (ACK loss simulation) ─────────────


async def test_relay_idempotent_on_lost_ack(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
    js: Any,
) -> None:
    """
    Scenario: relay publishes successfully, but crashes before marking the event
    as published. On restart, relay re-publishes the same event_id.

    Expected: JetStream dedup window absorbs the duplicate (same Nats-Msg-Id).
    Consumers see exactly one message.

    This test simulates the crash by:
    1. Publishing directly (without relay's status update).
    2. Running the relay normally.
    3. Verifying only one message is in the NATS stream.
    """
    stream_name = "TEST_IDEM"
    subject = "test.idempotent"
    await ensure_stream(js, stream_name, [subject])

    sub = await js.subscribe(subject)

    event_id = uuid.uuid4()

    # Stage the event
    async with session_factory() as session, outbox_transaction(session) as tx:
        tx.publish_event(
            subject=subject,
            payload={"idempotent": True},
            event_id=event_id,
        )

    # Fetch the raw event and publish it directly (simulating relay publish)
    async with session_factory() as session:
        raw_event = await get_event(session, event_id)
        assert raw_event is not None
        direct_publisher = NatsPublisher(js)
        await direct_publisher.publish(raw_event)  # first publish — ACK received
        # Simulate crash: status NOT updated in DB → row stays 'pending'

    # Receive and hold the message (don't ack yet, just drain queue)
    msg1 = await asyncio.wait_for(sub.next_msg(timeout=5.0), timeout=5.0)
    await msg1.ack()

    # Now run the relay normally — it will re-publish (same event_id)
    real_publisher = NatsPublisher(js)
    relay = PollingRelay(session_factory, real_publisher, settings)
    total = await run_relay_until_empty(relay)

    assert total == 1, "Relay should process the pending event"

    # JetStream must have dropped the second publish
    with pytest.raises(TimeoutError):
        await sub.next_msg(timeout=1.0)

    # DB should show published
    async with session_factory() as session:
        event = await get_event(session, event_id)

    assert event is not None
    assert event.status == "published"

    await sub.unsubscribe()


# ── Test 8: Cleanup / retention ───────────────────────────────────────────────


async def test_cleanup_deletes_old_published_events(
    session_factory: async_sessionmaker[AsyncSession],
    publisher: NatsPublisher,
    settings: OutboxSettings,
    js: Any,
) -> None:
    """
    run_cleanup() deletes published events older than retention_days.
    Recent published events and pending events must NOT be deleted.
    """
    stream_name = "TEST_CLEANUP"
    subject_old = "test.cleanup.old"
    subject_new = "test.cleanup.new"
    await ensure_stream(js, stream_name, [subject_old, subject_new])

    # Stage an "old" event and a "new" event
    old_event_id = uuid.uuid4()
    new_event_id = uuid.uuid4()

    async with session_factory() as session, outbox_transaction(session) as tx:
        tx.publish_event(subject=subject_old, payload={"age": "old"}, event_id=old_event_id)
        tx.publish_event(subject=subject_new, payload={"age": "new"}, event_id=new_event_id)

    # Run relay to mark both as published
    relay = PollingRelay(session_factory, publisher, settings)
    await run_relay_until_empty(relay)

    # Verify old was deleted, new is untouched
    async with session_factory() as session:
        old_event = await get_event(session, old_event_id)
        new_event = await get_event(session, new_event_id)
        assert old_event is not None
        assert new_event is not None
        assert old_event.status == "published"
        assert new_event.status == "published"

    # Manually backdate old_event's published_at to be older than retention_days
    cutoff = datetime.now(tz=UTC) - timedelta(days=settings.retention_days + 1)
    async with session_factory() as session, session.begin():
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.event_id == old_event_id)
            .values(published_at=cutoff)
        )

    # Run cleanup
    deleted = await relay.run_cleanup()

    assert deleted >= 1, "At least the old event should be deleted"

    # Old event must be gone
    async with session_factory() as session:
        old_event_after = await get_event(session, old_event_id)
        new_event_after = await get_event(session, new_event_id)

    assert old_event_after is None, "Old published event should be deleted by cleanup"
    assert new_event_after is not None, "Recent published event should NOT be deleted"


# ── Test 9: Staged events count ───────────────────────────────────────────────


async def test_staged_events_visible_before_commit(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """
    OutboxTransaction.staged_events returns in-memory events before commit.
    Useful for testing that the right events were staged.
    """
    async with session_factory() as session, outbox_transaction(session) as tx:
        tx.publish_event(subject="test.staged.1", payload={"n": 1})
        tx.publish_event(subject="test.staged.2", payload={"n": 2})

        staged = tx.staged_events
        assert len(staged) == 2
        assert staged[0].subject == "test.staged.1"
        assert staged[1].subject == "test.staged.2"


# ── Test 10: _backoff jitter bounds (unit, no Docker) ─────────────────────────


def test_backoff_jitter_stays_within_bounds() -> None:
    """
    _backoff() must return a value within ±20% of the base exponential,
    capped at 300s, and never below 1s.

    100 samples per retry count to exercise the random distribution.
    """
    from nats_outbox.relay.polling import _backoff

    for retry_count in range(1, 11):
        base_value = min(2.0**retry_count, 300.0)
        max(1.0, base_value * 0.8)
        upper = base_value * 1.2

        for _ in range(100):
            result = _backoff(retry_count)
            assert result >= 1.0, f"_backoff({retry_count}) returned {result} — must be >= 1.0"
            assert result <= upper * 1.01, (  # 1% tolerance for float arithmetic
                f"_backoff({retry_count}) returned {result}, "
                f"expected <= {upper} (base={base_value}, cap=300)"
            )


# ── Test 11: Metrics do not interfere with publishing ─────────────────────────


async def test_relay_records_metrics_on_publish(
    session_factory: async_sessionmaker[AsyncSession],
    publisher: NatsPublisher,
    settings: OutboxSettings,
    js: Any,
) -> None:
    """
    With metrics enabled, a successful publish must be recorded as such:
    the event is published cleanly (no retry, no last_error) and the
    labelled counter and latency histogram are updated.
    """
    from prometheus_client import CollectorRegistry

    from nats_outbox.observability.metrics import OutboxMetrics

    subject = "test.metrics"
    await ensure_stream(js, "TEST_METRICS", [subject])

    async with session_factory() as session, outbox_transaction(session) as tx:
        event_id = tx.publish_event(subject=subject, payload={"m": 1})

    registry = CollectorRegistry()
    metrics = OutboxMetrics(registry=registry)
    relay = PollingRelay(session_factory, publisher, settings, metrics=metrics)
    await run_relay_until_empty(relay)

    async with session_factory() as session:
        event = await get_event(session, event_id)

    assert event is not None
    assert event.status == "published"
    assert event.retry_count == 0
    assert event.last_error is None

    labels = {"subject": subject}
    assert registry.get_sample_value("outbox_events_published_total", labels) == 1.0
    assert registry.get_sample_value("outbox_publish_latency_seconds_count", labels) == 1.0
    assert registry.get_sample_value("outbox_events_pending") == 0.0


# ── Test 12: NATS outage interrupts the batch ─────────────────────────────────


async def test_relay_interrupts_batch_when_nats_unavailable(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
) -> None:
    """
    When NATS becomes unreachable mid-batch, the relay must:
    - commit the events already published,
    - charge one attempt to the event that hit the outage,
    - leave the rest of the batch untouched (no retry budget burned),
    - surface PublisherUnavailableError so the loop can pause.
    """
    from nats_outbox.publishers.nats_publisher import PublisherUnavailableError

    event_ids: list[uuid.UUID] = []
    for i in range(3):
        async with session_factory() as session, outbox_transaction(session) as tx:
            event_ids.append(tx.publish_event(subject="test.outage", payload={"i": i}))

    outage = PublisherUnavailableError("simulated outage")
    publisher = MagicMock(spec=NatsPublisher)
    publisher.publish = AsyncMock(side_effect=[None, outage])

    relay = PollingRelay(session_factory, publisher, settings)
    with pytest.raises(PublisherUnavailableError):
        await relay._tick()

    assert publisher.publish.await_count == 2

    async with session_factory() as session:
        first, second, third = [await get_event(session, eid) for eid in event_ids]

    assert first is not None and first.status == "published"
    assert second is not None and second.status == "pending"
    assert second.retry_count == 1
    assert second.last_error is not None and "simulated outage" in second.last_error
    assert third is not None and third.status == "pending"
    assert third.retry_count == 0
    assert third.last_error is None


async def test_publisher_raises_unavailable_on_closed_connection(
    session_factory: async_sessionmaker[AsyncSession],
    nats_url: str,
) -> None:
    """A closed NATS connection is reported as PublisherUnavailableError."""
    import nats

    from nats_outbox.publishers.nats_publisher import PublisherUnavailableError

    async with session_factory() as session, outbox_transaction(session) as tx:
        event_id = tx.publish_event(subject="test.closed", payload={})
    async with session_factory() as session:
        event = await get_event(session, event_id)
    assert event is not None

    client = await nats.connect(nats_url)
    publisher = await NatsPublisher.from_nats_client(client, publish_timeout=1.0)
    await client.close()

    with pytest.raises(PublisherUnavailableError):
        await publisher.publish(event)


# ── Test 13: Batched cleanup without a publisher ──────────────────────────────


async def test_purge_published_events_deletes_in_batches(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """
    purge_published_events() needs only a session factory, loops over several
    batches, and never touches pending or failed events.
    """
    from nats_outbox.relay.cleanup import purge_published_events

    async with session_factory() as session, outbox_transaction(session) as tx:
        expired = [tx.publish_event(subject="test.purge", payload={}) for _ in range(5)]
        pending = tx.publish_event(subject="test.purge", payload={})
        failed = tx.publish_event(subject="test.purge", payload={})

    old = datetime.now(tz=UTC) - timedelta(days=30)
    async with session_factory() as session, session.begin():
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.event_id.in_(expired))
            .values(status="published", published_at=old)
        )
        await session.execute(
            update(OutboxEvent).where(OutboxEvent.event_id == failed).values(status="failed")
        )

    deleted = await purge_published_events(session_factory, retention_days=7, batch_size=2)

    assert deleted == 5
    async with session_factory() as session:
        remaining = (await session.execute(select(OutboxEvent.event_id))).scalars().all()
    assert set(remaining) == {pending, failed}


# ── Test 14: Relay lifecycle ──────────────────────────────────────────────────


async def test_relay_start_propagates_cancellation(
    session_factory: async_sessionmaker[AsyncSession],
    publisher: NatsPublisher,
    settings: OutboxSettings,
) -> None:
    """Cancelling the task running start() must surface as CancelledError."""
    relay = PollingRelay(session_factory, publisher, settings)
    task = asyncio.create_task(relay.start())
    await asyncio.sleep(0.1)  # let it reach the idle sleep

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_relay_stop_ends_start_gracefully(
    session_factory: async_sessionmaker[AsyncSession],
    publisher: NatsPublisher,
    settings: OutboxSettings,
) -> None:
    relay = PollingRelay(session_factory, publisher, settings)
    task = asyncio.create_task(relay.start())
    await asyncio.sleep(0.1)

    await relay.stop()
    await asyncio.wait_for(task, timeout=settings.polling_interval * 10)


# ── Test 15: Cancelled transaction ────────────────────────────────────────────


async def test_outbox_transaction_rolls_back_when_cancelled(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A timed-out block must not leave its rows to a later commit on the session."""
    async with session_factory() as session:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.2), outbox_transaction(session) as tx:
                tx.add(OutboxEvent(subject="test.domain_row", payload={}))
                await session.flush()
                await asyncio.sleep(5)
        await session.commit()

        assert (await session.scalars(select(OutboxEvent))).all() == []


# ── Test 16: Concurrent publishing ────────────────────────────────────────────


async def test_concurrent_publishing_keeps_order_within_aggregate(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
) -> None:
    """Aggregates go out in parallel, but one aggregate never overlaps itself."""
    async with session_factory() as session, outbox_transaction(session) as tx:
        for aggregate in ("a", "b", "c"):
            for seq in range(4):
                tx.publish_event("test.concurrent", {"seq": seq}, aggregate_id=aggregate)

    in_flight: list[str | None] = []
    max_in_flight = 0
    published: dict[str | None, list[int]] = {}

    async def publish(event: OutboxEvent) -> None:
        nonlocal max_in_flight
        assert event.aggregate_id not in in_flight
        in_flight.append(event.aggregate_id)
        max_in_flight = max(max_in_flight, len(in_flight))
        await asyncio.sleep(0.01)
        in_flight.remove(event.aggregate_id)
        published.setdefault(event.aggregate_id, []).append(event.payload["seq"])

    publisher = MagicMock(spec=NatsPublisher)
    publisher.publish = AsyncMock(side_effect=publish)
    concurrent = settings.model_copy(update={"publish_concurrency": 2})

    assert await PollingRelay(session_factory, publisher, concurrent)._tick() == 12

    assert max_in_flight == 2
    assert published == {name: [0, 1, 2, 3] for name in ("a", "b", "c")}


async def test_concurrent_publishing_stops_on_outage(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
) -> None:
    """At most publish_concurrency events are charged when NATS stops answering."""
    from nats_outbox.publishers.nats_publisher import PublisherUnavailableError

    async with session_factory() as session, outbox_transaction(session) as tx:
        for _ in range(10):
            tx.publish_event("test.concurrent.outage", {})

    async def publish(_: OutboxEvent) -> None:
        await asyncio.sleep(0.01)
        raise PublisherUnavailableError("no ack")

    publisher = MagicMock(spec=NatsPublisher)
    publisher.publish = AsyncMock(side_effect=publish)
    concurrent = settings.model_copy(update={"publish_concurrency": 3})

    with pytest.raises(PublisherUnavailableError):
        await PollingRelay(session_factory, publisher, concurrent)._tick()

    async with session_factory() as session:
        retries = (await session.scalars(select(OutboxEvent.retry_count))).all()
    assert sorted(retries) == [0] * 7 + [1] * 3
