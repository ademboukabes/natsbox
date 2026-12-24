"""
Regression tests: a NATS outage delays events, it never dead-letters them.

The outage is simulated with a TCP proxy in front of the real NATS container,
so the client goes through its real disconnect/reconnect path without
disturbing the session-scoped connection used by other tests.
"""

import asyncio
import contextlib
import os
import signal
import subprocess
import sys
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Any
from unittest.mock import AsyncMock, MagicMock, PropertyMock
from urllib.parse import urlparse

import nats
import pytest
from nats.aio.client import Client as NatsClient
from prometheus_client import CollectorRegistry
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from nats_outbox import cli
from nats_outbox.core.models import OutboxEvent
from nats_outbox.core.outbox import outbox_transaction
from nats_outbox.observability.metrics import OutboxMetrics
from nats_outbox.publishers.nats_publisher import NatsPublisher, PublisherUnavailableError
from nats_outbox.relay import polling
from nats_outbox.relay.polling import PollingRelay
from nats_outbox.settings import OutboxSettings
from tests.conftest import ensure_stream

pytestmark = pytest.mark.integration


class NatsProxy:
    """TCP proxy to NATS that can be cut and restored on the same port."""

    def __init__(self, upstream_url: str) -> None:
        self._thawed = asyncio.Event()
        self._thawed.set()
        url = urlparse(upstream_url)
        self._upstream = (url.hostname, url.port)
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()
        self._port = 0

    @property
    def url(self) -> str:
        return f"nats://127.0.0.1:{self._port}"

    async def up(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", self._port)
        self._port = self._server.sockets[0].getsockname()[1]

    async def down(self) -> None:
        if self._server is not None:
            self._server.close()
            self._server = None
        for writer in list(self._writers):
            writer.close()

    def freeze(self) -> None:
        """Keep connections open but stop reading, like a hung server."""
        self._thawed.clear()

    def thaw(self) -> None:
        self._thawed.set()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        up_reader, up_writer = await asyncio.open_connection(*self._upstream)
        self._writers |= {writer, up_writer}
        await asyncio.gather(self._pipe(reader, up_writer), self._pipe(up_reader, writer))
        self._writers -= {writer, up_writer}

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(OSError):
            while data := await reader.read(65536):
                await self._thawed.wait()
                writer.write(data)
                await writer.drain()
        writer.close()


@pytest.fixture
async def proxy(nats_url: str) -> AsyncGenerator[NatsProxy, None]:
    proxy = NatsProxy(nats_url)
    await proxy.up()
    yield proxy
    await proxy.down()


async def _ignore_error(_: Exception) -> None:
    """Silence nats-py's default logging of every failed reconnect."""


async def _until(condition: Callable[[], Awaitable[bool]], timeout: float = 10.0) -> None:
    async with asyncio.timeout(timeout):
        while not await condition():
            await asyncio.sleep(0.02)


async def _fetch(factory: async_sessionmaker[AsyncSession], event_id: uuid.UUID) -> OutboxEvent:
    async with factory() as session:
        result = await session.execute(select(OutboxEvent).where(OutboxEvent.event_id == event_id))
        return result.scalar_one()


async def _stage(factory: async_sessionmaker[AsyncSession], subject: str) -> uuid.UUID:
    async with factory() as session, outbox_transaction(session) as tx:
        return tx.publish_event(subject=subject, payload={})


async def test_relay_waits_out_outage_then_publishes(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
    js: Any,
    proxy: NatsProxy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    subject = "test.outage.recovery"
    await ensure_stream(js, "TEST_OUTAGE_RECOVERY", [subject])

    client = await nats.connect(
        proxy.url,
        max_reconnect_attempts=-1,
        reconnect_time_wait=0.05,
        error_cb=_ignore_error,
    )
    publisher = await NatsPublisher.from_nats_client(client, publish_timeout=0.5)
    publish = AsyncMock(wraps=publisher.publish)
    monkeypatch.setattr(publisher, "publish", publish)
    monkeypatch.setattr(polling, "_PENDING_GAUGE_INTERVAL", 0.05)
    registry = CollectorRegistry()
    metrics = OutboxMetrics(registry=registry)
    relay = PollingRelay(session_factory, publisher, settings, metrics=metrics)
    task = asyncio.create_task(relay.start())

    async def disconnected() -> bool:
        return not publisher.is_connected

    async def gauge_sees_event() -> bool:
        return registry.get_sample_value("outbox_events_pending") == 1.0

    async def published() -> bool:
        return (await _fetch(session_factory, event_id)).status == "published"

    try:
        await proxy.down()
        await _until(disconnected)
        event_id = await _stage(session_factory, subject)
        # The backlog stays visible to alerting while NATS is down.
        await _until(gauge_sees_event)
        # Long enough for many polling intervals (0.05s).
        await asyncio.sleep(0.5)

        publish.assert_not_awaited()
        event = await _fetch(session_factory, event_id)
        assert (event.status, event.retry_count, event.last_error) == ("pending", 0, None)

        await proxy.up()
        await _until(published)
        assert (await _fetch(session_factory, event_id)).retry_count == 0
    finally:
        await relay.stop()
        await asyncio.wait_for(task, timeout=5)
        await client.close()


async def test_connection_lost_during_publish_is_not_charged(
    session_factory: async_sessionmaker[AsyncSession],
    settings: OutboxSettings,
) -> None:
    event_id = await _stage(session_factory, "test.outage.midpublish")
    publisher = MagicMock(spec=NatsPublisher)
    publisher.publish = AsyncMock(side_effect=PublisherUnavailableError("connection lost"))
    type(publisher).is_connected = PropertyMock(return_value=False)

    with pytest.raises(PublisherUnavailableError):
        await PollingRelay(session_factory, publisher, settings)._tick()

    event = await _fetch(session_factory, event_id)
    assert (event.status, event.retry_count, event.last_error) == ("pending", 0, None)


async def test_cli_relay_never_stops_reconnecting(
    settings: OutboxSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    connect = AsyncMock(side_effect=RuntimeError("stop here"))
    monkeypatch.setattr(NatsClient, "connect", connect)

    with pytest.raises(RuntimeError, match="stop here"):
        await cli._start_polling_relay(settings)

    assert connect.await_args is not None
    assert connect.await_args.kwargs["max_reconnect_attempts"] == -1


@pytest.mark.parametrize("state", ["connected", "reconnecting", "closed"])
async def test_close_nats_works_in_every_connection_state(proxy: NatsProxy, state: str) -> None:
    client = await nats.connect(
        proxy.url,
        max_reconnect_attempts=-1,
        reconnect_time_wait=0.05,
        error_cb=_ignore_error,
    )

    async def reconnecting() -> bool:
        return client.is_reconnecting

    if state == "reconnecting":
        await proxy.down()
        await _until(reconnecting)
    elif state == "closed":
        await client.close()

    await cli._close_nats(client)

    assert client.is_closed


async def test_close_nats_gives_up_on_a_hung_server(
    proxy: NatsProxy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(cli, "_NATS_CLOSE_TIMEOUT", 0.2)
    client = await nats.connect(proxy.url, error_cb=_ignore_error, allow_reconnect=False)
    proxy.freeze()

    async def flood() -> None:
        while True:
            await client.publish("test.hung", b"x" * 500_000)

    # Fill the socket buffers until publishing blocks, so close() cannot flush.
    flooding = asyncio.create_task(flood())
    await asyncio.sleep(0.3)
    try:
        await asyncio.wait_for(cli._close_nats(client), timeout=3)
    finally:
        flooding.cancel()
        proxy.thaw()


def test_relay_stops_cleanly_while_nats_is_down_at_startup(db_url: str) -> None:
    env = {**os.environ, "OUTBOX_DATABASE_URL": db_url, "OUTBOX_NATS_URL": "nats://127.0.0.1:1"}
    process = subprocess.Popen(
        [sys.executable, "-m", "nats_outbox.cli", "relay", "start"],
        env=env,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stderr is not None
        for line in process.stderr:
            if "Waiting for the NATS connection" in line:
                break
        process.send_signal(signal.SIGTERM)
        assert process.wait(timeout=10) == 0
    finally:
        process.kill()
        process.communicate()
