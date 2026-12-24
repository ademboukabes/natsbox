"""
CLI entry point: `nats-outbox relay start`

Requires: pip install nats-outbox[cli]
"""

import asyncio
import contextlib
import logging
import signal
import sys
import uuid as _uuid
from datetime import UTC, datetime
from typing import Any

try:
    import typer
except ImportError:
    print(
        "typer is not installed. Install the CLI extra: pip install nats-outbox[cli]",
        file=sys.stderr,
    )
    sys.exit(1)

from nats.aio.client import Client as NatsClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from .publishers.nats_publisher import NatsPublisher
from .relay.cleanup import purge_inbox_events, purge_published_events
from .relay.polling import PollingRelay
from .settings import OutboxSettings

app = typer.Typer(
    name="nats-outbox",
    help="nats-outbox — Transactional Outbox relay for PostgreSQL + NATS JetStream",
    no_args_is_help=True,
    # Locals include the settings, hence the database password.
    pretty_exceptions_show_locals=False,
)
relay_app = typer.Typer(help="Relay worker commands")
app.add_typer(relay_app, name="relay")
inbox_app = typer.Typer(help="Consumer inbox commands", no_args_is_help=True)
app.add_typer(inbox_app, name="inbox")

logger = logging.getLogger(__name__)

_NATS_CLOSE_TIMEOUT = 5.0


def _env_file_option() -> Any:
    return typer.Option(
        None,
        "--env-file",
        help="Path to a .env file. Overrides default .env lookup.",
    )


def _configure_logging(log_level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )


def _load_settings(env_file: str | None) -> OutboxSettings:
    if env_file:
        return OutboxSettings(_env_file=env_file)  # type: ignore[call-arg]
    return OutboxSettings()  # type: ignore[call-arg]


@relay_app.command("start")
def start(
    strategy: str = typer.Option(
        "polling",
        "--strategy",
        "-s",
        help="Relay strategy: 'polling' (V1, stable) or 'wal' (V2, not yet implemented).",
    ),
    log_level: str = typer.Option(
        "INFO",
        "--log-level",
        "-l",
        help="Logging level: DEBUG, INFO, WARNING, ERROR.",
    ),
    env_file: str | None = _env_file_option(),
) -> None:
    """
    Start the outbox relay worker.

    Reads configuration from environment variables (OUTBOX_* prefix) or a .env file.
    Runs until SIGTERM or SIGINT is received, then shuts down gracefully.

    Example:
        OUTBOX_DATABASE_URL=postgresql+asyncpg://... \\
        OUTBOX_NATS_URL=nats://localhost:4222 \\
        nats-outbox relay start --strategy polling
    """
    _configure_logging(log_level)

    if strategy not in ("polling", "wal"):
        typer.echo(f"Unknown strategy: {strategy!r}. Choose 'polling' or 'wal'.", err=True)
        raise typer.Exit(code=1)

    if strategy == "wal":
        typer.echo(
            "WAL tailing (V2) is not yet implemented. Use --strategy polling.",
            err=True,
        )
        raise typer.Exit(code=1)

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_start_polling_relay(_load_settings(env_file)))


@relay_app.command("cleanup")
def cleanup(
    log_level: str = typer.Option("INFO", "--log-level", "-l"),
    env_file: str | None = _env_file_option(),
) -> None:
    """
    Delete published events older than retention_days (one-shot, then exits).

    Useful as a cron job:
        0 3 * * * nats-outbox relay cleanup
    """
    _configure_logging(log_level)
    deleted = asyncio.run(_run_cleanup(_load_settings(env_file)))
    typer.echo(f"Cleanup complete: {deleted} row(s) deleted.")


@inbox_app.command("cleanup")
def inbox_cleanup(
    log_level: str = typer.Option("INFO", "--log-level", "-l"),
    env_file: str | None = _env_file_option(),
) -> None:
    """
    Delete inbox rows older than inbox_retention_days (one-shot, then exits).

    Run it against the consumer's database. The retention must be longer than
    an event can stay in the stream, otherwise a late redelivery is processed
    twice.
    """
    _configure_logging(log_level)
    deleted = asyncio.run(_run_inbox_cleanup(_load_settings(env_file)))
    typer.echo(f"Inbox cleanup complete: {deleted} row(s) deleted.")


@relay_app.command("requeue")
def requeue(
    event_id: str | None = typer.Option(
        None,
        "--event-id",
        "-e",
        help=(
            "UUID of a specific failed event to requeue. "
            "If omitted, ALL events with status='failed' are requeued."
        ),
    ),
    dry_run: bool = typer.Option(
        False,
        "--dry-run",
        help="Print how many rows would be affected without modifying the database.",
    ),
    log_level: str = typer.Option("INFO", "--log-level", "-l"),
    env_file: str | None = _env_file_option(),
) -> None:
    """
    Reset dead-lettered (status='failed') events back to 'pending' for retry.

    Always run with --dry-run first to see how many events are affected.

    Examples:

        # See how many failed events exist:
        nats-outbox relay requeue --dry-run

        # Requeue a single event by UUID:
        nats-outbox relay requeue --event-id 550e8400-e29b-41d4-a716-446655440000

        # Requeue all failed events:
        nats-outbox relay requeue
    """
    _configure_logging(log_level)

    if event_id is not None:
        try:
            _uuid.UUID(event_id)
        except ValueError:
            typer.echo(f"Invalid UUID: {event_id!r}", err=True)
            raise typer.Exit(code=1) from None

    count = asyncio.run(_run_requeue(_load_settings(env_file), event_id=event_id, dry_run=dry_run))
    action = "Would requeue" if dry_run else "Requeued"
    typer.echo(f"{action} {count} event(s).")


# ── Async implementations ──────────────────────────────────────────────────────


async def _start_polling_relay(settings: OutboxSettings) -> None:
    """Build and run the polling relay until stopped."""
    engine = create_async_engine(
        settings.database_url,
        pool_pre_ping=True,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
    )
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    nc = NatsClient()
    publisher = await NatsPublisher.from_nats_client(nc, publish_timeout=settings.publish_timeout)

    # Optional metrics
    metrics = None
    if settings.metrics_port > 0:
        try:
            from .observability.metrics import OutboxMetrics, start_metrics_server

            metrics = OutboxMetrics()
            await start_metrics_server(settings.metrics_port)
        except ImportError:
            logger.warning(
                "prometheus-client not installed; metrics disabled. "
                "Install with: pip install nats-outbox[metrics]"
            )

    relay = PollingRelay(session_factory, publisher, settings, metrics=metrics)

    loop = asyncio.get_running_loop()
    # The event loop only keeps weak references to tasks; hold them until done.
    stop_tasks: set[asyncio.Task[None]] = set()

    def _request_stop() -> None:
        task = asyncio.create_task(relay.stop())
        stop_tasks.add(task)
        task.add_done_callback(stop_tasks.discard)

    loop.add_signal_handler(signal.SIGTERM, _request_stop)
    loop.add_signal_handler(signal.SIGINT, _request_stop)

    # Connect in the background: signals and metrics must work even if NATS is
    # down at startup. The relay waits until the client is connected.
    # -1 = never give up. By default nats-py closes the client for good after 60
    # attempts per server (~2 min), leaving a live relay that cannot publish.
    connecting = asyncio.create_task(
        nc.connect(settings.nats_servers, max_reconnect_attempts=-1, error_cb=_log_nats_error)
    )
    relaying = asyncio.create_task(relay.start())
    try:
        await asyncio.wait({connecting, relaying}, return_when=asyncio.FIRST_COMPLETED)
        if connecting.done():
            connecting.result()  # raises on errors not worth retrying, e.g. a bad URL
        await relaying
    finally:
        connecting.cancel()
        relaying.cancel()
        await asyncio.gather(connecting, relaying, return_exceptions=True)
        try:
            await _close_nats(nc)
        finally:
            await engine.dispose()
        logger.info("Relay shutdown complete")


async def _close_nats(nc: NatsClient) -> None:
    """
    Close the client, whatever its state.

    No drain(): every publish has been awaited, so nothing is in flight. The
    timeout covers a server that no longer reads its socket, where close()
    would wait forever.
    """
    try:
        async with asyncio.timeout(_NATS_CLOSE_TIMEOUT):
            await nc.close()
    except TimeoutError:
        logger.warning("NATS did not close within %.0fs, giving up", _NATS_CLOSE_TIMEOUT)


async def _log_nats_error(exc: Exception) -> None:
    """One line per failed reconnect, instead of nats-py's default traceback."""
    logger.warning("NATS client error: %r", exc)


async def _run_cleanup(settings: OutboxSettings) -> int:
    engine = create_async_engine(settings.database_url, pool_pre_ping=True)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        return await purge_published_events(session_factory, settings.retention_days)
    finally:
        await engine.dispose()


async def _run_inbox_cleanup(settings: OutboxSettings) -> int:
    engine = create_async_engine(settings.database_url, pool_pre_ping=True)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        return await purge_inbox_events(session_factory, settings.inbox_retention_days)
    finally:
        await engine.dispose()


async def _run_requeue(settings: OutboxSettings, event_id: str | None, dry_run: bool) -> int:
    """
    Reset dead-lettered events back to pending.

    Parameters
    ----------
    event_id:
        If provided, only requeue the event with this UUID.
        If None, requeue ALL events with status='failed'.
    dry_run:
        If True, count matching rows without modifying them.

    Returns the number of rows affected (or that would be affected).
    """
    from sqlalchemy import func, select, update

    engine = create_async_engine(settings.database_url, pool_pre_ping=True)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    from .core.models import OutboxEvent

    try:
        async with session_factory() as session, session.begin():
            where_clauses: list[Any] = [OutboxEvent.status == "failed"]
            if event_id is not None:
                where_clauses.append(OutboxEvent.event_id == _uuid.UUID(event_id))

            if dry_run:
                count_result = await session.execute(
                    select(func.count()).select_from(OutboxEvent).where(*where_clauses)
                )
                return int(count_result.scalar_one())

            result = await session.execute(
                update(OutboxEvent)
                .where(*where_clauses)
                .values(
                    status="pending",
                    retry_count=0,
                    scheduled_at=datetime.now(tz=UTC),
                    last_error=None,
                )
                .returning(OutboxEvent.id)
            )
            rows = result.fetchall()
            return len(rows)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    app()
