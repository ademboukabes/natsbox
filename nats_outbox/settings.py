"""
Central configuration for nats-outbox.

All settings are read from environment variables or a .env file.
No values are ever hard-coded — this is a non-negotiable architectural constraint.

Variable naming: all env vars use the OUTBOX_ prefix to avoid collisions in
multi-library environments.
"""

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class OutboxSettings(BaseSettings):
    """
    Runtime configuration for the outbox relay and publisher.

    Loaded from environment variables or a .env file.
    Every field has a sensible default except database_url and nats_url,
    which must be explicitly set.
    """

    model_config = SettingsConfigDict(
        env_prefix="OUTBOX_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
        # Validation errors would otherwise print DSNs, passwords included.
        hide_input_in_errors=True,
    )

    # ── Database ────────────────────────────────────────────────────────────
    database_url: str = Field(
        ...,
        repr=False,
        description=(
            "SQLAlchemy async DSN. Must use the asyncpg driver: "
            "postgresql+asyncpg://user:pass@host:port/dbname"
        ),
    )

    db_pool_size: int = Field(
        default=5,
        ge=1,
        description="SQLAlchemy connection pool size used by the relay CLI.",
    )
    db_max_overflow: int = Field(
        default=10,
        ge=0,
        description="Connections allowed beyond db_pool_size under burst load.",
    )

    # ── NATS ────────────────────────────────────────────────────────────────
    nats_url: str = Field(
        default="nats://localhost:4222",
        repr=False,
        description=(
            "NATS server URL, or a comma-separated list of URLs for a cluster. "
            "Supports nats://, tls://, and ws:// schemes."
        ),
    )
    publish_timeout: float = Field(
        default=5.0,
        gt=0,
        description=(
            "Seconds to wait for a JetStream ACK before the publish is considered "
            "failed. A timeout interrupts the current batch (NATS is treated as "
            "unavailable) and the event is retried with backoff."
        ),
    )

    publish_concurrency: int = Field(
        default=1,
        ge=1,
        le=256,
        description=(
            "Maximum number of publishes in flight at once. 1 publishes strictly one "
            "by one. Above 1, events of the same aggregate still go out in order, but "
            "different aggregates (and events without aggregate_id) may interleave."
        ),
    )

    # ── Relay — Polling ─────────────────────────────────────────────────────
    polling_interval: float = Field(
        default=1.0,
        gt=0,
        description=(
            "Seconds to sleep between polling ticks when the outbox is empty. "
            "When events are found the relay loops immediately (no sleep) to "
            "drain the queue as fast as possible."
        ),
    )
    batch_size: int = Field(
        default=100,
        gt=0,
        le=1000,
        description=(
            "Maximum number of events fetched per polling tick. "
            "Bounded to 1000 to limit lock contention with concurrent relay instances."
        ),
    )
    max_retries: int = Field(
        default=5,
        ge=1,
        description=(
            "Maximum number of publish attempts before an event is dead-lettered "
            "(status='failed'). The relay uses exponential backoff between attempts. "
            "V1 trade-off: this limit is global, not per-event. A per-event "
            "max_retries column is deferred to V2."
        ),
    )

    # ── Retention ───────────────────────────────────────────────────────────
    retention_days: int = Field(
        default=7,
        ge=1,
        description=(
            "Published events older than this many days are eligible for deletion "
            "by the cleanup task. Does not affect pending or failed events."
        ),
    )

    inbox_retention_days: int = Field(
        default=30,
        ge=1,
        description=(
            "Inbox rows older than this many days are deleted by "
            "`nats-outbox inbox cleanup`. Must exceed the longest delay after which an "
            "event can still be redelivered, or that event would be processed twice."
        ),
    )

    # ── NATS JetStream deduplication ─────────────────────────────────────────
    jetstream_dedup_window: int = Field(
        default=120,
        ge=1,
        description=(
            "Duration (seconds) of the JetStream deduplication window. "
            "Informational: the relay does not read it; JetStream enforces the "
            "DuplicateWindow configured on your stream, which this should mirror. "
            "The relay sets Nats-Msg-Id = event_id (stable across retries), "
            "so any retry within this window is silently deduplicated by JetStream "
            "— even if the first publish succeeded but the ACK was lost."
        ),
    )

    # ── Observability ────────────────────────────────────────────────────────
    metrics_port: int = Field(
        default=0,
        ge=0,
        le=65535,
        description=(
            "TCP port to expose a Prometheus /metrics HTTP endpoint. "
            "Set to 0 (default) to disable the metrics server."
        ),
    )

    @property
    def nats_servers(self) -> list[str]:
        """nats_url split on commas, for clusters: "nats://a:4222,nats://b:4222"."""
        return [url.strip() for url in self.nats_url.split(",") if url.strip()]

    @field_validator("database_url")
    @classmethod
    def _validate_db_url(cls, v: str) -> str:
        if not v.startswith("postgresql+asyncpg://"):
            raise ValueError(
                "database_url must use the asyncpg driver: "
                "postgresql+asyncpg://user:pass@host:port/dbname"
            )
        return v
