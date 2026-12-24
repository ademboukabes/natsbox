"""
nats-outbox — Transactional Outbox Pattern for PostgreSQL + NATS JetStream.

Public API::

    from nats_outbox import (
        outbox_transaction,
        OutboxEvent,
        InboxDeduplicator,
        PollingRelay,
        NatsPublisher,
        OutboxSettings,
    )
"""

from .core.inbox import InboxDeduplicator, InboxEvent
from .core.models import Base, OutboxEvent, create_tables
from .core.outbox import OutboxTransaction, outbox_transaction
from .publishers.nats_publisher import NatsPublisher, PublisherUnavailableError
from .relay.cleanup import purge_inbox_events, purge_published_events
from .relay.polling import PollingRelay
from .settings import OutboxSettings

__version__ = "0.2.0"
__all__ = [
    "Base",
    "InboxDeduplicator",
    "InboxEvent",
    "NatsPublisher",
    "OutboxEvent",
    "OutboxSettings",
    "OutboxTransaction",
    "PollingRelay",
    "PublisherUnavailableError",
    "__version__",
    "create_tables",
    "outbox_transaction",
    "purge_inbox_events",
    "purge_published_events",
]
