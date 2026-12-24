# Changelog

## 0.2.0

### Upgrading from 0.1.0

- Apply `migrations/002_add_inbox_cleanup_index.sql`, or generate the equivalent Alembic revision.
- At startup, the relay now waits for NATS instead of exiting when it is unreachable.
- The relay no longer dead-letters events because of a NATS outage. Alert on `outbox_events_pending`.

### Added

- `OUTBOX_PUBLISH_CONCURRENCY`: publish in parallel while keeping order within an aggregate.
- `nats-outbox inbox cleanup`, `purge_inbox_events()` and `OUTBOX_INBOX_RETENTION_DAYS`.
- `OUTBOX_PUBLISH_TIMEOUT`, `OUTBOX_DB_POOL_SIZE` and `OUTBOX_DB_MAX_OVERFLOW`.
- `--env-file` on `relay cleanup` and `relay requeue`.
- The public API can be imported from `nats_outbox`; `OutboxTransaction.flush_events()` is public.

### Fixed

- The relay reconnects after any NATS outage, without spending retry attempts.
- The relay stops cleanly while NATS is down, unreachable at startup, or hung.
- `outbox_transaction` rolls back when it is cancelled. Before, a later commit on the same session could save the domain rows without their event.
- Configuration errors no longer print the database password.
- With metrics enabled, the backlog is no longer counted on every batch, and the pending gauge stays current while idle.
- Metrics errors are no longer recorded as publish failures.
- `relay cleanup` works without NATS and deletes in batches.
- Comma-separated `OUTBOX_NATS_URL` values are honoured.
- Tables created from the models have the same column defaults as the SQL migration.
