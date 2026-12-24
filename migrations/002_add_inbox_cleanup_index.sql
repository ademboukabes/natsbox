-- nats-outbox migration 002: index used by `nats-outbox inbox cleanup`
--
-- Apply with:
--   psql $DATABASE_URL -f migrations/002_add_inbox_cleanup_index.sql
--
-- CONCURRENTLY keeps consumers running, but cannot run inside a transaction:
-- do not wrap this file in BEGIN/COMMIT.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_inbox_cleanup
    ON inbox_events (processed_at);
