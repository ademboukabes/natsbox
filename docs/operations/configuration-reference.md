# Configuration Reference

The `nats-outbox` Relay is configured entirely through Environment Variables. 

All environment variables must be prefixed with `OUTBOX_`.

## Database and Broker Connection

| Variable | Type | Default | Description |
|---|---|---|---|
| `OUTBOX_DATABASE_URL` | `string` | *(Required)* | The SQLAlchemy connection string for the database holding the outbox table. Must use an asynchronous driver (e.g. `postgresql+asyncpg://...`). |
| `OUTBOX_NATS_URL` | `string` | `nats://localhost:4222` | The NATS connection string (e.g. `nats://localhost:4222`). Can be a comma-separated list of servers. |
| `OUTBOX_DB_POOL_SIZE` | `int` | `5` | Size of the relay's SQLAlchemy connection pool. |
| `OUTBOX_DB_MAX_OVERFLOW` | `int` | `10` | Extra connections the pool may open beyond `OUTBOX_DB_POOL_SIZE` under burst load. |
| `OUTBOX_PUBLISH_TIMEOUT` | `float` | `5.0` | Seconds to wait for a JetStream ACK. On timeout the Relay stops the current batch and pauses for `OUTBOX_POLLING_INTERVAL`. The event is retried with backoff, and the attempt counts towards `OUTBOX_MAX_RETRIES` only if the NATS connection is still up. |

## Relay Tuning (Polling Strategy)

| Variable | Type | Default | Description |
|---|---|---|---|
| `OUTBOX_POLLING_INTERVAL` | `float` | `1.0` | The number of seconds the Relay will sleep when the outbox is completely empty. Lowering this reduces idle latency but increases database read load. |
| `OUTBOX_PUBLISH_CONCURRENCY` | `int` | `1` | Maximum number of publishes in flight at once. See [Throughput](../guides/deploying-the-relay.md#throughput). |
| `OUTBOX_BATCH_SIZE` | `int` | `100` | The maximum number of events fetched from the database in a single tick. Increase for higher throughput, but avoid excessively large batches that hold DB locks too long. |

## Reliability and Retries

| Variable | Type | Default | Description |
|---|---|---|---|
| `OUTBOX_MAX_RETRIES` | `int` | `5` | The number of times the Relay will attempt to publish an event before giving up and setting its status to `failed` (dead-lettering). |
| `OUTBOX_JETSTREAM_DEDUP_WINDOW` | `int` | `120` | The JetStream deduplication window, in seconds. Informational only: the Relay does not send it to NATS. Deduplication is enforced by the `DuplicateWindow` configured on your JetStream Stream, which this value should mirror. |

## Data Retention

| Variable | Type | Default | Description |
|---|---|---|---|
| `OUTBOX_RETENTION_DAYS` | `int` | `7` | Events marked as `published` are kept in the table for debugging. `nats-outbox relay cleanup` deletes published events older than this many days; it runs once and exits, so schedule it (e.g. a daily cron job). |
| `OUTBOX_INBOX_RETENTION_DAYS` | `int` | `30` | `nats-outbox inbox cleanup` deletes inbox rows older than this many days. Must exceed the longest delay after which an event can still be redelivered. |

## Observability

| Variable | Type | Default | Description |
|---|---|---|---|
| `OUTBOX_METRICS_PORT` | `int` | `0` | The port on which the Relay will expose a Prometheus `/metrics` endpoint. If set to `0`, the metrics server is completely disabled. |
