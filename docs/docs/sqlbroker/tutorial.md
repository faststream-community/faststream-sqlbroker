---
# 0.5 - API
# 2 - Release
# 3 - Contributing
# 5 - Template Page
# 10 - Default
search:
  boost: 10
---

!!! warning "Alpha"
    `faststream-sqlbroker` is currently in alpha.

# Tutorial

## Motivation

The primary benefit of a message queue built on top of a relational database is the ability to insert messages **transactionally**, atomically with other database operations, thus enabling the [transactional outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html){.external-link target="_blank"}. Also, the relational database is usually the most readily available, already-provisioned piece of infrastructure for a given service.

Given a proper understanding of the trade-offs involved, a relational-database-based queue is an appropriate tool for many low-to-medium throughput, latency-tolerant uses, including as part of a larger messaging flow that involves a "proper" queue (e.g. as an outbox between a service and a queue).

## Installation

PostgreSQL, MySQL, and SQLite are currently supported.

```bash
pip install "faststream-sqlbroker"
```

## Schema Variants

A schema variant selects the consumption semantics the broker implements.

### `COMPETING_CONSUMERS`

The [competing consumers](https://www.enterpriseintegrationpatterns.com/patterns/messaging/CompetingConsumers.html){.external-link target="_blank"} pattern: multiple processes share one queue, each message is handled by one concurrent worker, and processing order is not guaranteed.

## Database Tables

The competing-consumer schema stores active messages in `message` and acknowledged or rejected messages in `message_archive`. Match the table names in your migration and broker's `SqlBrokerSchemaConfig` argument. Set `message_archive_table_name=None` to omit the archive and [dead-letter queue](../sqlbroker/design.md#dead-letter-queue){.internal-link}. You can customize the tables, including their indexes and partitioning, as long as they have the required columns with compatible types. The broker checks this at startup by default.

### Initial Alembic migration

Both tables store the five uppercase message states in a `VARCHAR(9)` column with a table-local `CHECK` constraint.

#### Use the versioned callable

For a given dialect and arguments, `competing_consumers_v1()` produces the same schema across releases. Keep the names literal in the revision.

```python linenums="1"
{!> docs_src/sqlbroker/tables_callable.py !}
```

#### Spell out the schema in the revision

Alternatively, copy this definition for a standalone revision. Set the table names at the top. Index names follow automatically. Omit the archive table if archiving is disabled.

```python linenums="1"
{!> docs_src/sqlbroker/tables.py !}
```

## Broker

```python linenums="1"
{!> docs_src/sqlbroker/broker.py !}
```

#### Broker parameters

- **`engine`** — SQLAlchemy `AsyncEngine` to use for requests to the database.
- **`schema`** (default: `SqlBrokerSchemaConfig()`) — `SqlBrokerSchemaConfig` describing the broker tables and schema selection.
- **`schema.message_table_name`** (default: `message`) — Name of the table containing active messages.
- **`schema.message_archive_table_name`** (default: `message_archive`) — Name of the table containing acked/rejected messages. Set to `None` to run without an archive table, in which case subscribers must set both `retain_in_archive_on_ack` and `retain_in_archive_on_reject` to `False`.
- **`schema.variant`** (default: `COMPETING_CONSUMERS`) — Schema variant to use.
- **`schema.version`** (default: `V1`) — Variant-specific schema version enum. For `COMPETING_CONSUMERS`, use `SqlBrokerCompetingConsumersSchemaVersion`.
- **`validate_schema_on_start`** (default: `True`) — Validates that the configured tables exist and conform to the expected schema.
- **`notify`** (default: `None`) — `SqlBrokerNotifyConfig` that enables PostgreSQL [LISTEN/NOTIFY](#listennotify){.internal-link}.
- **`graceful_timeout`** (default: `15.0`) — Seconds to wait for in-flight messages to finish processing during shutdown.

## Publishing

```python linenums="1"
{!> docs_src/sqlbroker/publish.py [ln:1-17]!}
```

The broker's and publisher's (see [publishing](../getting-started/publishing/index.md){.external-link target="_blank"}) `.publish()` methods accept:

- **`message`** — The message body.
- **`queue`** (default: `""`) — The target queue name.
- **`headers`** (default: `None`) — Optional `dict[str, str]` of message headers.
- **`next_attempt_at`** (default: `None`) — Optional `datetime` (with timezone) for delayed delivery.
- **`connection`** (default: `None`) — Optional SQLAlchemy `AsyncConnection` for transactional publishing.

### Delayed delivery

If `next_attempt_at` is provided, the message won't be fetched until that time.
```python linenums="1"
{!> docs_src/sqlbroker/publish.py [ln:19-23]!}
```

### Transactional publishing

When `connection` is provided, the message insert participates in the same database transaction as your other operations, enabling the [transactional outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html){.external-link target="_blank"}.
```python linenums="1"
{!> docs_src/sqlbroker/publish.py [ln:25-31]!}
```

### Batch publishing

The broker's and publisher's `.publish_batch()` methods insert all messages in a single SQL statement. They accept the same arguments as [`.publish()`](#publishing){.internal-link}, applied to every message in the batch. Wrap an individual payload in `SqlBrokerPublishMessage` to override its `queue`, `headers`, or `next_attempt_at`.

```python linenums="1"
{!> docs_src/sqlbroker/publish_batch.py [ln:16-42]!}
```

## Subscribing

```python linenums="1"
{!> docs_src/sqlbroker/subscribe.py !}
```

#### Subscriber parameters

- **`queues`** — List of queue names to consume from.
- **`max_workers`** (default: `1`) — Number of concurrent handlers.
- **`retry_strategy`** (default: `NoRetryStrategy()`) — Called to determine if and how soon a [Nacked](#nack){.internal-link} message is retried.
- **`ack_policy`** (default: `REJECT_ON_ERROR`) — [`AckPolicy`](#automatic-via-ackpolicy){.internal-link} that controls acknowledgement behavior.
- **`fetch_size`** — Maximum number of messages to fetch in a single batch. A fetch's actual limit might be lower if either the acquired-but-not-yet-processed or acquired-but-not-yet-persisted set has less free capacity.
- **`max_fetch_interval`** — Maximum interval between consecutive fetches, unless `notifications_max_fetch_interval` is set and the [LISTEN/NOTIFY](#listennotify){.internal-link} listener is healthy.
- **`min_fetch_interval`** (default: `None`) — Minimum interval between consecutive fetches. `None` imposes no minimum. A fetch that returns as many messages as its limit is followed by the next one once this interval has passed and the subscriber is ready for more messages, so a nonzero value might degrade performance and emits a warning. With LISTEN/NOTIFY, a fetch triggered by a notification also happens no sooner than this interval after the previous fetch, so a nonzero value debounces notifications.
- **`notifications_max_fetch_interval`** (default: `None`) — Maximum interval between consecutive fetches while the [LISTEN/NOTIFY](#listennotify){.internal-link} listener is healthy. `None` polls as without LISTEN/NOTIFY.
- **`max_not_processed_factor`** (default: `1.5`) — Multiplier for `fetch_size` to cap the size of the set of acquired-but-not-yet-processed messages.
- **`max_not_persisted_factor`** (default: `2.0`) — Multiplier for `fetch_size` to cap the size of the set of acquired messages whose state has not yet been persisted to the database. Should not be smaller than `max_not_processed_factor`.
- **`max_flush_interval`** — Maximum interval between flushes of processed message state to the database.
- **`min_flush_interval`** (default: `0`) — Minimum interval after the first processed message before processed message state is flushed to the database. A nonzero value might degrade performance and emits a warning.
- **`release_stuck_interval`** (default: `60`) — Interval between checks for stuck [`FETCHED`](#message-lifecycle){.internal-link} messages in the subscriber's queues.
- **`release_stuck_timeout`** (default: `60 * 10`) — Interval since `acquired_at` after which a [`FETCHED`](#message-lifecycle){.internal-link} message in the subscriber's queues is considered stuck and is released back to [`PUBLISHED`](#message-lifecycle){.internal-link}.
- **`max_deliveries`** (default: `None`) — Maximum number of deliveries allowed for a message for [poison message protection](../sqlbroker/design.md#poison-message-protection){.internal-link}. If set, messages that have reached this limit are [Rejected](#reject){.internal-link} without processing. Note that this might violate at-least-once processing semantics.
- **`retain_in_archive_on_ack`** (default: `True`) — [Acked](#ack){.internal-link} messages, in addition to being removed from the primary table, are also persisted in the archive table. Requires the broker to define an archive table (`message_archive_table_name`).
- **`retain_in_archive_on_reject`** (default: `True`) — [Rejected](#reject){.internal-link} messages, in addition to being removed from the primary table, are also persisted in the archive table, where they serve as a [dead-letter queue](../sqlbroker/design.md#dead-letter-queue){.internal-link}. Requires the broker to define an archive table (`message_archive_table_name`).
- **`_fetch_backoff_seed`** (default: `0.01`) — Initial interval after a fetch that returns no messages. Later empty fetches wait longer, up to `max_fetch_interval`. With LISTEN/NOTIFY, also the initial delay before reacting to notifications once a fetch triggered by one returns no messages, as when another subscriber got them first. A fetch that returns messages resets the delay.
- **`_fetch_backoff_factor`** (default: `2`) — Multiplier applied to the interval after each fetch that returns no messages, up to `max_fetch_interval`. With LISTEN/NOTIFY, also applied to the delay before reacting to notifications after each fetch triggered by one that returns no messages.
- **`_publication_rate_stale_after_factor`** (default: `4`) — Multiplier for `max_fetch_interval` after which a publication-rate estimate is discarded. The effective limit is at least 1 second.
- **`_publication_rate_half_life_factor`** (default: `1`) — Multiplier for `max_fetch_interval` used as the half-life of the publication-rate estimate. The effective half-life is at least 1 second.
- **`_min_expected_fetch_size`** (default: `1`) — Number of messages a publication-rate estimate aims to accumulate before the next fetch. The resulting interval does not exceed `max_fetch_interval`. With LISTEN/NOTIFY, notifications trigger a fetch once they report this many messages since the previous fetch, and fewer notified messages are fetched no later than `notifications_max_fetch_interval` after it, or `max_fetch_interval` if that is `None`.
- **`_fetch_interval_headroom_factor`** (default: `1.5`) — Multiplier for the interval in which a publication-rate estimate expects `_min_expected_fetch_size` messages to accumulate. The resulting interval does not exceed `max_fetch_interval`.
- **`_latency_averaging_window`** (default: `20`) — Number of samples in the moving average of fetch latency, flush latency, and handler duration.
- **`_default_refill_threshold_to_worker_count_factor`** (default: `2`) — Multiplier for `max_workers` that sets the fetch threshold until the first handler duration is measured. A fetch is triggered once the number of queued messages drops to the threshold.
- **`_refill_threshold_margin`** (default: `0`) — Number of messages added to the fetch threshold after the first handler duration is measured. The measured threshold is how many messages are consumed during a fetch and a flush, plus this margin.
- **`_min_refill_target_to_threshold_factor`** (default: `2`) — The fetch threshold does not exceed the queued-message target divided by this factor.
- **`_early_capacity_flush_factor`** (default: `0.5`) — Fraction of the gap between the queued-message target and the fetch threshold. A persistence capacity deficit at least this large flushes processed message state before `max_flush_interval`.
- **`_max_flushable_count_to_fetch_size_factor`** (default: `1`) — Multiplier for `fetch_size`. Processed message state is flushed before `max_flush_interval` once the number of messages waiting to be flushed reaches `fetch_size` multiplied by this factor. `None` disables this trigger.

#### Handler parameters

- Message body — Annotated as `bytes`, `str`, `dict`, or a Pydantic model.
- `SqlBrokerMessage` — Wrapper over the message for [manual](#manual){.internal-link} acknowledgement and access to message metadata.

Also see [additional handler parameters](https://faststream.ag2.ai/latest/getting-started/context/#annotated-aliases){.external-link target="_blank"}.

### Message lifecycle

A published message starts out in the `message` table with a `PUBLISHED` status. Once a subscriber acquires it, the row is marked as `FETCHED` and the message is processed.

From there, the following acknowledgement outcomes are possible:

#### **Ack**
The message is marked as `ACKED` and is moved from the `message` table to the `message_archive` table.
#### **Nack**
The [`retry_strategy`](#retry-strategies){.internal-link} is called to determine if the message is allowed to be retried and when it will be retried. If allowed to be retried, the message is marked as `NACKED` in the `message` table. If not, the message is [Rejected](#reject){.internal-link}.
#### **Reject**
The message is marked as `REJECTED` and is moved from the `message` table to the `message_archive` table.

These outcomes are applied through [acknowledgement](#acknowledgements){.internal-link} after a processing attempt. The exception is `max_deliveries`: if a subscriber sets it
and a message exceeds the limit, the message is [Rejected](#reject){.internal-link} *before* any processing attempt.

### Acknowledgements

Each message's [outcome](#message-lifecycle){.internal-link} is applied either automatically — driven by the `ack_policy` — or manually from within the handler.

#### Automatic via AckPolicy

Set `ack_policy` on the subscriber to control what happens after handler execution depending on whether the handler raised an exception or returned.

```python linenums="1"
{!> docs_src/sqlbroker/acknowledgements.py [ln:1-25]!}
```

- `AckPolicy.ACK` — [Acks](#ack){.internal-link} the message after the handler attempt, even if the handler raised an exception.
- `AckPolicy.ACK_FIRST` — Same as `AckPolicy.ACK` for this broker.
- `AckPolicy.REJECT_ON_ERROR` — On success, [Acks](#ack){.internal-link} the message. On exception, [Rejects](#reject){.internal-link} the message. `retry_strategy` is ignored.
- `AckPolicy.NACK_ON_ERROR` — On success, [Acks](#ack){.internal-link} the message. On exception, [Nacks](#nack){.internal-link} the message. With `NoRetryStrategy()` or `None` in `retry_strategy`, this has the same effect as `REJECT_ON_ERROR`.
- `AckPolicy.MANUAL` — Requires explicit `msg.ack()`, `msg.nack()`, or `msg.reject()` in the handler. In the absence of explicit action, the message is [Rejected](#reject){.internal-link} as a safety precaution.

#### Manual

Use `AckPolicy.MANUAL` when the handler *has* to apply the outcome explicitly with `msg.ack()`, `msg.nack()`, or `msg.reject()`.

```python linenums="1"
{!> docs_src/sqlbroker/acknowledgements.py [ln:28-37]!}
```

Manual acknowledgements can be used with any [`ack_policy`](#automatic-via-ackpolicy){.internal-link}: they override the automatic action.

### Retry strategies

When a message is [Nacked](#nack){.internal-link} (either manually with `msg.nack()` or by `AckPolicy.NACK_ON_ERROR`), the `retry_strategy` determines if and when the message should be retried. The default strategy - `NoRetryStrategy()` - disables retries. All strategies accept as parameters:

- `max_attempts` - Maximum number of processing attempts.
- `max_total_delay_seconds` - Maximum delay between the first and last attempt.

If either limit is reached, the message is marked as [Rejected](#reject){.internal-link}. Otherwise, `next_attempt_at` is set on the message to signify a scheduled retry.

#### `ConstantRetryStrategy`

Retries after a fixed `delay_seconds` every time.

```python linenums="1"
{!> docs_src/sqlbroker/retry.py [ln:10-14]!}
```

#### `LinearRetryStrategy`

First retry after `initial_delay_seconds`, then the delay increases by `step_seconds` with each attempt.

```python linenums="1"
{!> docs_src/sqlbroker/retry.py [ln:16-21]!}
```

#### `ExponentialBackoffRetryStrategy`

Delay starts at `initial_delay_seconds` and is multiplied by `multiplier` on each attempt. `max_delay_seconds` caps the delay.

```python linenums="1"
{!> docs_src/sqlbroker/retry.py [ln:23-29]!}
```

#### `ExponentialBackoffWithJitterRetryStrategy`

Same as exponential backoff, but adds random jitter (up to `delay * jitter_factor`) to spread out retries and avoid thundering herds.

```python linenums="1"
{!> docs_src/sqlbroker/retry.py [ln:31-38]!}
```

#### `ConstantWithJitterRetryStrategy`

Retries after `base_delay_seconds` plus random jitter in the range `[-jitter_seconds, +jitter_seconds]`.

```python linenums="1"
{!> docs_src/sqlbroker/retry.py [ln:40-45]!}
```

#### `NoRetryStrategy`

No retries — the message is marked as [Rejected](#reject){.internal-link} on the first [Nack](#nack){.internal-link}.

```python linenums="1"
{!> docs_src/sqlbroker/retry.py [ln:47-49]!}
```

### Batch consumption

Set `batch=True` to call the handler once per group of messages rather than once per message to amortize per-message overhead (e.g. issue one database query for the whole batch instead of one per message).

With `max_workers` greater than 1, workers gather batches one at a time and handle them concurrently. Messages in batches being handled count toward the acquired-but-not-yet-processed and acquired-but-not-yet-persisted caps, so all workers can handle full batches at once only if both `fetch_size * max_not_processed_factor` and `fetch_size * max_not_persisted_factor` are at least `max_workers * batch_max_records`; otherwise a warning is emitted.

```python linenums="1"
{!> docs_src/sqlbroker/batch.py !}
```

#### Batch-only subscriber parameters

- **`batch`** (default: `False`) — Call the handler once per group of messages rather than once per message.
- **`batch_max_records`** (default: `fetch_size`) — Maximum number of messages in a single handler batch. Must not exceed `fetch_size` multiplied by either `max_not_processed_factor` or `max_not_persisted_factor`. If `max_workers` times this value exceeds either product, not all workers can handle full batches at once, and a warning is emitted.
- **`_batch_max_accumulation_timeout_factor`** (default: `0`) — Multiplier for `max_fetch_interval` used to determine the batch accumulation timeout. The effective timeout is `max_fetch_interval * _batch_max_accumulation_timeout_factor + 5 ms`. The accumulation timer starts when the first message arrives. Messages are collected until either `batch_max_records` is reached or the timer expires.

#### Handler parameters

- Message bodies — List of message bodies, annotated as in single-message mode — `list[bytes]`, `list[str]`, `list[dict]`, or a list of a Pydantic model.
- `SqlBrokerBatchMessage` — Wrapper over the whole batch, whose `.messages` attribute holds the per-record `SqlBrokerMessage` wrappers in the same order.


Automatic outcomes via [`ack_policy`](#automatic-via-ackpolicy){.internal-link} and [manual](#manual){.internal-link} operations on `SqlBrokerBatchMessage` apply to the whole batch; [manual](#manual){.internal-link} operations on the individual `SqlBrokerMessage` objects in `.messages` apply per message.

## Subscriber flow control

### Fetching messages

The subscriber aims to start a refill with just enough messages queued to keep workers busy until the next fetch completes. It estimates this refill threshold from recent per-message processing times and the durations of fetches and flushes.

A full fetch suggests a backlog, so the subscriber polls again as soon as it needs a refill and has capacity. After a partial fetch, it uses the observed publication rate to estimate when enough messages will be ready for the next fetch. Empty fetches trigger exponential backoff.

### Flushing outcomes

The subscriber flushes when enough outcomes have accumulated, when it needs to free capacity for the next refill, or when the oldest buffered outcome reaches its deadline.

### LISTEN/NOTIFY

With PostgreSQL and `asyncpg`, set `notify=SqlBrokerNotifyConfig()` on the broker to wake subscribers when a publish commits. A notification can bring a fetch forward when there is demand for a refill.

#### Latency and throughput

On a mostly idle queue, notifications let subscribers poll less often and still wake promptly when a message arrives. On a busy queue, flow control schedules refills before workers run out of messages, so waking the subscriber earlier rarely helps. With many concurrent publishers, `NOTIFY` can significantly reduce the publish rate and overall throughput because notifying transactions compete for the same lock at commit, even across different channels. See [LISTEN/NOTIFY performance in PostgreSQL](https://blog.wentland.io/blog/listen-notify-performance-postgresql/){.external-link target="_blank"}.

#### `SqlBrokerNotifyConfig` parameters

- **`publish`** (default: `True`) — Send notifications when the broker publishes messages, returns them on shutdown, or releases stuck messages.
- **`listen`** (default: `True`) — Listen for notifications on this broker's subscriber queues. Requires `asyncpg`.
- **`listen_dsn`** (default: `None`) — SQLAlchemy URL for the listener's dedicated connection. `None` uses the broker engine's connection settings.

Set `notifications_max_fetch_interval` on the subscriber to poll idle queues less often while the listener is healthy (these polls catch missed notifications).

## Transactional outbox

Implementing the [transactional outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html){.external-link target="_blank"} becomes as simple as the following.

Publish messages transactionally with your other database operations.
```python linenums="1"
{!> docs_src/sqlbroker/transactional_outbox.py [ln:1-27]!}
```

And relay the messages from the database to another broker.
```python linenums="1"
{!> docs_src/sqlbroker/transactional_outbox.py [ln:30-50]!}
```

## Observability

FastStream already supplies Prometheus metrics for message publishing and processing rates and latencies through its
[Prometheus middleware](../getting-started/observability/prometheus.md){.external-link target="_blank"}.

<figure markdown="span">
  ![Grafana panels from the FastStream Prometheus middleware: publish and process rates, publish and process duration percentiles, messages in process, and received message size](../assets/img/faststream-processing-metrics.png){ width="100%" .on-glb }
</figure>

SQLBroker additionally provides metrics derived from the messages persisted in the database:

- `sqlbroker_messages` — messages in the primary table, labeled by `queue` and
  `state`.
- `sqlbroker_most_overdue_message_age_seconds` — how long the most overdue message has
  been eligible for processing, labeled by `queue` and `state`.
- `sqlbroker_archived_messages` — messages in the archive table, labeled by
  `queue` and `state`.
- `sqlbroker_state_collection_last_success_timestamp_seconds` — Unix timestamp
  of the last successful database sample.

<figure markdown="span">
  ![Grafana panels from the SQLBroker state sampler: messages by queue and state, oldest message age, and archived messages by queue and state](../assets/img/sqlbroker-state-metrics.png){ width="100%" .on-glb }
</figure>

### Standalone sampler

If the sampler runs in every broker node, each node queries the shared database and reports database-wide values and exports a duplicate copy of the same series. Prefer one standalone sampler per database, using the packaged
`sqlbroker-state-metrics` command:

```console
pip install "faststream-sqlbroker[cli]"
sqlbroker-state-metrics \
    --host 0.0.0.0 \
    --port 8000 \
    --message-table message \
    --archive-table message_archive \
    --interval 30 \
    --database-url postgresql+asyncpg://user:pass@localhost/mydb # pragma: allowlist secret
```

### In-broker sampler

The sampler can also run as part of the broker. Install the Prometheus dependency and pass the registry exposed by your metrics endpoint to `SqlBrokerStateMetricsConfig`:

```console
pip install "faststream-sqlbroker[prometheus]"
```

```python linenums="1"
{!> docs_src/sqlbroker/observability_in_broker.py !}
```

Mount `metrics_app` at `/metrics` in your ASGI application. Aggregate these database-wide gauges across instances with `max`, not `sum`, otherwise the values are multiplied by the number of nodes. This applies even to nominally single-node deployments because rolling restarts can briefly run the old and new broker nodes at the same time.
