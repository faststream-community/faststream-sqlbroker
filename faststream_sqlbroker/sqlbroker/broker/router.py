from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import (
    TYPE_CHECKING,
    Any,
    Optional,
)

from faststream._internal.broker.router import (
    ArgsContainer,
    BrokerRouter,
    SubscriberRoute,
)
from faststream.middlewares import AckPolicy

from faststream_sqlbroker.sqlbroker.broker.registrator import (
    ACK_POLICY_DEFAULT,
    BATCH_DEFAULT,
    BATCH_MAX_ACCUMULATION_TIMEOUT_FACTOR_DEFAULT,
    BATCH_MAX_RECORDS_DEFAULT,
    DEFAULT_REFILL_THRESHOLD_TO_WORKER_COUNT_FACTOR_DEFAULT,
    EARLY_CAPACITY_FLUSH_FACTOR_DEFAULT,
    FETCH_BACKOFF_FACTOR_DEFAULT,
    FETCH_BACKOFF_SEED_DEFAULT,
    FETCH_INTERVAL_HEADROOM_FACTOR_DEFAULT,
    LATENCY_AVERAGING_WINDOW_DEFAULT,
    MAX_DELIVERIES_DEFAULT,
    MAX_FLUSHABLE_COUNT_TO_FETCH_SIZE_FACTOR_DEFAULT,
    MAX_NOT_PERSISTED_FACTOR_DEFAULT,
    MAX_NOT_PROCESSED_FACTOR_DEFAULT,
    MAX_WORKERS_DEFAULT,
    MIN_EXPECTED_FETCH_SIZE_DEFAULT,
    MIN_FLUSH_INTERVAL_DEFAULT,
    MIN_REFILL_TARGET_TO_THRESHOLD_FACTOR_DEFAULT,
    PUBLICATION_RATE_HALF_LIFE_FACTOR_DEFAULT,
    PUBLICATION_RATE_STALE_AFTER_FACTOR_DEFAULT,
    REFILL_THRESHOLD_MARGIN_DEFAULT,
    RELEASE_STUCK_INTERVAL_DEFAULT,
    RELEASE_STUCK_TIMEOUT_DEFAULT,
    RETAIN_IN_ARCHIVE_ON_ACK_DEFAULT,
    RETAIN_IN_ARCHIVE_ON_REJECT_DEFAULT,
    RETRY_STRATEGY_DEFAULT,
    SqlBrokerRegistrator,
)
from faststream_sqlbroker.sqlbroker.configs.broker import SqlBrokerConfig
from faststream_sqlbroker.sqlbroker.message import SqlBrokerInnerMessage
from faststream_sqlbroker.sqlbroker.retry import RetryStrategyProto

if TYPE_CHECKING:
    from fast_depends.dependencies import Dependant
    from faststream._internal.basic_types import SendableMessage
    from faststream._internal.types import (
        BrokerMiddleware,
        CustomCallable,
    )


class SqlBrokerPublisher(ArgsContainer):
    """Delayed SqlBrokerPublisher registration object.

    Just a copy of `SqlBrokerRegistrator.publisher(...)` arguments.
    """

    def __init__(
        self,
        queue: str = "",
        *,
        headers: dict[str, str] | None = None,
        title: str | None = None,
        description: str | None = None,
        schema: Any | None = None,
        include_in_schema: bool = True,
    ) -> None:
        """Initialize SqlBrokerPublisher.

        Args:
            queue: Queue name where the message will be published.
            headers:
                Message headers to store metainformation.
                **content-type** and **correlation_id** will be set automatically by framework anyway.
                Can be overridden by `publish.headers` if specified.
            title: AsyncAPI publisher object title.
            description: AsyncAPI publisher object description.
            schema:
                AsyncAPI publishing message type.
                Should be any python-native object annotation or `pydantic.BaseModel`.
            include_in_schema: Whether to include operation in AsyncAPI schema or not.
        """
        super().__init__(
            queue=queue,
            headers=headers,
            title=title,
            description=description,
            schema=schema,
            include_in_schema=include_in_schema,
        )


class SqlBrokerRoute(SubscriberRoute):
    """Class to store delayed SqlBroker subscriber registration."""

    def __init__(
        self,
        call: Callable[..., "SendableMessage"]
        | Callable[..., Awaitable["SendableMessage"]],
        queues: list[str],
        *,
        publishers: Iterable[SqlBrokerPublisher] = (),
        max_workers: int = MAX_WORKERS_DEFAULT,
        retry_strategy: RetryStrategyProto | None = RETRY_STRATEGY_DEFAULT,
        ack_policy: AckPolicy = ACK_POLICY_DEFAULT,
        fetch_size: int,
        max_fetch_interval: float,
        min_fetch_interval: float | None = None,
        notifications_max_fetch_interval: float | None = None,
        max_not_processed_factor: float = MAX_NOT_PROCESSED_FACTOR_DEFAULT,
        max_not_persisted_factor: float = MAX_NOT_PERSISTED_FACTOR_DEFAULT,
        max_flush_interval: float,
        min_flush_interval: float = MIN_FLUSH_INTERVAL_DEFAULT,
        release_stuck_interval: float = RELEASE_STUCK_INTERVAL_DEFAULT,
        release_stuck_timeout: float = RELEASE_STUCK_TIMEOUT_DEFAULT,
        max_deliveries: int | None = MAX_DELIVERIES_DEFAULT,
        batch: bool = BATCH_DEFAULT,
        batch_max_records: int | None = BATCH_MAX_RECORDS_DEFAULT,
        retain_in_archive_on_ack: bool = RETAIN_IN_ARCHIVE_ON_ACK_DEFAULT,
        retain_in_archive_on_reject: bool = RETAIN_IN_ARCHIVE_ON_REJECT_DEFAULT,
        _fetch_backoff_seed: float = FETCH_BACKOFF_SEED_DEFAULT,
        _fetch_backoff_factor: float = FETCH_BACKOFF_FACTOR_DEFAULT,
        _publication_rate_stale_after_factor: float = (
            PUBLICATION_RATE_STALE_AFTER_FACTOR_DEFAULT
        ),
        _publication_rate_half_life_factor: float = (
            PUBLICATION_RATE_HALF_LIFE_FACTOR_DEFAULT
        ),
        _min_expected_fetch_size: int = MIN_EXPECTED_FETCH_SIZE_DEFAULT,
        _fetch_interval_headroom_factor: float = FETCH_INTERVAL_HEADROOM_FACTOR_DEFAULT,
        _latency_averaging_window: int = LATENCY_AVERAGING_WINDOW_DEFAULT,
        _default_refill_threshold_to_worker_count_factor: float = (
            DEFAULT_REFILL_THRESHOLD_TO_WORKER_COUNT_FACTOR_DEFAULT
        ),
        _refill_threshold_margin: int = REFILL_THRESHOLD_MARGIN_DEFAULT,
        _min_refill_target_to_threshold_factor: int = (
            MIN_REFILL_TARGET_TO_THRESHOLD_FACTOR_DEFAULT
        ),
        _early_capacity_flush_factor: float = EARLY_CAPACITY_FLUSH_FACTOR_DEFAULT,
        _max_flushable_count_to_fetch_size_factor: float | None = (
            MAX_FLUSHABLE_COUNT_TO_FETCH_SIZE_FACTOR_DEFAULT
        ),
        _batch_max_accumulation_timeout_factor: float = (
            BATCH_MAX_ACCUMULATION_TIMEOUT_FACTOR_DEFAULT
        ),
        # broker args
        dependencies: Iterable["Dependant"] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        # AsyncAPI args
        title: str | None = None,
        description: str | None = None,
        include_in_schema: bool = True,
    ) -> None:
        """Initialize SqlBrokerRoute.

        Args:
            call:
                Message handler function
                to wrap the same with `@broker.subscriber(...)` way.
            queues:
                List of queue names to consume from.
            publishers: SqlBroker publishers to broadcast the handler result.
            max_workers:
                Number of concurrent handler coroutines.
            retry_strategy:
                Called to determine if and how soon a Nacked message is retried.
            ack_policy:
                `AckPolicy` that controls acknowledgement behavior.
            fetch_size:
                Maximum number of messages to fetch in a single batch. A fetch's
                actual limit might be lower if either the
                acquired-but-not-yet-processed or acquired-but-not-yet-persisted set
                has less free capacity.
            max_fetch_interval:
                Maximum interval between consecutive fetches. With
                `notifications_max_fetch_interval` set and the LISTEN/NOTIFY listener
                healthy, it only bounds how long notified messages wait.
            min_fetch_interval:
                Minimum interval between consecutive fetches. `None` imposes no
                minimum. If the last fetch was full (returned as many messages as
                the fetch's limit), the next fetch happens after both (i) minimum
                fetch interval has passed, and (ii) capacity equal to the fetch
                batch size has freed up in both the acquired-but-not-yet-processed
                and acquired-but-not-yet-persisted sets. A nonzero value might
                degrade performance and emits a warning. With LISTEN/NOTIFY, a fetch
                triggered by a notification also happens no sooner than this
                interval after the previous fetch, so a nonzero value debounces
                notifications.
            notifications_max_fetch_interval:
                Interval between polls while the LISTEN/NOTIFY listener is healthy, in
                place of the empty-fetch backoff and the publication-rate estimate.
                These polls only catch messages whose notifications were lost or
                never sent. `None` polls as without LISTEN/NOTIFY.
            max_not_processed_factor:
                Multiplier for `fetch_size` to cap the size of the set of
                acquired-but-not-yet-processed messages.
            max_not_persisted_factor:
                Multiplier for `fetch_size` to cap the size of the set of
                acquired messages whose state has not yet been persisted to the
                database. Since this set always contains the
                acquired-but-not-yet-processed one, setting it below
                `max_not_processed_factor` makes the latter have no effect and
                emits a warning.
            max_flush_interval:
                Maximum interval between flushes of processed message state to the database.
            min_flush_interval:
                Minimum interval after the first processed message before processed
                message state is flushed to the database. A nonzero value might
                degrade performance and emits a warning.
            release_stuck_interval:
                Interval between checks for stuck `FETCHED` messages in the
                subscriber's queues.
            release_stuck_timeout:
                Interval since `acquired_at` after which a `FETCHED` message in
                the subscriber's queues is considered stuck and is released back
                to `PUBLISHED`.
            max_deliveries:
                Maximum number of deliveries allowed for a message for poison
                message protection. If set, messages that have reached this limit
                are Rejected without processing. Note that this might violate
                at-least-once processing semantics.
            batch:
                Call the handler once per group of messages rather than once per
                message.
            batch_max_records:
                Maximum number of messages in a single handler batch. Must not
                exceed `fetch_size` multiplied by either
                `max_not_processed_factor` or `max_not_persisted_factor`. If
                `max_workers` times this value exceeds either product, not all
                workers can handle full batches at once, and a warning is
                emitted.
            retain_in_archive_on_ack:
                Acked messages, in addition to being removed from the primary table,
                are also persisted in the archive table. Requires the broker to
                define an archive table (`message_archive_table_name`).
            retain_in_archive_on_reject:
                Rejected messages, in addition to being removed from the primary
                table, are also persisted in the archive table, where they serve as
                a dead-letter queue. Requires the broker to define an archive table
                (`message_archive_table_name`).
            _fetch_backoff_seed:
                Initial interval after a fetch that returns no messages. Later empty
                fetches wait longer, up to `max_fetch_interval`. With LISTEN/NOTIFY,
                also the initial delay before reacting to notifications once a fetch
                triggered by one returns no messages, as when another subscriber got
                them first. A fetch that returns messages resets the delay.
            _fetch_backoff_factor:
                Multiplier applied to the interval after each fetch that returns no
                messages, up to `max_fetch_interval`. With LISTEN/NOTIFY, also
                applied to the delay before reacting to notifications after each
                fetch triggered by one that returns no messages.
            _publication_rate_stale_after_factor:
                Multiplier for `max_fetch_interval` after which a publication-rate
                estimate is discarded. The effective limit is at least 1 second.
            _publication_rate_half_life_factor:
                Multiplier for `max_fetch_interval` used as the half-life of the
                publication-rate estimate. The effective half-life is at least 1
                second.
            _min_expected_fetch_size:
                Number of messages a publication-rate estimate aims to accumulate
                before the next fetch. The resulting interval does not exceed
                `max_fetch_interval`. With LISTEN/NOTIFY, notifications trigger a
                fetch once they report this many messages since the previous fetch,
                and fewer notified messages are fetched `max_fetch_interval` after
                it.
            _fetch_interval_headroom_factor:
                Multiplier for the interval in which a publication-rate estimate
                expects `_min_expected_fetch_size` messages to accumulate. The
                resulting interval does not exceed `max_fetch_interval`.
            _latency_averaging_window:
                Number of samples in the moving average of fetch latency, flush
                latency, and handler duration.
            _default_refill_threshold_to_worker_count_factor:
                Multiplier for `max_workers` that sets the fetch threshold until the
                first handler duration is measured. A fetch is triggered once the
                number of queued messages drops to the threshold.
            _refill_threshold_margin:
                Number of messages added to the fetch threshold after the first
                handler duration is measured. The measured threshold is how many
                messages are consumed during a fetch and a flush, plus this margin.
            _min_refill_target_to_threshold_factor:
                The fetch threshold does not exceed the queued-message target divided
                by this factor.
            _early_capacity_flush_factor:
                Fraction of the gap between the queued-message target and the fetch
                threshold. A persistence capacity deficit at least this large flushes
                processed message state before `max_flush_interval`.
            _max_flushable_count_to_fetch_size_factor:
                Multiplier for `fetch_size`. Processed message state is flushed before
                `max_flush_interval` once the number of messages waiting to be flushed
                reaches `fetch_size` multiplied by this factor. `None` disables this
                trigger.
            _batch_max_accumulation_timeout_factor:
                Multiplier for `max_fetch_interval` used to determine the batch
                accumulation timeout. The effective timeout is
                `max_fetch_interval * _batch_max_accumulation_timeout_factor + 5 ms`.
                The accumulation timer starts when the first message arrives.
                Messages are collected until either `batch_max_records` is reached
                or the timer expires.
            dependencies: Dependencies list to apply to the subscriber.
            parser: Parser to map original message object to FastStream one.
            decoder: Function to decode FastStream msg bytes body to python objects.
            title: AsyncAPI subscriber object title.
            description: AsyncAPI subscriber object description.
            include_in_schema: Whether to include operation in AsyncAPI schema or not.
        """
        super().__init__(
            call,
            publishers=publishers,
            queues=queues,
            max_workers=max_workers,
            retry_strategy=retry_strategy,
            ack_policy=ack_policy,
            fetch_size=fetch_size,
            max_fetch_interval=max_fetch_interval,
            min_fetch_interval=min_fetch_interval,
            notifications_max_fetch_interval=notifications_max_fetch_interval,
            max_not_processed_factor=max_not_processed_factor,
            max_not_persisted_factor=max_not_persisted_factor,
            max_flush_interval=max_flush_interval,
            min_flush_interval=min_flush_interval,
            release_stuck_interval=release_stuck_interval,
            release_stuck_timeout=release_stuck_timeout,
            max_deliveries=max_deliveries,
            batch=batch,
            batch_max_records=batch_max_records,
            retain_in_archive_on_ack=retain_in_archive_on_ack,
            retain_in_archive_on_reject=retain_in_archive_on_reject,
            _fetch_backoff_seed=_fetch_backoff_seed,
            _fetch_backoff_factor=_fetch_backoff_factor,
            _publication_rate_stale_after_factor=_publication_rate_stale_after_factor,
            _publication_rate_half_life_factor=_publication_rate_half_life_factor,
            _min_expected_fetch_size=_min_expected_fetch_size,
            _fetch_interval_headroom_factor=_fetch_interval_headroom_factor,
            _latency_averaging_window=_latency_averaging_window,
            _default_refill_threshold_to_worker_count_factor=(
                _default_refill_threshold_to_worker_count_factor
            ),
            _refill_threshold_margin=_refill_threshold_margin,
            _min_refill_target_to_threshold_factor=_min_refill_target_to_threshold_factor,
            _early_capacity_flush_factor=_early_capacity_flush_factor,
            _max_flushable_count_to_fetch_size_factor=(
                _max_flushable_count_to_fetch_size_factor
            ),
            _batch_max_accumulation_timeout_factor=_batch_max_accumulation_timeout_factor,
            # basic args
            dependencies=dependencies,
            parser=parser,
            decoder=decoder,
            # AsyncAPI args
            title=title,
            description=description,
            include_in_schema=include_in_schema,
        )


class SqlBrokerRouter(
    SqlBrokerRegistrator,
    BrokerRouter[SqlBrokerInnerMessage],
):
    """Includable to SqlBroker router."""

    def __init__(
        self,
        prefix: str = "",
        handlers: Iterable[SqlBrokerRoute] = (),
        *,
        dependencies: Iterable["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[SqlBrokerRegistrator] = (),
        parser: Optional["CustomCallable"] = None,
        decoder: Optional["CustomCallable"] = None,
        include_in_schema: bool | None = None,
    ) -> None:
        """Initialize SqlBrokerRouter.

        Args:
            prefix: String prefix to add to all subscribers queues.
            handlers: Route object to include.
            dependencies: Dependencies list to apply to all routers' publishers/subscribers.
            middlewares: Router middlewares to apply to all routers' publishers/subscribers.
            routers: Routers to apply to broker.
            parser: Parser to map original message object to FastStream one.
            decoder: Function to decode FastStream msg bytes body to python objects.
            include_in_schema: Whether to include operation in AsyncAPI schema or not.
        """
        super().__init__(
            handlers=handlers,
            config=SqlBrokerConfig(
                broker_middlewares=middlewares,
                broker_dependencies=dependencies,
                broker_parser=parser,
                broker_decoder=decoder,
                include_in_schema=include_in_schema,
                prefix=prefix,
            ),
            routers=routers,
        )
