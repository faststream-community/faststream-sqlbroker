from typing import TYPE_CHECKING

from faststream._internal.endpoint.subscriber.call_item import CallsCollection

from faststream_sqlbroker.sqlbroker.configs.subscriber import SqlBrokerSubscriberConfig
from faststream_sqlbroker.sqlbroker.message import SqlBrokerInnerMessage
from faststream_sqlbroker.sqlbroker.subscriber.specification import (
    SqlBrokerSubscriberSpecification,
)
from faststream_sqlbroker.sqlbroker.subscriber.usecase import (
    SqlBrokerBatchSubscriber,
    SqlBrokerSubscriber,
)

if TYPE_CHECKING:
    from faststream import AckPolicy

    from faststream_sqlbroker.sqlbroker.configs.broker import SqlBrokerConfig
    from faststream_sqlbroker.sqlbroker.retry import RetryStrategyProto


def create_subscriber(
    queues: list[str],
    max_workers: int,
    retry_strategy: "RetryStrategyProto | None",
    ack_policy: "AckPolicy",
    fetch_size: int,
    max_fetch_interval: float,
    min_fetch_interval: float | None,
    notifications_max_fetch_interval: float | None,
    max_not_processed_factor: float,
    max_not_persisted_factor: float,
    max_flush_interval: float,
    min_flush_interval: float,
    release_stuck_interval: float,
    release_stuck_timeout: float,
    max_deliveries: int | None,
    batch: bool,
    batch_max_records: int | None,
    retain_in_archive_on_ack: bool,
    retain_in_archive_on_reject: bool,
    _fetch_backoff_seed: float,
    _fetch_backoff_factor: float,
    _publication_rate_stale_after_factor: float,
    _publication_rate_half_life_factor: float,
    _min_expected_fetch_size: int,
    _fetch_interval_headroom_factor: float,
    _latency_averaging_window: int,
    _default_refill_threshold_to_worker_count_factor: float,
    _refill_threshold_margin: int,
    _min_refill_target_to_threshold_factor: int,
    _early_capacity_flush_factor: float,
    _max_flushable_count_to_fetch_size_factor: float | None,
    _batch_max_accumulation_timeout_factor: float,
    config: "SqlBrokerConfig",
) -> SqlBrokerSubscriber:
    subscriber_config = SqlBrokerSubscriberConfig(
        queues=queues,
        max_workers=max_workers,
        retry_strategy=retry_strategy,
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
        batch_max_records=(
            batch_max_records if batch_max_records is not None else fetch_size
        ),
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
        _batch_max_records_explicit=batch_max_records is not None,
        _outer_config=config,
        _ack_policy=ack_policy,
    )
    subscriber_config.validate()

    specification = SqlBrokerSubscriberSpecification()

    if batch:
        batch_calls = CallsCollection[tuple[SqlBrokerInnerMessage, ...]]()
        return SqlBrokerBatchSubscriber(
            subscriber_config,
            specification,  # type: ignore[arg-type]
            batch_calls,
        )

    single_calls = CallsCollection[SqlBrokerInnerMessage]()
    return SqlBrokerSubscriber(
        subscriber_config,
        specification,  # type: ignore[arg-type]
        single_calls,
    )
