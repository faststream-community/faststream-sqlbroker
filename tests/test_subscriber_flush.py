import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from faststream_sqlbroker.sqlbroker.broker.broker import SqlBroker
from faststream_sqlbroker.sqlbroker.client import SqlBrokerBaseClient
from faststream_sqlbroker.sqlbroker.message import (
    SqlBrokerInnerMessage,
    SqlBrokerMessageState,
)
from faststream_sqlbroker.sqlbroker.subscriber import usecase
from faststream_sqlbroker.sqlbroker.subscriber.usecase import SqlBrokerSubscriber

pytestmark = [
    pytest.mark.asyncio(),
    pytest.mark.parametrize("master_engine", ("sqlite",), indirect=True),
]


@pytest.fixture()
def flush_subscriber(engine, monkeypatch: pytest.MonkeyPatch) -> SqlBrokerSubscriber:
    broker = SqlBroker(engine=engine, logger=None)
    subscriber = broker.subscriber(
        queues=["flush"],
        max_workers=20,
        fetch_size=100,
        max_fetch_interval=60,
        max_not_processed_factor=1,
        max_not_persisted_factor=1,
        min_flush_interval=0,
        max_flush_interval=60,
        _default_refill_threshold_to_worker_count_factor=1,
    )
    monkeypatch.setattr(usecase, "time", SimpleNamespace(monotonic=lambda: 100.0))

    async def stop_after_archive(*messages) -> None:
        subscriber._stop_event.set()

    async def stop_on_wait(*events: asyncio.Event, timeout: float | None = None) -> None:
        subscriber._stop_event.set()

    client = AsyncMock(spec=SqlBrokerBaseClient)
    client.archive.side_effect = stop_after_archive
    monkeypatch.setattr(subscriber._outer_config, "client", client)
    monkeypatch.setattr(
        subscriber,
        "_wait_for_first_event_or_timeout",
        AsyncMock(side_effect=stop_on_wait),
    )
    return subscriber


def _set_messages(
    subscriber: SqlBrokerSubscriber,
    pending_count: int,
    processing_count: int,
    flushable_count: int,
) -> None:
    subscriber._not_processed_count = pending_count + processing_count
    subscriber._not_persisted_count = pending_count + processing_count + flushable_count
    created_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for message_id in range(subscriber._not_persisted_count):
        message = SqlBrokerInnerMessage(
            id=message_id,
            queue="flush",
            state=SqlBrokerMessageState.FETCHED,
            headers={},
            payload=b"{}",
            attempts_count=0,
            deliveries_count=1,
            created_at=created_at,
            first_attempt_at=None,
            next_attempt_at=None,
            last_attempt_at=None,
            acquired_at=created_at,
        )
        if message_id < pending_count:
            subscriber._pending_queue.put_nowait(message)
        elif message_id >= subscriber._not_processed_count:
            message.ack()
            subscriber._buffer_for_flush(message)


@pytest.mark.parametrize(
    ("pending_count", "processing_count", "flushable_count", "should_flush"),
    (
        pytest.param(79, 20, 1, False, id="first-completion"),
        pytest.param(41, 20, 39, False, id="below-half-refill"),
        pytest.param(40, 20, 40, True, id="half-refill-before-demand"),
        pytest.param(21, 20, 1, False, id="above-demand-threshold"),
        pytest.param(20, 20, 1, True, id="demand-needs-small-flush"),
        pytest.param(20, 20, 0, False, id="nothing-to-flush"),
    ),
)
async def test_flush_with_equal_capacity_limits(
    flush_subscriber: SqlBrokerSubscriber,
    pending_count: int,
    processing_count: int,
    flushable_count: int,
    should_flush: bool,
) -> None:
    _set_messages(flush_subscriber, pending_count, processing_count, flushable_count)

    await flush_subscriber._flush_loop()

    if should_flush:
        flush_subscriber._client.archive.assert_awaited_once()
        archived, deleted = flush_subscriber._client.archive.call_args.args
        assert len(archived) == len(deleted) == flushable_count
        assert flush_subscriber._flushable_count == 0
        assert flush_subscriber._not_persisted_count == pending_count + processing_count
        flush_subscriber._wait_for_first_event_or_timeout.assert_not_awaited()
    else:
        flush_subscriber._client.archive.assert_not_awaited()
        assert flush_subscriber._flushable_count == flushable_count
        flush_subscriber._wait_for_first_event_or_timeout.assert_awaited_once()


@pytest.mark.parametrize(("flushable_count", "should_flush"), ((40, False), (41, True)))
async def test_early_flush_rounds_up_half_refill(
    flush_subscriber: SqlBrokerSubscriber, flushable_count: int, should_flush: bool
) -> None:
    flush_subscriber._worker_count = 19
    _set_messages(flush_subscriber, 81 - flushable_count, 19, flushable_count)

    await flush_subscriber._flush_loop()

    assert flush_subscriber._client.archive.await_count == int(should_flush)


async def test_flush_waits_when_persistence_capacity_is_sufficient(
    flush_subscriber: SqlBrokerSubscriber,
) -> None:
    flush_subscriber._max_not_persisted_count = 200
    _set_messages(flush_subscriber, 40, 20, 40)

    await flush_subscriber._flush_loop()

    flush_subscriber._client.archive.assert_not_awaited()
    assert flush_subscriber._flushable_count == 40


async def test_capacity_flush_respects_processing_capacity(
    flush_subscriber: SqlBrokerSubscriber,
) -> None:
    flush_subscriber._max_not_processed_count = 60
    flush_subscriber._worker_count = 40
    _set_messages(flush_subscriber, 20, 40, 1)

    await flush_subscriber._flush_loop()

    flush_subscriber._client.archive.assert_not_awaited()


@pytest.mark.parametrize(("age", "should_flush"), ((0, False), (1, True)))
async def test_early_flush_respects_minimum_interval(
    flush_subscriber: SqlBrokerSubscriber, age: int, should_flush: bool
) -> None:
    flush_subscriber._min_flush_interval = 1
    _set_messages(flush_subscriber, 40, 20, 40)
    flush_subscriber._flushable_since = 100.0 - age

    await flush_subscriber._flush_loop()

    assert flush_subscriber._client.archive.await_count == int(should_flush)


async def test_maximum_interval_flushes_below_pressure_threshold(
    flush_subscriber: SqlBrokerSubscriber,
) -> None:
    _set_messages(flush_subscriber, 79, 20, 1)
    flush_subscriber._flushable_since = 40.0

    await flush_subscriber._flush_loop()

    flush_subscriber._client.archive.assert_awaited_once()


async def test_count_threshold_flushes_without_capacity_pressure(
    flush_subscriber: SqlBrokerSubscriber,
) -> None:
    flush_subscriber._max_not_persisted_count = 300
    _set_messages(flush_subscriber, 0, 0, 100)

    await flush_subscriber._flush_loop()

    flush_subscriber._client.archive.assert_awaited_once()


@pytest.mark.parametrize(
    ("persistence_limit", "should_flush"), ((100, True), (200, False))
)
async def test_zero_refill_gap_only_flushes_for_actual_pressure(
    flush_subscriber: SqlBrokerSubscriber, persistence_limit: int, should_flush: bool
) -> None:
    flush_subscriber._worker_count = 100
    flush_subscriber._min_refill_target_to_threshold_factor = 1
    flush_subscriber._max_not_persisted_count = persistence_limit
    _set_messages(flush_subscriber, 99, 0, 1)

    await flush_subscriber._flush_loop()

    assert flush_subscriber._client.archive.await_count == int(should_flush)
