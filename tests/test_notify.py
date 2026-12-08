import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg
import pytest
from faststream import AckPolicy
from sqlalchemy import event, text
from sqlalchemy.engine.interfaces import CacheStats
from sqlalchemy.ext.asyncio import AsyncEngine

from faststream_sqlbroker import (
    ConstantRetryStrategy,
    SqlBroker,
    SqlBrokerNotifyConfig,
    SqlBrokerPublishMessage,
)
from faststream_sqlbroker.sqlbroker import notify as notify_module
from faststream_sqlbroker.sqlbroker.client import SqlBrokerBaseClient
from faststream_sqlbroker.sqlbroker.notify import get_channel_name
from faststream_sqlbroker.sqlbroker.subscriber.usecase import SqlBrokerSubscriber

pytestmark = [
    pytest.mark.asyncio(),
    pytest.mark.connected(),
    pytest.mark.parametrize("master_engine", ("postgresql",), indirect=True),
]


@asynccontextmanager
async def listening(
    engine: AsyncEngine, *queues: str
) -> AsyncIterator[dict[str, list[dict[str, Any]]]]:
    received: dict[str, list[dict[str, Any]]] = {queue: [] for queue in queues}
    queues_by_channel = {get_channel_name("message", queue): queue for queue in queues}

    def append(_connection: Any, _pid: int, channel: str, payload: str) -> None:
        received[queues_by_channel[channel]].append(json.loads(payload))

    connection = await asyncpg.connect(
        engine.url.set(drivername="postgresql").render_as_string(hide_password=False)
    )
    try:
        for channel in queues_by_channel:
            await connection.add_listener(channel, append)
        yield received
    finally:
        await connection.close()


async def wait_until(predicate: Callable[[], bool], timeout: float = 5) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        await asyncio.sleep(0.01)


async def stored_next_attempt_at(engine: AsyncEngine, queue: str) -> float:
    async with engine.connect() as connection:
        result = await connection.execute(
            text(
                "SELECT extract(epoch FROM min(next_attempt_at)) FROM message "
                "WHERE queue = :queue"
            ),
            {"queue": queue},
        )
        return float(result.scalar_one())


def make_subscriber(broker: SqlBroker, **kwargs: Any) -> SqlBrokerSubscriber:
    # with a factor this large, idle polls are 10 s apart after the second empty one
    return broker.subscriber(**{
        "queues": ["queue"],
        "fetch_size": 10,
        "max_fetch_interval": 60,
        "max_flush_interval": 0.01,
        "_fetch_backoff_factor": 1000,
        **kwargs,
    })


async def test_publish_notifies_queue_channels(
    engine: AsyncEngine, recreate_tables: None
) -> None:
    broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig(listen=False))
    delayed_until = datetime.now(timezone.utc) + timedelta(hours=1)

    async with listening(engine, "first", "second") as received, broker:
        await broker.publish({"message": 1}, queue="first")
        await broker.publish_batch(
            {"message": 2},
            {"message": 3},
            SqlBrokerPublishMessage(
                {"message": 4}, queue="second", next_attempt_at=delayed_until
            ),
            queue="first",
        )
        await wait_until(lambda: len(received["first"]) == 2 and received["second"])

    assert [notification["count"] for notification in received["first"]] == [1, 2]
    assert received["second"] == [
        {
            "count": 1,
            "next_attempt_at": await stored_next_attempt_at(engine, "second"),
        }
    ]
    assert received["second"][0]["next_attempt_at"] == pytest.approx(
        delayed_until.timestamp(), abs=0.001
    )


async def test_rolled_back_publish_does_not_notify(
    engine: AsyncEngine, recreate_tables: None
) -> None:
    broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig(listen=False))

    async with listening(engine, "queue") as received, broker:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            await broker.publish_batch(
                {"message": 1}, {"message": 2}, queue="queue", connection=connection
            )
            await transaction.rollback()
        await broker.publish({"message": 3}, queue="queue")
        await wait_until(lambda: bool(received["queue"]))

    assert [notification["count"] for notification in received["queue"]] == [1]


async def test_notifying_publish_reuses_compiled_statement(
    engine: AsyncEngine, recreate_tables: None
) -> None:
    broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig(listen=False))
    cache_stats: list[CacheStats] = []

    def capture(_conn, _cursor, statement, _parameters, context, _executemany) -> None:
        if "pg_notify" in statement:
            cache_stats.append(context.cache_hit)

    event.listen(engine.sync_engine, "before_cursor_execute", capture)
    try:
        async with broker:
            await broker.publish({"message": 1}, queue="first")
            await broker.publish_batch({"message": 2}, {"message": 3}, queue="first")
            await broker.publish_batch(
                {"message": 4},
                SqlBrokerPublishMessage({"message": 5}, queue="second"),
                queue="first",
            )
    finally:
        event.remove(engine.sync_engine, "before_cursor_execute", capture)

    assert cache_stats[1:] == [CacheStats.CACHE_HIT] * 2


@pytest.mark.parametrize("notifications_max_fetch_interval", (None, 60))
@pytest.mark.parametrize("separate_listen_dsn", (False, True))
async def test_subscriber_fetches_on_notification(
    engine: AsyncEngine,
    recreate_tables: None,
    notifications_max_fetch_interval: float | None,
    separate_listen_dsn: bool,
) -> None:
    broker = SqlBroker(
        engine=engine,
        notify=SqlBrokerNotifyConfig(
            listen_dsn=(
                engine.url.render_as_string(hide_password=False)
                if separate_listen_dsn
                else None
            ),
        ),
    )
    subscriber = make_subscriber(
        broker, notifications_max_fetch_interval=notifications_max_fetch_interval
    )
    consumed = asyncio.Event()

    @subscriber
    async def handler(message: Any) -> None:
        consumed.set()

    async with broker:
        await broker.start()
        await wait_until(lambda: broker.listener_healthy)
        await asyncio.sleep(0.2)

        await broker.publish({"message": 1}, queue="queue")
        await asyncio.wait_for(consumed.wait(), timeout=1)


async def test_listener_reconnects_after_connection_loss(
    engine: AsyncEngine, recreate_tables: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(notify_module, "_LISTENER_RECONNECT_DELAY", 0.1)
    broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig())
    subscriber = make_subscriber(broker, notifications_max_fetch_interval=60)
    consumed = asyncio.Event()

    @subscriber
    async def handler(message: Any) -> None:
        consumed.set()

    async with broker:
        await broker.start()
        await wait_until(lambda: broker.listener_healthy)
        listener = broker.config.broker_config.listener
        assert listener is not None
        async with engine.connect() as connection:
            await connection.execute(
                text("SELECT pg_terminate_backend(:pid)"),
                {"pid": listener._driver_connection.get_server_pid()},
            )

        await wait_until(lambda: not subscriber._fetch_scheduler._listener_healthy)
        await wait_until(lambda: broker.listener_healthy)
        await asyncio.sleep(0.2)

        await broker.publish({"message": 1}, queue="queue")
        await asyncio.wait_for(consumed.wait(), timeout=1)


async def test_requeue_and_release_stuck_notify(
    engine: AsyncEngine, recreate_tables: None
) -> None:
    broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig(listen=False))

    async with listening(engine, "queue") as received, broker:
        client = broker.config.broker_config.client
        assert isinstance(client, SqlBrokerBaseClient)
        await broker.publish_batch({"message": 1}, {"message": 2}, queue="queue")
        await wait_until(lambda: len(received["queue"]) == 1)

        await client.fetch(["queue"], limit=2)
        await asyncio.sleep(0.01)
        await client.release_stuck(["queue"], timeout=0)
        await client.release_stuck(["queue"], timeout=0)
        await wait_until(lambda: len(received["queue"]) == 2)

        [requeued, nacked] = await client.fetch(["queue"], limit=2)
        requeued.requeue_from_fetched()
        nacked.retry_strategy = ConstantRetryStrategy(
            delay_seconds=60, max_attempts=None, max_total_delay_seconds=None
        )
        nacked.nack()
        await client.retry([requeued, nacked])
        await wait_until(lambda: len(received["queue"]) == 3)

    assert [notification["count"] for notification in received["queue"]] == [2, 2, 1]
    assert requeued.next_attempt_at is not None
    assert received["queue"][2]["next_attempt_at"] == pytest.approx(
        requeued.next_attempt_at.replace(tzinfo=timezone.utc).timestamp(), abs=1e-6
    )


async def test_nacked_message_is_retried_when_due_with_notifications_max_fetch_interval(
    engine: AsyncEngine, recreate_tables: None
) -> None:
    broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig())
    subscriber = make_subscriber(
        broker,
        notifications_max_fetch_interval=60,
        retry_strategy=ConstantRetryStrategy(
            delay_seconds=0.3, max_attempts=2, max_total_delay_seconds=None
        ),
        ack_policy=AckPolicy.NACK_ON_ERROR,
    )
    attempted_at: list[float] = []

    @subscriber
    async def handler(message: Any) -> None:
        attempted_at.append(time.monotonic())
        if len(attempted_at) == 1:
            raise ValueError

    async with broker:
        await broker.start()
        await wait_until(lambda: broker.listener_healthy)
        await broker.publish({"message": 1}, queue="queue")
        await wait_until(lambda: len(attempted_at) == 2, timeout=2)

    assert attempted_at[1] - attempted_at[0] == pytest.approx(0.3, abs=0.15)


async def test_delayed_message_is_fetched_when_due_with_notifications_max_fetch_interval(
    engine: AsyncEngine, recreate_tables: None
) -> None:
    broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig())
    subscriber = make_subscriber(broker, notifications_max_fetch_interval=60)
    consumed_at: list[float] = []

    @subscriber
    async def handler(message: Any) -> None:
        consumed_at.append(time.monotonic())

    async with broker:
        await broker.start()
        await wait_until(lambda: broker.listener_healthy)
        await asyncio.sleep(0.2)

        published_at = time.monotonic()
        await broker.publish(
            {"message": 1},
            queue="queue",
            next_attempt_at=datetime.now(timezone.utc) + timedelta(seconds=0.5),
        )
        await wait_until(lambda: bool(consumed_at), timeout=2)

    assert consumed_at[0] - published_at == pytest.approx(0.5, abs=0.15)
