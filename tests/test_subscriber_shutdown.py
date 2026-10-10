import asyncio
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Any

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from faststream_sqlbroker.sqlbroker.broker.broker import SqlBroker
from faststream_sqlbroker.sqlbroker.message import SqlBrokerInnerMessage
from faststream_sqlbroker.sqlbroker.subscriber.usecase import SqlBrokerSubscriber

pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.parametrize("master_engine", ["sqlite"], indirect=True),
]


@pytest.mark.parametrize("graceful_timeout", [0.0, 1.0])
@pytest.mark.parametrize(
    ("batch", "max_workers", "shutdown_after"),
    [(False, 1, 1), (True, 1, 1), (True, 1, 2), (True, 2, 1), (True, 2, 2)],
    ids=[
        "single",
        "batch-first",
        "batch-partial",
        "batch-first-2-workers",
        "batch-partial-2-workers",
    ],
)
async def test_shutdown_recovers_dequeued_message(
    engine: AsyncEngine,
    recreate_tables: None,
    monkeypatch: pytest.MonkeyPatch,
    graceful_timeout: float,
    batch: bool,
    max_workers: int,
    shutdown_after: int,
) -> None:
    async with SqlBroker(
        engine=engine, graceful_timeout=graceful_timeout, logger=None
    ) as broker:
        subscriber = broker.subscriber(
            queues=["handoff"],
            max_workers=max_workers,
            fetch_size=1,
            max_fetch_interval=60,
            min_fetch_interval=0,
            max_not_processed_factor=2,
            max_not_persisted_factor=2,
            max_flush_interval=60,
            release_stuck_interval=3600,
            release_stuck_timeout=3600,
            batch=batch,
            batch_max_records=2 if batch else None,
            _batch_max_accumulation_timeout_factor=1 if batch else 0,
        )
        received: list[dict[str, int]] = []

        @subscriber
        async def handler(message: Any) -> None:
            if batch:
                received.extend(message)
            else:
                received.append(message)

        original_wait = subscriber._await_unless_stopped
        getter_tasks: list[asyncio.Task[SqlBrokerInnerMessage]] = []
        shutdown_task: asyncio.Task[None] | None = None
        shutdown_scheduled = asyncio.Event()
        second_getter_started = asyncio.Event()

        def schedule_shutdown(getter_task: asyncio.Task[SqlBrokerInnerMessage]) -> None:
            nonlocal shutdown_task
            if (
                shutdown_task is None
                and not getter_task.cancelled()
                and getter_task.exception() is None
                and getter_task.result().id == shutdown_after
            ):
                shutdown_task = asyncio.create_task(subscriber.stop())
                shutdown_scheduled.set()

        async def wait_with_shutdown_at_handoff(
            awaitable: asyncio.Task[SqlBrokerInnerMessage]
            | Coroutine[Any, Any, SqlBrokerInnerMessage],
            timeout: float | None = None,
            *,
            on_orphaned_result: Callable[[SqlBrokerInnerMessage], None] | None = None,
        ) -> tuple[SqlBrokerInnerMessage | None, bool]:
            getter_task = (
                awaitable
                if isinstance(awaitable, asyncio.Task)
                else asyncio.create_task(awaitable)
            )
            getter_tasks.append(getter_task)
            # Schedule stop before asyncio.wait can resume the worker with the result.
            getter_task.add_done_callback(schedule_shutdown)
            if len(getter_tasks) == 2:
                second_getter_started.set()
            return await original_wait(
                getter_task,
                timeout=timeout,
                on_orphaned_result=on_orphaned_result,
            )

        monkeypatch.setattr(
            subscriber, "_await_unless_stopped", wait_with_shutdown_at_handoff
        )
        await broker.publish({"record": 1}, queue="handoff")
        await broker.start()
        if shutdown_after == 2:
            await asyncio.wait_for(second_getter_started.wait(), timeout=5)
            await broker.publish({"record": 2}, queue="handoff")
        await asyncio.wait_for(shutdown_scheduled.wait(), timeout=5)
        assert shutdown_task is not None
        await asyncio.wait_for(shutdown_task, timeout=5)

        async with engine.connect() as connection:
            primary_rows = (
                await connection.execute(
                    text("SELECT state, attempts_count, deliveries_count FROM message")
                )
            ).mappings().all()
            archive_states = (
                await connection.execute(text("SELECT state FROM message_archive"))
            ).scalars().all()

        if graceful_timeout and not batch:
            assert received == [{"record": 1}]
            assert primary_rows == []
            assert archive_states == ["ACKED"]
        else:
            assert received == []
            assert primary_rows == [
                {"state": "PUBLISHED", "attempts_count": 0, "deliveries_count": 0}
            ] * shutdown_after
            assert archive_states == []

        assert subscriber._not_processed_count == 0
        assert subscriber._not_persisted_count == 0
        assert subscriber._pending_queue.empty()
        assert subscriber._flushable_queue == []
        assert all(getter_task.done() for getter_task in getter_tasks)
        await asyncio.wait_for(subscriber._pending_queue.join(), timeout=1)


@pytest_asyncio.fixture
async def waiting_subscriber(engine: AsyncEngine) -> AsyncIterator[SqlBrokerSubscriber]:
    broker = SqlBroker(engine=engine, logger=None)
    subscriber = broker.subscriber(
        queues=["wait"], fetch_size=1, max_fetch_interval=1, max_flush_interval=1
    )
    subscriber._stop_task = asyncio.create_task(subscriber._stop_event.wait())
    try:
        yield subscriber
    finally:
        subscriber._stop_task.cancel()
        await asyncio.gather(subscriber._stop_task, return_exceptions=True)


@pytest.mark.parametrize("exit_reason", ["cancellation", "stop", "timeout"])
async def test_await_unless_stopped_cleans_up_pending_getter(
    waiting_subscriber: SqlBrokerSubscriber, exit_reason: str
) -> None:
    queue = asyncio.Queue[int]()
    recovered: list[int] = []
    getter_task = asyncio.create_task(queue.get())
    waiter_task = asyncio.create_task(
        waiting_subscriber._await_unless_stopped(
            getter_task,
            timeout=0 if exit_reason == "timeout" else None,
            on_orphaned_result=recovered.append,
        )
    )
    try:
        await asyncio.sleep(0)
        if exit_reason == "cancellation":
            waiter_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter_task
        else:
            if exit_reason == "stop":
                waiting_subscriber._stop_event.set()
            assert await waiter_task == (None, exit_reason == "stop")

        assert getter_task.cancelled()
        assert recovered == []
        assert not waiting_subscriber._stop_task.cancelled()
    finally:
        waiter_task.cancel()
        getter_task.cancel()
        await asyncio.gather(waiter_task, getter_task, return_exceptions=True)
