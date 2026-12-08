import asyncio
import copy
import heapq
import logging
import time
from collections.abc import (
    AsyncIterator,
    Callable,
    Coroutine,
    Iterable,
)
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import timezone
from math import ceil
from typing import TYPE_CHECKING, Any, Optional, TypeVar, cast

from faststream._internal.endpoint.subscriber.mixins import TasksMixin
from faststream._internal.endpoint.subscriber.usecase import SubscriberUsecase
from faststream.exceptions import FeatureNotSupportedException, StopConsume
from typing_extensions import Self, override

from faststream_sqlbroker.sqlbroker.client import SqlBrokerBaseClient
from faststream_sqlbroker.sqlbroker.message import (
    SqlBrokerInnerMessage,
    SqlBrokerMessageState,
)
from faststream_sqlbroker.sqlbroker.notify import (
    get_channel_name,
    monotonic_from_timestamp,
)
from faststream_sqlbroker.sqlbroker.parser import SqlBrokerParser

if TYPE_CHECKING:
    from faststream._internal.basic_types import LoggerProto
    from faststream._internal.endpoint.publisher.proto import PublisherProto
    from faststream._internal.endpoint.subscriber.call_item import CallsCollection
    from faststream._internal.endpoint.subscriber.specification import (
        SubscriberSpecification,
    )
    from faststream.message import StreamMessage

    from faststream_sqlbroker.sqlbroker.configs.subscriber import (
        SqlBrokerSubscriberConfig,
    )
    from faststream_sqlbroker.sqlbroker.notify import SqlBrokerListener

_CoroutineReturnType = TypeVar("_CoroutineReturnType")

_CLIENT_ERROR_RETRY_DELAY = 5
_FETCH_CLIENT_ERROR_MESSAGE = "SqlBrokerClient fetch error"
_FLUSH_CLIENT_ERROR_MESSAGE = "SqlBrokerClient flush error"
_RELEASE_STUCK_CLIENT_ERROR_MESSAGE = "SqlBrokerClient release stuck error"
_STOP_FLUSH_CLIENT_ERROR_MESSAGE = "SqlBrokerClient flush error on stop"
_STOP_ERROR_MESSAGE = "SqlBrokerSubscriber stop error"
# beyond this many notified messages that aren't due yet, they're left to polling
_MAX_SCHEDULED_NOTIFICATIONS = 10_000


def _ceil_to_milliseconds(timestamp: float) -> float:
    return ceil(timestamp * 1000) / 1000


class StopAwareWaitMixin:
    _stop_event: asyncio.Event
    _stop_task: asyncio.Task[Any]

    async def _await_unless_stopped(
        self,
        awaitable: asyncio.Task[_CoroutineReturnType]
        | Coroutine[Any, Any, _CoroutineReturnType],
        timeout: float | None = None,
        *,
        on_orphaned_result: Callable[[_CoroutineReturnType], None] | None = None,
    ) -> _CoroutineReturnType | None:
        match awaitable:
            case asyncio.Task():
                operation_task: asyncio.Task[_CoroutineReturnType] = awaitable
            case Coroutine():
                operation_task = asyncio.create_task(awaitable)

        try:
            done, _ = await asyncio.wait(
                [operation_task, self._stop_task],
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if operation_task in done:
                return operation_task.result()

            operation_task.cancel()
            await asyncio.gather(operation_task, return_exceptions=True)
            if operation_task.cancelled():
                return None
            return operation_task.result()

        except asyncio.CancelledError:
            operation_task.cancel()
            await asyncio.gather(operation_task, return_exceptions=True)
            if (
                on_orphaned_result is not None
                and not operation_task.cancelled()
                and operation_task.exception() is None
            ):
                on_orphaned_result(operation_task.result())
            raise

    async def _sleep_unless_stopped(self, timeout: float) -> None:
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=timeout)

    async def _wait_for_first_event_or_timeout(
        self,
        *events: asyncio.Event,
        timeout: float | None = None,
    ) -> asyncio.Event | None:
        for event in events:
            if event.is_set():
                return event

        task_to_event: dict[asyncio.Task[bool], asyncio.Event] = {
            asyncio.create_task(event.wait()): event for event in events
        }

        try:
            done, _ = await asyncio.wait(
                task_to_event.keys(),
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if not done:
                return None

            finished_task = next(iter(done))
            return task_to_event[finished_task]
        finally:
            for task in task_to_event:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*task_to_event.keys(), return_exceptions=True)


class SqlBrokerSubscriber(
    StopAwareWaitMixin, TasksMixin, SubscriberUsecase[SqlBrokerInnerMessage]
):
    def __init__(
        self,
        config: "SqlBrokerSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[SqlBrokerInnerMessage]",
    ) -> None:
        self.parser = SqlBrokerParser()
        self.config = config
        config.parser = self.parser.parse_message
        config.decoder = self.parser.decode_message
        super().__init__(config, specification, calls)

        self._worker_count = config.max_workers
        self._retry_strategy = config.retry_strategy

        self._fetch_size = config.fetch_size
        self._max_fetch_interval = config.max_fetch_interval
        self._min_fetch_interval = config.min_fetch_interval
        self._notifications_max_fetch_interval = config.notifications_max_fetch_interval
        self._max_not_processed_count = int(
            config.fetch_size * config.max_not_processed_factor
        )
        self._max_not_persisted_count = int(
            config.fetch_size * config.max_not_persisted_factor
        )
        self._max_flush_interval = config.max_flush_interval
        self._min_flush_interval = config.min_flush_interval
        self._release_stuck_interval = config.release_stuck_interval
        self._release_stuck_timeout = config.release_stuck_timeout
        self._max_deliveries = config.max_deliveries

        self._retain_in_archive_on_ack = config.retain_in_archive_on_ack
        self._retain_in_archive_on_reject = config.retain_in_archive_on_reject

        self._fetch_backoff_seed = config._fetch_backoff_seed
        self._fetch_backoff_factor = config._fetch_backoff_factor
        self._publication_rate_stale_after_factor = (
            config._publication_rate_stale_after_factor
        )
        self._publication_rate_half_life_factor = (
            config._publication_rate_half_life_factor
        )
        self._min_expected_fetch_size = config._min_expected_fetch_size
        self._fetch_interval_headroom_factor = config._fetch_interval_headroom_factor
        self._latency_averaging_window = config._latency_averaging_window
        self._default_refill_threshold_to_worker_count_factor = (
            config._default_refill_threshold_to_worker_count_factor
        )
        self._refill_threshold_margin = config._refill_threshold_margin
        self._min_refill_target_to_threshold_factor = (
            config._min_refill_target_to_threshold_factor
        )
        self._early_capacity_flush_factor = config._early_capacity_flush_factor
        self._max_flushable_count_to_fetch_size_factor = (
            config._max_flushable_count_to_fetch_size_factor
        )

        self._flushable_queue: list[SqlBrokerInnerMessage] = []
        self._stop_event = asyncio.Event()
        self._wake_fetch_loop_event = asyncio.Event()
        self._fetch_schedule_changed_event = asyncio.Event()
        self._wake_flush_loop_event = asyncio.Event()
        self._referenced_tasks: set[asyncio.Task[Any]] = set()

        self._reset_runtime_state()

    def _reset_runtime_state(self) -> None:
        self._stop_event.clear()
        self._wake_fetch_loop_event.clear()
        self._fetch_schedule_changed_event.clear()
        self._wake_flush_loop_event.clear()
        self._flushable_since: float | None = None
        self._timers = self.Timers(
            consumption_concurrency=self._worker_count,
            averaging_window=self._latency_averaging_window,
        )
        self._fetch_scheduler = self.FetchScheduler(
            min_interval=self._min_fetch_interval,
            max_interval=self._max_fetch_interval,
            backoff_seed=self._fetch_backoff_seed,
            backoff_factor=self._fetch_backoff_factor,
            stale_after_factor=self._publication_rate_stale_after_factor,
            half_life_factor=self._publication_rate_half_life_factor,
            min_expected_fetch_size=self._min_expected_fetch_size,
            fetch_interval_headroom_factor=self._fetch_interval_headroom_factor,
            notifications_max_interval=self._notifications_max_fetch_interval,
        )
        self._not_processed_count = 0
        self._not_persisted_count = 0
        self._flushable_queue.clear()
        self._pending_queue = asyncio.Queue[SqlBrokerInnerMessage]()

    async def start(self) -> None:
        # a router subscriber is validated before include_router attaches
        # the broker's config, so recheck against it
        self.config.validate_archive_table()

        self._reset_runtime_state()

        for _ in range(self._worker_count):
            self.add_task(self._worker_loop)

        self._post_start()

        for loop in [self._fetch_loop, self._flush_loop, self._release_stuck_loop]:
            self.add_task(loop)

        self._stop_task = asyncio.create_task(self._stop_event.wait())

        await super().start()

        if self._listener is not None:
            table_name = self.config._outer_config.message_table_name
            self._listener.subscribe(
                self, [get_channel_name(table_name, queue) for queue in self._queues]
            )

    async def stop(self) -> None:
        if self._listener is not None:
            self._listener.unsubscribe(self)
        self._stop_event.set()

        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(
                asyncio.gather(*self.tasks, return_exceptions=True),
                timeout=self._outer_config.graceful_timeout,
            )

        try:
            await self._flush_results()
        except Exception as exc:
            self._log(logging.ERROR, _STOP_FLUSH_CLIENT_ERROR_MESSAGE, exc_info=exc)

        await super().stop()

    @override
    async def consume(self, msg: SqlBrokerInnerMessage) -> Any:
        # copied from parent except
        # `await self.stop()` was changed to `asyncio.create_task(self.stop())`
        if not self.running:
            return None

        try:
            return await self.process_message(msg)

        except StopConsume:
            self._create_stop_task()

        except SystemExit:
            self._create_stop_task()

            if app := self._outer_config.fd_config.context.get("app"):
                app.exit()

        except Exception:  # nosec B110
            pass

    @property
    def _client(self) -> SqlBrokerBaseClient:
        return cast("SqlBrokerBaseClient", self.config._outer_config.client)

    @property
    def _listener(self) -> "SqlBrokerListener | None":
        return self.config._outer_config.listener

    @property
    def _queues(self) -> list[str]:
        return [f"{self._outer_config.prefix}{q}" for q in self.config.queues]

    @property
    def _logger(self) -> "LoggerProto | None":
        return self._outer_config.logger.logger.logger

    @property
    def _pending_count(self) -> int:
        return self._pending_queue.qsize()

    @property
    def _flushable_count(self) -> int:
        return len(self._flushable_queue)

    @property
    def _not_processed_capacity(self) -> int:
        return self._max_not_processed_count - self._not_processed_count

    @property
    def _not_persisted_capacity(self) -> int:
        return self._max_not_persisted_count - self._not_persisted_count

    @property
    def _refill_capacity(self) -> int:
        return min(self._not_processed_capacity, self._not_persisted_capacity)

    @property
    def _refill_target(self) -> int:
        return min(
            self._fetch_size,
            self._max_not_processed_count,
            self._max_not_persisted_count,
        )

    @property
    def _refill_threshold(self) -> int:
        threshold = ceil(
            self._worker_count * self._default_refill_threshold_to_worker_count_factor
        )

        if self._timers.consumption_rate is not None:
            lead_time = self._timers.fetch_latency + self._timers.flush_latency
            threshold = (
                ceil(self._timers.consumption_rate * lead_time)
                + self._refill_threshold_margin
            )

        return min(
            threshold, self._refill_target // self._min_refill_target_to_threshold_factor
        )

    @property
    def _refill_deficit(self) -> int:
        return self._refill_target - self._pending_count

    @property
    def _refill_demand(self) -> int:
        return (
            max(0, self._refill_deficit)
            if self._pending_count <= self._refill_threshold
            else 0
        )

    def _wake_fetch_and_flush_loops(self) -> None:
        self._wake_fetch_loop_event.set()
        self._wake_flush_loop_event.set()

    def on_notification(self, message_count: int, due_at: float | None) -> None:
        self._fetch_scheduler.log_notification(message_count=message_count, due_at=due_at)
        self._fetch_schedule_changed_event.set()

    def on_listener_health(self, *, healthy: bool) -> None:
        self._fetch_scheduler.log_listener_health(healthy=healthy)
        self._fetch_schedule_changed_event.set()

    async def _fetch_loop(self) -> None:
        try:
            while not self._stop_event.is_set():
                self._wake_fetch_loop_event.clear()
                self._fetch_schedule_changed_event.clear()

                fetch_limit = min(
                    self._fetch_size, self._refill_demand, self._refill_capacity
                )
                if fetch_limit <= 0:
                    await self._wait_for_first_event_or_timeout(
                        self._wake_fetch_loop_event,
                        self._stop_event,
                    )
                    continue

                timeout = self._fetch_scheduler.next_fetch_at - time.monotonic()
                if timeout > 0:
                    await self._wait_for_first_event_or_timeout(
                        self._fetch_schedule_changed_event,
                        self._stop_event,
                        timeout=timeout,
                    )
                    continue

                self._fetch_scheduler.log_fetch_start()
                try:
                    batch = await self._timers.time_fetch(
                        self._client.fetch(self._queues, limit=fetch_limit)
                    )
                except Exception as exc:
                    self._log(logging.ERROR, _FETCH_CLIENT_ERROR_MESSAGE, exc_info=exc)
                    await self._sleep_unless_stopped(_CLIENT_ERROR_RETRY_DELAY)
                    continue

                self._fetch_scheduler.log_fetch(
                    received_count=len(batch),
                    requested_count=fetch_limit,
                )
                for message in batch:
                    self._not_processed_count += 1
                    self._not_persisted_count += 1
                    self._pending_queue.put_nowait(message)
        finally:
            self._requeue_pending_queue()

    async def _worker_loop(self) -> None:
        while True:
            message = await self._await_pending_message_unless_stopped()
            if message is None:
                break
            if self._stop_event.is_set():
                self._requeue_fetched_message(message)
                break

            self._wake_fetch_and_flush_loops()

            try:
                if message._allow_delivery(
                    max_deliveries=self._max_deliveries,
                    logger=self._logger,
                ):
                    message.retry_strategy = self._retry_strategy
                    message.logger = self._logger
                    await self._timers.time_consume(self.consume(message))

            except asyncio.CancelledError:
                message.requeue_from_attempted()
                raise

            finally:
                message._reject_if_state_not_set(self._logger)

                self._not_processed_count -= 1
                self._wake_fetch_and_flush_loops()

                self._buffer_for_flush(message)
                self._pending_queue.task_done()

    async def _flush_loop(self) -> None:
        while not self._stop_event.is_set():
            self._wake_flush_loop_event.clear()

            if self._flushable_since is None:
                await self._wait_for_first_event_or_timeout(
                    self._wake_flush_loop_event,
                    self._stop_event,
                )
                continue

            if (
                min_timeout := self._flushable_since
                + self._min_flush_interval
                - time.monotonic()
            ) > 0:
                await self._wait_for_first_event_or_timeout(
                    self._stop_event,
                    timeout=min_timeout,
                )
                continue

            max_timeout = (
                self._flushable_since + self._max_flush_interval - time.monotonic()
            )
            anticipated_refill = min(
                max(0, self._refill_deficit),
                self._not_processed_capacity,
            )
            capacity_deficit = max(0, anticipated_refill - self._not_persisted_capacity)
            normal_refill_size = self._refill_target - self._refill_threshold
            proactive_capacity_deficit = (
                normal_refill_size > 0
                and capacity_deficit
                >= ceil(self._early_capacity_flush_factor * normal_refill_size)
            )
            reactive_capacity_deficit = (
                self._pending_count <= self._refill_threshold and capacity_deficit > 0
            )
            flushable_count_limit_reached = (
                self._max_flushable_count_to_fetch_size_factor is not None
                and self._flushable_count
                >= self._max_flushable_count_to_fetch_size_factor * self._fetch_size
            )
            if (
                max_timeout <= 0
                or flushable_count_limit_reached
                or proactive_capacity_deficit
                or reactive_capacity_deficit
            ):
                try:
                    await self._timers.time_flush(self._flush_results())
                except Exception as exc:
                    self._log(logging.ERROR, _FLUSH_CLIENT_ERROR_MESSAGE, exc_info=exc)
                    await self._sleep_unless_stopped(_CLIENT_ERROR_RETRY_DELAY)
                continue

            await self._wait_for_first_event_or_timeout(
                self._wake_flush_loop_event,
                self._stop_event,
                timeout=max_timeout,
            )

    async def _release_stuck_loop(self) -> None:
        while True:
            if self._stop_event.is_set():
                break

            try:
                await self._client.release_stuck(
                    self._queues, timeout=self._release_stuck_timeout
                )
            except Exception as exc:
                self._log(
                    logging.ERROR, _RELEASE_STUCK_CLIENT_ERROR_MESSAGE, exc_info=exc
                )
                await self._sleep_unless_stopped(_CLIENT_ERROR_RETRY_DELAY)
                continue

            await self._sleep_unless_stopped(self._release_stuck_interval)

    def _buffer_for_flush(
        self, result: SqlBrokerInnerMessage | Iterable[SqlBrokerInnerMessage]
    ) -> None:
        if isinstance(result, Iterable):
            self._flushable_queue.extend(result)
        else:
            self._flushable_queue.append(result)
        if self._flushable_queue and self._flushable_since is None:
            self._flushable_since = time.monotonic()
        self._wake_flush_loop_event.set()

    def _pop_from_flush_buffer(self) -> list[SqlBrokerInnerMessage]:
        # keep this sync
        messages = copy.copy(self._flushable_queue)
        self._flushable_queue.clear()
        self._flushable_since = None
        return messages

    def _restore_results(
        self, messages: list[SqlBrokerInnerMessage], flushable_since: float | None
    ) -> None:
        self._buffer_for_flush(messages)
        if flushable_since is not None and self._flushable_since is not None:
            self._flushable_since = min(flushable_since, self._flushable_since)

    async def _flush_results(self) -> None:
        flushable_since = self._flushable_since
        if not (messages := self._pop_from_flush_buffer()):
            return

        to_update_in_primary, to_save_in_archive, to_delete_from_primary = [], [], []
        for message in messages:
            if (
                self._retain_in_archive_on_ack
                and message.state == SqlBrokerMessageState.ACKED
            ) or (
                self._retain_in_archive_on_reject
                and message.state == SqlBrokerMessageState.REJECTED
            ):
                to_save_in_archive.append(message)
            if message.state in {
                SqlBrokerMessageState.ACKED,
                SqlBrokerMessageState.REJECTED,
            }:
                to_delete_from_primary.append(message)
            if message.state in {
                SqlBrokerMessageState.PUBLISHED,
                SqlBrokerMessageState.NACKED,
            }:
                to_update_in_primary.append(message)

        try:
            await self._client.retry(to_update_in_primary)
            self._not_persisted_count -= len(to_update_in_primary)
            self._wake_fetch_loop_event.set()
        except:
            self._restore_results(messages, flushable_since)
            raise
        self._schedule_retries_notifications(to_update_in_primary)

        try:
            await self._client.archive(to_save_in_archive, to_delete_from_primary)
            self._not_persisted_count -= len(to_delete_from_primary)
            self._wake_fetch_loop_event.set()
        except:
            self._restore_results(to_delete_from_primary, flushable_since)
            raise

    def _schedule_retries_notifications(
        self, messages: list[SqlBrokerInnerMessage]
    ) -> None:
        if self._listener is None:
            return
        notifications = [
            (
                # rounded up to whole milliseconds, since the column may round the
                # stored value up to them
                monotonic_from_timestamp(
                    _ceil_to_milliseconds(
                        message.next_attempt_at.replace(tzinfo=timezone.utc).timestamp()
                    )
                ),
                1,
            )
            for message in messages
            if message.state == SqlBrokerMessageState.NACKED and message.next_attempt_at
        ]
        if notifications:
            self._fetch_scheduler.log_notifications(notifications)
            self._fetch_schedule_changed_event.set()

    async def _await_pending_message_unless_stopped(
        self, timeout: float | None = None
    ) -> SqlBrokerInnerMessage | None:
        return await self._await_unless_stopped(
            self._pending_queue.get(),
            timeout=timeout,
            on_orphaned_result=self._requeue_fetched_message,
        )

    def _requeue_pending_queue(self) -> None:
        while True:
            try:
                message = self._pending_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            self._requeue_fetched_message(message)

    def _requeue_fetched_message(self, message: SqlBrokerInnerMessage) -> None:
        message.requeue_from_fetched()
        self._not_processed_count -= 1
        self._buffer_for_flush(message)
        self._pending_queue.task_done()

    async def get_one(
        self,
        *,
        timeout: float = 5,
    ) -> Optional["StreamMessage[SqlBrokerInnerMessage]"]:
        msg = "SqlBroker doesn't support `get_one`."
        raise FeatureNotSupportedException(msg)

    async def __aiter__(self) -> AsyncIterator["StreamMessage[SqlBrokerInnerMessage]"]:  # type: ignore[override]
        msg = "SqlBroker doesn't support async iteration."
        raise FeatureNotSupportedException(msg)
        yield  # pragma: no cover

    def _make_response_publisher(
        self,
        message: "StreamMessage[SqlBrokerInnerMessage]",
    ) -> Iterable["PublisherProto"]:
        return ()

    def _create_stop_task(self) -> None:
        task = asyncio.create_task(self.stop())
        self._referenced_tasks.add(task)
        task.add_done_callback(self._on_referenced_task_done)

    def _on_referenced_task_done(self, task: asyncio.Task[Any]) -> None:
        self._referenced_tasks.discard(task)
        if not task.cancelled() and isinstance(exc := task.exception(), Exception):
            self._log(logging.ERROR, _STOP_ERROR_MESSAGE, exc_info=exc)

    class Timers:
        @dataclass(slots=True)
        class EWMA:
            _alpha: float
            _numerator: float = field(default=0.0, init=False)
            _denominator: float = field(default=0.0, init=False)
            result: float | None = field(default=None, init=False)

            @classmethod
            def from_window(cls, window: int) -> Self:
                return cls(_alpha=2.0 / (window + 1))

            def update(self, value: float) -> None:
                decay = 1.0 - self._alpha
                self._numerator = value + decay * self._numerator
                self._denominator = 1.0 + decay * self._denominator
                self.result = self._numerator / self._denominator

        def __init__(
            self,
            consumption_concurrency: int,
            averaging_window: int,
        ) -> None:
            self._consumption_concurrency = consumption_concurrency
            self._consumption_time_averager = self.EWMA.from_window(
                consumption_concurrency * averaging_window
            )
            self._fetch_time_averager = self.EWMA.from_window(averaging_window)
            self._flush_time_averager = self.EWMA.from_window(averaging_window)

        @property
        def consumption_rate(self) -> float | None:
            duration = self._consumption_time_averager.result
            return self._consumption_concurrency / duration if duration else None

        @property
        def fetch_latency(self) -> float:
            return self._fetch_time_averager.result or 0.0

        @property
        def flush_latency(self) -> float:
            return self._flush_time_averager.result or 0.0

        async def _time(
            self,
            coro: Coroutine[Any, Any, _CoroutineReturnType],
            averager: EWMA,
            sample_size: int = 1,
        ) -> _CoroutineReturnType:
            started_at = time.monotonic()
            try:
                return await coro
            finally:
                averager.update((time.monotonic() - started_at) / sample_size)

        async def time_consume(
            self,
            coro: Coroutine[Any, Any, _CoroutineReturnType],
            message_count: int = 1,
        ) -> _CoroutineReturnType:
            return await self._time(coro, self._consumption_time_averager, message_count)

        async def time_fetch(
            self, coro: Coroutine[Any, Any, _CoroutineReturnType]
        ) -> _CoroutineReturnType:
            return await self._time(coro, self._fetch_time_averager)

        async def time_flush(
            self, coro: Coroutine[Any, Any, _CoroutineReturnType]
        ) -> _CoroutineReturnType:
            return await self._time(coro, self._flush_time_averager)

    class PublicationRateEstimator:
        def __init__(self, stale_after: float, half_life: float) -> None:
            self._stale_after = stale_after
            self._half_life = half_life
            self._weighted_rate = 0.0
            self._weight = 0.0
            self._last_observed_at: float | None = None
            self._arrivals = 0

        def reset(self) -> None:
            self._weighted_rate = 0.0
            self._weight = 0.0
            self._last_observed_at = None
            self._arrivals = 0

        def log_fetch(
            self, received_count: int, requested_count: int, completed_at: float
        ) -> None:
            if (
                self._last_observed_at is not None
                and completed_at - self._last_observed_at > self._stale_after
            ):
                self.reset()

            self._arrivals += received_count
            if received_count == requested_count:
                return

            if self._last_observed_at is not None:
                elapsed = completed_at - self._last_observed_at
                if elapsed <= 0:
                    return
                retention = 0.5 ** (elapsed / self._half_life)
                self._weighted_rate = (
                    retention * self._weighted_rate
                    + (1 - retention) * self._arrivals / elapsed
                )
                self._weight = retention * self._weight + (1 - retention)
            self._last_observed_at = completed_at
            self._arrivals = 0

        def estimate(self, now: float) -> float | None:
            if (
                self._last_observed_at is None
                or now - self._last_observed_at > self._stale_after
                or not self._weight
            ):
                return None
            return self._weighted_rate / self._weight

    class FetchScheduler:
        def __init__(
            self,
            min_interval: float | None,
            max_interval: float,
            backoff_seed: float,
            backoff_factor: float,
            stale_after_factor: float,
            half_life_factor: float,
            min_expected_fetch_size: int,
            fetch_interval_headroom_factor: float,
            notifications_max_interval: float | None = None,
        ) -> None:
            self.next_fetch_at = 0.0

            self._min_interval = 0.0 if min_interval is None else min_interval
            self._max_interval = max_interval
            self._backoff_seed = backoff_seed
            self._backoff_factor = backoff_factor
            self._publication_rate_estimator = (
                SqlBrokerSubscriber.PublicationRateEstimator(
                    stale_after=max(1.0, self._max_interval * stale_after_factor),
                    half_life=max(1.0, self._max_interval * half_life_factor),
                )
            )
            self._min_expected_fetch_size = min_expected_fetch_size
            self._fetch_interval_headroom_factor = fetch_interval_headroom_factor
            self._empty_fetch_interval = 0.0
            self._notifications_max_interval = notifications_max_interval
            self._listener_healthy = False
            self._notifications_due_count = 0
            self._scheduled_notifications: list[tuple[float, int]] = []
            self._notifications_due_at_fetch_start_count = 0
            self._notifications_covered_by_fetch_count = 0
            self._last_completed_at = float("-inf")
            self._reaction_delay = 0.0

        def log_notification(
            self,
            message_count: int = 1,
            due_at: float | None = None,
            received_at: float | None = None,
        ) -> None:
            self.log_notifications([(due_at, message_count)], received_at=received_at)

        def log_notifications(
            self,
            notifications: Iterable[tuple[float | None, int]],
            received_at: float | None = None,
        ) -> None:
            received_at = time.monotonic() if received_at is None else received_at
            self._release_due_notifications(received_at)
            for due_at, message_count in notifications:
                if due_at is None or due_at <= received_at:
                    self._notifications_due_count += message_count
                elif len(self._scheduled_notifications) < _MAX_SCHEDULED_NOTIFICATIONS:
                    heapq.heappush(self._scheduled_notifications, (due_at, message_count))
            self.next_fetch_at = min(
                self.next_fetch_at,
                self._get_next_reaction_at(received_at),
            )

        def log_listener_health(
            self, *, healthy: bool, changed_at: float | None = None
        ) -> None:
            self._listener_healthy = healthy
            self._empty_fetch_interval = 0.0
            self._reaction_delay = 0.0
            # counted as k notified messages so that the resync reaches the gate and a
            # fetch in flight can't swallow it
            self.log_notification(
                message_count=self._min_expected_fetch_size, received_at=changed_at
            )

        def log_fetch_start(self, started_at: float | None = None) -> None:
            self._release_due_notifications(
                time.monotonic() if started_at is None else started_at
            )
            self._notifications_due_at_fetch_start_count = self._notifications_due_count

        def log_fetch(
            self,
            received_count: int,
            requested_count: int,
            completed_at: float | None = None,
        ) -> None:
            completed_at = time.monotonic() if completed_at is None else completed_at
            self._release_due_notifications(completed_at)

            self._publication_rate_estimator.log_fetch(
                received_count=received_count,
                requested_count=requested_count,
                completed_at=completed_at,
            )
            self._update_reaction_delay(received_count)
            self._last_completed_at = completed_at

            if self._listener_healthy and self._notifications_max_interval is not None:
                interval = (
                    self._min_interval
                    if received_count == requested_count
                    else self._notifications_max_interval
                )

            elif received_count == 0:
                self._empty_fetch_interval = min(
                    self._max_interval,
                    max(
                        self._backoff_seed,
                        self._empty_fetch_interval * self._backoff_factor,
                    ),
                )
                interval = self._empty_fetch_interval

            else:
                self._empty_fetch_interval = 0.0

                if received_count == requested_count:
                    interval = self._min_interval

                elif publication_rate := self._publication_rate_estimator.estimate(
                    completed_at
                ):
                    interval = min(
                        self._max_interval,
                        self._fetch_interval_headroom_factor
                        * self._min_expected_fetch_size
                        / publication_rate,
                    )
                else:
                    interval = self._min_interval

            interval = max(self._min_interval, interval)

            self.next_fetch_at = completed_at + interval
            self.next_fetch_at = min(
                self.next_fetch_at, self._get_next_reaction_at(completed_at)
            )

        def _update_reaction_delay(self, received_count: int) -> None:
            """
            Empty fetches started with notifications pending grow the reaction delay
            and fetches that return messages reset it.
            """
            notified = (
                self._notifications_due_at_fetch_start_count
                > self._notifications_covered_by_fetch_count
            )
            self._notifications_covered_by_fetch_count = (
                self._notifications_due_at_fetch_start_count
            )
            if received_count > 0:
                self._reaction_delay = 0.0
            elif notified:
                self._reaction_delay = min(
                    self._max_interval,
                    max(self._backoff_seed, self._reaction_delay * self._backoff_factor),
                )

        def _release_due_notifications(self, now: float) -> None:
            while (
                self._scheduled_notifications
                and self._scheduled_notifications[0][0] <= now
            ):
                _, message_count = heapq.heappop(self._scheduled_notifications)
                self._notifications_due_count += message_count

        def _get_next_reaction_at(self, now: float) -> float:
            """
            When to fetch in response to notifications not yet covered by a fetch.

            Fetches once min_expected_fetch_size messages are notified and the reaction
            delay has passed, but no sooner than min_interval after the last fetch.
            """
            not_covered_notifications_count = (
                self._notifications_due_count - self._notifications_covered_by_fetch_count
            )
            if not_covered_notifications_count <= 0 and not self._scheduled_notifications:
                return float("inf")

            reaction_at = max(
                self._fetch_size_reached_at(now, not_covered_notifications_count),
                self._last_completed_at + self._reaction_delay,
            )
            min_interval_passed_at = self._last_completed_at + self._min_interval
            return max(now, min_interval_passed_at, reaction_at)

        def _fetch_size_reached_at(
            self, now: float, not_covered_notifications_count: int
        ) -> float:
            """
            When not covered plus scheduled notifications add up to min_expected_fetch_size
            messages.
            """
            missing_count = (
                self._min_expected_fetch_size - not_covered_notifications_count
            )
            if missing_count <= 0:
                return now
            # visits the scheduled notifications in due order by expanding only the
            # children of the visited heap nodes, unlike heapq.nsmallest, which scans
            # the whole heap
            heap = self._scheduled_notifications
            candidates = [(heap[0], 0)] if heap else []
            while candidates:
                (due_at, message_count), index = heapq.heappop(candidates)
                missing_count -= message_count
                if missing_count <= 0:
                    return due_at
                for child_index in (2 * index + 1, 2 * index + 2):
                    if child_index < len(heap):
                        heapq.heappush(candidates, (heap[child_index], child_index))
            return float("inf")


class SqlBrokerBatchSubscriber(SqlBrokerSubscriber):
    def __init__(
        self,
        config: "SqlBrokerSubscriberConfig",
        specification: "SubscriberSpecification[Any, Any]",
        calls: "CallsCollection[Any]",
    ) -> None:
        super().__init__(config, specification, calls)
        self._setup_batch_parser(config)
        self._batch_max_records = config.batch_max_records
        self._batch_timeout = (
            config.max_fetch_interval * config._batch_max_accumulation_timeout_factor
            + 0.005
        )

    @override
    def _reset_runtime_state(self) -> None:
        super()._reset_runtime_state()
        self._processing_count = 0
        self._gather_lock = asyncio.Lock()

    def _setup_batch_parser(self, config: "SqlBrokerSubscriberConfig") -> None:
        config.parser = self.parser.parse_batch
        config.decoder = self.parser.decode_batch
        self._parser = config.parser
        self._decoder = config.decoder

    @property
    @override
    def _pending_count(self) -> int:
        return self._not_processed_count - self._processing_count

    @property
    @override
    def _refill_threshold(self) -> int:
        return max(super()._refill_threshold, self._batch_max_records - 1)

    @property
    @override
    def _refill_target(self) -> int:
        return max(super()._refill_target, self._batch_max_records)

    async def _gather_batch(self) -> list[SqlBrokerInnerMessage]:
        batch: list[SqlBrokerInnerMessage] = []
        try:
            async with self._gather_lock:
                if not (message := await self._await_pending_message_unless_stopped()):
                    return batch
                batch.append(message)

                deadline = time.monotonic() + self._batch_timeout

                while (
                    len(batch) < self._batch_max_records
                    and (remaining := (deadline - time.monotonic())) > 0
                ):
                    try:
                        message = self._pending_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        if not (
                            message := await self._await_pending_message_unless_stopped(
                                timeout=remaining
                            )
                        ):
                            break
                    batch.append(message)
        except asyncio.CancelledError:
            self._requeue_batch(batch)
            raise

        return batch

    def _requeue_batch(self, batch: list[SqlBrokerInnerMessage]) -> None:
        while batch:
            self._requeue_fetched_message(batch.pop())

    @override
    async def _worker_loop(self) -> None:
        while True:
            batch = await self._gather_batch()
            if self._stop_event.is_set():
                self._requeue_batch(batch)
                break

            self._processing_count += len(batch)
            self._wake_fetch_and_flush_loops()

            to_process: list[SqlBrokerInnerMessage] = []
            for message in batch:
                if message._allow_delivery(
                    max_deliveries=self._max_deliveries,
                    logger=self._logger,
                ):
                    message.retry_strategy = self._retry_strategy
                    message.logger = self._logger
                    to_process.append(message)

            try:
                if to_process:
                    await self._timers.time_consume(
                        self.consume(tuple(to_process)),  # type: ignore[arg-type]
                        message_count=len(to_process),
                    )

            except asyncio.CancelledError:
                for message in to_process:
                    message.requeue_from_attempted()
                raise

            finally:
                for message in to_process:
                    message._reject_if_state_not_set(self._logger)

                for message in batch:
                    self._not_processed_count -= 1
                    self._buffer_for_flush(message)
                    self._pending_queue.task_done()

                self._processing_count -= len(batch)
                self._wake_fetch_and_flush_loops()
