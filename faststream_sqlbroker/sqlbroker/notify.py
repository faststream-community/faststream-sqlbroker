import asyncio
import hashlib
import json
import logging
import time
from collections.abc import Iterable
from contextlib import suppress
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from faststream.exceptions import SetupError
from sqlalchemy import JSON, Text, bindparam, cast, extract, func, select
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool
from typing_extensions import override

if TYPE_CHECKING:
    from collections.abc import Sequence

    from faststream._internal.logger.state import LoggerState
    from sqlalchemy import CTE, Executable, Insert, Select, Table, Update
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from faststream_sqlbroker.sqlbroker.message import SqlBrokerInnerMessage
    from faststream_sqlbroker.sqlbroker.subscriber.usecase import SqlBrokerSubscriber

_CHANNEL_PREFIX = "sqlbroker_v1_"
_LISTENER_PROBE_INTERVAL = 5
_LISTENER_PROBE_TIMEOUT = 5
_LISTENER_RECONNECT_DELAY = 5
_LISTENER_ERROR_MESSAGE = "SqlBroker LISTEN connection error"


@dataclass(frozen=True, kw_only=True)
class SqlBrokerNotifyConfig:
    publish: bool = True
    listen: bool = True
    listen_dsn: str | None = None


def get_channel_name(table_name: str, queue: str) -> str:
    # hashed to fit the 63-byte limit on channel names and to stay lowercase, which
    # unquoted LISTEN folds names to; a collision only causes extra wakeups
    digest = hashlib.sha256(f"{table_name}\0{queue}".encode()).hexdigest()
    return f"{_CHANNEL_PREFIX}{digest[:32]}"


def get_queues_2_channel_names(table_name: str, queues: Iterable[str]) -> dict[str, str]:
    return {queue: get_channel_name(table_name, queue) for queue in queues}


class SqlBrokerNotifier:
    """Notifies listeners of messages becoming ready from the transaction that makes
    them ready, so that notifications go out only once it commits. This one doesn't
    notify; see SqlBrokerPostgresNotifier.
    """

    def notifying(self, stmt: "Insert | Update") -> "Executable":
        """Makes stmt also notify of the messages it writes."""
        return stmt

    def parameters(self, queues: Iterable[str]) -> dict[str, Any]:
        """Parameters that a statement from notifying needs to write to queues."""
        return {}

    async def notify(
        self,
        connection: "AsyncConnection",
        messages: "Sequence[SqlBrokerInnerMessage]",
    ) -> None:
        """Notifies of messages already written in the connection's transaction."""
        return


class SqlBrokerPostgresNotifier(SqlBrokerNotifier):
    def __init__(self, table: "Table") -> None:
        self._table = table

    @override
    def notifying(self, stmt: "Insert | Update") -> "Executable":
        changed = stmt.returning(self._table.c.queue, self._table.c.next_attempt_at)
        return self._notify_statement(changed.cte("changed"))

    @override
    def parameters(self, queues: Iterable[str]) -> dict[str, Any]:
        return {"channels": get_queues_2_channel_names(self._table.name, queues)}

    @override
    async def notify(
        self,
        connection: "AsyncConnection",
        messages: "Sequence[SqlBrokerInnerMessage]",
    ) -> None:
        if not messages:
            return
        table = self._table
        changed = (
            select(table.c.queue, table.c.next_attempt_at)
            .where(table.c.id.in_([message.id for message in messages]))
            .cte("changed")
        )
        await connection.execute(
            self._notify_statement(changed),
            self.parameters({message.queue for message in messages}),
        )

    def _notify_statement(self, changed: "CTE") -> "Select[Any]":
        # channels is a JSON object of channel names by queue rather than a CASE,
        # which would change the statement, and so its cache key, with the number of
        # queues
        channel = func.json_extract_path_text(
            bindparam("channels", type_=JSON), changed.c.queue
        )
        payload = func.json_build_object(
            "count",
            func.count(),
            "next_attempt_at",
            extract("epoch", func.min(changed.c.next_attempt_at)),
        )
        return (
            select(func.pg_notify(channel, cast(payload, Text)))
            .select_from(changed)
            .group_by(changed.c.queue)
        )


def monotonic_from_timestamp(timestamp: float) -> float:
    return time.monotonic() + timestamp - time.time()


def _parse_payload(payload: str) -> tuple[int, float | None]:
    try:
        fields = json.loads(payload)
        return int(fields["count"]), float(fields["next_attempt_at"])
    except (ValueError, TypeError, KeyError):
        # e.g. a manual NOTIFY
        return 1, None


class SqlBrokerListener:
    """LISTENs on the running subscribers' channels.

    The connection is detached from the engine's pool, so it never sits inside a
    transaction, during which notifications would not be delivered.
    """

    def __init__(
        self,
        engine: "AsyncEngine",
        *,
        dsn: str | None,
        logger: "LoggerState",
    ) -> None:
        self._engine = (
            engine if dsn is None else create_async_engine(dsn, poolclass=NullPool)
        )
        if self._engine.dialect.driver != "asyncpg":
            msg = "LISTEN requires the asyncpg driver"
            raise SetupError(msg)
        self._owns_engine = dsn is not None
        self._logger = logger
        self._subscribers: dict[SqlBrokerSubscriber, frozenset[str]] = {}
        self._healthy_subscribers: set[SqlBrokerSubscriber] = set()
        self._listened_channels: set[str] = set()
        self._connection: AsyncConnection | None = None
        self._driver_connection: Any = None
        self._changed = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    @property
    def healthy(self) -> bool:
        return (
            self._driver_connection is not None
            and bool(self._subscribers)
            and self._healthy_subscribers == self._subscribers.keys()
        )

    def subscribe(
        self, subscriber: "SqlBrokerSubscriber", channels: Iterable[str]
    ) -> None:
        self._subscribers[subscriber] = frozenset(channels)
        self._changed.set()
        if self._task is None:
            self._task = asyncio.create_task(self._run())

    def unsubscribe(self, subscriber: "SqlBrokerSubscriber") -> None:
        self._subscribers.pop(subscriber, None)
        self._healthy_subscribers.discard(subscriber)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self._disconnect()
        if self._owns_engine:
            await self._engine.dispose()

    async def _run(self) -> None:
        while True:
            try:
                await self._connect()
                while not self._driver_connection.is_closed():
                    self._changed.clear()
                    await self._listen()
                    try:
                        await asyncio.wait_for(
                            self._changed.wait(), timeout=_LISTENER_PROBE_INTERVAL
                        )
                    except asyncio.TimeoutError:
                        # a half-open connection is noticed only when used
                        await asyncio.wait_for(
                            self._driver_connection.fetchval("SELECT 1"),
                            timeout=_LISTENER_PROBE_TIMEOUT,
                        )
                msg = "LISTEN connection closed"
                raise ConnectionError(msg)
            except Exception as exc:
                self._logger.log(_LISTENER_ERROR_MESSAGE, logging.ERROR, exc_info=exc)
            await self._disconnect()
            await asyncio.sleep(_LISTENER_RECONNECT_DELAY)

    async def _connect(self) -> None:
        self._connection = await self._engine.connect()
        raw_connection = await self._connection.get_raw_connection()
        self._driver_connection = raw_connection.driver_connection
        # engine.dispose() doesn't close a detached connection, _disconnect() does
        raw_connection.detach()
        self._driver_connection.add_termination_listener(
            lambda _connection: self._changed.set()
        )

    async def _listen(self) -> None:
        for channel in set().union(*self._subscribers.values()) - self._listened_channels:
            await self._driver_connection.add_listener(channel, self._dispatch)
            self._listened_channels.add(channel)

        for subscriber, channels in list(self._subscribers.items()):
            if (
                subscriber not in self._healthy_subscribers
                and channels <= self._listened_channels
            ):
                self._healthy_subscribers.add(subscriber)
                subscriber._on_listener_health(healthy=True)

    def _dispatch(self, _connection: Any, _pid: int, channel: str, payload: str) -> None:
        message_count, next_attempt_at = _parse_payload(payload)
        due_at = (
            None if next_attempt_at is None else monotonic_from_timestamp(next_attempt_at)
        )
        for subscriber, channels in self._subscribers.items():
            if channel in channels:
                subscriber._on_notification(message_count, due_at)

    async def _disconnect(self) -> None:
        for subscriber in self._healthy_subscribers:
            subscriber._on_listener_health(healthy=False)
        self._healthy_subscribers.clear()
        self._listened_channels.clear()

        connection, self._connection = self._connection, None
        driver_connection, self._driver_connection = self._driver_connection, None
        if driver_connection is not None:
            # closing gracefully would wait for a server that may be unreachable
            driver_connection.terminate()
        if connection is not None:
            await connection.close()
