from __future__ import annotations

import operator
from abc import ABC, abstractmethod
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, cast

from faststream.exceptions import FeatureNotSupportedException, SetupError
from sqlalchemy import (
    bindparam,
    delete,
    func,
    insert,
    literal,
    or_,
    select,
    text,
    update,
)
from sqlalchemy.dialects.mysql import insert as insert_mysql
from sqlalchemy.dialects.postgresql import (
    ARRAY,
    insert as insert_pg,
)
from sqlalchemy.dialects.sqlite import insert as insert_sqlite
from typing_extensions import override

from faststream_sqlbroker.sqlbroker import _schema
from faststream_sqlbroker.sqlbroker.message import (
    SqlBrokerInnerMessage,
    SqlBrokerMessageState,
)
from faststream_sqlbroker.sqlbroker.notify import (
    SqlBrokerNotifier,
    SqlBrokerPostgresNotifier,
)
from faststream_sqlbroker.sqlbroker.schema_validator import SchemaValidator

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from sqlalchemy import Executable, Insert, Select, Table, Update
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

    from faststream_sqlbroker.sqlbroker.schema import SqlBrokerSchemaConfig

    EnqueueItem = tuple[bytes, str, dict[str, str] | None, datetime | None]
    ExecuteParameters = Mapping[str, Any] | Sequence[Mapping[str, Any]]


def _naive_utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class SqlBrokerBaseClient(ABC):
    def __init__(
        self,
        engine: AsyncEngine,
        *,
        schema: _schema.SqlBrokerSchemaDefinition,
    ) -> None:
        self._engine = engine
        self._message_table = schema.tables[_schema.SqlBrokerSchemaType.MESSAGE]
        self._message_archive_table = schema.get_table(
            _schema.SqlBrokerSchemaType.MESSAGE_ARCHIVE
        )
        self._schema_validator = SchemaValidator(schema=schema)
        self._notifier = SqlBrokerNotifier()

    async def validate_schema(self) -> None:
        async with self._engine.connect() as conn:
            errors = await conn.run_sync(self._schema_validator)
            if errors:
                msg = f"Schema validation failed: {'; '.join(errors)}"
                raise SetupError(msg)

    async def ping(self) -> bool:
        try:
            async with self._engine.connect() as conn:
                (await conn.execute(text("SELECT 1"))).scalar()  # nosemgrep
        except Exception:
            return False
        return True

    async def enqueue(
        self,
        payload: bytes,
        *,
        queue: str,
        headers: dict[str, str] | None = None,
        next_attempt_at: datetime | None = None,
        connection: AsyncConnection | None = None,
    ) -> None:
        await self.enqueue_batch(
            [(payload, queue, headers, next_attempt_at)], connection=connection
        )

    async def enqueue_batch(
        self,
        items: Sequence[EnqueueItem],
        *,
        connection: AsyncConnection | None = None,
    ) -> None:
        if not items:
            return

        stmt, parameters = self._prepare_enqueue(items)
        if connection:
            await connection.execute(stmt, parameters)
        else:
            async with self._engine.begin() as conn:
                await conn.execute(stmt, parameters)

    @abstractmethod
    async def fetch(
        self,
        queues: list[str],
        *,
        limit: int,
    ) -> list[SqlBrokerInnerMessage]:
        raise NotImplementedError

    async def retry(self, messages: Sequence[SqlBrokerInnerMessage]) -> None:
        if not messages:
            return
        table = self._message_table
        stmt = (
            update(table)
            .where(table.c.id == bindparam("message_id"))
            .values(
                state=bindparam("state"),
                attempts_count=bindparam("attempts_count"),
                deliveries_count=bindparam("deliveries_count"),
                first_attempt_at=bindparam("first_attempt_at"),
                next_attempt_at=bindparam("next_attempt_at"),
                last_attempt_at=bindparam("last_attempt_at"),
                acquired_at=bindparam("acquired_at"),
            )
        )
        parameters = [
            {
                "message_id": message.id,
                "state": message.state,
                "attempts_count": message.attempts_count,
                "deliveries_count": message.deliveries_count,
                "first_attempt_at": message.first_attempt_at,
                "next_attempt_at": message.next_attempt_at,
                "last_attempt_at": message.last_attempt_at,
                "acquired_at": message.acquired_at,
            }
            for message in messages
        ]
        # the subscriber that nacked a message schedules its retry by itself
        requeued = [
            message
            for message in messages
            if message.state == SqlBrokerMessageState.PUBLISHED
        ]
        async with self._engine.begin() as conn:
            await conn.execute(stmt, parameters)
            await self._notifier.notify(conn, requeued)

    async def archive(
        self,
        messages_to_archive: Sequence[SqlBrokerInnerMessage],
        messages_to_delete_from_primary: Sequence[SqlBrokerInnerMessage],
    ) -> None:
        if not messages_to_archive and not messages_to_delete_from_primary:
            return
        async with self._engine.begin() as conn:
            if messages_to_archive:
                archived_at = _naive_utc_now()
                archive_table = cast("Table", self._message_archive_table)
                stmt = self._insert_ignoring_duplicates(archive_table).values([
                    {
                        "id": message.id,
                        "queue": message.queue,
                        "payload": message.payload,
                        "headers": message.headers,
                        "state": message.state,
                        "attempts_count": message.attempts_count,
                        "deliveries_count": message.deliveries_count,
                        "created_at": message.created_at,
                        "first_attempt_at": message.first_attempt_at,
                        "last_attempt_at": message.last_attempt_at,
                        "archived_at": archived_at,
                    }
                    for message in messages_to_archive
                ])
                await conn.execute(stmt)
            if messages_to_delete_from_primary:
                ids = [message.id for message in messages_to_delete_from_primary]
                await conn.execute(
                    delete(self._message_table).where(self._message_table.c.id.in_(ids))
                )

    async def release_stuck(self, queues: list[str], timeout: float) -> None:
        now = _naive_utc_now()
        stuck_ids = self._select_stuck_ids(
            queues, acquired_before=now - timedelta(seconds=timeout)
        )
        stmt = (
            update(self._message_table)
            .where(self._message_table.c.id.in_(stuck_ids))
            .values(
                state=SqlBrokerMessageState.PUBLISHED,
                next_attempt_at=now,
                acquired_at=None,
            )
        )
        async with self._engine.begin() as conn:
            await conn.execute(
                self._notifier.notifying(stmt), self._notifier.parameters(queues)
            )

    def _select_ready_ids(
        self, queues: list[str], *, limit: int, due_by: datetime
    ) -> Select[Any]:
        table = self._message_table
        return (
            select(table.c.id)
            .where(
                or_(
                    table.c.state == SqlBrokerMessageState.PUBLISHED,
                    table.c.state == SqlBrokerMessageState.NACKED,
                ),
                table.c.next_attempt_at <= due_by,
                or_(*(table.c.queue == queue for queue in queues)),
            )
            .order_by(table.c.next_attempt_at)
            .limit(limit)
            # not rendered for SQLite, which serializes writes anyway
            .with_for_update(skip_locked=True)
        )

    def _update_to_fetched(
        self, ids: Select[Any] | Sequence[int], *, acquired_at: datetime
    ) -> Update:
        table = self._message_table
        return (
            update(table)
            .where(table.c.id.in_(ids))
            .values(
                state=SqlBrokerMessageState.FETCHED,
                deliveries_count=table.c.deliveries_count + 1,
                acquired_at=acquired_at,
            )
        )

    def _select_stuck_ids(
        self, queues: list[str], *, acquired_before: datetime
    ) -> Select[Any]:
        table = self._message_table
        return select(table.c.id).where(
            table.c.state == SqlBrokerMessageState.FETCHED,
            table.c.acquired_at < acquired_before,
            or_(*(table.c.queue == queue for queue in queues)),
        )

    def _prepare_enqueue(
        self, items: Sequence[EnqueueItem]
    ) -> tuple[Executable, ExecuteParameters]:
        now = _naive_utc_now()
        rows = [
            {
                "queue": queue,
                "payload": payload,
                "headers": headers,
                "state": SqlBrokerMessageState.PUBLISHED,
                "attempts_count": 0,
                "deliveries_count": 0,
                "created_at": now,
                "next_attempt_at": next_attempt_at or now,
            }
            for payload, queue, headers, next_attempt_at in items
        ]
        # executemany, since SQLAlchemy can't cache a multi-row VALUES insert
        return insert(self._message_table), rows

    @abstractmethod
    def _insert_ignoring_duplicates(self, table: Table) -> Insert:
        raise NotImplementedError


class SqlBrokerPostgresClient(SqlBrokerBaseClient):
    def __init__(
        self,
        engine: AsyncEngine,
        *,
        schema: _schema.SqlBrokerSchemaDefinition,
        notify: bool = False,
    ) -> None:
        super().__init__(engine, schema=schema)
        if notify:
            self._notifier = SqlBrokerPostgresNotifier(self._message_table)
        self._enqueue_statement = self._build_enqueue_statement()

    @override
    async def fetch(
        self,
        queues: list[str],
        *,
        limit: int,
    ) -> list[SqlBrokerInnerMessage]:
        now = _naive_utc_now()
        ready = self._select_ready_ids(queues, limit=limit, due_by=now).cte("ready")
        mark_fetched = self._update_to_fetched(select(ready.c.id), acquired_at=now)
        fetched = mark_fetched.returning(self._message_table).cte("fetched")
        stmt = select(fetched).order_by(fetched.c.next_attempt_at)
        async with self._engine.begin() as conn:
            result = await conn.execute(stmt)
            return [SqlBrokerInnerMessage(**row) for row in result.mappings()]

    def _build_enqueue_statement(self) -> Executable:
        # One array per column keeps the statement the same for any number of rows, so
        # SQLAlchemy and the driver can cache it, and unlike an executemany insert, it
        # can go in the notifying CTE.
        table = self._message_table
        columns = ("queue", "payload", "headers", "next_attempt_at")
        arrays = [
            bindparam(column, type_=ARRAY(table.c[column].type)) for column in columns
        ]
        rows = func.unnest(*arrays).table_valued(*columns).render_derived(name="rows")
        stmt = insert(table).from_select(
            [*columns, "state", "attempts_count", "deliveries_count", "created_at"],
            select(
                *(rows.c[column] for column in columns),
                literal(SqlBrokerMessageState.PUBLISHED, table.c.state.type),
                literal(0, table.c.attempts_count.type),
                literal(0, table.c.deliveries_count.type),
                bindparam("created_at", type_=table.c.created_at.type),
            ),
        )
        return self._notifier.notifying(stmt)

    @override
    def _prepare_enqueue(
        self, items: Sequence[EnqueueItem]
    ) -> tuple[Executable, ExecuteParameters]:
        now = _naive_utc_now()
        queues = [queue for _, queue, _, _ in items]
        parameters: dict[str, Any] = {
            "queue": queues,
            "payload": [payload for payload, _, _, _ in items],
            "headers": [headers for _, _, headers, _ in items],
            "next_attempt_at": [
                next_attempt_at or now for _, _, _, next_attempt_at in items
            ],
            "created_at": now,
            **self._notifier.parameters(queues),
        }
        return self._enqueue_statement, parameters

    @override
    def _insert_ignoring_duplicates(self, table: Table) -> Insert:
        return insert_pg(table).on_conflict_do_nothing()


class SqlBrokerMySqlClient(SqlBrokerBaseClient):
    @override
    async def fetch(
        self,
        queues: list[str],
        *,
        limit: int,
    ) -> list[SqlBrokerInnerMessage]:
        # MySQL has no UPDATE ... RETURNING
        now = _naive_utc_now()
        ready = self._select_ready_ids(queues, limit=limit, due_by=now)
        table = self._message_table
        async with self._engine.begin() as conn:
            ready_ids = (await conn.execute(ready)).scalars().all()
            if not ready_ids:
                return []
            await conn.execute(self._update_to_fetched(ready_ids, acquired_at=now))
            result = await conn.execute(select(table).where(table.c.id.in_(ready_ids)))
            rows_by_id = {row["id"]: row for row in result.mappings()}

        return [
            SqlBrokerInnerMessage(**rows_by_id[message_id])
            for message_id in ready_ids
            if message_id in rows_by_id
        ]

    @override
    def _select_stuck_ids(
        self, queues: list[str], *, acquired_before: datetime
    ) -> Select[Any]:
        # MySQL can't select from the table an UPDATE modifies, except through a
        # derived table
        stuck = super()._select_stuck_ids(queues, acquired_before=acquired_before)
        return select(stuck.subquery().c.id)

    @override
    def _insert_ignoring_duplicates(self, table: Table) -> Insert:
        return insert_mysql(table).prefix_with("IGNORE")


class SqlBrokerSqliteClient(SqlBrokerBaseClient):
    @override
    async def fetch(
        self,
        queues: list[str],
        *,
        limit: int,
    ) -> list[SqlBrokerInnerMessage]:
        now = _naive_utc_now()
        ready = self._select_ready_ids(queues, limit=limit, due_by=now).cte("ready")
        mark_fetched = self._update_to_fetched(select(ready.c.id), acquired_at=now)
        stmt = mark_fetched.returning(self._message_table)
        async with self._engine.begin() as conn:
            rows = (await conn.execute(stmt)).mappings().all()

        # SQLite returns RETURNING rows in no particular order
        rows = sorted(rows, key=operator.itemgetter("next_attempt_at"))
        return [SqlBrokerInnerMessage(**row) for row in rows]

    @override
    def _insert_ignoring_duplicates(self, table: Table) -> Insert:
        return insert_sqlite(table).on_conflict_do_nothing()


def create_sqlbroker_client(
    engine: AsyncEngine,
    *,
    schema: SqlBrokerSchemaConfig,
    notify: bool = False,
) -> SqlBrokerBaseClient:
    schema_definition = _schema.define_sqlbroker_schema(config=schema)
    match engine.dialect.name.lower():
        case "postgresql":
            return SqlBrokerPostgresClient(
                engine, schema=schema_definition, notify=notify
            )
        case "mysql":
            return SqlBrokerMySqlClient(engine, schema=schema_definition)
        case "sqlite":
            return SqlBrokerSqliteClient(engine, schema=schema_definition)
        case _:
            raise FeatureNotSupportedException
