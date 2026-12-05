from collections.abc import Callable
from datetime import datetime, timezone
from types import ModuleType

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Connection, inspect, select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from docs.docs_src.sqlbroker import tables, tables_callable
from docs.docs_src.sqlbroker.tables import (
    message,
    message_archive,
    metadata,
)
from faststream_sqlbroker import SqlBroker, SqlBrokerSchemaConfig
from faststream_sqlbroker.sqlbroker.client import create_sqlbroker_client
from faststream_sqlbroker.sqlbroker.message import SqlBrokerMessageState


def test_tables() -> None:
    assert message.name == "message"
    assert message_archive.name == "message_archive"
    assert {"message", "message_archive"} <= set(metadata.tables)

    assert {"id", "queue", "headers", "payload", "state", "next_attempt_at"} <= set(
        message.columns.keys()
    )
    assert {"id", "queue", "payload", "state", "archived_at"} <= set(
        message_archive.columns.keys()
    )


def _run_revision(connection: Connection, operation: Callable[[], None]) -> None:
    with Operations.context(MigrationContext.configure(connection)):
        operation()


@pytest.mark.asyncio()
@pytest.mark.parametrize(
    "migration", (tables, tables_callable), ids=("literal", "callable")
)
async def test_migration_round_trip(engine: AsyncEngine, migration: ModuleType) -> None:
    async with engine.begin() as connection:
        await connection.run_sync(metadata.drop_all)
        await connection.run_sync(_run_revision, migration.upgrade)

    due_at = datetime(2030, 1, 2, 3, 4, 5, 654321, tzinfo=timezone.utc)
    async with SqlBroker(engine=engine) as broker:
        await broker.publish(
            "from the migration test",
            queue="orders",
            headers={"source": "migration-test"},
            next_attempt_at=due_at,
        )

    async with engine.begin() as connection:
        headers, next_attempt_at = (
            await connection.execute(select(message.c.headers, message.c.next_attempt_at))
        ).one()
        assert headers["source"] == "migration-test"
        assert next_attempt_at == due_at.replace(tzinfo=None)
        if engine.dialect.name == "postgresql":
            matching_queue = select(message.c.queue).where(
                message.c.headers.op("@>")({"source": "migration-test"})
            )
            assert await connection.scalar(matching_queue) == "orders"
        for state in SqlBrokerMessageState:
            await connection.execute(message.update().values(state=state.name))
        with pytest.raises(DBAPIError, match=r"(?i)check constraint"):
            async with connection.begin_nested():
                await connection.execute(message.update().values(state="published"))
        await connection.run_sync(_run_revision, migration.downgrade)
        remaining = await connection.run_sync(
            lambda sync_connection: inspect(sync_connection).get_table_names()
        )
        assert {"message", "message_archive"}.isdisjoint(remaining)
        await connection.run_sync(_run_revision, migration.upgrade)


@pytest.mark.asyncio()
@pytest.mark.parametrize(
    "migration", (tables, tables_callable), ids=("literal", "callable")
)
async def test_archived_messages_survive_queue_drain(
    engine: AsyncEngine, migration: ModuleType
) -> None:
    async with engine.begin() as connection:
        await connection.run_sync(metadata.drop_all)
        await connection.run_sync(_run_revision, migration.upgrade)

    client = create_sqlbroker_client(engine, schema=SqlBrokerSchemaConfig())
    for payload in (b"first", b"second"):
        await client.enqueue(payload, queue="orders")
        messages = await client.fetch(["orders"], limit=1)
        (fetched,) = messages
        fetched.ack()
        await client.archive(messages, messages)

    async with engine.connect() as connection:
        archived = await connection.scalars(
            select(message_archive.c.payload).order_by(message_archive.c.id)
        )
        assert archived.all() == [b"first", b"second"]
