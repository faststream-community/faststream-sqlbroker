import operator
import os
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pytest
from sqlalchemy import Connection, MetaData, func, inspect
from sqlalchemy.ext.asyncio import AsyncEngine

from faststream_sqlbroker.migrations import competing_consumers_v1


def test_independent_metadata() -> None:
    first = competing_consumers_v1()
    second = competing_consumers_v1()
    first.tables["message"].c.state.type.length = 1
    first.clear()
    assert set(second.tables) == {"message", "message_archive"}
    assert second.tables["message"].c.state.type.length == 9


def _inspect_schema(connection: Connection, table_names: list[str]) -> dict:
    inspector = inspect(connection)
    schema = {"tables": sorted(inspector.get_table_names())}
    if connection.dialect.name == "postgresql":
        schema["enums"] = inspector.get_enums()

    for name in table_names:
        columns = inspector.get_columns(name)
        for column in columns:
            column["type"] = column["type"].compile(dialect=connection.dialect)
        schema[name] = {
            "columns": columns,
            "primary_key": inspector.get_pk_constraint(name),
            "indexes": sorted(
                inspector.get_indexes(name), key=operator.itemgetter("name")
            ),
            "unique_constraints": inspector.get_unique_constraints(name),
            "check_constraints": inspector.get_check_constraints(name),
            "foreign_keys": inspector.get_foreign_keys(name),
        }
        if connection.dialect.name == "sqlite":
            # SQLAlchemy's column reflection omits SQLite's ROWID reuse policy.
            create_table = connection.exec_driver_sql(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
                (name,),
            ).scalar_one()
            schema[name]["autoincrement"] = (
                "PRIMARY KEY AUTOINCREMENT" in create_table.upper()
            )
    return schema


def _compare_with_baseline(
    connection: Connection,
    metadata: MetaData,
    message_name: str,
    archive_name: str | None,
) -> None:
    names = [name for name in (message_name, archive_name) if name is not None]
    assert set(metadata.tables) == set(names)

    # Each worker owns this database and earlier tests can leave the default V1 tables.
    competing_consumers_v1().drop_all(connection)
    empty_schema = _inspect_schema(connection, [])
    metadata.create_all(connection, checkfirst=False)
    actual = _inspect_schema(connection, names)
    metadata.drop_all(connection, checkfirst=False)
    assert _inspect_schema(connection, []) == empty_schema

    baseline = Path(__file__).with_name(f"{connection.dialect.name}.sql")
    for statement in baseline.read_text().split(";"):
        if statement.strip() and (
            archive_name is not None or "{archive}" not in statement
        ):
            connection.exec_driver_sql(
                statement.format(message=message_name, archive=archive_name)
            )
    try:
        assert actual == _inspect_schema(connection, names)
    finally:
        metadata.drop_all(connection, checkfirst=False)


@pytest.mark.asyncio()
@pytest.mark.parametrize("case", ("defaults", "custom", "no_archive"))
async def test_released_schema(engine: AsyncEngine, case: str) -> None:
    suffix = uuid5(NAMESPACE_URL, os.environ.get("GITHUB_SHA", "local")).hex[:12]
    if case == "defaults":
        message_name, archive_name = "message", "message_archive"
        metadata = competing_consumers_v1()
    else:
        message_name = f"outbox_{suffix}"
        archive_name = f"archive_{suffix}" if case == "custom" else None
        metadata = competing_consumers_v1(
            message_table_name=message_name, message_archive_table_name=archive_name
        )
    async with engine.begin() as connection:
        await connection.run_sync(
            _compare_with_baseline, metadata, message_name, archive_name
        )


@pytest.mark.asyncio()
@pytest.mark.parametrize("master_engine", ("postgresql",), indirect=True)
@pytest.mark.parametrize("drop_first_installation", (True, False))
async def test_postgresql_installations_are_independent(
    engine: AsyncEngine, drop_first_installation: bool
) -> None:
    first = competing_consumers_v1()
    second = competing_consumers_v1(
        message_table_name="second_outbox", message_archive_table_name="second_archive"
    )
    removed, surviving = (first, second) if drop_first_installation else (second, first)
    active = surviving.tables["second_outbox" if drop_first_installation else "message"]
    async with engine.begin() as connection:
        await connection.run_sync(first.drop_all)
        original_enums = await connection.run_sync(lambda sync: inspect(sync).get_enums())
        await connection.run_sync(first.create_all, checkfirst=False)
        await connection.run_sync(second.create_all, checkfirst=False)
        await connection.run_sync(removed.drop_all, checkfirst=False)
        await connection.execute(
            active.insert().values(
                queue="orders",
                state="PUBLISHED",
                payload=b"order",
                attempts_count=0,
                deliveries_count=0,
                created_at=func.now(),
                next_attempt_at=func.now(),
            )
        )
        enums = await connection.run_sync(lambda sync: inspect(sync).get_enums())
        assert enums == original_enums
        await connection.run_sync(surviving.drop_all, checkfirst=False)
