from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import text

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncEngine

    from faststream_sqlbroker.sqlbroker.message import SqlBrokerMessageState


@dataclass
class Settings:
    engine: AsyncEngine


def as_datetime(value: datetime | str) -> datetime:
    match value:
        case datetime():
            return value
        case str():
            return datetime.fromisoformat(value)
        case _:
            raise ValueError


async def wait_for_message_count(
    engine: AsyncEngine,
    *,
    count: int,
    state: SqlBrokerMessageState | None = None,
    timeout: float = 5,
) -> None:
    query = "SELECT COUNT(*) FROM message"
    parameters = {}
    if state is not None:
        query += " WHERE state = :state"
        parameters["state"] = state.name
    statement = text(query)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        async with engine.connect() as connection:
            if await connection.scalar(statement, parameters) == count:
                return
        await asyncio.sleep(0.05)
    msg = f"Timed out waiting for {count} message(s) in the active table"
    if state is not None:
        msg += f" in state {state.name}"
    raise AssertionError(msg)
