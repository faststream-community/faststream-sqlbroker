from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, IntEnum


class SqlBrokerSchemaVariant(str, Enum):
    COMPETING_CONSUMERS = "competing_consumers"


class SqlBrokerCompetingConsumersSchemaVersion(IntEnum):
    V1 = 1


@dataclass(frozen=True, kw_only=True)
class SqlBrokerSchemaConfig:
    message_table_name: str = "message"
    message_archive_table_name: str | None = "message_archive"
    variant: SqlBrokerSchemaVariant = SqlBrokerSchemaVariant.COMPETING_CONSUMERS
    version: SqlBrokerCompetingConsumersSchemaVersion = (
        SqlBrokerCompetingConsumersSchemaVersion.V1
    )
