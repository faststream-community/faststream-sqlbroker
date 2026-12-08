from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from faststream._internal.configs.broker import BrokerConfig
from faststream._internal.producer import ProducerUnset
from faststream.exceptions import SetupError
from sqlalchemy.ext.asyncio import AsyncEngine

from faststream_sqlbroker.sqlbroker.client import (
    SqlBrokerBaseClient,
    create_sqlbroker_client,
)
from faststream_sqlbroker.sqlbroker.notify import SqlBrokerListener, SqlBrokerNotifyConfig
from faststream_sqlbroker.sqlbroker.schema import SqlBrokerSchemaConfig

if TYPE_CHECKING:
    from faststream_sqlbroker.sqlbroker.publisher.producer import SqlBrokerProducer


@dataclass(kw_only=True)
class SqlBrokerConfig(BrokerConfig):
    producer: "SqlBrokerProducer" = field(default_factory=ProducerUnset)  # type: ignore[assignment]
    validate_schema_on_start: bool = True
    schema: SqlBrokerSchemaConfig = field(default_factory=SqlBrokerSchemaConfig)
    notify: SqlBrokerNotifyConfig | None = None
    engine: AsyncEngine | None = None
    client: SqlBrokerBaseClient | None = None
    listener: SqlBrokerListener | None = None

    @property
    def message_table_name(self) -> str:
        return self.schema.message_table_name

    @property
    def message_archive_table_name(self) -> str | None:
        return self.schema.message_archive_table_name

    async def connect(self, *, engine: AsyncEngine) -> None:
        if self.notify is not None and engine.dialect.name != "postgresql":
            msg = "LISTEN/NOTIFY is only supported for PostgreSQL"
            raise SetupError(msg)

        self.engine = engine
        self.producer.connect(
            connection=None,
            serializer=self.fd_config._serializer,
        )
        self.client = create_sqlbroker_client(
            engine,
            schema=self.schema,
            notify=self.notify is not None and self.notify.publish,
        )
        if self.validate_schema_on_start:
            await self.client.validate_schema()
        if self.notify is not None and self.notify.listen:
            self.listener = SqlBrokerListener(
                engine,
                dsn=self.notify.listen_dsn,
                logger=self.logger,
            )
