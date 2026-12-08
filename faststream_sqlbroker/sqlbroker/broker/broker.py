import logging
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, Optional, Union, cast

import anyio
from fast_depends import Provider, dependency_provider
from faststream._internal.broker import BrokerUsecase
from faststream._internal.constants import EMPTY
from faststream._internal.context.repository import ContextRepo
from faststream._internal.di.config import FastDependsConfig
from faststream.specification.schema.broker import BrokerSpec
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from typing_extensions import override

from faststream_sqlbroker.sqlbroker.broker.logging import make_sqlbroker_logger_state
from faststream_sqlbroker.sqlbroker.broker.registrator import SqlBrokerRegistrator
from faststream_sqlbroker.sqlbroker.configs.broker import SqlBrokerConfig
from faststream_sqlbroker.sqlbroker.message import SqlBrokerInnerMessage
from faststream_sqlbroker.sqlbroker.notify import SqlBrokerNotifyConfig
from faststream_sqlbroker.sqlbroker.publisher.producer import SqlBrokerProducer
from faststream_sqlbroker.sqlbroker.response import SqlBrokerPublishCommand
from faststream_sqlbroker.sqlbroker.schema import SqlBrokerSchemaConfig

if TYPE_CHECKING:
    from types import TracebackType

    from fast_depends.dependencies import Dependant
    from fast_depends.library.serializer import SerializerProto
    from faststream._internal.basic_types import LoggerProto, SendableMessage
    from faststream._internal.types import BrokerMiddleware, CustomCallable
    from faststream.security import BaseSecurity
    from faststream.specification.schema.extra.tag import Tag, TagDict

    from faststream_sqlbroker.sqlbroker.client import SqlBrokerBaseClient
    from faststream_sqlbroker.sqlbroker.observability import (
        SqlBrokerStateMetricsConfig,
        SqlBrokerStateSampler as SqlBrokerStateSamplerType,
    )


class SqlBroker(
    SqlBrokerRegistrator,
    BrokerUsecase[
        SqlBrokerInnerMessage,
        Any,
    ],
):
    url: list[str]

    def __init__(
        self,
        *,
        engine: AsyncEngine,
        schema: SqlBrokerSchemaConfig | None = None,
        validate_schema_on_start: bool = True,
        notify: SqlBrokerNotifyConfig | None = None,
        state_metrics_config: "SqlBrokerStateMetricsConfig | None" = None,
        # broker base args
        graceful_timeout: float | None = 15.0,
        decoder: Optional["CustomCallable"] = None,
        parser: Optional["CustomCallable"] = None,
        dependencies: Iterable["Dependant"] = (),
        middlewares: Sequence["BrokerMiddleware[Any, Any]"] = (),
        routers: Iterable[SqlBrokerRegistrator] = (),
        # AsyncAPI args
        security: Optional["BaseSecurity"] = None,
        specification_url: str | Iterable[str] | None = None,
        protocol: str | None = None,
        protocol_version: str | None = "auto",
        description: str | None = None,
        tags: Iterable[Union["Tag", "TagDict"]] = (),
        # logging args
        logger: Optional["LoggerProto"] = EMPTY,
        log_level: int = logging.INFO,
        # FastDepends args
        apply_types: bool = True,
        serializer: Optional["SerializerProto"] = EMPTY,
        provider: Optional["Provider"] = None,
        context: Optional["ContextRepo"] = None,
    ) -> None:
        config = SqlBrokerConfig(
            producer=None,  # type: ignore[arg-type]
            validate_schema_on_start=validate_schema_on_start,
            schema=schema or SqlBrokerSchemaConfig(),
            notify=notify,
            # both args,
            broker_decoder=decoder,
            broker_parser=parser,
            broker_middlewares=middlewares,
            logger=make_sqlbroker_logger_state(
                logger=logger,
                log_level=log_level,
            ),
            fd_config=FastDependsConfig(
                use_fastdepends=apply_types,
                serializer=serializer,
                provider=provider or dependency_provider,
                context=context or ContextRepo(),
            ),
            # subscriber args
            graceful_timeout=graceful_timeout,
            broker_dependencies=tuple(dependencies),
            extra_context={
                "broker": self,
            },
        )
        producer = SqlBrokerProducer(
            engine=engine,
            parser=parser,
            decoder=decoder,
            config=config,
        )
        config.producer = producer

        super().__init__(
            routers=routers,
            engine=engine,
            config=config,
            specification=BrokerSpec(
                description=description,
                url=[specification_url]
                if isinstance(specification_url, str)
                else list(specification_url)
                if specification_url
                else [],
                protocol=protocol,
                protocol_version=protocol_version,
                security=security,
                tags=tags,
            ),
        )

        self._state_metrics_sampler: SqlBrokerStateSamplerType | None
        if state_metrics_config is not None:
            from faststream_sqlbroker.sqlbroker.observability.sampler import (
                SqlBrokerStateSampler,
            )

            self._state_metrics_sampler = SqlBrokerStateSampler(
                engine=engine,
                schema=config.schema,
                config=state_metrics_config,
            )
        else:
            self._state_metrics_sampler = None

    async def start(self) -> None:
        await self.connect()
        await super().start()
        if self._state_metrics_sampler is not None:
            self._state_metrics_sampler.start()

    async def stop(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Optional["TracebackType"] = None,
    ) -> None:
        if self._state_metrics_sampler is not None:
            await self._state_metrics_sampler.stop()
        await super().stop(exc_type, exc_val, exc_tb)
        if self.config.broker_config.listener is not None:
            await self.config.broker_config.listener.stop()
        if self.config.broker_config.engine:
            await self.config.broker_config.engine.dispose(close=True)

    @property
    def listener_healthy(self) -> bool:
        """Whether the LISTEN connection is listening on all running subscribers' queues."""
        listener = self.config.broker_config.listener
        return listener is not None and listener.healthy

    @override
    async def publish(
        self,
        message: "SendableMessage",
        queue: str = "",
        *,
        headers: dict[str, str] | None = None,
        next_attempt_at: datetime | None = None,
        connection: AsyncConnection | None = None,
        correlation_id: str | None = None,
    ) -> None:
        """Args:
        next_attempt_at: datetime with timezone.
        """
        cmd = SqlBrokerPublishCommand(
            message,
            queue=queue,
            headers=headers,
            correlation_id=correlation_id or self.config.id_generator(),
            next_attempt_at=next_attempt_at,
            connection=connection,
        )

        return await super()._basic_publish(cmd, producer=self.config.producer)  # type: ignore[no-any-return]

    @override
    async def publish_batch(
        self,
        *messages: "SendableMessage",
        queue: str = "",
        headers: dict[str, str] | None = None,
        next_attempt_at: datetime | None = None,
        connection: AsyncConnection | None = None,
        correlation_id: str | None = None,
    ) -> None:
        """Args:
        next_attempt_at: datetime with timezone.
        """
        if not messages:
            return

        cmd = SqlBrokerPublishCommand(
            *messages,
            queue=queue,
            headers=headers,
            correlation_id=correlation_id or self.config.id_generator(),
            next_attempt_at=next_attempt_at,
            connection=connection,
        )

        await super()._basic_publish_batch(cmd, producer=self.config.producer)

    @override
    async def _connect(self) -> Literal[True]:
        await self.config.connect(**self._connection_kwargs)
        return True

    @override
    async def ping(self, timeout: float | None) -> bool:
        sleep_time = (timeout or 10) / 10

        with anyio.move_on_after(timeout) as cancel_scope:
            if self._connection is None:
                return False

            while True:
                if cancel_scope.cancel_called:
                    return False

                if await cast(
                    "SqlBrokerBaseClient", self.config.broker_config.client
                ).ping():
                    return True

                await anyio.sleep(sleep_time)

        return False
