from faststream._internal.endpoint.publisher import PublisherSpecification
from faststream.specification.schema import Message, Operation, PublisherSpec

from faststream_sqlbroker.sqlbroker.configs.broker import SqlBrokerConfig

from .config import SqlBrokerPublisherSpecificationConfig


class SqlBrokerPublisherSpecification(
    PublisherSpecification[SqlBrokerConfig, SqlBrokerPublisherSpecificationConfig],
):
    @property
    def name(self) -> str:
        if self.config.title_:
            return self.config.title_

        return f"{self.config.queue}:Publisher"

    def get_schema(self) -> dict[str, PublisherSpec]:
        self.get_payloads()

        # FastStream 0.7.6 added the broker address to publisher specifications.
        address = (
            {"address": f"{self._outer_config.prefix}{self.config.queue}"}
            if "address" in PublisherSpec.__dataclass_fields__
            else {}
        )
        return {
            self.name: PublisherSpec(
                description=self.config.description_,
                operation=Operation(
                    message=Message(
                        title=f"{self.name}:Message",
                        payload={},
                    ),
                    bindings=None,
                ),
                bindings=None,
                **address,
            ),
        }
