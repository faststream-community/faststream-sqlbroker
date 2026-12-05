import faststream_sqlbroker
from faststream_sqlbroker import (
    ExponentialBackoffRetryStrategy,
    SqlBroker,
    SqlBrokerCompetingConsumersSchemaVersion,
    SqlBrokerSchemaConfig,
    SqlBrokerSchemaVariant,
)
from faststream_sqlbroker.sqlbroker import schema


def test_top_level_exports() -> None:
    assert SqlBroker.__name__ == "SqlBroker"
    assert ExponentialBackoffRetryStrategy.__name__ == "ExponentialBackoffRetryStrategy"
    assert SqlBrokerSchemaVariant.COMPETING_CONSUMERS.value == "competing_consumers"
    assert SqlBrokerSchemaConfig().version is SqlBrokerCompetingConsumersSchemaVersion.V1


def test_schema_construction_is_private() -> None:
    internal_names = {
        "define_sqlbroker_schema",
        "SqlBrokerSchemaDefinition",
        "SqlBrokerSchemaType",
    }
    for module in (faststream_sqlbroker, faststream_sqlbroker.sqlbroker, schema):
        assert internal_names.isdisjoint(vars(module))
