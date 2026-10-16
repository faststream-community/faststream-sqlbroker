from faststream_sqlbroker import SqlBroker


def test_notify() -> None:
    from docs.docs_src.sqlbroker.notify import broker, engine

    assert isinstance(broker, SqlBroker)
    assert engine.dialect.name == "postgresql"
    assert broker.config.broker_config.notify is not None
