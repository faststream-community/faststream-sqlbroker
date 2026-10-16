from sqlalchemy.ext.asyncio import create_async_engine

from faststream_sqlbroker import SqlBroker, SqlBrokerNotifyConfig

engine = create_async_engine("postgresql+asyncpg://user:pass@localhost/mydb")
broker = SqlBroker(engine=engine, notify=SqlBrokerNotifyConfig())


@broker.subscriber(
    queues=["my_queue"],
    max_fetch_interval=1,
    notifications_max_fetch_interval=30,
    fetch_size=10,
    max_flush_interval=1,
)
async def handler(body: str) -> None:
    print(body)
