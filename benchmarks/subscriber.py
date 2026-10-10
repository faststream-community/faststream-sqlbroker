"""Subscriber throughput and flow-control benchmark.

Runs --brokers real SqlBrokers in real time, each with one subscriber of the same
queue. Each broker has its own engine and client, but all run in one event loop,
so their handlers' CPU work shares one core. The client is either a fake one,
which keeps messages in memory shared by all brokers and sleeps for the configured
fetch and flush latencies, or the real one, which talks to the database selected
by --database. Each message's handler burns CPU, then awaits a sleep, then inserts
rows in one transaction on its broker's engine; each part is sized by a case field.
A --batch handler burns CPU for each message of its batch, but sleeps and inserts
once per batch, with a row for each message in every insert.

    uv run python benchmarks/subscriber.py
    uv run python benchmarks/subscriber.py default db-handler-backlog --client real
    uv run python benchmarks/subscriber.py default --workers 20 --handler-queries 1
    uv run python benchmarks/subscriber.py default --brokers 3
    uv run python benchmarks/subscriber.py --key before-change
    uv run python benchmarks/subscriber.py --compare before-change

Every Case field is also an option that overrides it in all selected cases.
--database is postgres (the default), mysql, or sqlite (a temporary file).
Postgres and MySQL use the URLs from docker-compose.yaml. --url replaces that URL.
Arrivals are Poisson, and their rate is scaled by an --arrival-jitter sample
redrawn every --arrival-jitter-period seconds.

Metrics cover all brokers and the middle 80% of completions for a backlog, or of
the publishing time for arrivals:
  msg/s                  processed messages per second
  util                   mean share of all workers inside the handler
  fetch/1k, flush/1k     client calls per 1000 processed messages
  avg fetch, avg flush   messages per call, excluding empty fetches
  fetch ms, flush ms     mean client call latency
  pending                mean fetched messages not yet picked up by a worker,
                         per broker
  unpersisted            mean fetched messages whose final state is not yet
                         flushed, per broker
  avg batch              messages per handler call (batch only)
  wait ms, p99 ms        publish to handler start (arrivals only)

Each case's metrics are saved to the --results file under --key, the start time
by default. The table below the results shows their change from those saved under
--compare or, by default, from the latest ones with the same client, database,
--url and case fields.
"""

import asyncio
import collections
import inspect
import itertools
import json
import logging
import math
import random
import statistics
import tempfile
import time
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import asdict, dataclass, field, fields, replace
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Annotated, Any, NamedTuple

import typer
from sqlalchemy import (
    BigInteger,
    Column,
    DateTime,
    Integer,
    Table,
    delete,
    insert,
    make_url,
)
from sqlalchemy.dialects import mysql
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from faststream_sqlbroker import SqlBroker, SqlBrokerSchemaConfig, SqlBrokerSchemaType
from faststream_sqlbroker.sqlbroker.message import (
    SqlBrokerInnerMessage,
    SqlBrokerMessageState,
)
from faststream_sqlbroker.sqlbroker.schema import define_sqlbroker_schema

QUEUE = "benchmark"
PUBLISH_CHUNK_SIZE = 1000
LOGGER = logging.getLogger("benchmark")
RESULTS_PATH = (
    Path(__file__).resolve().parents[1] / ".local/benchmark-results/subscriber.json"
)

SCHEMA = SqlBrokerSchemaConfig(
    message_table_name="benchmark_message", message_archive_table_name=None
)
MESSAGE_TABLE = define_sqlbroker_schema(config=SCHEMA).tables[SqlBrokerSchemaType.MESSAGE]
# SQLite autoincrements only INTEGER primary keys, and MySQL rounds DATETIME to whole
# seconds, which would hold back messages published less than half a second ago.
MESSAGE_TABLE.c.id.type = BigInteger().with_variant(Integer, "sqlite")
for column in MESSAGE_TABLE.columns:
    if isinstance(column.type, DateTime):
        column.type = DateTime().with_variant(mysql.DATETIME(fsp=6), "mysql")
WORK_TABLE = Table(
    "benchmark_work",
    MESSAGE_TABLE.metadata,
    Column("id", Integer, primary_key=True),
    Column("message_id", BigInteger, nullable=False),
)


class Database(str, Enum):
    SQLITE = "sqlite"
    POSTGRES = "postgres"
    MYSQL = "mysql"


DATABASE_URLS = {
    Database.POSTGRES: "postgresql+asyncpg://broker:brokerpass@localhost:5432/broker",  # pragma: allowlist secret
    Database.MYSQL: "mysql+asyncmy://broker:brokerpass@localhost:3306/broker",  # pragma: allowlist secret
}


def database_url(database: Database, directory: str) -> str:
    if database is Database.SQLITE:
        return f"sqlite+aiosqlite:///{directory}/benchmark.db"
    return DATABASE_URLS[database]


class Jitter(str, Enum):
    """Jitter kinds, each a random multiplier with mean 1.

    A sample is drawn for every client call, handler run or arrival period. Under
    each kind is a typical sorted sample of ten: its 5th, 15th, ..., 95th percentiles.

    none       always 1, e.g. to isolate other sources of variation
               1.00 1.00 1.00 1.00 1.00 1.00 1.00 1.00 1.00 1.00
    uniform    ±20%, 90% of samples within 0.82-1.18, e.g. steady handler work
               0.82 0.86 0.90 0.94 0.98 1.02 1.06 1.10 1.14 1.18
    exp        coefficient of variation 1, 90% within 0.05-3.0, e.g. memoryless
               service times or bursty traffic
               0.05 0.16 0.29 0.43 0.60 0.80 1.05 1.39 1.90 3.00
    lognormal  coefficient of variation 0.5, 90% within 0.41-1.95, e.g. database
               latency, skewed toward occasional slow calls
               0.41 0.55 0.65 0.75 0.84 0.95 1.07 1.23 1.46 1.95
    """

    NONE = "none"
    UNIFORM = "uniform"
    EXP = "exp"
    LOGNORMAL = "lognormal"


@dataclass
class Case:
    brokers: int = 1
    workers: int = 10
    fetch_size: int = 100
    max_not_processed_factor: float = 1.5
    max_not_persisted_factor: float = 2.0
    min_fetch_interval: float = 0.0
    max_fetch_interval: float = 1.0
    min_flush_interval: float = 0.0
    max_flush_interval: float = 0.5
    _early_capacity_flush_factor: float = 0.5

    batch: bool = False
    batch_max_records: int | None = None
    _batch_max_accumulation_timeout_factor: float = 0.0
    
    handler_cpu: float = 0.0
    handler_sleep: float = 0.005
    handler_queries: int = 0
    handler_jitter: Jitter = Jitter.UNIFORM

    # Fake client only.
    fetch_latency: float = 0.005
    flush_latency: float = 0.005
    latency_jitter: Jitter = Jitter.UNIFORM

    # A zero arrival rate drains a backlog of `messages` published before the start.
    messages: int = 10_000
    arrival_rate: float = 0.0
    arrival_jitter: Jitter = Jitter.NONE
    arrival_jitter_period: float = 0.5
    duration: float = 10.0
    seed: int = 0


class ClientKind(str, Enum):
    FAKE = "fake"
    REAL = "real"


CASES = {
    # A backlog that 10 workers with 5 ms handlers drain at up to 2,000 msg/s: the
    # baseline for how busy flow control keeps the workers (util) and how few client
    # calls it needs per message (fetch/1k, flush/1k).
    "backlog-default": Case(),
    #
    # Fake client calls four times slower raise the refill threshold, so fetches start
    # earlier: whether the workers stay as busy as in default, and at the cost of how
    # many more and smaller fetches.
    "backlog-slow-db": Case(fetch_latency=0.02, flush_latency=0.02),
    #
    # 40 workers with 20 ms handlers keep the 2,000 msg/s capacity of default, but the
    # 40 messages inside handlers take a large share of the 150-message not-processed
    # cap: whether fetches still keep every worker busy.
    "backlog-many-workers": Case(workers=40, handler_sleep=0.02),
    #
    # Four brokers of 500 msg/s each drain one queue: how splitting the throughput of
    # default among subscribers changes their client calls per message and, with the
    # real client, how much their concurrent fetches contend.
    "backlog-many-brokers": Case(brokers=4, handler_sleep=0.02),
    #
    # Caps of 125 messages leave room for only 25 beyond a 100-message fetch, so fetches
    # wait on flushes to free the not-persisted cap: whether early capacity flushes keep
    # the workers busy, and how many more flushes that takes.
    "backlog-tight-capacity": Case(max_not_processed_factor=1.25, max_not_persisted_factor=1.25),
    #
    # Steady arrivals at 70% of the capacity of default, with exponential handler
    # durations and lognormal client latencies: the latency from publish to handler
    # start (wait ms, p99 ms), and the fetches per message it takes to keep it low.
    "arrivals": Case(
        arrival_rate=1400, handler_jitter=Jitter.EXP, latency_jitter=Jitter.LOGNORMAL
    ),
    #
    # Arrivals averaging 1,000 msg/s at a rate redrawn every 0.5 s, from lulls to bursts
    # beyond capacity: how fetch scheduling adapts to a changing publication rate, in
    # the latency through bursts and the fetches per message through lulls.
    "arrivals-bursty": Case(arrival_rate=1000, arrival_jitter=Jitter.EXP),
    #
    # Arrivals at 50 msg/s, a couple per fetch, leave the fetch interval to the
    # publication-rate estimate and the backoff after empty fetches: the balance they
    # strike between latency and fetches per message.
    "arrivals-sparse": Case(arrival_rate=50),
    #
    # Handlers that return at once leave the broker's own per-message work and its
    # fetch pipeline as the only limits: msg/s is the ceiling of one subscriber.
    "backlog-noop-handler": Case(handler_sleep=0, messages=50_000),
    #
    # Handlers as long as in default, but each holding the event loop for 0.2 ms, 40%
    # of the core at 2,000 msg/s: whether the broker's own loops fall behind, which
    # would show as flow-control metrics departing from default.
    "backlog-cpu-handler": Case(handler_cpu=0.0002, handler_sleep=0.0048),
    #
    # Handlers that run two inserts in a transaction on the broker's engine instead of
    # sleeping: with the real client, how much their load on the database slows the
    # broker's own calls (fetch ms, flush ms) and so the workers.
    "backlog-db-handler": Case(handler_sleep=0, handler_queries=2, messages=2_000),
    #
    # The same handlers under bursty arrivals averaging 1,000 msg/s: how that
    # contention shows in the latency.
    "arrivals-db-handler": Case(
        handler_sleep=0,
        handler_queries=2,
        messages=0,
        arrival_rate=1000,
        arrival_jitter=Jitter.EXP,
    ),
    #
    # One worker handles batches of up to 100 messages in 20 ms, up to 5,000 msg/s,
    # while its batch takes 100 of the 150-message not-processed cap: how full flow
    # control keeps the batches (avg batch).
    "batch-backlog": Case(workers=1, batch=True, handler_sleep=0.02),
    #
    # Four workers take turns gathering batches of up to 25 messages, with the same
    # 5,000 msg/s capacity as batch: how full the batches stay and how busy the
    # workers are compared with one large batch at a time.
    "batch-backlog-workers": Case(
        workers=4, batch=True, batch_max_records=25, handler_sleep=0.02
    ),
    #
    # db-handler-arrivals with one transaction per batch rather than per message: how
    # much batching cuts the latency and the workers' time inside handlers.
    "batch-arrivals-db-handler": Case(
        handler_sleep=0,
        handler_queries=2,
        messages=0,
        arrival_rate=1000,
        arrival_jitter=Jitter.EXP,
        batch=True,
        max_not_processed_factor=10,
        max_not_persisted_factor=10,
        batch_max_records=10
    ),
}


def jitter(kind: Jitter, seed: str) -> Callable[[], float]:
    """Returns a sampler of multipliers of the given kind."""
    source = random.Random(seed)
    lognormal_sigma = math.sqrt(math.log(1 + 0.5**2))  # coefficient of variation 0.5
    return {
        Jitter.NONE: lambda: 1.0,
        Jitter.UNIFORM: lambda: source.uniform(0.8, 1.2),
        Jitter.EXP: lambda: source.expovariate(1),
        Jitter.LOGNORMAL: lambda: source.lognormvariate(
            -(lognormal_sigma**2) / 2, lognormal_sigma
        ),
    }[kind]


def spin(seconds: float) -> None:
    deadline = time.perf_counter() + seconds
    while time.perf_counter() < deadline:
        pass


class FakeClient:
    def __init__(self, case: Case) -> None:
        self._case = case
        self._jitter = jitter(case.latency_jitter, f"{case.seed}:client")
        self._ids = itertools.count()
        self._backlog: collections.deque[tuple[bytes, str, dict[str, str]]] = (
            collections.deque()
        )

    async def enqueue_batch(
        self, items: Iterable[tuple[bytes, str, dict[str, str], Any]], **kwargs: Any
    ) -> None:
        self._backlog.extend(
            (payload, queue, headers) for payload, queue, headers, _ in items
        )

    async def fetch(
        self, queues: list[str], *, limit: int
    ) -> list[SqlBrokerInnerMessage]:
        await asyncio.sleep(self._case.fetch_latency * self._jitter())
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        messages = []
        for _ in range(min(limit, len(self._backlog))):
            payload, queue, headers = self._backlog.popleft()
            messages.append(
                SqlBrokerInnerMessage(
                    id=next(self._ids),
                    queue=queue,
                    state=SqlBrokerMessageState.FETCHED,
                    headers=headers,
                    payload=payload,
                    attempts_count=0,
                    deliveries_count=1,
                    created_at=now,
                    first_attempt_at=None,
                    next_attempt_at=now,
                    last_attempt_at=None,
                    acquired_at=now,
                )
            )
        return messages

    async def retry(self, messages: Sequence[SqlBrokerInnerMessage]) -> None:
        if messages:
            await asyncio.sleep(self._case.flush_latency * self._jitter())

    async def archive(
        self,
        messages_to_archive: Sequence[SqlBrokerInnerMessage],
        messages_to_delete: Sequence[SqlBrokerInnerMessage],
    ) -> None:
        if messages_to_archive or messages_to_delete:
            await asyncio.sleep(self._case.flush_latency * self._jitter())

    async def release_stuck(self, queues: list[str], timeout: float) -> None:
        pass


class Call(NamedTuple):
    started_at: float
    latency: float
    size: int


@dataclass
class Trace:
    fetched_at: float
    published_at: float = math.nan
    started_at: float = math.inf
    finished_at: float = math.inf
    persisted_at: float = math.inf


@dataclass
class Recording:
    traces: dict[int, Trace] = field(default_factory=dict)
    fetches: list[Call] = field(default_factory=list)
    flushes: list[Call] = field(default_factory=list)
    handler_calls: list[Call] = field(default_factory=list)


class RecordingClient:
    def __init__(self, client: Any, recording: Recording) -> None:
        self._client = client
        self._recording = recording

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    async def fetch(
        self, queues: list[str], *, limit: int
    ) -> list[SqlBrokerInnerMessage]:
        started_at = time.perf_counter()
        messages = await self._client.fetch(queues, limit=limit)
        finished_at = time.perf_counter()
        self._recording.fetches.append(
            Call(started_at, finished_at - started_at, len(messages))
        )
        for message in messages:
            self._recording.traces[message.id] = Trace(fetched_at=finished_at)
        return messages

    async def retry(self, messages: Sequence[SqlBrokerInnerMessage]) -> None:
        await self._flush(self._client.retry(messages), messages)

    async def archive(
        self,
        messages_to_archive: Sequence[SqlBrokerInnerMessage],
        messages_to_delete: Sequence[SqlBrokerInnerMessage],
    ) -> None:
        await self._flush(
            self._client.archive(messages_to_archive, messages_to_delete),
            messages_to_delete,
        )

    async def _flush(
        self, call: Awaitable[None], messages: Sequence[SqlBrokerInnerMessage]
    ) -> None:
        started_at = time.perf_counter()
        await call
        finished_at = time.perf_counter()
        if messages:
            self._recording.flushes.append(
                Call(started_at, finished_at - started_at, len(messages))
            )
        for message in messages:
            self._recording.traces[message.id].persisted_at = finished_at


class Workload:
    def __init__(self, case: Case, recording: Recording) -> None:
        self.finished_at: list[float] = []
        self.all_finished = asyncio.Event()
        self._case = case
        self._recording = recording
        self._jitter = jitter(case.handler_jitter, f"{case.seed}:handler")

    async def process(
        self, engine: AsyncEngine, message_ids: list[int], published_at: list[float]
    ) -> None:
        case = self._case
        traces = [self._recording.traces[message_id] for message_id in message_ids]
        started_at = time.perf_counter()
        for trace, published in zip(traces, published_at, strict=True):
            trace.published_at = published
            trace.started_at = started_at
        try:
            factor = self._jitter()
            spin(case.handler_cpu * factor * len(message_ids))
            await asyncio.sleep(case.handler_sleep * factor)
            if case.handler_queries:
                rows = [{"message_id": message_id} for message_id in message_ids]
                async with engine.begin() as connection:
                    for _ in range(case.handler_queries):
                        await connection.execute(insert(WORK_TABLE).values(rows))
        finally:
            stopped_at = time.perf_counter()
            self._recording.handler_calls.append(
                Call(started_at, stopped_at - started_at, len(message_ids))
            )
            for trace in traces:
                trace.finished_at = stopped_at
            self.finished_at.extend([stopped_at] * len(traces))
            # Redelivered messages finish more than once.
            if len(self.finished_at) >= case.messages:
                self.all_finished.set()


async def run_case(case: Case, client_kind: ClientKind, url: str) -> dict[str, float]:
    # Handlers that query must not starve their broker's own calls of connections.
    engines = [
        create_async_engine(url, pool_size=case.workers + 5) for _ in range(case.brokers)
    ]
    async with engines[0].begin() as connection:
        await connection.run_sync(MESSAGE_TABLE.metadata.create_all)
        await connection.execute(delete(MESSAGE_TABLE))
        await connection.execute(delete(WORK_TABLE))

    recording = Recording()
    fake_client = FakeClient(case)
    workload = Workload(case, recording)

    async def create_broker(engine: AsyncEngine) -> SqlBroker:
        broker = SqlBroker(
            engine=engine, schema=SCHEMA, validate_schema_on_start=False, logger=LOGGER
        )
        await broker.connect()
        config = broker.config.broker_config
        config.client = RecordingClient(
            config.client if client_kind is ClientKind.REAL else fake_client, recording
        )

        subscriber = broker.subscriber(
            queues=[QUEUE],
            max_workers=case.workers,
            fetch_size=case.fetch_size,
            max_not_processed_factor=case.max_not_processed_factor,
            max_not_persisted_factor=case.max_not_persisted_factor,
            min_fetch_interval=case.min_fetch_interval,
            max_fetch_interval=case.max_fetch_interval,
            min_flush_interval=case.min_flush_interval,
            max_flush_interval=case.max_flush_interval,
            batch=case.batch,
            batch_max_records=case.batch_max_records,
            _early_capacity_flush_factor=case._early_capacity_flush_factor,
            _batch_max_accumulation_timeout_factor=(
                case._batch_max_accumulation_timeout_factor
            ),
            retain_in_archive_on_ack=False,
            retain_in_archive_on_reject=False,
        )

        # Injecting the message as a parameter would resolve it in a worker thread.
        if case.batch:

            @subscriber
            async def handle_batch(published_at: list[float]) -> None:
                messages = broker.context.get_local("message").raw_message
                await workload.process(
                    engine, [message.id for message in messages], published_at
                )

        else:

            @subscriber
            async def handle(published_at: float) -> None:
                message = broker.context.get_local("message").raw_message
                await workload.process(engine, [message.id], [published_at])

        return broker

    brokers = [await create_broker(engine) for engine in engines]
    # Every broker's client reaches the same database or fake backlog.
    publisher = brokers[0]
    if case.arrival_rate:
        await asyncio.gather(*(broker.start() for broker in brokers))
        started_at = time.perf_counter()
        await publish_arrivals(publisher, case, until=started_at + case.duration)
        window = started_at + 0.1 * case.duration, started_at + 0.9 * case.duration
    else:
        published_at = time.perf_counter()
        for offset in range(0, case.messages, PUBLISH_CHUNK_SIZE):
            chunk_size = min(PUBLISH_CHUNK_SIZE, case.messages - offset)
            await publisher.publish_batch(*[published_at] * chunk_size, queue=QUEUE)
        await asyncio.gather(*(broker.start() for broker in brokers))
        await workload.all_finished.wait()
        finished_at = workload.finished_at
        window = (
            finished_at[len(finished_at) // 10],
            finished_at[len(finished_at) * 9 // 10],
        )
    await asyncio.gather(*(broker.stop() for broker in brokers))
    return summarize(case, recording, *window)


async def publish_arrivals(broker: SqlBroker, case: Case, until: float) -> None:
    arrivals = arrival_times(case, start=time.perf_counter())
    next_arrival_at = next(arrivals)
    while next_arrival_at < until:
        await asyncio.sleep(next_arrival_at - time.perf_counter())
        now = time.perf_counter()
        # Arrivals that fell due while the previous publish was in flight go out together.
        due = 0
        while next_arrival_at <= now:
            due += 1
            next_arrival_at = next(arrivals)
        await broker.publish_batch(*[now] * due, queue=QUEUE)


def arrival_times(case: Case, start: float) -> Iterator[float]:
    """Yields the arrival times of a Poisson process whose rate is redrawn every period.

    Each gap lasts until the rate integrated over it reaches a unit exponential sample,
    which may take several periods.
    """
    source = random.Random(f"{case.seed}:arrivals")
    rate_jitter = jitter(case.arrival_jitter, f"{case.seed}:arrival-rate")
    moment = period_end = start
    rate = 0.0
    while True:
        remaining = source.expovariate(1)
        while remaining >= rate * (period_end - moment):
            remaining -= rate * (period_end - moment)
            moment = period_end
            period_end += case.arrival_jitter_period
            rate = case.arrival_rate * rate_jitter()
        moment += remaining / rate
        yield moment


def summarize(
    case: Case, recording: Recording, start: float, end: float
) -> dict[str, float]:
    def in_window(moment: float) -> bool:
        return start <= moment < end

    def mean_count(intervals: Iterable[tuple[float, float]]) -> float:
        overlaps = (min(stop, end) - max(begin, start) for begin, stop in intervals)
        return sum(overlap for overlap in overlaps if overlap > 0) / (end - start)

    traces = recording.traces.values()
    processed = sum(in_window(trace.finished_at) for trace in traces)
    fetches = [call for call in recording.fetches if in_window(call.started_at)]
    flushes = [call for call in recording.flushes if in_window(call.started_at)]
    handler_calls = recording.handler_calls
    metrics = {
        "msg/s": processed / (end - start),
        "util": mean_count(
            (call.started_at, call.started_at + call.latency) for call in handler_calls
        )
        / (case.brokers * case.workers),
        "fetch/1k": 1000 * len(fetches) / processed,
        "avg fetch": statistics.fmean(call.size for call in fetches if call.size),
        "fetch ms": 1000 * statistics.fmean(call.latency for call in fetches),
        "flush/1k": 1000 * len(flushes) / processed,
        "avg flush": statistics.fmean(call.size for call in flushes),
        "flush ms": 1000 * statistics.fmean(call.latency for call in flushes),
        "pending": mean_count((trace.fetched_at, trace.started_at) for trace in traces)
        / case.brokers,
        "unpersisted": mean_count(
            (trace.fetched_at, trace.persisted_at) for trace in traces
        )
        / case.brokers,
        "avg batch": math.nan,
        "wait ms": math.nan,
        "p99 ms": math.nan,
    }
    if case.batch:
        metrics["avg batch"] = statistics.fmean(
            call.size for call in handler_calls if in_window(call.started_at)
        )
    if case.arrival_rate:
        waits = [
            trace.started_at - trace.published_at
            for trace in traces
            if in_window(trace.started_at)
        ]
        metrics["wait ms"] = 1000 * statistics.fmean(waits)
        metrics["p99 ms"] = 1000 * statistics.quantiles(waits, n=100)[-1]
    return metrics


def format_row(label: str, cells: dict[str, str], label_width: int) -> str:
    return f"{label:<{label_width}}" + "".join(
        f"{cell:>{max(len(column), 6) + 2}}" for column, cell in cells.items()
    )


def format_metric(column: str, value: float) -> str:
    if math.isnan(value):
        return "-"
    return {"msg/s": "{:,.0f}", "util": "{:.0%}"}.get(column, "{:.1f}").format(value)


def format_diff(value: float, baseline: float | None) -> str:
    if baseline is None or math.isnan(value) or not baseline:
        return "-"
    return f"{(value - baseline) / baseline:+.1%}"


class Results:
    """Metrics saved in a JSON file, one record per run key and case, oldest first."""

    def __init__(self, path: Path, key: str, environment: dict[str, str | None]) -> None:
        self.key = key
        self._path = path
        self._environment = environment
        self._records: list[dict[str, Any]] = (
            json.loads(path.read_text(encoding="utf-8")) if path.exists() else []
        )

    def has_key(self, key: str) -> bool:
        return any(record["key"] == key for record in self._records)

    def baseline(self, name: str, case: Case, key: str | None) -> dict[str, Any] | None:
        """Returns the case's latest record under the key if given, else with its setup."""
        setup = self._setup(case)
        matches = [
            record
            for record in self._records
            if record["case"] == name
            and (record["key"] == key if key else record["setup"] == setup)
        ]
        return matches[-1] if matches else None

    def save(self, name: str, case: Case, metrics: dict[str, float]) -> None:
        self._records = [
            record
            for record in self._records
            if (record["key"], record["case"]) != (self.key, name)
        ]
        self._records.append({
            "key": self.key,
            "case": name,
            "saved_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "setup": self._setup(case),
            "metrics": {
                column: None if math.isnan(value) else value
                for column, value in metrics.items()
            },
        })
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.write_text(json.dumps(self._records, indent=2), encoding="utf-8")

    def _setup(self, case: Case) -> dict[str, Any]:
        # The round trip turns enum members into the strings that saved records hold.
        return json.loads(json.dumps({**self._environment, "case": asdict(case)}))


async def run_cases(
    cases: dict[str, Case],
    client_kind: ClientKind,
    url: str,
    results: Results,
    compare: str | None,
) -> None:
    label_width = max(map(len, cases)) + 2
    all_metrics: dict[str, dict[str, float]] = {}
    baselines: dict[str, dict[str, Any] | None] = {}
    for index, (name, case) in enumerate(cases.items()):
        metrics = await run_case(case, client_kind, url)
        if index == 0:
            print(format_row("case", {column: column for column in metrics}, label_width))
        cells = {
            column: format_metric(column, value) for column, value in metrics.items()
        }
        print(format_row(name, cells, label_width), flush=True)
        all_metrics[name] = metrics
        baselines[name] = results.baseline(name, case, compare)
        results.save(name, case, metrics)

    print()
    if not any(baselines.values()):
        print("No earlier results to compare with.")
        return
    columns = {column: column for column in metrics}
    print(format_row("diff", columns, label_width) + "  vs")
    for name, metrics in all_metrics.items():
        baseline = baselines[name] or {"key": "-", "metrics": {}}
        cells = {
            column: format_diff(value, baseline["metrics"].get(column))
            for column, value in metrics.items()
        }
        print(format_row(name, cells, label_width) + f"  {baseline['key']}")


cli = typer.Typer(add_completion=False, pretty_exceptions_show_locals=False)
CaseName = Enum("CaseName", {name: name for name in CASES}, type=str)


@cli.command(help=f"{__doc__}\n{inspect.cleandoc(Jitter.__doc__)}")
def main(
    cases: Annotated[
        list[CaseName] | None,
        typer.Argument(help="Cases to run, all by default.", show_default=False),
    ] = None,
    client: ClientKind = ClientKind.FAKE,
    database: Database = Database.POSTGRES,
    url: Annotated[
        str | None,
        typer.Option(
            help="SQLAlchemy async URL used instead of the database default.",
            show_default=False,
        ),
    ] = None,
    key: Annotated[
        str | None,
        typer.Option(
            help="Key to save the results under, the start time by default.",
            show_default=False,
        ),
    ] = None,
    compare: Annotated[
        str | None,
        typer.Option(
            help="Key of the results to compare with, by default the latest ones "
            "with the same setup.",
            show_default=False,
        ),
    ] = None,
    results: Annotated[
        Path, typer.Option(help="JSON file that keeps the results of all runs.")
    ] = RESULTS_PATH,
    **overrides: Any,
) -> None:
    overrides = {name: value for name, value in overrides.items() if value is not None}
    shown_overrides = {
        name: value.value if isinstance(value, Enum) else value
        for name, value in overrides.items()
    }
    selected_cases = {
        name.value: replace(CASES[name.value], **overrides) for name in cases or CaseName
    }
    store = Results(
        results,
        key=key or time.strftime("%y%m%d-%H%M%S"),
        environment={
            "client": client.value,
            "database": database.value,
            "url": url and str(make_url(url)),
        },
    )
    if compare is not None and not store.has_key(compare):
        message = f"no results are saved under {compare!r}"
        raise typer.BadParameter(message, param_hint="--compare")
    logging.basicConfig(level=logging.WARNING)
    with tempfile.TemporaryDirectory() as directory:
        url = url or database_url(database, directory)
        details = f"client={client.value} database={database.value}"
        if client is ClientKind.REAL:
            details += f" url={make_url(url)}"
        print(f"{details} overrides={shown_overrides} key={store.key}")
        asyncio.run(run_cases(selected_cases, client, url, store, compare))


# Typer reads options from the signature, so this turns every Case field into one.
main.__signature__ = inspect.signature(main).replace(
    parameters=[
        *list(inspect.signature(main).parameters.values())[:-1],
        *(
            inspect.Parameter(
                field.name,
                inspect.Parameter.KEYWORD_ONLY,
                default=None,
                annotation=Annotated[
                    field.type | None,
                    typer.Option(
                        f"--{field.name.strip('_').replace('_', '-')}",
                        rich_help_panel="Case overrides",
                    ),
                ],
            )
            for field in fields(Case)
        ),
    ]
)


if __name__ == "__main__":
    cli()
