"""Subscriber throughput and flow-control benchmark.

Runs --brokers real SqlBrokers in real time, each with one subscriber of the same
queue. Each broker has its own engine and client, but all run in one event loop,
so their handlers' CPU work shares one core. The client is either a fake one,
which keeps messages in memory shared by all brokers and sleeps for the configured
fetch and flush latencies, or the real one, which talks to the database selected
by --database. With the real client, a separate process publishes the arrivals,
so that publishing doesn't slow the subscribers' event loop. The fake client keeps
its messages in that process, so its arrivals are published in that loop. Each
message's handler burns CPU, then awaits a sleep, then inserts rows in one
transaction on its broker's engine; each part is sized by a case field. A --batch
handler burns CPU for each message of its batch, but sleeps and inserts once per
batch, with a row for each message in every insert.

Publishing uses one message per call by default, including backlog setup.
--publish-batch groups due arrivals and seeds backlogs in chunks of up to 1000.
--publishers limits concurrent arrival publishes sharing one aggregate arrival rate.

With --notify, subscribers also fetch on LISTEN/NOTIFY notifications. The real
client needs postgres for them, while the fake one notifies every subscriber of
each publish after --notify-latency.

    uv run python benchmarks/subscriber.py
    uv run python benchmarks/subscriber.py backlog-default backlog-db-handler --client real
    uv run python benchmarks/subscriber.py backlog-default --workers 20 --handler-queries 1
    uv run python benchmarks/subscriber.py backlog-default --brokers 3
    uv run python benchmarks/subscriber.py arrivals-sparse --notify --notifications-max-fetch-interval 5
    uv run python benchmarks/subscriber.py arrivals-burst-recovery --client real
    uv run python benchmarks/subscriber.py arrivals-concurrent-publishers arrivals-concurrent-publishers-notify --client real
    uv run python benchmarks/subscriber.py arrivals-concurrent-publishers-20s arrivals-concurrent-publishers-20s-notify --client real
    uv run python benchmarks/subscriber.py batch-backlog batch-backlog-prefetch --client real
    uv run python benchmarks/subscriber.py backlog-single-queue backlog-competing-queue --client real
    uv run python benchmarks/subscriber.py --key before-change
    uv run python benchmarks/subscriber.py --compare before-change

Every Case field is also an option that overrides it in all selected cases.
--database is postgres (the default), mysql, or sqlite (a temporary file).
Postgres and MySQL use the URLs from docker-compose.yaml. --url replaces that URL.
Arrivals are Poisson, and their rate is scaled by an --arrival-jitter sample
redrawn every --arrival-jitter-period seconds. They begin --arrivals-delay seconds
after the brokers start. --burst-rate replaces the base arrival rate between 60%
and 90% of the publishing duration. --other-queue-messages seeds older ready
messages on an unsubscribed queue before the measured backlog (real client only).

Metrics cover all brokers over a window that starts --backlog-warmup or
--arrivals-warmup seconds after the brokers start and ends at 90% of the
completions for a backlog, or of the publishing time for arrivals. Metrics with
nothing to average in the window are shown as -.
  msg/s                  processed messages per second
  util                   mean share of all workers inside the handler
  fetch/1k, flush/1k     client calls per 1000 processed messages
  avg fetch, avg flush   messages per call, excluding empty fetches
  fetch ms, flush ms     mean client call latency
  pending                mean fetched messages not yet picked up by a worker,
                         per broker
  unpersisted            mean fetched messages whose final state is not yet
                         flushed, per broker
  avg batch              messages per handler call, also shown as a size histogram
  published              messages in successful publish calls started in the window
  pub msg/s              published divided by the measurement window in seconds
  waiting                published messages still awaiting a handler at window end
  unfinished             published messages still unfinished at the drain deadline
  drain ms               window end to last cohort handler completion (0 if already done)
  pub wait ms, pub p99 ms  publish call start to first handler start for that cohort

The arrival cohort is followed for --drain-timeout seconds after window end.
The p99 is the nearest-rank percentile. Incomplete samples and drains are shown as -.
Handler throughput and utilization use the original measurement window.

The summary prints one row as each case finishes. Runs with arrival cases also
show publish throughput, waiting, unfinished, drain time and p99 wait.
The change in handler msg/s is relative to --compare or, by default, the latest
run with the same setup.
Use --verbose for all metrics, batch histograms and
per-metric comparisons. Each case's full results are saved to the --results file
under --key, the start time by default.
"""

import asyncio
import collections
import functools
import inspect
import itertools
import json
import logging
import math
import multiprocessing
import random
import statistics
import tempfile
import time
from collections.abc import Awaitable, Callable, Collection, Iterable, Iterator, Sequence
from contextlib import suppress
from dataclasses import Field, asdict, dataclass, field, fields, replace
from datetime import datetime, timezone
from enum import Enum
from multiprocessing.connection import Connection
from pathlib import Path
from typing import Annotated, Any, NamedTuple

import typer
from anyio import create_task_group
from faststream import AckPolicy
from sqlalchemy import (
    BigInteger,
    Column,
    Integer,
    Table,
    delete,
    insert,
    make_url,
)
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from faststream_sqlbroker import (
    SqlBroker,
    SqlBrokerNotifyConfig,
    SqlBrokerSchemaConfig,
)
from faststream_sqlbroker.migrations import competing_consumers_v1
from faststream_sqlbroker.sqlbroker.broker.registrator import (
    ACK_POLICY_DEFAULT,
    BATCH_DEFAULT,
    BATCH_MAX_ACCUMULATION_TIMEOUT_FACTOR_DEFAULT,
    BATCH_MAX_RECORDS_DEFAULT,
    DEFAULT_REFILL_THRESHOLD_TO_WORKER_COUNT_FACTOR_DEFAULT,
    EARLY_CAPACITY_FLUSH_FACTOR_DEFAULT,
    FETCH_BACKOFF_FACTOR_DEFAULT,
    FETCH_BACKOFF_SEED_DEFAULT,
    FETCH_INTERVAL_HEADROOM_FACTOR_DEFAULT,
    LATENCY_AVERAGING_WINDOW_DEFAULT,
    MAX_DELIVERIES_DEFAULT,
    MAX_FLUSHABLE_COUNT_TO_FETCH_SIZE_FACTOR_DEFAULT,
    MAX_NOT_PERSISTED_FACTOR_DEFAULT,
    MAX_NOT_PROCESSED_FACTOR_DEFAULT,
    MIN_EXPECTED_FETCH_SIZE_DEFAULT,
    MIN_FLUSH_INTERVAL_DEFAULT,
    MIN_REFILL_TARGET_TO_THRESHOLD_FACTOR_DEFAULT,
    PUBLICATION_RATE_HALF_LIFE_FACTOR_DEFAULT,
    PUBLICATION_RATE_STALE_AFTER_FACTOR_DEFAULT,
    REFILL_THRESHOLD_MARGIN_DEFAULT,
    RELEASE_STUCK_INTERVAL_DEFAULT,
    RELEASE_STUCK_TIMEOUT_DEFAULT,
)
from faststream_sqlbroker.sqlbroker.message import (
    SqlBrokerInnerMessage,
    SqlBrokerMessageState,
)

QUEUE = "benchmark"
PUBLISH_CHUNK_SIZE = 1000
LOGGER = logging.getLogger("benchmark")
RESULTS_PATH = (
    Path(__file__).resolve().parents[1] / ".local/benchmark-results/subscriber.json"
)

SCHEMA = SqlBrokerSchemaConfig(
    message_table_name="benchmark_message",
    message_archive_table_name="benchmark_message_archive",
)
METADATA = competing_consumers_v1(
    message_table_name=SCHEMA.message_table_name,
    message_archive_table_name=SCHEMA.message_archive_table_name,
)
WORK_TABLE = Table(
    "benchmark_work",
    METADATA,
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
    onoff      0 for 90% of samples and 10 for the rest, e.g. bursts of traffic
               separated by idle periods
               0.00 0.00 0.00 0.00 0.00 0.00 0.00 0.00 0.00 10.00
    """

    NONE = "none"
    UNIFORM = "uniform"
    EXP = "exp"
    LOGNORMAL = "lognormal"
    ONOFF = "onoff"


@dataclass
class Case:
    brokers: int = 1
    workers: int = 10
    fetch_size: int = 100
    max_not_processed_factor: float = MAX_NOT_PROCESSED_FACTOR_DEFAULT
    max_not_persisted_factor: float = MAX_NOT_PERSISTED_FACTOR_DEFAULT
    min_fetch_interval: float = 0.0
    max_fetch_interval: float = 1.0
    min_flush_interval: float = MIN_FLUSH_INTERVAL_DEFAULT
    max_flush_interval: float = 0.5
    _fetch_backoff_seed: float = FETCH_BACKOFF_SEED_DEFAULT
    _fetch_backoff_factor: float = FETCH_BACKOFF_FACTOR_DEFAULT
    _publication_rate_stale_after_factor: float = (
        PUBLICATION_RATE_STALE_AFTER_FACTOR_DEFAULT
    )
    _publication_rate_half_life_factor: float = PUBLICATION_RATE_HALF_LIFE_FACTOR_DEFAULT
    _min_expected_fetch_size: int = MIN_EXPECTED_FETCH_SIZE_DEFAULT
    _fetch_interval_headroom_factor: float = FETCH_INTERVAL_HEADROOM_FACTOR_DEFAULT
    _latency_averaging_window: int = LATENCY_AVERAGING_WINDOW_DEFAULT
    _default_refill_threshold_to_worker_count_factor: float = (
        DEFAULT_REFILL_THRESHOLD_TO_WORKER_COUNT_FACTOR_DEFAULT
    )
    _refill_threshold_margin: int = REFILL_THRESHOLD_MARGIN_DEFAULT
    _min_refill_target_to_threshold_factor: int = (
        MIN_REFILL_TARGET_TO_THRESHOLD_FACTOR_DEFAULT
    )
    _early_capacity_flush_factor: float = EARLY_CAPACITY_FLUSH_FACTOR_DEFAULT
    _max_flushable_count_to_fetch_size_factor: float | None = (
        MAX_FLUSHABLE_COUNT_TO_FETCH_SIZE_FACTOR_DEFAULT
    )

    ack_policy: AckPolicy = ACK_POLICY_DEFAULT
    release_stuck_interval: float = RELEASE_STUCK_INTERVAL_DEFAULT
    release_stuck_timeout: float = RELEASE_STUCK_TIMEOUT_DEFAULT
    max_deliveries: int | None = MAX_DELIVERIES_DEFAULT
    retain_in_archive_on_ack: bool = False
    retain_in_archive_on_reject: bool = False

    handler_cpu: float = 0.0
    handler_sleep: float = 0.005
    handler_queries: int = 0
    handler_jitter: Jitter = Jitter.UNIFORM
    seed: int = 0

    publish_batch: bool = False
    batch: bool = BATCH_DEFAULT
    # Batch only.
    batch_max_records: int | None = BATCH_MAX_RECORDS_DEFAULT
    _batch_max_accumulation_timeout_factor: float = (
        BATCH_MAX_ACCUMULATION_TIMEOUT_FACTOR_DEFAULT
    )

    notify: bool = False
    # Notify only.
    notify_publish: bool = True
    notify_listen: bool = True
    notifications_max_fetch_interval: float | None = None

    # Fake client only.
    fetch_latency: float = 0.005
    flush_latency: float = 0.005
    latency_jitter: Jitter = Jitter.UNIFORM
    # Fake client with notify only.
    notify_latency: float = 0.001

    # A zero arrival rate drains a backlog of `messages` published before the start.
    arrival_rate: float = 0.0
    # Backlog only.
    messages: int = 10_000
    other_queue_messages: int = 0
    # Seconds from the start of the brokers to the start of the measurement window.
    backlog_warmup: float = 1.0
    # Arrivals only.
    publishers: int = 1
    duration: float = 10.0
    drain_timeout: float = 30.0
    burst_rate: float | None = None
    arrival_jitter: Jitter = Jitter.NONE
    arrival_jitter_period: float = 0.5
    # Seconds from the start of the brokers to the first arrival. Lets the brokers
    # settle on the empty queue, as deployed ones would before the arrivals: listeners
    # healthy, connections open and polling backing off.
    arrivals_delay: float = 1.0
    # Seconds from the start of the brokers to the start of the measurement window: at
    # least arrivals_delay, so that the window holds no time before the arrivals.
    arrivals_warmup: float = 2.0


class ClientKind(str, Enum):
    FAKE = "fake"
    REAL = "real"


BATCH_BACKLOG = Case(workers=1, batch=True, handler_sleep=0.02, messages=30_000)
SINGLE_QUEUE_BACKLOG = replace(
    BATCH_BACKLOG, messages=15_000, handler_sleep=0, backlog_warmup=0.25
)
CONCURRENT_PUBLISHERS = Case(
    publishers=40,
    arrival_rate=6000,
    brokers=8,
    workers=4,
    handler_sleep=0,
    retain_in_archive_on_ack=True,
    handler_jitter=Jitter.EXP,
    arrival_jitter=Jitter.EXP,
)
CONCURRENT_PUBLISHERS_20S = replace(
    CONCURRENT_PUBLISHERS, duration=20, handler_queries=0, seed=1
)


CASES = {
    # A backlog that 10 workers with 5 ms handlers drain at up to 2,000 msg/s: the
    # baseline for how busy flow control keeps the workers (util) and how few client
    # calls it needs per message (fetch/1k, flush/1k).
    "backlog-default": Case(),
    #
    # Fake client calls four times slower raise the refill threshold, so fetches start
    # earlier: whether the workers stay as busy as in backlog-default, and at the cost
    # of how many more and smaller fetches.
    "backlog-slow-db": Case(fetch_latency=0.02, flush_latency=0.02),
    #
    # 40 workers with 20 ms handlers keep the 2,000 msg/s capacity of backlog-default,
    # but the 40 messages inside handlers take a large share of the 150-message
    # not-processed cap: whether fetches still keep every worker busy.
    "backlog-many-workers": Case(workers=40, handler_sleep=0.02),
    #
    # Four brokers of 500 msg/s each drain one queue: how splitting the throughput of
    # backlog-default among subscribers changes their client calls per message and,
    # with the real client, how much their concurrent fetches contend.
    "backlog-many-brokers": Case(brokers=4, handler_sleep=0.02),
    #
    # Caps of 125 messages leave room for only 25 beyond a 100-message fetch, so fetches
    # wait on flushes to free the not-persisted cap: whether early capacity flushes keep
    # the workers busy, and how many more flushes that takes.
    "backlog-tight-capacity": Case(
        max_not_processed_factor=1.25, max_not_persisted_factor=1.25
    ),
    #
    # Steady arrivals at 70% of the capacity of backlog-default, with exponential
    # handler durations and lognormal client latencies: the latency from publish to
    # handler start (pub wait ms, pub p99 ms), and the fetches per message it takes to keep it
    # low.
    "arrivals": Case(
        arrival_rate=1400, handler_jitter=Jitter.EXP, latency_jitter=Jitter.LOGNORMAL
    ),
    "arrivals-notify": Case(
        arrival_rate=1400,
        handler_jitter=Jitter.EXP,
        latency_jitter=Jitter.LOGNORMAL,
        notify=True,
    ),
    #
    # Arrivals averaging 1,000 msg/s at a rate redrawn every 0.5 s, from lulls to bursts
    # beyond capacity: how fetch scheduling adapts to a changing publication rate, in
    # the latency through bursts and the fetches per message through lulls.
    "arrivals-bursty": Case(arrival_rate=1000, arrival_jitter=Jitter.EXP),
    "arrivals-bursty-notify": Case(
        arrival_rate=1000, arrival_jitter=Jitter.EXP, notify=True
    ),
    # The overload ends at the measurement cutoff, leaving its tail for the drain.
    "arrivals-burst-recovery": Case(arrival_rate=200, burst_rate=6000),
    "arrivals-burst-recovery-notify": Case(
        arrival_rate=200, burst_rate=6000, notify=True
    ),
    # Concurrent one-message transactions expose contention among notifying commits.
    "arrivals-concurrent-publishers": CONCURRENT_PUBLISHERS,
    "arrivals-concurrent-publishers-notify": replace(CONCURRENT_PUBLISHERS, notify=True),
    # With no handler SQL, compare live handler msg/s with pub msg/s to see how
    # slower notifying publishers affect the number of messages reaching subscribers.
    "arrivals-concurrent-publishers-20s": CONCURRENT_PUBLISHERS_20S,
    "arrivals-concurrent-publishers-20s-notify": replace(
        CONCURRENT_PUBLISHERS_20S, notify=True
    ),
    #
    # Arrivals at 50 msg/s, a couple per fetch, leave the fetch interval to the
    # publication-rate estimate and the backoff after empty fetches: the balance they
    # strike between latency and fetches per message.
    "arrivals-sparse": Case(arrival_rate=50),
    "arrivals-sparse-notify": Case(arrival_rate=50, notify=True),
    #
    # Arrivals at 1,400 msg/s, 70% of the capacity of backlog-default, in one second of
    # every ten on average and none in the rest, with polling backing off to a fetch
    # every 5 s while idle: how long the first messages of a burst wait for the poll
    # that finds them (pub wait ms, pub p99 ms), and the fetches per message that idle polling
    # and its backoff after every burst take (fetch/1k). Arrivals start once polling
    # has backed off, and seed 0 starts seven bursts in the window, after idle gaps of
    # 5 to 17 s, the last a second before the window ends. The baseline for
    # arrivals-idle-bursts-notify.
    "arrivals-idle-bursts": Case(
        max_fetch_interval=5,
        arrival_rate=140,
        arrival_jitter=Jitter.ONOFF,
        arrival_jitter_period=1,
        duration=90,
        arrivals_delay=6,
        arrivals_warmup=6,
    ),
    #
    # The same bursts with the subscriber also fetching on notifications and polling
    # every 5 s while the listener is healthy: whether notifications cut the wait at the
    # start of a burst to about a fetch, and how the fetches they trigger during bursts
    # compare with those that idle polling saves without the backoff.
    "arrivals-idle-bursts-notify": Case(
        max_fetch_interval=5,
        arrival_rate=140,
        arrival_jitter=Jitter.ONOFF,
        arrival_jitter_period=1,
        duration=90,
        arrivals_delay=6,
        arrivals_warmup=6,
        notify=True,
        notifications_max_fetch_interval=5,
    ),
    #
    # The arrivals of the arrivals case split among six brokers of 250 msg/s each, at
    # 93% of their 1,500 msg/s in all, which fetch on their own schedules: the baseline
    # for arrivals-many-brokers-notify.
    "arrivals-many-brokers": Case(
        brokers=6,
        handler_sleep=0.04,
        arrival_rate=1400,
        handler_jitter=Jitter.EXP,
        latency_jitter=Jitter.LOGNORMAL,
    ),
    #
    # The same brokers also fetching on notifications, which reach all of them at once:
    # whether the first to lock takes the available messages while the others' empty fetches
    # back off, which shows as larger and fewer fetches (avg fetch, fetch/1k) and
    # messages waiting for a free worker at the winner (pending, pub wait ms).
    "arrivals-many-brokers-notify": Case(
        brokers=6,
        handler_sleep=0.04,
        arrival_rate=1400,
        handler_jitter=Jitter.EXP,
        latency_jitter=Jitter.LOGNORMAL,
        notify=True,
    ),
    #
    # arrivals-many-brokers with its rate redrawn every 0.5 s as in arrivals-bursty: a
    # third of the periods exceed the brokers' capacity, and the queue they build drains
    # only in lulls.
    "arrivals-many-brokers-bursty": Case(
        brokers=6,
        handler_sleep=0.04,
        arrival_rate=1400,
        handler_jitter=Jitter.EXP,
        latency_jitter=Jitter.LOGNORMAL,
        arrival_jitter=Jitter.EXP,
    ),
    #
    # The same bursts with the brokers also fetching on notifications: whether those
    # that reach all brokers at once keep up with the bursts better than polling.
    "arrivals-many-brokers-bursty-notify": Case(
        brokers=6,
        handler_sleep=0.04,
        arrival_rate=1400,
        handler_jitter=Jitter.EXP,
        latency_jitter=Jitter.LOGNORMAL,
        notify=True,
        arrival_jitter=Jitter.EXP,
    ),
    #
    # Handlers that return at once leave the broker's own per-message work and its
    # fetch pipeline as the only limits: msg/s is the ceiling of one subscriber.
    "backlog-noop-handler": Case(handler_sleep=0, messages=50_000),
    #
    # Handlers as long as in backlog-default, but each holding the event loop for
    # 0.2 ms, 40% of the core at 2,000 msg/s: whether the broker's own loops fall
    # behind, which would show as flow-control metrics departing from backlog-default.
    "backlog-cpu-handler": Case(handler_cpu=0.0002, handler_sleep=0.0048),
    #
    # Handlers that run two inserts in a transaction on the broker's engine instead of
    # sleeping: with the real client, how much their load on the database slows the
    # broker's own calls (fetch ms, flush ms) and so the workers.
    "backlog-db-handler": Case(handler_sleep=0, handler_queries=2),
    #
    # The same handlers under bursty arrivals averaging 1,000 msg/s: how that
    # contention shows in the latency.
    "arrivals-db-handler": Case(
        handler_sleep=0,
        handler_queries=2,
        arrival_rate=1000,
        arrival_jitter=Jitter.EXP,
    ),
    "arrivals-db-handler-notify": Case(
        handler_sleep=0,
        handler_queries=2,
        arrival_rate=1000,
        arrival_jitter=Jitter.EXP,
        notify=True,
    ),
    #
    # One worker handles batches of up to 100 messages in 20 ms, up to 5,000 msg/s,
    # while its batch takes 100 of the 150-message not-processed cap: how full flow
    # control keeps the batches (avg batch).
    "batch-backlog": BATCH_BACKLOG,
    # Enough capacity for one full batch in the handler and one waiting for it.
    "batch-backlog-prefetch": replace(BATCH_BACKLOG, max_not_processed_factor=2),
    # Same target backlog and no-op handler. Only the older, unsubscribed rows differ.
    "backlog-single-queue": SINGLE_QUEUE_BACKLOG,
    "backlog-competing-queue": replace(
        SINGLE_QUEUE_BACKLOG, other_queue_messages=100_000
    ),
    #
    # Four workers take turns gathering batches of up to 25 messages, with the same
    # 5,000 msg/s capacity as batch-backlog: how full the batches stay and how busy the
    # workers are compared with one large batch at a time.
    "batch-backlog-workers": Case(
        workers=4,
        batch=True,
        batch_max_records=25,
        handler_sleep=0.02,
        messages=30_000,
    ),
    #
    # arrivals-db-handler with one transaction per batch rather than per message: how
    # much batching cuts the latency and the workers' time inside handlers.
    "batch-arrivals-db-handler": Case(
        handler_sleep=0,
        handler_queries=2,
        arrival_rate=1000,
        arrival_jitter=Jitter.EXP,
        batch=True,
        max_not_processed_factor=10,
        max_not_persisted_factor=10,
        batch_max_records=10,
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
        Jitter.ONOFF: lambda: 10.0 if source.random() < 0.1 else 0.0,
    }[kind]


def spin(seconds: float) -> None:
    deadline = time.perf_counter() + seconds
    while time.perf_counter() < deadline:
        pass


class FakeListener:
    """Takes the place of every broker's listener, all subscribed to the same queue."""

    def __init__(self, case: Case) -> None:
        self._case = case
        self._jitter = jitter(case.latency_jitter, f"{case.seed}:listener")
        self._subscribers: list[Any] = []

    def subscribe(self, subscriber: Any, channels: Iterable[str]) -> None:
        self._subscribers.append(subscriber)
        subscriber.on_listener_health(healthy=True)

    def unsubscribe(self, subscriber: Any) -> None:
        self._subscribers.remove(subscriber)

    async def stop(self) -> None:
        pass

    def notify(self, message_count: int) -> None:
        asyncio.get_running_loop().call_later(
            self._case.notify_latency * self._jitter(), self._dispatch, message_count
        )

    def _dispatch(self, message_count: int) -> None:
        for subscriber in self._subscribers:
            subscriber.on_notification(message_count, None)


class FakeClient:
    def __init__(self, case: Case, listener: FakeListener | None) -> None:
        self._case = case
        self._listener = listener
        self._jitter = jitter(case.latency_jitter, f"{case.seed}:client")
        self._ids = itertools.count()
        self._backlog: collections.deque[tuple[bytes, str, dict[str, str]]] = (
            collections.deque()
        )

    async def enqueue(
        self, payload: bytes, *, queue: str, headers: dict[str, str], **kwargs: Any
    ) -> None:
        await self.enqueue_batch([(payload, queue, headers, None)])

    async def enqueue_batch(
        self, items: Sequence[tuple[bytes, str, dict[str, str], Any]], **kwargs: Any
    ) -> None:
        self._backlog.extend(
            (payload, queue, headers) for payload, queue, headers, _ in items
        )
        if self._listener is not None and self._case.notify_publish:
            self._listener.notify(len(items))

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
    started_at: float = math.inf
    finished_at: float = math.inf
    persisted_at: float = math.inf


@dataclass
class ArrivalCohort:
    start: float
    end: float
    deadline: float
    published: int = 0
    waits: dict[int, float] = field(default_factory=dict)
    started_before_cutoff: int = 0
    finished: set[int] = field(default_factory=set)
    last_finish: float = 0.0
    drained: asyncio.Event = field(default_factory=asyncio.Event)

    def handler_started(self, message_id: int, published_at: float, now: float) -> None:
        if (
            self.start <= published_at < self.end
            and now <= self.deadline
            and message_id not in self.waits
        ):
            self.waits[message_id] = now - published_at
            self.started_before_cutoff += now < self.end

    def handler_finished(self, message_ids: list[int], now: float) -> None:
        if now <= self.deadline:
            for message_id in message_ids:
                if message_id in self.waits and message_id not in self.finished:
                    self.finished.add(message_id)
                    self.last_finish = now
            if self.published and len(self.finished) == self.published:
                self.drained.set()

    async def drain(self, published: int) -> None:
        self.published = published
        if len(self.finished) < published:
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    self.drained.wait(), timeout=self.deadline - time.perf_counter()
                )


@dataclass
class Recording:
    cohort: ArrivalCohort | None = None
    traces: dict[int, Trace] = field(default_factory=dict)
    fetches: list[Call] = field(default_factory=list)
    flushes: list[Call] = field(default_factory=list)
    handler_calls: list[Call] = field(default_factory=list)


def metric(column: str, **options: Any) -> Any:
    """Returns a Metrics field printed and saved under the column name."""
    return field(metadata={"column": column}, **options)


@dataclass
class Metrics:
    """A case's metrics over the window, which starts `backlog_warmup` or
    `arrivals_warmup` seconds after the brokers start and ends at 90% of the
    completions for a backlog, or of the publishing time for arrivals.

    Messages are those of all brokers. A count of messages or handler calls in some
    state is averaged over the window's time: each adds the share of the window it
    spends in the state, so one that never leaves the state counts until the end.
    """

    # Messages whose handler finished in the window, per second of the window.
    messages_per_second: float = metric("msg/s")

    # Handler calls in progress, averaged over time and divided by the workers of all
    # brokers. A batch handler call takes one worker.
    utilization: float = metric("util")

    # Fetches started in the window, empty ones included, per 1,000 messages counted
    # in messages_per_second.
    fetches_per_thousand: float = metric("fetch/1k")

    # Mean messages per fetch started in the window, empty ones excluded.
    mean_fetch_size: float = metric("avg fetch")

    # Mean duration of fetches started in the window, empty ones included. Each is timed
    # around the client call, so it includes any wait for the event loop to resume it.
    mean_fetch_ms: float = metric("fetch ms")

    # Client calls with messages started in the window, per 1,000 messages counted in
    # messages_per_second. A flush makes a retry call and an archive call, so one with
    # messages for both counts twice.
    flushes_per_thousand: float = metric("flush/1k")

    # Mean messages retried or deleted per client call counted in flushes_per_thousand.
    mean_flush_size: float = metric("avg flush")

    # Mean duration of the client calls counted in flushes_per_thousand, timed like
    # fetches.
    mean_flush_ms: float = metric("flush ms")

    # Messages from the end of their fetch to the start of their handler, averaged over
    # time and divided by the number of brokers: the average broker's, however unevenly
    # the brokers share them.
    pending: float = metric("pending")

    # Messages from the end of their fetch to the end of the client call that retried
    # or deleted them, averaged over time and divided by the number of brokers.
    unpersisted: float = metric("unpersisted")

    # Mean messages per handler call started in the window. Batch cases only.
    mean_batch_size: float = metric("avg batch", default=math.nan)

    batch_sizes: dict[int, int] = field(default_factory=dict)

    published: float = metric("published", default=math.nan)
    published_per_second: float = metric("pub msg/s", default=math.nan)
    waiting_at_cutoff: float = metric("waiting", default=math.nan)
    unfinished_at_deadline: float = metric("unfinished", default=math.nan)
    drain_ms: float = metric("drain ms", default=math.nan)
    mean_wait_ms: float = metric("pub wait ms", default=math.nan)

    # 99th percentile of the times averaged in mean_wait_ms.
    p99_wait_ms: float = metric("pub p99 ms", default=math.nan)

    def columns(self) -> dict[str, float]:
        return {
            field.metadata["column"]: getattr(self, field.name)
            for field in fields(self)
            if "column" in field.metadata
        }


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
        cohort = self._recording.cohort
        for trace in traces:
            trace.started_at = started_at
        if cohort is not None:
            for message_id, published in zip(message_ids, published_at, strict=True):
                cohort.handler_started(message_id, published, started_at)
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
            if cohort is not None:
                cohort.handler_finished(message_ids, stopped_at)
            else:
                self.finished_at.extend([stopped_at] * len(traces))
                # Redelivered messages finish more than once.
                if len(self.finished_at) >= case.messages:
                    self.all_finished.set()


async def seed_backlog(
    publisher: SqlBroker, case: Case, client_kind: ClientKind, engine: AsyncEngine
) -> None:
    for queue, count in (
        ("benchmark-other", case.other_queue_messages),
        (QUEUE, case.messages),
    ):
        if not case.publish_batch:
            for _ in range(count):
                await publisher.publish(time.perf_counter(), queue=queue)
            continue
        for offset in range(0, count, PUBLISH_CHUNK_SIZE):
            chunk_size = min(PUBLISH_CHUNK_SIZE, count - offset)
            await publisher.publish_batch(
                *[time.perf_counter()] * chunk_size, queue=queue
            )
    if client_kind is ClientKind.REAL and engine.dialect.name == "postgresql":
        # Give the planner the freshly seeded queue distribution before timing fetches.
        async with engine.begin() as connection:
            await connection.exec_driver_sql("ANALYZE benchmark_message")


async def run_case(case: Case, client_kind: ClientKind, url: str) -> Metrics:
    # Handlers that query must not starve their broker's own calls of connections.
    engines = [
        create_async_engine(url, pool_size=case.workers + 5) for _ in range(case.brokers)
    ]
    async with engines[0].begin() as connection:
        await connection.run_sync(METADATA.create_all)
        for table in METADATA.tables.values():
            await connection.execute(delete(table))

    recording = Recording()
    notify = (
        SqlBrokerNotifyConfig(publish=case.notify_publish, listen=case.notify_listen)
        if case.notify
        else None
    )
    fake_listener = FakeListener(case) if case.notify and case.notify_listen else None
    fake_client = FakeClient(case, fake_listener)
    workload = Workload(case, recording)

    async def create_broker(engine: AsyncEngine) -> SqlBroker:
        broker = SqlBroker(
            engine=engine,
            schema=SCHEMA,
            validate_schema_on_start=False,
            notify=notify if client_kind is ClientKind.REAL else None,
            logger=LOGGER,
        )
        await broker.connect()
        config = broker.config.broker_config
        if client_kind is ClientKind.REAL:
            client = config.client
        else:
            client = fake_client
            # Set after connecting, which would create a real listener and require
            # PostgreSQL for it.
            config.notify, config.listener = notify, fake_listener
        config.client = RecordingClient(client, recording)

        subscriber = broker.subscriber(
            queues=[QUEUE],
            max_workers=case.workers,
            ack_policy=case.ack_policy,
            fetch_size=case.fetch_size,
            max_fetch_interval=case.max_fetch_interval,
            min_fetch_interval=case.min_fetch_interval,
            notifications_max_fetch_interval=case.notifications_max_fetch_interval,
            max_not_processed_factor=case.max_not_processed_factor,
            max_not_persisted_factor=case.max_not_persisted_factor,
            max_flush_interval=case.max_flush_interval,
            min_flush_interval=case.min_flush_interval,
            release_stuck_interval=case.release_stuck_interval,
            release_stuck_timeout=case.release_stuck_timeout,
            max_deliveries=case.max_deliveries,
            batch=case.batch,
            batch_max_records=case.batch_max_records,
            retain_in_archive_on_ack=case.retain_in_archive_on_ack,
            retain_in_archive_on_reject=case.retain_in_archive_on_reject,
            _fetch_backoff_seed=case._fetch_backoff_seed,
            _fetch_backoff_factor=case._fetch_backoff_factor,
            _publication_rate_stale_after_factor=(
                case._publication_rate_stale_after_factor
            ),
            _publication_rate_half_life_factor=case._publication_rate_half_life_factor,
            _min_expected_fetch_size=case._min_expected_fetch_size,
            _fetch_interval_headroom_factor=case._fetch_interval_headroom_factor,
            _latency_averaging_window=case._latency_averaging_window,
            _default_refill_threshold_to_worker_count_factor=(
                case._default_refill_threshold_to_worker_count_factor
            ),
            _refill_threshold_margin=case._refill_threshold_margin,
            _min_refill_target_to_threshold_factor=(
                case._min_refill_target_to_threshold_factor
            ),
            _early_capacity_flush_factor=case._early_capacity_flush_factor,
            _max_flushable_count_to_fetch_size_factor=(
                case._max_flushable_count_to_fetch_size_factor
            ),
            _batch_max_accumulation_timeout_factor=(
                case._batch_max_accumulation_timeout_factor
            ),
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
    try:
        if case.arrival_rate:
            window = await run_arrivals(case, client_kind, url, brokers, recording)
        else:
            await seed_backlog(brokers[0], case, client_kind, engines[0])
            await asyncio.gather(*(broker.start() for broker in brokers))
            started_at = time.perf_counter()
            await workload.all_finished.wait()
            finished_at = workload.finished_at
            window = (
                started_at + case.backlog_warmup,
                finished_at[len(finished_at) * 9 // 10],
            )
    finally:
        await asyncio.gather(*(broker.stop() for broker in brokers))
    return summarize(case, recording, *window)


async def run_arrivals(
    case: Case,
    client_kind: ClientKind,
    url: str,
    brokers: list[SqlBroker],
    recording: Recording,
) -> tuple[float, float]:
    publish: Callable[[float, float, float], Awaitable[int]] = (
        await start_publisher_process(case, url)
        if client_kind is ClientKind.REAL
        else functools.partial(publish_arrivals, brokers[0], case)
    )
    await asyncio.gather(*(broker.start() for broker in brokers))
    started_at = time.perf_counter()
    await asyncio.sleep(case.arrivals_delay)
    publishing_at = time.perf_counter()
    window = (
        started_at + case.arrivals_warmup,
        publishing_at + 0.9 * case.duration,
    )
    cohort = ArrivalCohort(*window, deadline=window[1] + case.drain_timeout)
    recording.cohort = cohort
    published = await publish(publishing_at, *window)
    await cohort.drain(published)
    return window


async def start_publisher_process(
    case: Case, url: str
) -> Callable[[float, float, float], Awaitable[int]]:
    """Starts a process for publish_arrivals and returns a function that runs it there.

    Returns once the process has connected, which takes a second or two, so that
    subscribers started after that don't back off on the empty queue meanwhile.
    perf_counter is a system-wide monotonic clock, so the process's publish times
    compare with the subscribers'.
    """
    context = multiprocessing.get_context("spawn")
    connection, child_connection = context.Pipe()
    process = context.Process(
        target=run_publisher_process, args=(case, url, child_connection), daemon=True
    )
    process.start()
    # Leaves the child's end as the only one, so recv raises EOFError if it exits.
    child_connection.close()
    await asyncio.to_thread(connection.recv)

    async def publish(start: float, window_start: float, window_end: float) -> int:
        with connection:
            connection.send((start, window_start, window_end))
            await asyncio.to_thread(process.join)
            if process.exitcode:
                message = f"the publisher process exited with code {process.exitcode}"
                raise RuntimeError(message)
            return connection.recv()

    return publish


def run_publisher_process(case: Case, url: str, connection: Connection) -> None:
    logging.basicConfig(level=logging.WARNING)
    asyncio.run(publish_arrivals_when_asked(case, url, connection))


async def publish_arrivals_when_asked(
    case: Case, url: str, connection: Connection
) -> None:
    broker = SqlBroker(
        engine=create_async_engine(url, pool_size=case.publishers, max_overflow=0),
        schema=SCHEMA,
        validate_schema_on_start=False,
        notify=(
            SqlBrokerNotifyConfig(publish=case.notify_publish, listen=False)
            if case.notify
            else None
        ),
        logger=LOGGER,
    )
    async with broker:
        # Opens the connection that the publishes will use.
        await broker.ping(timeout=None)
        connection.send(None)
        schedule = await asyncio.to_thread(connection.recv)
        connection.send(await publish_arrivals(broker, case, *schedule))


async def publish_arrivals(
    broker: SqlBroker, case: Case, start: float, window_start: float, window_end: float
) -> int:
    until = start + case.duration
    published = 0
    arrivals = arrival_times(case, start=start, until=until)
    next_arrival_at = next(arrivals, until)

    async def publish_due() -> None:
        nonlocal next_arrival_at, published
        while next_arrival_at < until:
            # Claim one arrival before yielding so each publisher gets distinct work.
            scheduled_at = next_arrival_at
            next_arrival_at = next(arrivals, until)
            await asyncio.sleep(scheduled_at - time.perf_counter())
            now = time.perf_counter()
            if now >= until:
                return
            due = 1
            if case.publish_batch:
                while next_arrival_at <= now:
                    due += 1
                    next_arrival_at = next(arrivals, until)
                await broker.publish_batch(*[now] * due, queue=QUEUE)
            else:
                await broker.publish(now, queue=QUEUE)
            if window_start <= now < window_end:
                published += due

    async with create_task_group() as publishers:
        for _ in range(case.publishers):
            publishers.start_soon(publish_due)
    # Sparse arrivals may end before the cutoff. Keep measuring idle polls until then.
    await asyncio.sleep(max(0.0, window_end - time.perf_counter()))
    return published


def arrival_times(case: Case, start: float, until: float = math.inf) -> Iterator[float]:
    """Yields the arrival times of a Poisson process whose rate is redrawn every period.

    Each gap lasts until the rate integrated over it reaches a unit exponential sample,
    which may take several periods.
    """
    source = random.Random(f"{case.seed}:arrivals")
    rate_jitter = jitter(case.arrival_jitter, f"{case.seed}:arrival-rate")
    phases = [(until, case.arrival_rate)]
    if case.burst_rate is not None:
        phases[:0] = [
            (min(until, start + 0.6 * case.duration), case.arrival_rate),
            (min(until, start + 0.9 * case.duration), case.burst_rate),
        ]
    moment = start
    remaining = source.expovariate(1)
    for phase_end, base_rate in phases:
        while moment < phase_end:
            period_end = min(moment + case.arrival_jitter_period, phase_end)
            rate = base_rate * rate_jitter()
            while remaining < rate * (period_end - moment):
                moment += remaining / rate
                yield moment
                remaining = source.expovariate(1)
            remaining -= rate * (period_end - moment)
            moment = period_end


def mean(values: Iterable[float]) -> float:
    """Returns the mean of the values, or NaN if there are none."""
    values = list(values)
    return statistics.fmean(values) if values else math.nan


def summarize(case: Case, recording: Recording, start: float, end: float) -> Metrics:
    # Arrival windows are checked before running, while a backlog's end is known only
    # after it.
    if start >= end:
        message = (
            f"the measurement window would start {start - end:.2f} s after 90% of the "
            "messages finished: lower --backlog-warmup or raise --messages"
        )
        raise ValueError(message)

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

    def per_thousand(calls: list[Call]) -> float:
        return 1000 * len(calls) / processed if processed else math.nan

    metrics = Metrics(
        messages_per_second=processed / (end - start),
        utilization=mean_count(
            (call.started_at, call.started_at + call.latency) for call in handler_calls
        )
        / (case.brokers * case.workers),
        fetches_per_thousand=per_thousand(fetches),
        mean_fetch_size=mean(call.size for call in fetches if call.size),
        mean_fetch_ms=1000 * mean(call.latency for call in fetches),
        flushes_per_thousand=per_thousand(flushes),
        mean_flush_size=mean(call.size for call in flushes),
        mean_flush_ms=1000 * mean(call.latency for call in flushes),
        pending=mean_count((trace.fetched_at, trace.started_at) for trace in traces)
        / case.brokers,
        unpersisted=mean_count((trace.fetched_at, trace.persisted_at) for trace in traces)
        / case.brokers,
    )
    if case.batch:
        sizes = [call.size for call in handler_calls if in_window(call.started_at)]
        metrics.mean_batch_size = mean(sizes)
        metrics.batch_sizes = dict(sorted(collections.Counter(sizes).items()))
    if (cohort := recording.cohort) is not None:
        metrics.published = cohort.published
        metrics.published_per_second = cohort.published / (end - start)
        metrics.waiting_at_cutoff = cohort.published - cohort.started_before_cutoff
        metrics.unfinished_at_deadline = cohort.published - len(cohort.finished)
        if not metrics.unfinished_at_deadline:
            metrics.drain_ms = 1000 * max(0.0, cohort.last_finish - end)
        if cohort.published and len(cohort.waits) == cohort.published:
            waits = sorted(cohort.waits.values())
            metrics.mean_wait_ms = 1000 * statistics.fmean(waits)
            metrics.p99_wait_ms = 1000 * waits[math.ceil(0.99 * len(waits)) - 1]
    return metrics


def format_row(label: str, cells: dict[str, str], label_width: int) -> str:
    return f"{label:<{label_width}}" + "".join(
        f"{cell:>{max(len(column), 6) + 2}}" for column, cell in cells.items()
    )


def format_metric(column: str, value: float) -> str:
    if math.isnan(value):
        return "-"
    if column in {"msg/s", "pub msg/s", "published", "waiting", "unfinished"}:
        return f"{value:,.0f}"
    return f"{value:.0%}" if column == "util" else f"{value:.1f}"


def format_diff(value: float, baseline: float | None) -> str:
    if baseline is None or math.isnan(value) or not baseline:
        return "-"
    return f"{(value - baseline) / baseline:+.1%}"


def summary_columns(cases: Collection[Case]) -> list[str]:
    has_arrivals = any(case.arrival_rate for case in cases)
    columns = ["pub msg/s"] if has_arrivals else []
    columns.extend(("msg/s", "change", "util"))
    if any(case.batch for case in cases):
        columns.append("avg batch")
    columns.extend(("fetch/1k", "avg fetch", "fetch ms", "pending"))
    columns.extend(("flush/1k", "avg flush", "flush ms", "unpersisted"))
    if has_arrivals:
        columns.extend(("waiting", "unfinished", "drain ms", "pub p99 ms"))
    return columns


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

    def save(self, name: str, case: Case, result: Metrics) -> None:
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
                for column, value in result.columns().items()
            },
            **({"batch_sizes": result.batch_sizes} if case.batch else {}),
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
    *,
    verbose: bool = False,
) -> None:
    label_width = max(map(len, cases)) + 2
    columns = summary_columns(cases.values())
    all_metrics: dict[str, dict[str, float]] = {}
    baselines: dict[str, dict[str, Any] | None] = {}
    for index, (name, case) in enumerate(cases.items()):
        result = await run_case(case, client_kind, url)
        metrics = result.columns()
        baseline = results.baseline(name, case, compare)
        results.save(name, case, result)
        cells = {
            column: format_metric(column, value) for column, value in metrics.items()
        }
        if verbose:
            all_metrics[name] = metrics
            baselines[name] = baseline
        else:
            cells["change"] = format_diff(
                result.messages_per_second,
                baseline["metrics"].get("msg/s") if baseline else None,
            )
            cells = {column: cells[column] for column in columns}
        if index == 0:
            print(format_row("case", {column: column for column in cells}, label_width))
        print(format_row(name, cells, label_width), flush=True)
        if verbose and case.batch:
            print("  batch size -> handler calls", result.batch_sizes, flush=True)

    if not verbose:
        return
    print()
    if not any(baselines.values()):
        print("No earlier results to compare with.")
        return
    diff_header = {column: column for column in metrics}
    print(format_row("diff", diff_header, label_width) + "  vs")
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
    verbose: Annotated[
        bool,
        typer.Option(
            "--verbose", help="Show all metrics, batch histograms and comparisons."
        ),
    ] = False,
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
    for name, case in list(selected_cases.items()):
        if case.publishers < 1:
            message = "must be at least one"
            raise typer.BadParameter(message, param_hint="--publishers")
        if not math.isfinite(case.drain_timeout) or case.drain_timeout < 0:
            message = "must be finite and nonnegative"
            raise typer.BadParameter(message, param_hint="--drain-timeout")
        if not math.isfinite(case.arrival_rate) or case.arrival_rate < 0:
            message = "must be finite and nonnegative"
            raise typer.BadParameter(message, param_hint="--arrival-rate")
        if case.arrival_rate and (
            not math.isfinite(case.arrival_jitter_period)
            or case.arrival_jitter_period <= 0
        ):
            message = "must be finite and positive"
            raise typer.BadParameter(message, param_hint="--arrival-jitter-period")
        if case.burst_rate is not None and (
            not math.isfinite(case.burst_rate) or case.burst_rate <= 0
        ):
            message = "must be finite and positive"
            raise typer.BadParameter(message, param_hint="--burst-rate")
        if case.other_queue_messages < 0:
            message = "must be nonnegative"
            raise typer.BadParameter(message, param_hint="--other-queue-messages")
        if (
            not case.arrival_rate
            and case.other_queue_messages
            and client is ClientKind.FAKE
        ):
            if not cases and "other_queue_messages" not in overrides:
                print(f"Skipping {name} (requires --client real).")
                del selected_cases[name]
                continue
            message = "an unsubscribed backlog requires --client real"
            raise typer.BadParameter(message, param_hint=name)
        publishing_end = case.arrivals_delay + 0.9 * case.duration
        if case.arrival_rate and not (
            case.arrivals_delay <= case.arrivals_warmup < publishing_end
        ):
            message = (
                f"{name} would start measuring at {case.arrivals_warmup} s, outside "
                f"its arrivals from {case.arrivals_delay} s to 90% of the duration at "
                f"{publishing_end:g} s"
            )
            raise typer.BadParameter(message, param_hint="--arrivals-warmup")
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
        asyncio.run(
            run_cases(selected_cases, client, url, store, compare, verbose=verbose)
        )


def option_declaration(case_field: Field[Any]) -> str:
    name = case_field.name.strip("_").replace("_", "-")
    # A flag alone could only override its field with True.
    return f"--{name}/--no-{name}" if case_field.type is bool else f"--{name}"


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
                        option_declaration(field), rich_help_panel="Case overrides"
                    ),
                ],
            )
            for field in fields(Case)
        ),
    ]
)


if __name__ == "__main__":
    cli()
