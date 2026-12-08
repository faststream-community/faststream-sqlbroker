from __future__ import annotations

import asyncio
import math
import time
from dataclasses import replace
from types import SimpleNamespace
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, MagicMock

import pytest

from benchmarks import subscriber
from benchmarks.subscriber import ArrivalCohort, Call, Case, Recording, Trace, summarize
from faststream_sqlbroker import SqlBroker

if TYPE_CHECKING:
    from pathlib import Path


def test_latency_follows_published_messages_through_drain() -> None:
    cohort = ArrivalCohort(start=10, end=20, deadline=30, published=2)
    cohort.handler_started(1, 9, 11)
    cohort.handler_started(2, 10, 15)
    cohort.handler_finished([1, 2], 16)
    cohort.handler_started(3, 19, 25)
    cohort.handler_started(4, 20, 26)
    cohort.handler_finished([3, 4], 27)
    cohort.handler_started(3, 19, 28)
    cohort.handler_finished([3], 29)

    recording = Recording(
        cohort=cohort,
        traces={
            1: Trace(fetched_at=10, started_at=11, finished_at=16),
            2: Trace(fetched_at=10, started_at=15, finished_at=16),
            3: Trace(fetched_at=22, started_at=25, finished_at=27),
        },
        handler_calls=[Call(15, 1, 2), Call(20, 2, 5)],
    )
    metrics = summarize(Case(batch=True), recording, 10, 20)
    assert metrics.messages_per_second == 0.2
    assert metrics.published_per_second == 0.2
    assert metrics.batch_sizes == {2: 1}
    assert metrics.waiting_at_cutoff == 1
    assert metrics.unfinished_at_deadline == 0
    assert metrics.mean_wait_ms == 5500
    assert metrics.p99_wait_ms == 6000
    assert metrics.drain_ms == 7000


@pytest.mark.asyncio()
async def test_drain_deadline_excludes_late_handlers_and_unfetched_messages() -> None:
    cutoff = time.perf_counter() - 1
    cohort = ArrivalCohort(start=cutoff - 5, end=cutoff, deadline=cutoff)
    cohort.handler_started(1, cutoff - 4, cutoff - 2)
    cohort.handler_finished([1], cutoff + 1)
    cohort.handler_started(2, cutoff - 3, cutoff + 1)
    await cohort.drain(published=3)
    metrics = summarize(Case(), Recording(cohort=cohort), cohort.start, cutoff)
    assert metrics.waiting_at_cutoff == 2
    assert metrics.unfinished_at_deadline == 3
    assert math.isnan(metrics.drain_ms)
    assert math.isnan(metrics.p99_wait_ms)
    assert math.isnan(metrics.mean_wait_ms)


@pytest.mark.asyncio()
async def test_drain_wakes_on_last_unique_completion() -> None:
    now = time.perf_counter()
    cohort = ArrivalCohort(start=now - 5, end=now, deadline=now + 10)
    cohort.handler_started(1, now - 1, now)
    drain = asyncio.create_task(cohort.drain(published=1))
    await asyncio.sleep(0)
    assert not drain.done()
    cohort.handler_finished([1], time.perf_counter())
    await asyncio.wait_for(drain, 1)


@pytest.mark.asyncio()
@pytest.mark.parametrize("publish_batch", (False, True))
async def test_publishers_share_arrivals_and_respect_publish_mode(
    monkeypatch: pytest.MonkeyPatch, publish_batch: bool
) -> None:
    monkeypatch.setattr(subscriber, "time", SimpleNamespace(perf_counter=lambda: 10.0))
    monkeypatch.setattr(
        subscriber, "arrival_times", lambda *args, **kwargs: iter([9.0] * 8)
    )
    broker = MagicMock(spec=SqlBroker)
    active = peak = 0

    async def send(*messages: float, queue: str) -> None:
        nonlocal active, peak
        assert queue == subscriber.QUEUE
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0)
        active -= 1

    broker.publish.side_effect = broker.publish_batch.side_effect = send
    case = Case(publishers=3, batch=True)
    if publish_batch:
        case.publish_batch = True
    published = await subscriber.publish_arrivals(broker, case, 9.0, 9.0, 10.001)
    assert published == 8
    assert peak == case.publishers
    if publish_batch:
        broker.publish.assert_not_awaited()
        sizes = [len(call.args) for call in broker.publish_batch.await_args_list]
        assert sum(sizes) == 8
        assert max(sizes) > 1
    else:
        broker.publish_batch.assert_not_awaited()
        assert [call.args for call in broker.publish.await_args_list] == [(10.0,)] * 8


@pytest.mark.asyncio()
async def test_backlog_seeds_individual_messages_by_default() -> None:
    broker = MagicMock(spec=SqlBroker)
    await subscriber.seed_backlog(
        broker,
        Case(messages=3, other_queue_messages=2),
        subscriber.ClientKind.FAKE,
        MagicMock(),
    )
    broker.publish_batch.assert_not_awaited()
    assert [call.kwargs["queue"] for call in broker.publish.await_args_list] == [
        "benchmark-other",
        "benchmark-other",
        subscriber.QUEUE,
        subscriber.QUEUE,
        subscriber.QUEUE,
    ]


@pytest.mark.asyncio()
@pytest.mark.parametrize("arrival_rate", (0, 100))
async def test_summary_prints_each_case_in_one_row_and_saves_full_results(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    arrival_rate: int,
) -> None:
    name = "arrivals-concurrent-publishers-notify"
    case = Case(batch=True, arrival_rate=arrival_rate)
    metrics = summarize(case, Recording(), 0, 1)
    metrics = replace(metrics, messages_per_second=125, batch_sizes={5: 25})
    path = tmp_path / "results.json"
    subscriber.Results(path, "before", {}).save(
        name, case, replace(metrics, messages_per_second=100)
    )
    results = subscriber.Results(path, "after", {})
    backlog = Case()

    async def run_case(
        current: Case, client: subscriber.ClientKind, url: str
    ) -> subscriber.Metrics:
        if current is backlog:
            return summarize(backlog, Recording(), 0, 1)
        header, first_row = capsys.readouterr().out.splitlines()
        assert header.startswith("case ")
        assert "avg batch" in header
        assert ("pub msg/s" in header) == bool(arrival_rate)
        assert ("pub p99 ms" in header) == bool(arrival_rate)
        assert "fetch/1k" in header
        assert "flush/1k" in header
        assert first_row.split()[:2] == (
            ["backlog", "-"] if arrival_rate else ["backlog", "0"]
        )
        return metrics

    monkeypatch.setattr(subscriber, "run_case", run_case)
    await subscriber.run_cases(
        {"backlog": backlog, name: case}, subscriber.ClientKind.FAKE, "", results, None
    )

    (second_row,) = capsys.readouterr().out.splitlines()
    assert second_row.split()[0] == name
    assert "125  +25.0%" in second_row
    saved = subscriber.Results(path, "next", {}).baseline(name, case, "after")
    assert saved is not None
    assert saved["metrics"]["fetch/1k"] is None
    assert saved["batch_sizes"] == {"5": 25}

    monkeypatch.setattr(subscriber, "run_case", AsyncMock(return_value=metrics))
    await subscriber.run_cases(
        {name: case}, subscriber.ClientKind.FAKE, "", results, "before", verbose=True
    )
    detailed = capsys.readouterr().out
    assert "fetch/1k" in detailed
    assert "batch size -> handler calls {5: 25}" in detailed
    assert "+25.0%" in detailed
