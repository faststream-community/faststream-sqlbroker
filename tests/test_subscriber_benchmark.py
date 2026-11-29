from __future__ import annotations

import asyncio
import math
import time

import pytest

from benchmarks.subscriber import ArrivalCohort, Call, Case, Recording, Trace, summarize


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
