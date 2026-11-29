import time
from typing import Any

import pytest

from faststream_sqlbroker.sqlbroker.subscriber.usecase import (
    _MAX_SCHEDULED_NOTIFICATIONS,
    SqlBrokerSubscriber,
)

FETCH_LATENCY = 0.005


def make_scheduler(**kwargs: Any) -> SqlBrokerSubscriber.FetchScheduler:
    return SqlBrokerSubscriber.FetchScheduler(**{
        "min_interval": 0,
        "max_interval": 1,
        "backoff_seed": 0.01,
        "backoff_factor": 2,
        "stale_after_factor": 4,
        "half_life_factor": 1,
        "min_expected_fetch_size": 1,
        "fetch_interval_headroom_factor": 1.5,
        **kwargs,
    })


def fetch(
    scheduler: SqlBrokerSubscriber.FetchScheduler,
    started_at: float,
    received_count: int,
    requested_count: int = 10,
) -> float:
    completed_at = started_at + FETCH_LATENCY
    scheduler.log_fetch_start(started_at=started_at)
    scheduler.log_fetch(
        received_count=received_count,
        requested_count=requested_count,
        completed_at=completed_at,
    )
    return completed_at


def start_listening(scheduler: SqlBrokerSubscriber.FetchScheduler) -> float:
    scheduler.log_listener_health(healthy=True, changed_at=0)
    return fetch(scheduler, started_at=0, received_count=1)


def test_first_partial_poll_uses_min_interval_without_rate_estimate() -> None:
    scheduler = make_scheduler(min_interval=0.05)
    assert scheduler.next_fetch_at == 0

    completed_at = fetch(scheduler, started_at=0, received_count=1)
    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.05)


@pytest.mark.parametrize(
    ("received_count", "expected_interval"),
    ((1, 1), (6, 0.5), (16, 0.25)),
    ids=("maximum", "rate-derived", "minimum"),
)
def test_partial_poll_uses_bounded_rate_interval_until_a_full_poll(
    received_count: int, expected_interval: float
) -> None:
    scheduler = make_scheduler(min_interval=0.25, min_expected_fetch_size=2)
    fetch(scheduler, started_at=0, received_count=0)

    completed_at = fetch(
        scheduler, started_at=1, received_count=received_count, requested_count=20
    )
    assert scheduler.next_fetch_at == pytest.approx(completed_at + expected_interval)

    completed_at = fetch(scheduler, started_at=scheduler.next_fetch_at, received_count=10)
    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.25)


@pytest.mark.parametrize("received_count", (1, 10), ids=("partial", "full"))
def test_empty_poll_backoff_is_capped_and_restarts_after_a_nonempty_poll(
    received_count: int,
) -> None:
    scheduler = make_scheduler(min_interval=None, backoff_seed=0.25)
    for interval in (0.25, 0.5, 1, 1):
        completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=0)
        assert scheduler.next_fetch_at == pytest.approx(completed_at + interval)

    fetch(scheduler, scheduler.next_fetch_at, received_count=received_count)
    completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=0)
    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.25)


def test_notification_during_empty_poll_makes_next_fetch_due_at_its_completion() -> None:
    scheduler = make_scheduler()
    scheduler.log_fetch_start(started_at=10)
    scheduler.log_notification(received_at=10 + FETCH_LATENCY / 2)
    scheduler.log_fetch(received_count=0, requested_count=10, completed_at=10.005)

    assert scheduler.next_fetch_at == pytest.approx(10.005)


def test_empty_notified_fetches_grow_reaction_delay_until_message_is_received() -> None:
    scheduler = make_scheduler(notifications_max_interval=30)
    completed_at = start_listening(scheduler)

    for reaction_delay in (0, 0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.64, 1, 1):
        scheduler.log_notification(received_at=completed_at)
        assert scheduler.next_fetch_at == pytest.approx(completed_at + reaction_delay)
        completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=0)

    scheduler.log_notification(received_at=completed_at)
    completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=1)
    scheduler.log_notification(received_at=completed_at)
    assert scheduler.next_fetch_at == pytest.approx(completed_at)


def test_empty_polls_leave_reaction_delay_unchanged() -> None:
    scheduler = make_scheduler(notifications_max_interval=30)
    completed_at = start_listening(scheduler)
    for _ in range(2):
        scheduler.log_notification(received_at=completed_at)
        completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=0)

    assert scheduler.next_fetch_at == pytest.approx(completed_at + 30)
    completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=0)

    scheduler.log_notification(received_at=completed_at)
    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.02)


@pytest.mark.parametrize(
    ("received_count", "interval"),
    ((10, 0.05), (4, 30), (0, 30)),
    ids=("full", "partial", "empty"),
)
def test_healthy_listener_replaces_poll_schedule(
    received_count: int, interval: float
) -> None:
    scheduler = make_scheduler(min_interval=0.05, notifications_max_interval=30)
    completed_at = start_listening(scheduler)

    completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count)

    assert scheduler.next_fetch_at == pytest.approx(completed_at + interval)


def test_listener_health_change_restarts_poll_backoff_from_seed() -> None:
    scheduler = make_scheduler()
    scheduler.log_listener_health(healthy=True, changed_at=0)
    for _ in range(3):
        completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=0)
    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.04)

    scheduler.log_listener_health(healthy=False, changed_at=completed_at)
    assert scheduler.next_fetch_at == pytest.approx(completed_at)
    completed_at = fetch(scheduler, scheduler.next_fetch_at, received_count=0)

    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.01)


def test_notifications_below_min_expected_fetch_size_wait_for_next_poll() -> None:
    scheduler = make_scheduler(
        min_interval=0.05, min_expected_fetch_size=5, notifications_max_interval=30
    )
    completed_at = start_listening(scheduler)

    for received_at in (0.1, 0.2, 0.3, 0.4):
        scheduler.log_notification(received_at=received_at)
        assert scheduler.next_fetch_at == pytest.approx(completed_at + 30)

    scheduler.log_notification(received_at=0.5)
    assert scheduler.next_fetch_at == pytest.approx(0.5)


def test_notification_for_min_expected_fetch_size_messages_reaches_gate() -> None:
    scheduler = make_scheduler(
        min_interval=0.05, min_expected_fetch_size=5, notifications_max_interval=30
    )
    completed_at = start_listening(scheduler)

    scheduler.log_notification(message_count=5, received_at=completed_at)

    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.05)


def test_messages_notified_during_fetch_count_toward_next_fetch() -> None:
    scheduler = make_scheduler(min_expected_fetch_size=2, notifications_max_interval=30)
    start_listening(scheduler)
    scheduler.log_notification(message_count=2, received_at=1)

    scheduler.log_fetch_start(started_at=1)
    scheduler.log_notification(received_at=1 + FETCH_LATENCY / 2)
    scheduler.log_fetch(received_count=2, requested_count=10, completed_at=1.005)
    assert scheduler.next_fetch_at == pytest.approx(31.005)

    scheduler.log_notification(received_at=1.5)
    assert scheduler.next_fetch_at == pytest.approx(1.5)


@pytest.mark.parametrize("min_expected_fetch_size", (1, 5))
@pytest.mark.parametrize("healthy", (True, False))
def test_health_change_during_fetch_makes_next_fetch_due_at_its_completion(
    min_expected_fetch_size: int, healthy: bool
) -> None:
    scheduler = make_scheduler(
        min_expected_fetch_size=min_expected_fetch_size, notifications_max_interval=30
    )
    if not healthy:
        start_listening(scheduler)

    scheduler.log_fetch_start(started_at=10)
    scheduler.log_listener_health(healthy=healthy, changed_at=10 + FETCH_LATENCY / 2)
    scheduler.log_fetch(received_count=0, requested_count=10, completed_at=10.005)

    assert scheduler.next_fetch_at == pytest.approx(10.005)


def test_notification_not_yet_due_makes_next_fetch_due_at_due_time() -> None:
    scheduler = make_scheduler(notifications_max_interval=30)
    completed_at = start_listening(scheduler)

    scheduler.log_notification(due_at=completed_at + 0.5, received_at=completed_at)

    assert scheduler.next_fetch_at == pytest.approx(completed_at + 0.5)


@pytest.mark.parametrize(
    ("due_at", "next_fetch_at"),
    ((1, 31.005), (1.002, 1.005), (1.005, 1.005), (2, 2)),
    ids=("at-start", "during-fetch", "at-completion", "after-completion"),
)
def test_fetch_covers_only_notifications_due_by_its_start(
    due_at: float, next_fetch_at: float
) -> None:
    scheduler = make_scheduler(min_expected_fetch_size=2, notifications_max_interval=30)
    completed_at = start_listening(scheduler)
    scheduler.log_notification(message_count=2, due_at=due_at, received_at=completed_at)
    scheduler.log_notification(message_count=2, received_at=0.99)

    fetch(scheduler, started_at=1, received_count=1)

    assert scheduler.next_fetch_at == pytest.approx(next_fetch_at)


def test_full_notification_heap_reuses_slots_as_soon_as_notifications_are_due() -> None:
    scheduler = make_scheduler(notifications_max_interval=30)
    completed_at = start_listening(scheduler)
    scheduler.log_notifications(
        [(1, 1)] * _MAX_SCHEDULED_NOTIFICATIONS, received_at=completed_at
    )
    scheduler.log_notification(due_at=3, received_at=0.5)
    assert scheduler.next_fetch_at == pytest.approx(1)

    scheduler.log_notification(due_at=0.4, received_at=0.5)
    assert scheduler.next_fetch_at == pytest.approx(0.5)
    fetch(scheduler, started_at=0.5, received_count=1)
    assert scheduler.next_fetch_at == pytest.approx(1)

    scheduler.log_notification(due_at=2, received_at=1)
    fetch(scheduler, started_at=1, received_count=1)
    assert scheduler.next_fetch_at == pytest.approx(2)

    completed_at = fetch(scheduler, started_at=2, received_count=1)
    assert scheduler.next_fetch_at == pytest.approx(completed_at + 30)


def test_future_notifications_keep_the_earlier_poll_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 1.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    scheduler = make_scheduler(min_expected_fetch_size=3, notifications_max_interval=30)
    scheduler.log_listener_health(healthy=True)
    scheduler.log_fetch_start()
    scheduler.log_fetch(received_count=1, requested_count=10)

    scheduler.log_notifications([(35, 2), (34, 1)])
    assert scheduler.next_fetch_at == pytest.approx(31)

    now = 31.0
    scheduler.log_fetch_start()
    scheduler.log_fetch(received_count=0, requested_count=10)
    assert scheduler.next_fetch_at == pytest.approx(35)

    now = 35.0
    scheduler.log_fetch_start()
    scheduler.log_fetch(received_count=3, requested_count=10)
    assert scheduler.next_fetch_at == pytest.approx(65)


def test_notifications_due_later_add_up_to_min_expected_fetch_size() -> None:
    scheduler = make_scheduler(min_expected_fetch_size=3, notifications_max_interval=30)
    completed_at = start_listening(scheduler)

    scheduler.log_notification(received_at=0.1)
    scheduler.log_notification(due_at=0.6, received_at=0.1)
    assert scheduler.next_fetch_at == pytest.approx(completed_at + 30)

    scheduler.log_notification(due_at=0.3, received_at=0.1)
    assert scheduler.next_fetch_at == pytest.approx(0.6)

    scheduler.log_notification(due_at=0.2, received_at=0.1)
    assert scheduler.next_fetch_at == pytest.approx(0.3)
