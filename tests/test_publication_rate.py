import pytest

from faststream_sqlbroker.sqlbroker.subscriber.usecase import SqlBrokerSubscriber


def test_initial_backlog_is_excluded() -> None:
    estimator = SqlBrokerSubscriber.PublicationRateEstimator(stale_after=10, half_life=2)

    estimator.log_fetch(received_count=10, requested_count=10, completed_at=0)
    estimator.log_fetch(received_count=10, requested_count=10, completed_at=1)
    estimator.log_fetch(received_count=5, requested_count=10, completed_at=2)
    assert estimator.estimate(now=2) is None

    estimator.log_fetch(received_count=8, requested_count=10, completed_at=4)
    assert estimator.estimate(now=4) == pytest.approx(4)


@pytest.mark.parametrize("half_life", (0.25, 1, 4))
def test_empty_fetches_halve_rate_each_half_life(half_life: float) -> None:
    estimator = SqlBrokerSubscriber.PublicationRateEstimator(
        stale_after=20, half_life=half_life
    )
    estimator.log_fetch(received_count=0, requested_count=10, completed_at=0)
    estimator.log_fetch(received_count=8, requested_count=10, completed_at=1)

    estimator.log_fetch(received_count=0, requested_count=10, completed_at=1 + half_life)
    assert estimator.estimate(now=1 + half_life) == pytest.approx(4)

    estimator.log_fetch(received_count=0, requested_count=10, completed_at=1 + 2 * half_life)
    assert estimator.estimate(now=1 + 2 * half_life) == pytest.approx(2)


@pytest.mark.parametrize("intervals", ((8,), (2, 2, 4), (1,) * 8))
def test_response_to_rate_change_is_independent_of_poll_frequency(
    intervals: tuple[int, ...],
) -> None:
    estimator = SqlBrokerSubscriber.PublicationRateEstimator(stale_after=20, half_life=4)
    estimator.log_fetch(received_count=0, requested_count=1000, completed_at=0)
    estimator.log_fetch(received_count=16, requested_count=1000, completed_at=1)

    completed_at = 1
    for elapsed in intervals:
        completed_at += elapsed
        estimator.log_fetch(received_count=24 * elapsed, requested_count=1000, completed_at=completed_at)

    assert estimator.estimate(now=9) == pytest.approx(22)


def test_full_fetches_are_accumulated_until_backlog_is_drained() -> None:
    estimator = SqlBrokerSubscriber.PublicationRateEstimator(stale_after=20, half_life=4)
    estimator.log_fetch(received_count=0, requested_count=10, completed_at=0)
    estimator.log_fetch(received_count=4, requested_count=10, completed_at=1)

    estimator.log_fetch(received_count=10, requested_count=10, completed_at=2)
    estimator.log_fetch(received_count=10, requested_count=10, completed_at=3)
    assert estimator.estimate(now=3) == pytest.approx(4)

    estimator.log_fetch(received_count=4, requested_count=10, completed_at=5)
    assert estimator.estimate(now=5) == pytest.approx(5)


def test_estimate_does_not_treat_missing_observations_as_empty_fetches() -> None:
    estimator = SqlBrokerSubscriber.PublicationRateEstimator(stale_after=4, half_life=1)
    estimator.log_fetch(received_count=0, requested_count=10, completed_at=0)
    estimator.log_fetch(received_count=8, requested_count=10, completed_at=1)

    assert estimator.estimate(now=5) == pytest.approx(8)
    assert estimator.estimate(now=5.1) is None


def test_stale_observation_discards_old_rate_and_pending_arrivals() -> None:
    estimator = SqlBrokerSubscriber.PublicationRateEstimator(stale_after=4, half_life=1)
    estimator.log_fetch(received_count=0, requested_count=10, completed_at=0)
    estimator.log_fetch(received_count=8, requested_count=10, completed_at=1)
    estimator.log_fetch(received_count=10, requested_count=10, completed_at=2)

    estimator.log_fetch(received_count=2, requested_count=10, completed_at=6)
    assert estimator.estimate(now=6) is None

    estimator.log_fetch(received_count=4, requested_count=10, completed_at=7)
    assert estimator.estimate(now=7) == pytest.approx(4)


def test_same_timestamp_preserves_arrivals_for_next_observation() -> None:
    estimator = SqlBrokerSubscriber.PublicationRateEstimator(stale_after=10, half_life=2)
    estimator.log_fetch(received_count=0, requested_count=10, completed_at=0)
    estimator.log_fetch(received_count=3, requested_count=10, completed_at=0)
    assert estimator.estimate(now=0) is None

    estimator.log_fetch(received_count=5, requested_count=10, completed_at=1)
    assert estimator.estimate(now=1) == pytest.approx(8)


def test_fetch_schedule_uses_smoothed_publication_rate() -> None:
    schedule = SqlBrokerSubscriber.FetchScheduler(
        min_interval=0,
        max_interval=1,
        backoff_seed=0.01,
        backoff_factor=2,
        stale_after_factor=4,
        half_life_factor=1,
        min_expected_fetch_size=1,
        fetch_interval_headroom_factor=1,
    )
    schedule.log_fetch(received_count=0, requested_count=100, completed_at=0)
    schedule.log_fetch(received_count=10, requested_count=100, completed_at=1)
    assert schedule.next_fetch_at == pytest.approx(1.1)

    schedule.log_fetch(received_count=30, requested_count=100, completed_at=2)
    assert schedule.next_fetch_at == pytest.approx(2.05)
