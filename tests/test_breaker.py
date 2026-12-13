from __future__ import annotations

from tollgate.breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker

from .conftest import FakeClock


def make(clock: FakeClock) -> CircuitBreaker:
    return CircuitBreaker(failure_threshold=3, reset_timeout_s=10.0, clock=clock)


def test_opens_after_threshold_failures_in_a_row():
    breaker = make(FakeClock())
    for _ in range(2):
        breaker.record_failure()
    assert breaker.state == CLOSED and breaker.allow()
    breaker.record_failure()
    assert breaker.state == OPEN and not breaker.allow()


def test_success_resets_the_count():
    breaker = make(FakeClock())
    breaker.record_failure()
    breaker.record_failure()
    breaker.record_success()
    breaker.record_failure()
    breaker.record_failure()
    assert breaker.state == CLOSED  # never 3 in a row


def open_breaker(clock: FakeClock) -> CircuitBreaker:
    breaker = make(clock)
    for _ in range(3):
        breaker.record_failure()
    return breaker


def test_half_open_allows_exactly_one_trial_after_timeout():
    clock = FakeClock()
    breaker = open_breaker(clock)
    clock.now += 9.9
    assert not breaker.allow()
    clock.now += 0.1
    assert breaker.allow()          # the trial
    assert breaker.state == HALF_OPEN
    assert not breaker.allow()      # everyone else still skips it


def test_trial_success_closes():
    clock = FakeClock()
    breaker = open_breaker(clock)
    clock.now += 10
    breaker.allow()
    breaker.record_success()
    assert breaker.state == CLOSED and breaker.allow()


def test_trial_failure_opens_again_for_a_full_period():
    clock = FakeClock()
    breaker = open_breaker(clock)
    clock.now += 10
    breaker.allow()
    breaker.record_failure()
    assert breaker.state == OPEN
    clock.now += 9.9
    assert not breaker.allow()
    clock.now += 0.1
    assert breaker.allow()


def test_trial_that_never_reports_does_not_block_forever():
    clock = FakeClock()
    breaker = open_breaker(clock)
    clock.now += 10
    assert breaker.allow()          # trial starts, then its caller vanishes
    clock.now += 10
    assert breaker.allow()          # a new trial is allowed


def test_late_failure_while_open_does_not_extend_it():
    clock = FakeClock()
    breaker = open_breaker(clock)
    clock.now += 5
    breaker.record_failure()        # a call that started before it opened
    clock.now += 5
    assert breaker.allow()          # still 10 s from when it opened
