"""A circuit breaker for one upstream replica.

CLOSED     normal: calls go through; count failures in a row.
OPEN       after `failure_threshold` failures in a row: skip this replica, so
           callers fail over at once instead of waiting for its timeout.
HALF_OPEN  once `reset_timeout_s` has passed: let one trial call through.
           Success closes the breaker; failure opens it again.

State is kept in each gateway instance's memory: every instance judges a
replica's health from its own calls, as proxies like Envoy do.
"""

from __future__ import annotations

from typing import Callable

CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"

Clock = Callable[[], float]  # seconds; injectable so tests can move time


class CircuitBreaker:
    def __init__(self, failure_threshold: int, reset_timeout_s: float, clock: Clock):
        self.failure_threshold = failure_threshold
        self.reset_timeout_s = reset_timeout_s
        self._clock = clock
        self.state = CLOSED
        self.failures = 0     # failures in a row, while CLOSED
        self.opened_at = 0.0  # when it opened, or when the last trial started

    def allow(self) -> bool:
        """May a call go to this replica now?"""
        if self.state == CLOSED:
            return True
        now = self._clock()
        if now - self.opened_at >= self.reset_timeout_s:
            # One trial per reset period. Restarting the timer here also means a
            # trial that never reports back can't leave the breaker stuck.
            self.state = HALF_OPEN
            self.opened_at = now
            return True
        return False

    def record_success(self) -> None:
        self.state = CLOSED
        self.failures = 0

    def record_failure(self) -> None:
        if self.state == HALF_OPEN:  # the trial failed
            self._open()
            return
        if self.state == OPEN:  # a call that started before it opened: already counted
            return
        self.failures += 1
        if self.failures >= self.failure_threshold:
            self._open()

    def _open(self) -> None:
        self.state = OPEN
        self.opened_at = self._clock()
        self.failures = 0
