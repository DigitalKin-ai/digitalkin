"""``CircuitBreaker`` against a reference model, over generated call histories.

The model below is written from the documented state machine (``grpc_servers/utils/circuit_breaker.py``,
``docs/architecture.md`` "Circuit breakers"), not from the code:

- CLOSED: every call passes; ``fail_max`` *consecutive* failures open the circuit, a success ends the streak.
- OPEN: every call fails fast until ``reset_timeout`` seconds have passed since the circuit opened.
- HALF_OPEN: one probe passes, the others fail fast while it is in flight; its success closes the circuit,
  its failure opens it for a full ``reset_timeout`` again, an abandoned probe frees the slot for the next.

Hypothesis drives both with the same history (calls that succeed, fail, stay in flight or are abandoned, and a
clock that lands before, on and after the timeout) and every step compares what a caller can observe: the
state, whether the call is let through, and the wait the refusal announces.
"""

from __future__ import annotations

import re
import types
from unittest import mock

import pytest
from hypothesis import settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

from digitalkin.grpc_servers.exceptions import CircuitOpenError
from digitalkin.grpc_servers.utils import circuit_breaker
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.circuit_breaker import CBState

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.property, pytest.mark.timeout(120)]


class BreakerHistory(RuleBasedStateMachine):
    """One breaker and its model, fed the same calls on the same clock."""

    def __init__(self) -> None:
        super().__init__()
        self.now = 5000.0
        self._clock = mock.patch.object(circuit_breaker, "time", types.SimpleNamespace(monotonic=lambda: self.now))
        self._clock.start()
        self.fail_max = 1
        self.reset_timeout = 1.0
        self.breaker = CircuitBreaker("modelled", 1, 1.0)
        # The model: a streak of failures while closed, the instant the circuit opened, a probe in flight.
        self.streak = 0
        self.opened_at: float | None = None
        self.half_open = False
        self.probe_in_flight = False

    def teardown(self) -> None:
        self._clock.stop()

    @initialize(fail_max=st.integers(min_value=1, max_value=4), reset_timeout=st.sampled_from([0.5, 30.0]))
    def configure(self, fail_max: int, reset_timeout: float) -> None:
        self.fail_max, self.reset_timeout = fail_max, reset_timeout
        self.breaker = CircuitBreaker("modelled", fail_max, reset_timeout)

    def expected_state(self) -> CBState:
        if self.opened_at is None:
            return CBState.CLOSED
        if self.half_open or self.now - self.opened_at >= self.reset_timeout:
            return CBState.HALF_OPEN
        return CBState.OPEN

    def _admit(self) -> bool:
        """One call asks to go through: compare the breaker's answer with the model's.

        Returns:
            Whether the call was let through.
        """
        expected = self.expected_state()
        refusal: str | None = None
        try:
            self.breaker.check()
        except CircuitOpenError as error:
            refusal = str(error)
        if refusal is not None:
            if expected == CBState.OPEN:
                assert self.opened_at is not None
                announced = re.fullmatch(r"Circuit open for modelled, retry after (\d+\.\d)s", refusal)
                assert announced is not None, refusal
                remaining = self.reset_timeout - (self.now - self.opened_at)
                assert abs(float(announced.group(1)) - remaining) <= 0.05 + 1e-9
            else:
                assert expected == CBState.HALF_OPEN, f"a call was refused while the circuit should be {expected}"
                assert self.probe_in_flight, "the probe was refused although no other probe is in flight"
                assert refusal == "Circuit half-open for modelled, probe in progress"
            return False
        assert expected != CBState.OPEN, "a call went through an open circuit"
        assert not (expected == CBState.HALF_OPEN and self.probe_in_flight), "a second probe went through"
        if expected == CBState.HALF_OPEN:
            self.half_open = True
        return True

    def _succeed(self) -> None:
        self.breaker.record_success()
        self.streak, self.opened_at, self.half_open, self.probe_in_flight = 0, None, False, False

    def _fail(self) -> None:
        self.breaker.record_failure()
        if self.half_open:
            self.opened_at, self.half_open, self.probe_in_flight = self.now, False, False
            return
        self.streak += 1
        if self.streak >= self.fail_max:
            self.opened_at = self.now

    @rule(seconds=st.sampled_from([0.0, 0.1, 0.25, 0.5, 15.0, 29.9, 30.0, 45.0]))
    def time_passes(self, seconds: float) -> None:
        self.now += seconds

    @precondition(lambda self: not self.probe_in_flight)
    @rule(outcome=st.sampled_from(["success", "failure", "failure", "abandoned", "in_flight"]))
    def call(self, outcome: str) -> None:
        if not self._admit():
            return
        if outcome == "success":
            self._succeed()
        elif outcome == "failure":
            self._fail()
        elif outcome == "abandoned":
            assert self.breaker.release_probe() is self.half_open
        elif self.half_open:
            self.probe_in_flight = True
        else:
            # Outside half-open there is no probe slot to hold: a call still in flight is not an outcome yet.
            self._succeed()

    @precondition(lambda self: self.probe_in_flight)
    @rule()
    def another_caller_is_refused_while_the_probe_is_in_flight(self) -> None:
        assert self._admit() is False

    @precondition(lambda self: self.probe_in_flight)
    @rule(outcome=st.sampled_from(["success", "failure", "abandoned"]))
    def probe_ends(self, outcome: str) -> None:
        if outcome == "success":
            self._succeed()
        elif outcome == "failure":
            self._fail()
        else:
            assert self.breaker.release_probe() is True
            self.probe_in_flight = False

    @invariant()
    def state_is_the_modelled_state(self) -> None:
        assert self.breaker.state == self.expected_state()
        if self.breaker.state == CBState.HALF_OPEN:
            self.half_open = True


BreakerHistory.TestCase.settings = settings(max_examples=300, stateful_step_count=40, deadline=None)


@pytest.mark.property
class TestCircuitBreakerHistories(BreakerHistory.TestCase):  # type: ignore[misc]
    """Any history of calls and waits leaves the breaker in the state the documented machine predicts."""
