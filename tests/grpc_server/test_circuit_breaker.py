"""CircuitBreaker state machine: CLOSED -> OPEN -> HALF_OPEN -> CLOSED, on a controlled clock.

The breaker reads ``time.monotonic`` through its own module, so the tests swap that module's
``time`` for a fake clock and place every assertion exactly on a threshold.
``exec_grpc_query``'s use of the breaker is covered in ``utils/test_grpc_exec_query.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from hypothesis import given
from hypothesis import strategies as st

from digitalkin.grpc_servers.exceptions import CircuitOpenError, ServerError
from digitalkin.grpc_servers.utils import circuit_breaker as circuit_breaker_module
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.settings.client.client import get_client_settings

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.timeout(10)]


class _Clock:
    """Stands in for the ``time`` module inside ``circuit_breaker``."""

    def __init__(self) -> None:
        self.now = 5_000.0

    def monotonic(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    fake = _Clock()
    monkeypatch.setattr(circuit_breaker_module, "time", fake)
    return fake


@pytest.fixture(autouse=True)
def _clear_instances() -> Iterator[None]:
    """The per-service registry is process-wide: leave it empty on both sides of a test."""
    CircuitBreaker.clear_all()
    yield
    CircuitBreaker.clear_all()


@pytest.mark.unit
class TestOpening:
    """CLOSED -> OPEN needs ``fail_max`` consecutive failures, not ``fail_max`` failures."""

    @pytest.mark.parametrize("fail_max", [1, 2, 5])
    def test_opens_on_the_fail_max_th_failure_and_not_one_before(self, clock: _Clock, fail_max: int) -> None:
        cb = CircuitBreaker("svc", fail_max, 30.0)

        for _ in range(fail_max - 1):
            cb.record_failure()
            assert cb.state == CBState.CLOSED
            cb.check()

        cb.record_failure()

        assert cb.state == CBState.OPEN
        with pytest.raises(CircuitOpenError):
            cb.check()

    def test_a_success_between_failures_restarts_the_count(self, clock: _Clock) -> None:
        """Four failures with fail_max=3 keep the circuit closed when a success splits them 2 + 2."""
        cb = CircuitBreaker("svc", 3, 30.0)

        for outcome in (cb.record_failure, cb.record_failure, cb.record_success, cb.record_failure, cb.record_failure):
            outcome()
        assert cb.state == CBState.CLOSED

        cb.record_failure()
        assert cb.state == CBState.OPEN

    def test_services_do_not_share_a_failure_count(self, clock: _Clock) -> None:
        first, second = CircuitBreaker("svc_1", 2, 30.0), CircuitBreaker("svc_2", 2, 30.0)

        first.record_failure()
        second.record_failure()
        first.record_failure()

        assert (first.state, second.state) == (CBState.OPEN, CBState.CLOSED)
        second.check()

    @pytest.mark.parametrize(
        ("fail_max", "reset_timeout", "message"),
        [
            (0, 1.0, "fail_max must be > 0, got 0"),
            (-3, 1.0, "fail_max must be > 0, got -3"),
            (1, 0.0, "reset_timeout must be > 0, got 0.0"),
            (1, -0.5, "reset_timeout must be > 0, got -0.5"),
        ],
    )
    def test_thresholds_that_could_never_open_or_never_reset_are_refused(
        self, fail_max: int, reset_timeout: float, message: str
    ) -> None:
        with pytest.raises(ValueError, match=message):
            CircuitBreaker("svc", fail_max, reset_timeout)


@pytest.mark.edge_case
class TestOpenWindow:
    """OPEN lasts ``reset_timeout`` seconds from the last failure, bounds included."""

    def test_open_circuit_reports_the_seconds_left(self, clock: _Clock) -> None:
        cb = CircuitBreaker("billing", 1, 30.0)
        cb.record_failure()
        clock.now += 10.25

        with pytest.raises(CircuitOpenError) as error:
            cb.check()

        assert str(error.value) == "Circuit open for billing, retry after 19.8s"
        assert not isinstance(error.value, ServerError)

    def test_half_open_starts_exactly_at_reset_timeout(self, clock: _Clock) -> None:
        cb = CircuitBreaker("svc", 1, 30.0)
        cb.record_failure()

        clock.now += 29.999
        assert cb.state == CBState.OPEN
        with pytest.raises(CircuitOpenError, match="Circuit open"):
            cb.check()

        clock.now += 0.001
        assert cb.state == CBState.HALF_OPEN

    def test_window_runs_from_the_last_failure_not_the_first(self, clock: _Clock) -> None:
        """Failures 20 s apart: the window ends 30 s after the one that opened the circuit."""
        cb = CircuitBreaker("svc", 2, 30.0)
        cb.record_failure()
        clock.now += 20.0
        cb.record_failure()

        clock.now += 29.0
        assert cb.state == CBState.OPEN
        clock.now += 1.0
        assert cb.state == CBState.HALF_OPEN


@pytest.mark.lifecycle
class TestHalfOpenProbe:
    """HALF_OPEN admits one probe; its outcome closes or re-opens the circuit."""

    @staticmethod
    def _half_open(clock: _Clock, fail_max: int = 3) -> CircuitBreaker:
        cb = CircuitBreaker("svc", fail_max, 30.0)
        for _ in range(fail_max):
            cb.record_failure()
        clock.now += 30.0
        return cb

    def test_only_the_first_caller_probes(self, clock: _Clock) -> None:
        cb = self._half_open(clock)

        cb.check()

        for _ in range(2):
            with pytest.raises(CircuitOpenError) as error:
                cb.check()
            assert str(error.value) == "Circuit half-open for svc, probe in progress"
        assert cb.state == CBState.HALF_OPEN

    def test_probe_success_closes_with_a_fresh_failure_count(self, clock: _Clock) -> None:
        """After the probe succeeds the circuit needs fail_max new failures, not one."""
        cb = self._half_open(clock, fail_max=3)
        cb.check()

        cb.record_success()

        assert cb.state == CBState.CLOSED
        cb.record_failure()
        cb.record_failure()
        assert cb.state == CBState.CLOSED
        cb.check()
        cb.check()

    def test_one_probe_failure_reopens_for_a_full_new_window(self, clock: _Clock) -> None:
        """A single failed probe re-opens whatever fail_max is, and the window restarts at the probe."""
        cb = self._half_open(clock, fail_max=3)
        clock.now += 12.0
        cb.check()

        cb.record_failure()

        assert cb.state == CBState.OPEN
        clock.now += 29.999
        with pytest.raises(CircuitOpenError, match=r"Circuit open for svc, retry after 0\.0s"):
            cb.check()
        clock.now += 0.001
        assert cb.state == CBState.HALF_OPEN
        cb.check()

    def test_released_probe_frees_the_slot_without_an_outcome(self, clock: _Clock) -> None:
        cb = self._half_open(clock)
        cb.check()

        assert cb.release_probe() is True

        assert cb.state == CBState.HALF_OPEN
        assert cb.release_probe() is False
        cb.check()
        with pytest.raises(CircuitOpenError, match="probe in progress"):
            cb.check()

    def test_release_probe_is_a_no_op_outside_half_open(self, clock: _Clock) -> None:
        cb = CircuitBreaker("svc", 1, 30.0)
        assert cb.release_probe() is False

        cb.record_failure()
        assert cb.release_probe() is False
        assert cb.state == CBState.OPEN

    @pytest.mark.parametrize("probe_claimed", [False, True], ids=["open", "half_open_probe_held"])
    def test_reset_admits_calls_again_at_once(self, clock: _Clock, probe_claimed: bool) -> None:
        cb = CircuitBreaker("svc", 2, 30.0)
        cb.record_failure()
        cb.record_failure()
        if probe_claimed:
            clock.now += 30.0
            cb.check()

        cb.reset()

        assert cb.state == CBState.CLOSED
        cb.check()
        cb.check()
        cb.record_failure()
        assert cb.state == CBState.CLOSED


@pytest.mark.unit
class TestRegistry:
    """One breaker per service id, thresholds read from ``CLIENT_CIRCUIT_BREAKER_*``."""

    def test_thresholds_come_from_the_environment_at_creation(
        self, clock: _Clock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "2")
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT", "7.5")
        get_client_settings.cache_clear()

        cb = CircuitBreaker.get_or_create("StorageService")

        assert cb.service_id == "StorageService"
        cb.record_failure()
        assert cb.state == CBState.CLOSED
        cb.record_failure()
        assert cb.state == CBState.OPEN
        clock.now += 7.499
        assert cb.state == CBState.OPEN
        clock.now += 0.001
        assert cb.state == CBState.HALF_OPEN

    def test_same_id_is_one_breaker_and_other_ids_are_not(self) -> None:
        storage = CircuitBreaker.get_or_create("StorageService")

        assert CircuitBreaker.get_or_create("StorageService") is storage
        assert CircuitBreaker.get_or_create("SetupService") is not storage

    def test_remove_drops_one_service_and_its_open_state(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "1")
        get_client_settings.cache_clear()
        storage, setup = CircuitBreaker.get_or_create("StorageService"), CircuitBreaker.get_or_create("SetupService")
        storage.record_failure()
        setup.record_failure()

        CircuitBreaker.remove("StorageService")
        CircuitBreaker.remove("never-created")

        assert CircuitBreaker.get_or_create("SetupService") is setup
        fresh = CircuitBreaker.get_or_create("StorageService")
        assert fresh is not storage
        assert fresh.state == CBState.CLOSED

    def test_clear_all_forgets_every_service(self) -> None:
        kept = [CircuitBreaker.get_or_create(name) for name in ("a", "b", "c")]

        CircuitBreaker.clear_all()

        assert [CircuitBreaker.get_or_create(name) is old for name, old in zip(("a", "b", "c"), kept, strict=True)] == [
            False,
            False,
            False,
        ]


@pytest.mark.property
class TestAdmissionProperty:
    """Whatever the outcome sequence, calls are admitted up to the first run of fail_max failures."""

    @given(
        fail_max=st.integers(min_value=1, max_value=5),
        failures=st.lists(st.booleans(), max_size=40),
    )
    def test_admitted_calls_stop_at_the_first_full_run_of_failures(self, fail_max: int, failures: list[bool]) -> None:
        run, opens_after = 0, len(failures)
        for index, failed in enumerate(failures):
            run = run + 1 if failed else 0
            if run == fail_max:
                opens_after = index + 1
                break

        cb = CircuitBreaker("svc", fail_max, 3600.0)
        admitted = 0
        for failed in failures:
            try:
                cb.check()
            except CircuitOpenError:
                continue
            admitted += 1
            if failed:
                cb.record_failure()
            else:
                cb.record_success()

        assert admitted == opens_after
        assert (cb.state == CBState.OPEN) is (run == fail_max)
