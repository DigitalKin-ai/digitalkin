"""Fault injection on the outbound gRPC path: ``GrpcClientWrapper.exec_grpc_query`` and its circuit breaker.

Contract (``docs/operations.md``, "Retries and circuit breaker"): the ``exec_grpc_query`` loop retries
``UNAVAILABLE``, ``INTERNAL`` and ``DEADLINE_EXCEEDED`` (``CLIENT_MAX_RETRIES`` 2, so 3 attempts,
``CLIENT_BACKOFF_BASE_MS`` doubling per attempt, ``CLIENT_TIMEOUT`` as the call deadline); the per-service
breaker opens on those codes plus ``UNKNOWN`` after
``CLIENT_CIRCUIT_BREAKER_FAIL_MAX`` consecutive failures and allows one half-open probe after
``CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT``. "An open breaker fails calls immediately with ``ServerError``,
without a network round-trip. Application codes (``NOT_FOUND``, ``INVALID_ARGUMENT``, …) never trip it."

The peer is a real ``grpc.aio`` server reached over a real channel with the production interceptors, so every
status is the ``AioRpcError`` (or interceptor outcome) production code really receives. The faults are the
statuses the peer answers; the breaker clock is moved by the test.
"""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

import grpc
import pytest

from digitalkin.grpc_servers.exceptions import CircuitOpenError, PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from tests.advanced.cross_cutting_support import FaultServer, ManualClock, Settings, Waiter

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.chaos, pytest.mark.timeout(30)]


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    return ManualClock(monkeypatch)


@pytest.fixture
async def fault(monkeypatch: pytest.MonkeyPatch, clock: ManualClock) -> AsyncIterator[FaultServer]:
    """A peer dialled by a client with 3 attempts per call and a breaker that opens after 3 failed calls.

    Yields:
        The running peer.
    """
    env = {
        "CLIENT_MAX_RETRIES": "2",
        "CLIENT_BACKOFF_BASE_MS": "1",
        "CLIENT_TIMEOUT": "5",
        "CLIENT_CIRCUIT_BREAKER_FAIL_MAX": "3",
        "CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT": "30",
    }
    async with FaultServer.open(monkeypatch, env) as opened:
        yield opened


class Outage:
    """Drive the breaker of the fault client through whole failed calls."""

    @staticmethod
    def breaker() -> CircuitBreaker:
        return CircuitBreaker.get_or_create("FaultInjectedService")

    @staticmethod
    async def failed_call(fault: FaultServer, request: bytes, code: grpc.StatusCode = grpc.StatusCode.UNKNOWN) -> None:
        """One call the peer fails with a breaker-counted, non-retried status."""
        fault.outcomes.setdefault(request, []).append(code)
        with pytest.raises(ServerError):
            await fault.call(request)

    @staticmethod
    async def open_circuit(fault: FaultServer) -> None:
        for index in range(3):
            await Outage.failed_call(fault, b"outage-%d" % index)
        assert Outage.breaker().state == CBState.OPEN


@pytest.mark.chaos
@pytest.mark.grpc
class TestTransientFaults:
    """Statuses of a peer that flaps: what is retried, what is surfaced, what the breaker counts."""

    @pytest.mark.parametrize(
        "code", [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.INTERNAL, grpc.StatusCode.DEADLINE_EXCEEDED]
    )
    async def test_retryable_status_is_retried_until_the_peer_recovers(
        self, fault: FaultServer, code: grpc.StatusCode
    ) -> None:
        fault.outcomes[b"flap"] = [code, code, b"recovered"]

        reply = await fault.call(b"flap", metadata=(("x-idempotency-key", "key-7"),))

        assert reply == b"recovered"
        assert [request for request, _, _ in fault.hits] == [b"flap"] * 3
        assert [meta.get("x-idempotency-key") for _, meta, _ in fault.hits] == ["key-7"] * 3
        # The two failed attempts belong to a call that succeeded: they leave no failure behind, so it
        # still takes fail_max (3) whole failed calls to open the circuit.
        await Outage.failed_call(fault, b"after-1")
        await Outage.failed_call(fault, b"after-2")
        assert Outage.breaker().state == CBState.CLOSED
        await Outage.failed_call(fault, b"after-3")
        assert Outage.breaker().state == CBState.OPEN

    @pytest.mark.parametrize(
        "code", [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.INTERNAL, grpc.StatusCode.DEADLINE_EXCEEDED]
    )
    async def test_exhausted_retries_surface_the_last_status_and_count_one_failure(
        self, fault: FaultServer, code: grpc.StatusCode
    ) -> None:
        fault.outcomes[b"down"] = [code, code, code, b"a fourth attempt would get this"]

        with pytest.raises(ServerError) as raised:
            await fault.call(b"down")

        assert str(raised.value) == (
            f"[gRPC-client:FaultInjectedService.Call] [{code.name}] injected {code.name} (after 3 attempts)"
        )
        assert isinstance(raised.value.__cause__, grpc.aio.AioRpcError)
        assert raised.value.__cause__.code() == code
        assert fault.outcomes[b"down"] == [b"a fourth attempt would get this"]
        # Three failed attempts are one failed call: two more failed calls are needed to open the circuit.
        assert Outage.breaker().state == CBState.CLOSED
        await Outage.failed_call(fault, b"second")
        assert Outage.breaker().state == CBState.CLOSED
        await Outage.failed_call(fault, b"third")
        assert Outage.breaker().state == CBState.OPEN

    @pytest.mark.parametrize("code", [grpc.StatusCode.UNKNOWN])
    async def test_health_failure_outside_the_retry_set_is_surfaced_at_once_and_counted(
        self, fault: FaultServer, code: grpc.StatusCode
    ) -> None:
        fault.outcomes[b"sick"] = [code, b"a retry would get this"]

        with pytest.raises(ServerError) as raised:
            await fault.call(b"sick")

        assert str(raised.value) == f"[gRPC-client:FaultInjectedService.Call] [{code.name}] injected {code.name}"
        assert fault.outcomes[b"sick"] == [b"a retry would get this"]
        await Outage.failed_call(fault, b"second", code)
        assert Outage.breaker().state == CBState.CLOSED
        await Outage.failed_call(fault, b"third", code)
        assert Outage.breaker().state == CBState.OPEN

    @pytest.mark.parametrize(
        "code",
        [
            grpc.StatusCode.NOT_FOUND,
            grpc.StatusCode.INVALID_ARGUMENT,
            grpc.StatusCode.ALREADY_EXISTS,
            grpc.StatusCode.FAILED_PRECONDITION,
            grpc.StatusCode.RESOURCE_EXHAUSTED,
        ],
    )
    async def test_application_status_is_not_retried_and_ends_the_failure_streak(
        self, fault: FaultServer, code: grpc.StatusCode
    ) -> None:
        await Outage.failed_call(fault, b"before-1")
        await Outage.failed_call(fault, b"before-2")
        fault.outcomes[b"answered"] = [code, b"a retry would get this"]

        with pytest.raises(ServerError) as raised:
            await fault.call(b"answered")

        assert str(raised.value) == f"[gRPC-client:FaultInjectedService.Call] [{code.name}] injected {code.name}"
        assert fault.outcomes[b"answered"] == [b"a retry would get this"]
        # The peer answered, so the two earlier failures are no longer consecutive with what follows.
        await Outage.failed_call(fault, b"after-1")
        await Outage.failed_call(fault, b"after-2")
        assert Outage.breaker().state == CBState.CLOSED
        await Outage.failed_call(fault, b"after-3")
        assert Outage.breaker().state == CBState.OPEN

    async def test_backoff_doubles_between_attempts(self, fault: FaultServer, monkeypatch: pytest.MonkeyPatch) -> None:
        Settings.apply(monkeypatch, {"CLIENT_BACKOFF_BASE_MS": "100"})
        fault.outcomes[b"flap"] = [grpc.StatusCode.UNAVAILABLE] * 2

        assert await fault.call(b"flap") == b"reply:flap"

        first, second, third = (at for _, _, at in fault.hits)
        gaps = (second - first, third - second)
        assert 0.09 <= gaps[0] < 0.19, f"first retry came after {gaps[0]:.3f}s, not the 100 ms base"
        assert 0.18 <= gaps[1] < 0.39, f"second retry came after {gaps[1]:.3f}s, not twice the base"

    async def test_zero_retries_means_a_single_attempt(
        self, fault: FaultServer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Settings.apply(monkeypatch, {"CLIENT_MAX_RETRIES": "0"})
        fault.outcomes[b"once"] = [grpc.StatusCode.UNAVAILABLE, b"a retry would get this"]

        with pytest.raises(ServerError) as raised:
            await fault.call(b"once")

        assert str(raised.value).endswith("[UNAVAILABLE] injected UNAVAILABLE (after 1 attempts)")
        assert fault.outcomes[b"once"] == [b"a retry would get this"]


@pytest.mark.chaos
@pytest.mark.edge_case
class TestDeadline:
    """A peer that hangs: the deadline is the per-call ``timeout``, or ``CLIENT_TIMEOUT`` when none is given."""

    async def test_per_call_timeout_cuts_each_attempt_of_a_hanging_peer(self, fault: FaultServer) -> None:
        fault.outcomes[b"hang"] = [2.0, 2.0, 2.0]
        started = time.monotonic()

        with pytest.raises(ServerError) as raised:
            await fault.call(b"hang", timeout=0.05)

        # The detail text is gRPC core's and varies with where the deadline fires; the status is the contract.
        assert str(raised.value).startswith("[gRPC-client:FaultInjectedService.Call] [DEADLINE_EXCEEDED] ")
        assert str(raised.value).endswith(" (after 3 attempts)")
        assert raised.value.__cause__.code() == grpc.StatusCode.DEADLINE_EXCEEDED  # type: ignore[union-attr]
        assert fault.hits_for(b"hang") == 3
        assert time.monotonic() - started < 1.5, "three 50 ms deadlines took as long as one hung reply"

    async def test_client_timeout_setting_is_the_deadline_of_a_call_without_one(
        self, fault: FaultServer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Settings.apply(monkeypatch, {"CLIENT_TIMEOUT": "0.05", "CLIENT_MAX_RETRIES": "0"})
        fault.outcomes[b"hang"] = [2.0]
        fault.outcomes[b"slow"] = [0.3]

        with pytest.raises(ServerError, match=r"\[DEADLINE_EXCEEDED\] .*\(after 1 attempts\)$"):
            await fault.call(b"hang")
        assert fault.hits_for(b"hang") == 1
        # A per-call timeout replaces the setting, it is not capped by it.
        assert await fault.call(b"slow", timeout=3.0) == b"reply:slow"


@pytest.mark.chaos
@pytest.mark.lifecycle
class TestOutageAndRecovery:
    """A sustained outage opens the circuit; the reset timeout allows one probe; the probe decides."""

    async def test_open_circuit_fails_fast_without_reaching_the_peer(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        hits_during_outage = len(fault.hits)
        clock.advance(12.5)

        with pytest.raises(ServerError) as raised:
            await fault.call(b"while-open")

        assert str(raised.value) == (
            "[gRPC-client:FaultInjectedService.Call] Circuit open for FaultInjectedService, retry after 17.5s"
        )
        assert isinstance(raised.value.__cause__, CircuitOpenError)
        assert len(fault.hits) == hits_during_outage == 3

    async def test_circuit_stays_open_until_the_reset_timeout_has_elapsed(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)

        clock.advance(29.9)
        with pytest.raises(ServerError, match=r"retry after 0\.1s"):
            await fault.call(b"too-early")
        assert fault.hits_for(b"too-early") == 0

        clock.advance(0.2)
        assert await fault.call(b"probe") == b"reply:probe"

    async def test_successful_probe_closes_the_circuit_and_forgets_the_outage(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        clock.advance(31)

        assert await fault.call(b"probe") == b"reply:probe"

        assert Outage.breaker().state == CBState.CLOSED
        # A closed circuit needs a full streak again: two new failures do not reopen it.
        await Outage.failed_call(fault, b"new-1")
        await Outage.failed_call(fault, b"new-2")
        assert Outage.breaker().state == CBState.CLOSED
        assert await fault.call(b"still-served") == b"reply:still-served"

    async def test_failed_probe_reopens_the_circuit_for_a_full_reset_timeout(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        clock.advance(31)
        fault.outcomes[b"probe"] = [grpc.StatusCode.UNAVAILABLE] * 3

        with pytest.raises(ServerError, match=r"\[UNAVAILABLE\] injected UNAVAILABLE \(after 3 attempts\)"):
            await fault.call(b"probe")

        clock.advance(10)
        with pytest.raises(ServerError, match=r"Circuit open for FaultInjectedService, retry after 20\.0s"):
            await fault.call(b"refused")
        assert fault.hits_for(b"refused") == 0
        clock.advance(21)
        assert await fault.call(b"second-probe") == b"reply:second-probe"
        assert Outage.breaker().state == CBState.CLOSED

    async def test_probe_answered_with_an_application_status_closes_the_circuit(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        clock.advance(31)
        fault.outcomes[b"probe"] = [grpc.StatusCode.NOT_FOUND]

        with pytest.raises(ServerError, match=r"\[NOT_FOUND\] injected NOT_FOUND$"):
            await fault.call(b"probe")

        assert Outage.breaker().state == CBState.CLOSED
        assert await fault.call(b"next") == b"reply:next"

    async def test_rpc_missing_from_the_stub_does_not_take_the_half_open_probe(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        clock.advance(31)

        with pytest.raises(ServerError) as raised:
            await fault.client.exec_grpc_query("NoSuchRpc", b"lost")

        # Refused before the breaker is consulted: the probe slot is still free for a real call.
        assert str(raised.value) == "[gRPC-client:FaultInjectedService] RPC method 'NoSuchRpc' not found on stub"
        assert Outage.breaker().state == CBState.HALF_OPEN
        assert await fault.call(b"probe") == b"reply:probe"
        assert Outage.breaker().state == CBState.CLOSED
        assert len(fault.hits) == 4

    async def test_breakers_are_per_service(self, fault: FaultServer) -> None:
        await Outage.open_circuit(fault)

        other = CircuitBreaker.get_or_create("AnotherService")

        assert other.state == CBState.CLOSED
        other.check()
        assert CircuitBreaker.get_or_create("AnotherService") is other
        assert Outage.breaker() is not other


@pytest.mark.chaos
@pytest.mark.concurrency
class TestConcurrentCallers:
    """Calls in flight together: one half-open probe at a time, and a streak that follows completion order."""

    async def test_only_one_probe_reaches_the_peer_while_half_open(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        clock.advance(31)
        fault.gates[b"probe"] = asyncio.Event()

        probe = asyncio.create_task(fault.call(b"probe"))
        await Waiter.until(lambda: fault.hits_for(b"probe") == 1, what="the probe to reach the peer")
        rejected = await asyncio.gather(*(fault.call(b"crowd-%d" % i) for i in range(5)), return_exceptions=True)

        assert [str(error) for error in rejected] == [
            "[gRPC-client:FaultInjectedService.Call] Circuit half-open for FaultInjectedService, probe in progress"
        ] * 5
        assert all(isinstance(error, ServerError) for error in rejected)
        assert [request for request, _, _ in fault.hits[3:]] == [b"probe"]
        fault.gates[b"probe"].set()
        assert await probe == b"reply:probe"
        assert Outage.breaker().state == CBState.CLOSED
        assert await fault.call(b"crowd-0") == b"reply:crowd-0"

    async def test_cancelled_probe_frees_the_slot_for_the_next_caller(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        clock.advance(31)
        fault.gates[b"abandoned"] = asyncio.Event()

        probe = asyncio.create_task(fault.call(b"abandoned"))
        await Waiter.until(lambda: fault.hits_for(b"abandoned") == 1, what="the probe to reach the peer")
        probe.cancel()
        with pytest.raises(asyncio.CancelledError):
            await probe

        # Neither a success nor a failure: still half-open, and the next caller is the probe.
        assert Outage.breaker().state == CBState.HALF_OPEN
        assert await fault.call(b"next-probe") == b"reply:next-probe"
        assert Outage.breaker().state == CBState.CLOSED

    async def test_cancelled_bystander_does_not_free_the_slot_of_the_probe_in_flight(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        for name in (b"bystander", b"probe"):
            fault.gates[name] = asyncio.Event()
        bystander = asyncio.create_task(fault.call(b"bystander"))
        await Waiter.until(lambda: fault.hits_for(b"bystander") == 1, what="the bystander to reach the peer")
        await Outage.open_circuit(fault)
        clock.advance(31)
        probe = asyncio.create_task(fault.call(b"probe"))
        await Waiter.until(lambda: fault.hits_for(b"probe") == 1, what="the probe to reach the peer")

        bystander.cancel()
        with pytest.raises(asyncio.CancelledError):
            await bystander
        second = await asyncio.gather(fault.call(b"second-probe"), return_exceptions=True)

        fault.gates[b"probe"].set()
        assert await probe == b"reply:probe"
        assert [str(outcome) for outcome in second] == [
            "[gRPC-client:FaultInjectedService.Call] Circuit half-open for FaultInjectedService, probe in progress"
        ]
        assert fault.hits_for(b"second-probe") == 0

    async def test_closed_circuit_lets_concurrent_calls_through_together(self, fault: FaultServer) -> None:
        for index in range(6):
            fault.gates[b"parallel-%d" % index] = asyncio.Event()

        calls = [asyncio.create_task(fault.call(b"parallel-%d" % index)) for index in range(6)]
        await Waiter.until(lambda: fault.in_flight == 6, what="six calls to be in flight at the peer")
        for gate in fault.gates.values():
            gate.set()

        assert await asyncio.gather(*calls) == [b"reply:parallel-%d" % index for index in range(6)]
        assert fault.peak_in_flight == 6

    async def test_call_in_flight_when_the_circuit_opened_closes_it_by_succeeding(self, fault: FaultServer) -> None:
        # ``CircuitBreaker.record_success``: "Resets failure counter and closes circuit": a reply proves the peer up,
        # whatever the state the breaker reached while that call was on the wire.
        fault.gates[b"slow-ok"] = asyncio.Event()
        slow = asyncio.create_task(fault.call(b"slow-ok"))
        await Waiter.until(lambda: fault.hits_for(b"slow-ok") == 1, what="the slow call to reach the peer")
        await Outage.open_circuit(fault)

        fault.gates[b"slow-ok"].set()

        assert await slow == b"reply:slow-ok"
        assert Outage.breaker().state == CBState.CLOSED
        assert await fault.call(b"served-again") == b"reply:served-again"
        # The streak restarted from zero: two failures leave the circuit closed.
        await Outage.failed_call(fault, b"new-1")
        await Outage.failed_call(fault, b"new-2")
        assert Outage.breaker().state == CBState.CLOSED

    async def test_failure_streak_follows_the_order_in_which_calls_complete(self, fault: FaultServer) -> None:
        names = [b"fail-a", b"fail-b", b"ok-c", b"fail-d", b"fail-e", b"fail-f"]
        for name in names:
            fault.gates[name] = asyncio.Event()
            if name.startswith(b"fail"):
                fault.outcomes[name] = [grpc.StatusCode.UNKNOWN]
        calls = {name: asyncio.create_task(fault.call(name)) for name in names}
        await Waiter.until(lambda: fault.in_flight == 6, what="six calls to be in flight at the peer")
        states: list[CBState] = []

        # All six passed the breaker while it was closed; they now complete as fail, fail, ok, fail, fail, fail.
        for name in names:
            fault.gates[name].set()
            await asyncio.wait({calls[name]})
            states.append(Outage.breaker().state)

        closed, opened = CBState.CLOSED, CBState.OPEN
        assert states == [closed, closed, closed, closed, closed, opened]
        assert await calls[b"ok-c"] == b"reply:ok-c"
        assert [type(calls[name].exception()) for name in names if name != b"ok-c"] == [ServerError] * 5


@pytest.mark.chaos
@pytest.mark.security
class TestPermissionDenied:
    """A peer that refuses the caller: surfaced as ``PermissionDeniedError``, never as an outage."""

    async def test_denial_is_raised_as_permission_denied_error_without_retry(self, fault: FaultServer) -> None:
        fault.outcomes[b"forbidden"] = [grpc.StatusCode.PERMISSION_DENIED, b"a retry would get this"]

        with pytest.raises(PermissionDeniedError) as raised:
            await fault.call(b"forbidden")

        assert str(raised.value) == "[/fault.Injected/Call] injected PERMISSION_DENIED"
        assert isinstance(raised.value, ServerError)
        assert fault.outcomes[b"forbidden"] == [b"a retry would get this"]

    async def test_denials_alone_never_open_the_circuit(self, fault: FaultServer) -> None:
        fault.outcomes[b"forbidden"] = [grpc.StatusCode.PERMISSION_DENIED] * 6

        for _ in range(6):
            with pytest.raises(PermissionDeniedError):
                await fault.call(b"forbidden")

        assert Outage.breaker().state == CBState.CLOSED
        assert await fault.call(b"allowed") == b"reply:allowed"

    async def test_denial_ends_the_failure_streak_like_any_application_status(self, fault: FaultServer) -> None:
        await Outage.failed_call(fault, b"before-1")
        await Outage.failed_call(fault, b"before-2")
        fault.outcomes[b"forbidden"] = [grpc.StatusCode.PERMISSION_DENIED]
        with pytest.raises(PermissionDeniedError):
            await fault.call(b"forbidden")

        # The peer answered between the failures: one more failure is the first of a new streak.
        await Outage.failed_call(fault, b"after-1")

        assert Outage.breaker().state == CBState.CLOSED

    async def test_probe_answered_with_a_denial_closes_the_circuit(
        self, fault: FaultServer, clock: ManualClock
    ) -> None:
        await Outage.open_circuit(fault)
        clock.advance(31)
        fault.outcomes[b"probe"] = [grpc.StatusCode.PERMISSION_DENIED]

        with pytest.raises(PermissionDeniedError):
            await fault.call(b"probe")

        assert Outage.breaker().state == CBState.CLOSED
