"""R1 regression: an abandoned half-open probe must not wedge the circuit breaker.

``exec_grpc_query`` claims the HALF_OPEN probe slot through ``cb.check()``. When the call leaves
without a recorded outcome (the caller is cancelled mid-RPC or mid-backoff, the call raises
something that is not an ``RpcError``), the slot must be freed, else every later call to that
service fails with "probe in progress" forever. The outage, the probe and the cancellation are real:
a gRPC server that goes down, a fake clock for the reset timeout, ``task.cancel()`` on the caller.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import grpc
import pytest

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils import circuit_breaker as circuit_breaker_module
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.settings.client.client import get_client_settings
from tests.grpc_server.grpc_server_support import ProbeClient, ProbeServer

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.regression, pytest.mark.timeout(30)]


class _Service:
    """``Call`` follows ``mode``: abort with a status name, ``hold`` until released, or echo."""

    def __init__(self) -> None:
        self.mode = "UNAVAILABLE"
        self.calls = 0
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def Call(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        self.calls += 1
        if self.mode == "hold":
            self.entered.set()
            await self.release.wait()
        elif self.mode != "ok":
            await context.abort(grpc.StatusCode[self.mode], "scripted")
        return request


class _Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        return self.now


class _Harness:
    def __init__(self, service: _Service, client: ProbeClient, clock: _Clock) -> None:
        self.service = service
        self.client = client
        self.clock = clock
        self.breaker = CircuitBreaker.get_or_create("ProbeService")

    async def call(self) -> Any:
        return await self.client.exec_grpc_query("Call", ProbeServer.struct({"n": self.service.calls}))


@pytest.fixture
async def half_open(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Harness]:
    """Breaker opened by a real outage (fail_max=1), reset timeout (30 s) just elapsed.

    Yields:
        The harness.
    """
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
    monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "1")
    monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT", "30")
    get_client_settings.cache_clear()
    CircuitBreaker.clear_all()
    clock = _Clock()
    monkeypatch.setattr(circuit_breaker_module, "time", clock)
    service = _Service()
    async with ProbeServer({"Call": service.Call}) as server:
        harness = _Harness(service, ProbeClient(server.port, ["Call"]), clock)
        with pytest.raises(ServerError, match="UNAVAILABLE"):
            await harness.call()
        clock.now += 30.0
        assert harness.breaker.state == CBState.HALF_OPEN
        yield harness
        service.release.set()
        await GrpcClientWrapper.close_all_cached_channels()


@pytest.mark.concurrency
class TestAbandonedProbe:
    async def test_second_caller_is_refused_while_the_probe_is_in_flight(self, half_open: _Harness) -> None:
        half_open.service.mode = "hold"
        probe = asyncio.create_task(half_open.call())
        await half_open.service.entered.wait()

        with pytest.raises(ServerError) as error:
            await half_open.call()

        assert str(error.value) == (
            "[gRPC-client:ProbeService.Call] Circuit half-open for ProbeService, probe in progress"
        )
        assert half_open.service.calls == 2
        half_open.service.release.set()
        await probe
        assert half_open.breaker.state == CBState.CLOSED

    async def test_refused_caller_does_not_free_the_slot_the_probe_holds(self, half_open: _Harness) -> None:
        """The refusal path also runs the ``finally``: it must not release someone else's probe."""
        half_open.service.mode = "hold"
        probe = asyncio.create_task(half_open.call())
        await half_open.service.entered.wait()

        for _ in range(2):
            with pytest.raises(ServerError, match="probe in progress"):
                await half_open.call()

        assert half_open.service.calls == 2
        half_open.service.release.set()
        await probe

    async def test_probe_cancelled_mid_call_frees_the_slot(self, half_open: _Harness) -> None:
        half_open.service.mode = "hold"
        probe = asyncio.create_task(half_open.call())
        await half_open.service.entered.wait()

        probe.cancel()
        with pytest.raises(asyncio.CancelledError):
            await probe

        assert half_open.breaker.state == CBState.HALF_OPEN
        half_open.service.mode = "ok"
        await half_open.call()
        assert half_open.breaker.state == CBState.CLOSED

    async def test_probe_cancelled_during_backoff_frees_the_slot(
        self, half_open: _Harness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The probe's first attempt failed and it is sleeping before the retry when the cancel lands."""
        monkeypatch.setenv("CLIENT_MAX_RETRIES", "1")
        monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "60000")
        get_client_settings.cache_clear()
        probe = asyncio.create_task(half_open.call())
        while half_open.service.calls < 2:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)

        probe.cancel()
        with pytest.raises(asyncio.CancelledError):
            await probe

        assert half_open.breaker.state == CBState.HALF_OPEN
        half_open.service.mode = "ok"
        await half_open.call()
        assert half_open.breaker.state == CBState.CLOSED


@pytest.mark.lifecycle
class TestProbeOutcome:
    async def test_successful_probe_closes_the_circuit(self, half_open: _Harness) -> None:
        half_open.service.mode = "ok"

        response = await half_open.call()

        assert response["n"] == 1
        assert half_open.breaker.state == CBState.CLOSED
        await half_open.call()

    async def test_failed_probe_reopens_for_a_new_window(self, half_open: _Harness) -> None:
        with pytest.raises(ServerError, match=r"\[UNAVAILABLE\] scripted"):
            await half_open.call()

        assert half_open.breaker.state == CBState.OPEN
        half_open.clock.now += 29.0
        with pytest.raises(ServerError, match=r"Circuit open for ProbeService, retry after 1\.0s"):
            await half_open.call()
        assert half_open.service.calls == 2

    async def test_probe_answered_with_an_application_status_closes_the_circuit(self, half_open: _Harness) -> None:
        """NOT_FOUND proves the service is back: the probe counts as a success."""
        half_open.service.mode = "NOT_FOUND"

        with pytest.raises(ServerError, match=r"\[NOT_FOUND\] scripted"):
            await half_open.call()

        assert half_open.breaker.state == CBState.CLOSED

    async def test_probe_refused_for_permission_frees_the_slot(self, half_open: _Harness) -> None:
        """PermissionDeniedError is not an RpcError: no outcome is recorded, the next caller probes."""
        half_open.service.mode = "PERMISSION_DENIED"

        with pytest.raises(PermissionDeniedError):
            await half_open.call()
        with pytest.raises(PermissionDeniedError):
            await half_open.call()

        assert half_open.service.calls == 3

    async def test_probe_raising_a_non_rpc_error_frees_the_slot(self, half_open: _Harness) -> None:
        """A stub failing outside ``grpc.RpcError`` (an interceptor bug) propagates as-is and records nothing."""
        real_stub = half_open.client.stub

        class _Broken:
            async def Call(self, request: Any, timeout: float | None = None, metadata: Any = None) -> Any:
                msg = "interceptor bug"
                raise RuntimeError(msg)

        half_open.client.stub = _Broken()
        with pytest.raises(RuntimeError, match="interceptor bug"):
            await half_open.call()

        assert half_open.breaker.state == CBState.HALF_OPEN
        half_open.client.stub = real_stub
        half_open.service.mode = "ok"
        await half_open.call()
        assert half_open.breaker.state == CBState.CLOSED
        assert half_open.service.calls == 2
