"""M3 regression: a missing RPC method must not wedge the half-open circuit breaker.

The method-existence check runs before the breaker probe, so a missing method raises
``ServerError`` without claiming (and leaking) the HALF_OPEN probe slot. The breaker is brought to
HALF_OPEN the way production does it: real failed calls, then the reset timeout elapsing.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import grpc
import pytest

from digitalkin.grpc_servers.exceptions import ServerError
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
    """``Call`` answers UNAVAILABLE while ``down``, else echoes."""

    def __init__(self) -> None:
        self.down = True
        self.calls = 0

    async def Call(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        self.calls += 1
        if self.down:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "down")
        return request


class _Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        return self.now


@pytest.fixture
async def half_open(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[_Service, ProbeClient]]:
    """A client whose breaker opened on a real outage and whose reset timeout has just elapsed.

    Yields:
        The service and its client.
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
        client = ProbeClient(server.port, ["Call"])
        with pytest.raises(ServerError, match="UNAVAILABLE"):
            await client.exec_grpc_query("Call", ProbeServer.struct({}))
        clock.now += 30.0
        service.down = False
        yield service, client
        await GrpcClientWrapper.close_all_cached_channels()


async def test_missing_method_leaves_the_probe_slot_to_the_next_real_call(
    half_open: tuple[_Service, ProbeClient],
) -> None:
    service, client = half_open
    breaker = CircuitBreaker.get_or_create("ProbeService")
    assert breaker.state == CBState.HALF_OPEN

    for _ in range(2):
        with pytest.raises(ServerError, match="RPC method 'NonExistentMethod' not found on stub"):
            await client.exec_grpc_query("NonExistentMethod", ProbeServer.struct({}))
    assert breaker.state == CBState.HALF_OPEN
    assert service.calls == 1

    response = await client.exec_grpc_query("Call", ProbeServer.struct({"probe": True}))

    assert response["probe"] is True
    assert breaker.state == CBState.CLOSED
    assert service.calls == 2


async def test_missing_method_while_open_is_reported_as_missing_not_as_circuit_open(
    monkeypatch: pytest.MonkeyPatch, half_open: tuple[_Service, ProbeClient]
) -> None:
    """The caller's bug is named whatever the breaker state, and the outage window is not extended."""
    service, client = half_open
    service.down = True
    with pytest.raises(ServerError, match="UNAVAILABLE"):
        await client.exec_grpc_query("Call", ProbeServer.struct({}))
    breaker = CircuitBreaker.get_or_create("ProbeService")
    assert breaker.state == CBState.OPEN

    with pytest.raises(ServerError) as error:
        await client.exec_grpc_query("NonExistentMethod", ProbeServer.struct({}))

    assert "Circuit open" not in str(error.value)
    assert "not found on stub" in str(error.value)
    assert breaker.state == CBState.OPEN
    assert service.calls == 2
