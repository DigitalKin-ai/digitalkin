"""What ``exec_grpc_query`` puts on the wire besides the request: metadata and the deadline.

A real server reports the invocation metadata and the remaining deadline it received, so the tests
see what crossed the SDK channel and its interceptors, not what was handed to a mocked stub.
"""

from __future__ import annotations

import asyncio
import re
from typing import TYPE_CHECKING, Any

import grpc
import pytest

from digitalkin.grpc_servers.exceptions import ServerError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.settings.client.client import get_client_settings
from tests.grpc_server.grpc_server_support import ProbeClient, ProbeServer

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.timeout(30)]


class _Recorder:
    """``Call`` records each attempt's ``x-*`` metadata and deadline, failing the first ``fail`` attempts."""

    def __init__(self) -> None:
        self.metadata: list[list[tuple[str, str]]] = []
        self.remaining: list[float | None] = []
        self.fail = 0
        self.delay = 0.0

    async def Call(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        self.metadata.append([(k, v) for k, v in context.invocation_metadata() if k.startswith("x-")])
        self.remaining.append(context.time_remaining())
        if self.delay:
            await asyncio.sleep(self.delay)
        if len(self.metadata) <= self.fail:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "try again")
        return request


@pytest.fixture
async def recorded(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[_Recorder, ProbeClient]]:
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "2")
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
    get_client_settings.cache_clear()
    CircuitBreaker.clear_all()
    recorder = _Recorder()
    async with ProbeServer({"Call": recorder.Call}) as server:
        yield recorder, ProbeClient(server.port, ["Call"])
        await GrpcClientWrapper.close_all_cached_channels()


@pytest.mark.idempotency
class TestMetadata:
    async def test_the_same_metadata_rides_every_retry_attempt(self, recorded: tuple[_Recorder, ProbeClient]) -> None:
        """An idempotency key must reach the attempt that finally succeeds, not only the first."""
        recorder, client = recorded
        recorder.fail = 2
        metadata = (("x-idempotency-key", "abc123"), ("x-origin", "tests"))

        await client.exec_grpc_query("Call", ProbeServer.struct({}), metadata=metadata)

        assert recorder.metadata == [list(metadata)] * 3

    async def test_a_call_without_a_key_is_keyed_once_for_all_its_attempts(
        self, recorded: tuple[_Recorder, ProbeClient]
    ) -> None:
        """One key per logical call: the retries of a call share it, the next call gets its own."""
        recorder, client = recorded
        recorder.fail = 2

        await client.exec_grpc_query("Call", ProbeServer.struct({}))
        await client.exec_grpc_query("Call", ProbeServer.struct({}))

        assert [[name for name, _ in attempt] for attempt in recorder.metadata] == [["x-idempotency-key"]] * 4
        keys = [attempt[0][1] for attempt in recorder.metadata]
        assert all(re.fullmatch(r"[0-9a-f]{32}", key) for key in keys)
        assert keys[0] == keys[1] == keys[2]
        assert keys[3] != keys[0]

    async def test_a_caller_key_is_sent_as_is_and_no_second_key_is_added(
        self, recorded: tuple[_Recorder, ProbeClient]
    ) -> None:
        """A parked cost resent later keeps the key of its first send: the wrapper must not replace it."""
        recorder, client = recorded

        await client.exec_grpc_query("Call", ProbeServer.struct({}), metadata=(("x-idempotency-key", "first-send"),))

        assert recorder.metadata == [[("x-idempotency-key", "first-send")]]

    async def test_ambient_request_ids_join_the_caller_metadata_on_each_attempt(
        self, recorded: tuple[_Recorder, ProbeClient]
    ) -> None:
        """IDs bound around the call are appended by the channel interceptor; a caller-set id wins."""
        recorder, client = recorded
        recorder.fail = 1
        token = RequestContext.bind(task_id="ambient-task", setup_id="setups:s", mission_id="missions:m")
        try:
            await client.exec_grpc_query(
                "Call", ProbeServer.struct({}), metadata=(("x-idempotency-key", "k1"), ("x-task-id", "explicit-task"))
            )
        finally:
            RequestContext.reset(token)

        expected = [
            ("x-idempotency-key", "k1"),
            ("x-task-id", "explicit-task"),
            ("x-setup-id", "setups:s"),
            ("x-mission-id", "missions:m"),
        ]
        assert recorder.metadata == [expected, expected]


@pytest.mark.contract
class TestDeadline:
    """``CLIENT_TIMEOUT`` is the default per-query deadline; an explicit ``timeout`` replaces it."""

    @pytest.mark.parametrize(("timeout", "expected"), [(None, 12.0), (5.0, 5.0), (0.75, 0.75)])
    async def test_deadline_received_by_the_server(
        self,
        recorded: tuple[_Recorder, ProbeClient],
        monkeypatch: pytest.MonkeyPatch,
        timeout: float | None,
        expected: float,
    ) -> None:
        recorder, client = recorded
        monkeypatch.setenv("CLIENT_TIMEOUT", "12")
        get_client_settings.cache_clear()

        await client.exec_grpc_query("Call", ProbeServer.struct({}), timeout=timeout)

        assert recorder.remaining == [pytest.approx(expected, abs=0.3)]

    async def test_each_attempt_gets_a_full_deadline_and_expiry_is_retried(
        self, recorded: tuple[_Recorder, ProbeClient]
    ) -> None:
        """The timeout is per attempt: a slow service is called 3 times, each with the whole budget."""
        recorder, client = recorded
        recorder.delay = 5.0

        with pytest.raises(ServerError) as error:
            await client.exec_grpc_query("Call", ProbeServer.struct({}), timeout=0.2)

        assert "[gRPC-client:ProbeService.Call] [DEADLINE_EXCEEDED]" in str(error.value)
        assert str(error.value).endswith(" (after 3 attempts)")
        assert recorder.remaining == [pytest.approx(0.2, abs=0.1)] * 3
