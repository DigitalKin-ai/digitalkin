"""``GrpcClientWrapper.exec_grpc_query`` against a real gRPC server: retries, breaker accounting, errors.

The server aborts with a scripted status per attempt, so the wrapper sees the ``AioRpcError`` grpc
itself builds (through the SDK channel and its interceptors) rather than a hand-made exception.
Contract: ``docs/architecture.md`` (retry on UNAVAILABLE/INTERNAL/DEADLINE_EXCEEDED with doubling
backoff; UNKNOWN also counts as a breaker failure, RESOURCE_EXHAUSTED is an answer) and the method docstring.
"""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import grpc
import pytest

from digitalkin.grpc_servers.exceptions import (
    CircuitOpenError,
    PermissionDeniedError,
    ServerError,
    TransientServerError,
)
from digitalkin.grpc_servers.utils import grpc_client_wrapper as wrapper_module
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.settings.client.client import get_client_settings
from tests.grpc_server.grpc_server_support import ProbeClient, ProbeServer

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.timeout(30)]


class _Scripted:
    """Server side: ``Fail`` aborts attempt ``n`` of a request id with ``codes[n]``, then answers."""

    def __init__(self) -> None:
        self.attempts: dict[str, int] = {}

    async def Fail(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        attempt = self.attempts.get(request["id"], 0)
        self.attempts[request["id"]] = attempt + 1
        codes = list(request["codes"])
        if attempt < len(codes):
            await context.abort(grpc.StatusCode[codes[attempt]], f"boom-{attempt + 1}")
        return ProbeServer.struct({"attempt": attempt + 1})

    @staticmethod
    def request(request_id: str, *codes: str) -> Any:
        return ProbeServer.struct({"id": request_id, "codes": list(codes)})


@pytest.fixture
async def scripted(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[_Scripted, ProbeClient]]:
    """A scripted server and an SDK client on it: 2 retries, 1 ms backoff, breaker opening at 2.

    Yields:
        The scripted server and its client.
    """
    monkeypatch.setenv("CLIENT_MAX_RETRIES", "2")
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
    monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "2")
    get_client_settings.cache_clear()
    CircuitBreaker.clear_all()
    script = _Scripted()
    async with ProbeServer({"Fail": script.Fail}) as server:
        yield script, ProbeClient(server.port, ["Fail"])
        await GrpcClientWrapper.close_all_cached_channels()


@pytest.mark.contract
class TestRetryPolicy:
    """Only UNAVAILABLE, INTERNAL and DEADLINE_EXCEEDED are resent, ``CLIENT_MAX_RETRIES`` times."""

    @pytest.mark.parametrize(
        ("code", "attempts", "suffix"),
        [
            ("UNAVAILABLE", 3, " (after 3 attempts)"),
            ("INTERNAL", 3, " (after 3 attempts)"),
            ("DEADLINE_EXCEEDED", 3, " (after 3 attempts)"),
            ("UNKNOWN", 1, ""),
            ("RESOURCE_EXHAUSTED", 1, ""),
            ("NOT_FOUND", 1, ""),
            ("INVALID_ARGUMENT", 1, ""),
            ("ALREADY_EXISTS", 1, ""),
            ("FAILED_PRECONDITION", 1, ""),
            ("UNAUTHENTICATED", 1, ""),
            ("UNIMPLEMENTED", 1, ""),
            ("ABORTED", 1, ""),
        ],
    )
    async def test_a_persistent_status_is_sent_the_documented_number_of_times(
        self, scripted: tuple[_Scripted, ProbeClient], code: str, attempts: int, suffix: str
    ) -> None:
        script, client = scripted

        with pytest.raises(ServerError) as error:
            await client.exec_grpc_query("Fail", script.request("r", code, code, code, code))

        assert script.attempts == {"r": attempts}
        assert str(error.value) == f"[gRPC-client:ProbeService.Fail] [{code}] boom-{attempts}{suffix}"
        # Exhausted on a retryable status: nothing proves the peer did not apply it.
        assert type(error.value) is (TransientServerError if suffix else ServerError)
        assert error.value.__cause__.code() == grpc.StatusCode[code]

    @pytest.mark.parametrize(("failures", "attempt"), [(("UNAVAILABLE",), 2), (("INTERNAL", "DEADLINE_EXCEEDED"), 3)])
    async def test_a_transient_failure_is_resent_until_the_answer(
        self, scripted: tuple[_Scripted, ProbeClient], failures: tuple[str, ...], attempt: int
    ) -> None:
        script, client = scripted

        response = await client.exec_grpc_query("Fail", script.request("r", *failures))

        assert response["attempt"] == attempt
        assert script.attempts == {"r": attempt}

    async def test_a_final_status_after_a_transient_one_ends_the_retries(
        self, scripted: tuple[_Scripted, ProbeClient]
    ) -> None:
        """UNAVAILABLE then NOT_FOUND: the second answer is the service's own and is reported as such."""
        script, client = scripted

        with pytest.raises(ServerError) as error:
            await client.exec_grpc_query("Fail", script.request("r", "UNAVAILABLE", "NOT_FOUND", "UNAVAILABLE"))

        assert script.attempts == {"r": 2}
        assert str(error.value) == "[gRPC-client:ProbeService.Fail] [NOT_FOUND] boom-2"

    @pytest.mark.parametrize(
        ("max_retries", "base_ms", "delays"),
        [(2, 50.0, [0.05, 0.1]), (3, 20.0, [0.02, 0.04, 0.08]), (0, 50.0, [])],
    )
    async def test_backoff_doubles_from_the_base_between_attempts_only(
        self,
        scripted: tuple[_Scripted, ProbeClient],
        monkeypatch: pytest.MonkeyPatch,
        max_retries: int,
        base_ms: float,
        delays: list[float],
    ) -> None:
        script, client = scripted
        monkeypatch.setenv("CLIENT_MAX_RETRIES", str(max_retries))
        monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", str(base_ms))
        get_client_settings.cache_clear()
        slept: list[float] = []

        async def _sleep(delay: float) -> None:  # ruff: ignore[unused-async]
            slept.append(delay)

        monkeypatch.setattr(wrapper_module, "asyncio", SimpleNamespace(sleep=_sleep))

        with pytest.raises(ServerError):
            await client.exec_grpc_query("Fail", script.request("r", *["UNAVAILABLE"] * 6))

        assert slept == pytest.approx(delays)
        assert script.attempts == {"r": max_retries + 1}

    @pytest.mark.parametrize("code", ["UNAVAILABLE", "INTERNAL", "DEADLINE_EXCEEDED"])
    async def test_a_call_without_retry_is_sent_once_on_a_transient_status(
        self, scripted: tuple[_Scripted, ProbeClient], code: str
    ) -> None:
        """A write the backend cannot recognise as a resend (UploadFiles) must not be applied twice."""
        script, client = scripted

        with pytest.raises(TransientServerError, match=rf"\[{code}\] boom-1"):
            await client.exec_grpc_query("Fail", script.request("r", code, code, code), retry=False)

        assert script.attempts == {"r": 1}

    async def test_unknown_method_is_refused_before_any_network_call(
        self, scripted: tuple[_Scripted, ProbeClient]
    ) -> None:
        script, client = scripted

        with pytest.raises(ServerError) as error:
            await client.exec_grpc_query("Missing", script.request("r"))

        assert str(error.value) == "[gRPC-client:ProbeService] RPC method 'Missing' not found on stub"
        assert script.attempts == {}

    @pytest.mark.parametrize(("code", "level"), [("NOT_FOUND", None), ("UNKNOWN", logging.ERROR)])
    async def test_a_miss_is_not_logged_as_an_error(
        self,
        scripted: tuple[_Scripted, ProbeClient],
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        code: str,
        level: int | None,
    ) -> None:
        script, client = scripted
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)

        with caplog.at_level(logging.INFO, logger="digitalkin"), pytest.raises(ServerError):
            await client.exec_grpc_query("Fail", script.request("r", code))

        failed = {r.levelno for r in caplog.records if r.getMessage().startswith("gRPC call failed: ProbeService.Fail")}
        assert failed == ({level} if level else set())


@pytest.mark.contract
class TestBreakerAccounting:
    """A call counts once: as a failure for a service-health status, as a success for any answer."""

    @pytest.mark.parametrize(
        ("code", "counts_as_failure"),
        [
            ("UNAVAILABLE", True),
            ("INTERNAL", True),
            ("DEADLINE_EXCEEDED", True),
            ("UNKNOWN", True),
            ("RESOURCE_EXHAUSTED", False),
            ("NOT_FOUND", False),
            ("INVALID_ARGUMENT", False),
            ("ALREADY_EXISTS", False),
            ("FAILED_PRECONDITION", False),
            ("UNAUTHENTICATED", False),
            ("UNIMPLEMENTED", False),
        ],
    )
    async def test_status_between_two_failures_opens_or_resets(
        self, scripted: tuple[_Scripted, ProbeClient], code: str, counts_as_failure: bool
    ) -> None:
        """UNKNOWN, <code>, UNKNOWN with fail_max=2: a failure opens on the 2nd call, an answer resets the count."""
        script, client = scripted

        for request_id, status in (("first", "UNKNOWN"), ("second", code), ("third", "UNKNOWN")):
            with pytest.raises(ServerError):
                await client.exec_grpc_query("Fail", script.request(request_id, *[status] * 4))

        breaker = CircuitBreaker.get_or_create("ProbeService")
        if counts_as_failure:
            assert breaker.state == CBState.OPEN
            assert "third" not in script.attempts
        else:
            assert breaker.state == CBState.CLOSED
            assert script.attempts["third"] == 1

    async def test_five_quota_refusals_leave_the_circuit_closed(
        self, scripted: tuple[_Scripted, ProbeClient], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Horizon answers RESOURCE_EXHAUSTED for a storage quota (storage/index.ts:148-150): the service is up."""
        script, client = scripted
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "5")
        get_client_settings.cache_clear()
        CircuitBreaker.clear_all()

        for index in range(5):
            with pytest.raises(ServerError, match=r"\[RESOURCE_EXHAUSTED\] boom-1$"):
                await client.exec_grpc_query("Fail", script.request(f"quota{index}", "RESOURCE_EXHAUSTED"))
        answered = await client.exec_grpc_query("Fail", script.request("next"))

        assert CircuitBreaker.get_or_create("ProbeService").state == CBState.CLOSED
        assert answered["attempt"] == 1
        assert script.attempts == {**{f"quota{index}": 1 for index in range(5)}, "next": 1}

    @pytest.mark.parametrize(("code", "marked"), [("RESOURCE_EXHAUSTED", True), ("NOT_FOUND", False)])
    async def test_only_a_quota_refusal_carries_the_quota_marker(
        self,
        scripted: tuple[_Scripted, ProbeClient],
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        code: str,
        marked: bool,
    ) -> None:
        """A NOT_FOUND on an absent read is an ordinary answer, not a quota refusal."""
        script, client = scripted
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)

        with caplog.at_level(logging.DEBUG, logger="digitalkin"), pytest.raises(ServerError):
            await client.exec_grpc_query("Fail", script.request("r", code))

        assert any("[VALIDATE QUOTA-NOT-BREAKER-FAILURE]" in r.getMessage() for r in caplog.records) is marked

    async def test_three_attempts_of_one_call_are_one_failure(self, scripted: tuple[_Scripted, ProbeClient]) -> None:
        script, client = scripted

        with pytest.raises(ServerError):
            await client.exec_grpc_query("Fail", script.request("r", *["UNAVAILABLE"] * 4))

        assert script.attempts == {"r": 3}
        assert CircuitBreaker.get_or_create("ProbeService").state == CBState.CLOSED

    async def test_a_call_that_succeeds_on_a_retry_resets_the_count(
        self, scripted: tuple[_Scripted, ProbeClient]
    ) -> None:
        script, client = scripted

        with pytest.raises(ServerError):
            await client.exec_grpc_query("Fail", script.request("a", "UNKNOWN"))
        await client.exec_grpc_query("Fail", script.request("b", "UNAVAILABLE", "UNAVAILABLE"))
        with pytest.raises(ServerError):
            await client.exec_grpc_query("Fail", script.request("c", "UNKNOWN"))

        assert CircuitBreaker.get_or_create("ProbeService").state == CBState.CLOSED

    async def test_open_circuit_fails_fast_without_reaching_the_service(
        self, scripted: tuple[_Scripted, ProbeClient]
    ) -> None:
        script, client = scripted
        for request_id in ("a", "b"):
            with pytest.raises(ServerError):
                await client.exec_grpc_query("Fail", script.request(request_id, "UNKNOWN"))

        with pytest.raises(TransientServerError) as error:
            await client.exec_grpc_query("Fail", script.request("rejected"))

        assert str(error.value).startswith(
            "[gRPC-client:ProbeService.Fail] Circuit open for ProbeService, retry after "
        )
        assert isinstance(error.value.__cause__, CircuitOpenError)
        assert script.attempts == {"a": 1, "b": 1}

    async def test_breakers_are_per_service_name_on_a_shared_channel(
        self, scripted: tuple[_Scripted, ProbeClient]
    ) -> None:
        """Two services behind one address share the channel, not the breaker."""
        script, client = scripted

        class _Other(ProbeClient):
            service_name = "OtherService"

        other = _Other(client.port, ["Fail"])
        assert other._channel is client._channel
        for request_id in ("a", "b"):
            with pytest.raises(ServerError):
                await client.exec_grpc_query("Fail", script.request(request_id, "UNKNOWN"))

        response = await other.exec_grpc_query("Fail", script.request("other"))

        assert response["attempt"] == 1
        assert CircuitBreaker.get_or_create("ProbeService").state == CBState.OPEN
        assert CircuitBreaker.get_or_create("OtherService").state == CBState.CLOSED


@pytest.mark.security
class TestPermissionDenied:
    """A PERMISSION_DENIED answer surfaces as PermissionDeniedError: not resent, not a health failure."""

    async def test_denied_call_is_sent_once_and_keeps_the_circuit_closed(
        self, scripted: tuple[_Scripted, ProbeClient]
    ) -> None:
        script, client = scripted

        for request_id in ("a", "b", "c"):
            with pytest.raises(PermissionDeniedError) as error:
                await client.exec_grpc_query("Fail", script.request(request_id, *["PERMISSION_DENIED"] * 4))
            assert str(error.value) == "[/probe.Svc/Fail] boom-1"

        assert script.attempts == {"a": 1, "b": 1, "c": 1}
        assert CircuitBreaker.get_or_create("ProbeService").state == CBState.CLOSED

    async def test_denied_on_a_retry_stops_the_retries(self, scripted: tuple[_Scripted, ProbeClient]) -> None:
        script, client = scripted

        with pytest.raises(PermissionDeniedError, match="boom-2"):
            await client.exec_grpc_query("Fail", script.request("r", "UNAVAILABLE", "PERMISSION_DENIED", "UNAVAILABLE"))

        assert script.attempts == {"r": 2}


@pytest.mark.concurrency
class TestConcurrentCalls:
    """One channel multiplexes concurrent calls; each keeps its own retries and its own answer."""

    async def test_interleaved_calls_do_not_share_attempt_state(self, scripted: tuple[_Scripted, ProbeClient]) -> None:
        script, client = scripted
        plans = {f"r{i}": ["UNAVAILABLE"] * (i % 3) for i in range(12)}

        responses = await asyncio.gather(
            *(client.exec_grpc_query("Fail", script.request(request_id, *codes)) for request_id, codes in plans.items())
        )

        assert [int(r["attempt"]) for r in responses] == [len(codes) + 1 for codes in plans.values()]
        assert script.attempts == {request_id: len(codes) + 1 for request_id, codes in plans.items()}
        assert CircuitBreaker.get_or_create("ProbeService").state == CBState.CLOSED
