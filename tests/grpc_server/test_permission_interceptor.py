"""PermissionClientInterceptor: a PERMISSION_DENIED unary reply becomes ``PermissionDeniedError``.

The unit class drives the interceptor's one decision (which status is converted, how the message
is built) with a scripted downstream call; the round-trip class runs real ``grpc.aio`` round-trips,
including the regression guard that the conversion leaves no ``__del__`` noise behind.
"""

from __future__ import annotations

import asyncio
import gc
import sys
from typing import Any

import grpc
import grpc.aio
import pytest

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.interceptors.permission import PermissionClientInterceptor
from tests.grpc_server.grpc_server_support import ProbeServer, ProbeStub

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.timeout(15)]


class _DownstreamCall:
    """What the continuation hands back: an aio call that, awaited, raises its status like a failed real call."""

    def __init__(self, code: grpc.StatusCode, details: str | None = "") -> None:
        self._code = code
        self._details = details

    def __await__(self) -> Any:
        if self._code != grpc.StatusCode.OK:
            raise grpc.aio.AioRpcError(self._code, grpc.aio.Metadata(), grpc.aio.Metadata(), details=self._details)
        return "reply"
        yield  # unreachable; makes this method a generator, so the call is awaitable

    async def code(self) -> grpc.StatusCode:
        return self._code

    async def details(self) -> str | None:
        return self._details

    @staticmethod
    async def intercept(call: _DownstreamCall, method: str | bytes = "/storage.v1.StorageService/ReadRecord") -> Any:
        details = grpc.aio.ClientCallDetails(
            method=method, timeout=None, metadata=None, credentials=None, wait_for_ready=None
        )

        async def _continuation(_details: Any, _request: Any) -> _DownstreamCall:  # ruff: ignore[unused-async]
            return call

        return await PermissionClientInterceptor().intercept_unary_unary(_continuation, details, object())


@pytest.mark.unit
class TestConversionDecision:
    async def test_a_successful_call_is_returned_itself(self) -> None:
        call = _DownstreamCall(grpc.StatusCode.OK)

        assert await _DownstreamCall.intercept(call) is call

    @pytest.mark.parametrize(
        "code", [c for c in grpc.StatusCode if c not in {grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.OK}]
    )
    async def test_every_other_status_returns_the_downstream_call_itself(self, code: grpc.StatusCode) -> None:
        """UNAUTHENTICATED included: only PERMISSION_DENIED is a permission refusal."""
        call = _DownstreamCall(code, "permission denied")

        assert await _DownstreamCall.intercept(call) is call

    @pytest.mark.parametrize(
        ("method", "details", "message"),
        [
            ("/storage.v1.StorageService/ReadRecord", "tenant mismatch", "tenant mismatch"),
            (b"/storage.v1.StorageService/ReadRecord", "tenant mismatch", "tenant mismatch"),
            ("/storage.v1.StorageService/ReadRecord", "", "permission denied"),
            ("/storage.v1.StorageService/ReadRecord", None, "permission denied"),
        ],
        ids=["str_method", "bytes_method", "empty_details", "no_details"],
    )
    async def test_denied_call_raises_naming_the_method_and_the_reason(
        self, method: str | bytes, details: str | None, message: str
    ) -> None:
        denied = await _DownstreamCall.intercept(_DownstreamCall(grpc.StatusCode.PERMISSION_DENIED, details), method)

        with pytest.raises(PermissionDeniedError) as error:
            await denied

        assert str(error.value) == f"[/storage.v1.StorageService/ReadRecord] {message}"
        assert isinstance(error.value, ServerError)

    async def test_denied_call_is_a_finished_call_that_raises_on_every_await(self) -> None:
        """Grpc's own interceptor plumbing inspects the returned call: it must look terminal."""
        denied = await _DownstreamCall.intercept(_DownstreamCall(grpc.StatusCode.PERMISSION_DENIED, "no"))

        assert isinstance(denied, grpc.aio.UnaryUnaryCall)
        assert (denied.done(), denied.cancelled(), denied.cancel()) == (True, False, False)
        assert await denied.code() == grpc.StatusCode.PERMISSION_DENIED
        assert await denied.details() == "no"
        assert list(await denied.trailing_metadata()) == []
        for _ in range(2):
            with pytest.raises(PermissionDeniedError):
                await denied


class _Backend:
    """``Call`` denies when asked to, else echoes; ``StreamCall`` always denies."""

    @staticmethod
    async def Call(request: Any, context: grpc.aio.ServicerContext) -> Any:
        if "abort" in request:
            await context.abort(grpc.StatusCode[request["abort"]], request["details"])
        return request

    @staticmethod
    async def StreamCall(request: Any, context: grpc.aio.ServicerContext) -> Any:
        await context.abort(grpc.StatusCode.PERMISSION_DENIED, "stream denied")
        yield request


@pytest.fixture
async def stub() -> Any:
    """A stub on a channel carrying the interceptor, against a real server.

    Yields:
        The stub.
    """
    async with ProbeServer({"Call": _Backend.Call, "StreamCall": _Backend.StreamCall}) as server:
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{server.port}", interceptors=[PermissionClientInterceptor()])
        try:
            yield ProbeStub(channel, ["Call", "StreamCall"])
        finally:
            await channel.close()


@pytest.mark.grpc
@pytest.mark.wire
class TestRealRoundTrip:
    @pytest.mark.regression
    async def test_denial_is_converted_without_unraisable_noise(self, stub: Any) -> None:
        """Raising from the interceptor leaked into the intercepted call's ``__del__``; awaiting must not."""
        unraisable: list[str] = []
        previous_hook = sys.unraisablehook
        sys.unraisablehook = lambda arg: unraisable.append(repr(arg.exc_value))
        try:
            with pytest.raises(PermissionDeniedError) as error:
                await stub.Call(ProbeServer.struct({"abort": "PERMISSION_DENIED", "details": "tenant mismatch"}))
            gc.collect()
        finally:
            sys.unraisablehook = previous_hook

        assert str(error.value) == "[/probe.Svc/Call] tenant mismatch"
        assert unraisable == []

    async def test_denial_without_details_still_names_the_method(self, stub: Any) -> None:
        with pytest.raises(PermissionDeniedError) as error:
            await stub.Call(ProbeServer.struct({"abort": "PERMISSION_DENIED", "details": ""}))

        assert str(error.value) == "[/probe.Svc/Call] permission denied"

    @pytest.mark.parametrize("code", ["NOT_FOUND", "UNAUTHENTICATED", "UNAVAILABLE", "INTERNAL"])
    async def test_other_statuses_stay_rpc_errors_with_code_and_details(self, stub: Any, code: str) -> None:
        """The retry and breaker logic of ``exec_grpc_query`` reads ``code()`` on these."""
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await stub.Call(ProbeServer.struct({"abort": code, "details": "permission denied"}))

        assert error.value.code() == grpc.StatusCode[code]
        assert error.value.details() == "permission denied"

    async def test_successful_reply_is_returned_unchanged(self, stub: Any) -> None:
        payload = {"id": "records:1", "big": float(2**53 + 2), "nested": {"ratio": 0.1, "tags": ["a", None]}}

        reply = await stub.Call(ProbeServer.struct(payload))

        assert reply == ProbeServer.struct(payload)

    @pytest.mark.edge_case
    @pytest.mark.parametrize("key", ["X-Trace", "bad key"])
    async def test_a_call_grpc_refuses_before_starting_surfaces_its_error(self, stub: Any, key: str) -> None:
        """An illegal metadata key never gets a status: the interceptor must not wait for one."""
        unraisable: list[str] = []
        previous_hook = sys.unraisablehook
        sys.unraisablehook = lambda arg: unraisable.append(repr(arg.exc_value))
        try:
            with pytest.raises(Exception) as error:  # ruff: ignore[pytest-raises-too-broad]
                await asyncio.wait_for(stub.Call(ProbeServer.struct({}), metadata=((key, "v"),)), timeout=2.0)
            gc.collect()
        finally:
            sys.unraisablehook = previous_hook

        assert not isinstance(error.value, asyncio.TimeoutError)
        assert unraisable == []

    @pytest.mark.edge_case
    async def test_server_stream_denial_is_outside_the_interceptor(self, stub: Any) -> None:
        """Only unary-unary calls are covered: a denied stream still raises the raw ``AioRpcError``."""
        with pytest.raises(grpc.aio.AioRpcError) as error:
            async for _ in stub.StreamCall(ProbeServer.struct({})):
                pass

        assert error.value.code() == grpc.StatusCode.PERMISSION_DENIED

    @pytest.mark.concurrency
    async def test_concurrent_denied_and_allowed_calls_keep_their_own_outcome(self, stub: Any) -> None:
        requests = [
            ProbeServer.struct({"abort": "PERMISSION_DENIED", "details": f"denied-{i}"} if i % 3 == 0 else {"i": i})
            for i in range(30)
        ]

        results = await asyncio.gather(*(stub.Call(r) for r in requests), return_exceptions=True)

        for i, result in enumerate(results):
            if i % 3 == 0:
                assert type(result) is PermissionDeniedError
                assert str(result) == f"[/probe.Svc/Call] denied-{i}"
            else:
                assert result["i"] == i
