"""Tests for request-ID propagation: RequestContext + interceptors + log filter."""

from __future__ import annotations

import logging
from typing import Any
from unittest.mock import MagicMock

import grpc
import grpc.aio
import pytest
from google.protobuf import struct_pb2

from digitalkin.grpc_servers.interceptors.request_ids import (
    RequestContext,
    RequestIdClientInterceptor,
    RequestIdServerInterceptor,
)
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.logger import RequestIdLogFilter
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import SecurityMode

pytestmark = [pytest.mark.timeout(10)]


def _details(metadata: Any = None) -> grpc.aio.ClientCallDetails:
    return grpc.aio.ClientCallDetails(
        method="/svc/Method",
        timeout=None,
        metadata=metadata,
        credentials=None,
        wait_for_ready=None,
    )


class TestRequestContext:
    def test_bind_reset_and_current(self) -> None:
        token = RequestContext.bind(task_id="t1", setup_id="setups:s", mission_id="missions:m")
        try:
            assert RequestContext.current() == {"task_id": "t1", "setup_id": "setups:s", "mission_id": "missions:m"}
        finally:
            RequestContext.reset(token)
        assert RequestContext.current() == {}

    def test_bind_drops_empty(self) -> None:
        token = RequestContext.bind(task_id="t1")
        try:
            assert RequestContext.current() == {"task_id": "t1"}
        finally:
            RequestContext.reset(token)

    def test_as_metadata_only_non_empty(self) -> None:
        token = RequestContext.bind(task_id="t1", mission_id="missions:m")
        try:
            assert RequestContext.as_metadata() == [("x-task-id", "t1"), ("x-mission-id", "missions:m")]
        finally:
            RequestContext.reset(token)


class TestClientInterceptor:
    def test_augment_appends_headers(self) -> None:
        token = RequestContext.bind(task_id="t1", setup_id="setups:s", mission_id="missions:m")
        try:
            new = RequestIdClientInterceptor().augment(_details())
            keys = {k for k, _ in new.metadata}
            assert {"x-task-id", "x-setup-id", "x-mission-id"} <= keys
        finally:
            RequestContext.reset(token)

    def test_augment_passthrough_when_unbound(self) -> None:
        details = _details()
        assert RequestIdClientInterceptor().augment(details) is details

    def test_augment_skips_existing_key(self) -> None:
        token = RequestContext.bind(task_id="ctx-task")
        try:
            md = grpc.aio.Metadata()
            md.add("x-task-id", "existing")
            new = RequestIdClientInterceptor().augment(_details(md))
            values = [v for k, v in new.metadata if k == "x-task-id"]
            assert values == ["existing"]
        finally:
            RequestContext.reset(token)


class TestServerInterceptor:
    async def test_binds_ids_from_metadata_and_resets(self) -> None:
        captured: dict[str, str] = {}

        async def behavior(request: Any, context: Any) -> str:  # ruff: ignore[unused-async]
            captured.update(RequestContext.current())
            return "ok"

        handler = grpc.unary_unary_rpc_method_handler(behavior)

        async def continuation(hcd: Any) -> Any:  # ruff: ignore[unused-async]
            return handler

        hcd = MagicMock()
        hcd.invocation_metadata = [("x-task-id", "t1"), ("x-mission-id", "missions:m")]

        wrapped = await RequestIdServerInterceptor().intercept_service(continuation, hcd)
        result = await wrapped.unary_unary("req", MagicMock())

        assert result == "ok"
        assert captured == {"task_id": "t1", "mission_id": "missions:m"}
        assert RequestContext.current() == {}  # reset after the call

    async def test_no_ids_returns_handler_unwrapped(self) -> None:
        handler = grpc.unary_unary_rpc_method_handler(lambda _r, _c: "ok")

        async def continuation(hcd: Any) -> Any:  # ruff: ignore[unused-async]
            return handler

        hcd = MagicMock()
        hcd.invocation_metadata = []
        wrapped = await RequestIdServerInterceptor().intercept_service(continuation, hcd)
        assert wrapped is handler


class TestLogFilter:
    def _record(self) -> logging.LogRecord:
        return logging.LogRecord("n", logging.INFO, "p", 1, "msg", None, None)

    def test_injects_ambient_ids(self) -> None:
        token = RequestContext.bind(task_id="t1", setup_id="setups:s")
        try:
            record = self._record()
            assert RequestIdLogFilter().filter(record) is True
            assert record.task_id == "t1"  # type: ignore[attr-defined]
            assert record.setup_id == "setups:s"  # type: ignore[attr-defined]
        finally:
            RequestContext.reset(token)

    def test_does_not_clobber_explicit_extra(self) -> None:
        token = RequestContext.bind(task_id="ctx-task")
        try:
            record = self._record()
            record.task_id = "explicit"  # type: ignore[attr-defined]
            RequestIdLogFilter().filter(record)
            assert record.task_id == "explicit"  # type: ignore[attr-defined]
        finally:
            RequestContext.reset(token)


class _EchoHandler(grpc.GenericRpcHandler):
    """Serves one RPC per call shape; each answers the request-ID headers it received."""

    def service(self, handler_call_details: Any) -> Any:
        md = {k: v for k, v in handler_call_details.invocation_metadata if k.startswith("x-")}
        reply = struct_pb2.Struct()
        reply.update(md)
        kw = {
            "request_deserializer": struct_pb2.Struct.FromString,
            "response_serializer": struct_pb2.Struct.SerializeToString,
        }

        async def uu(request: Any, context: Any) -> Any:  # ruff: ignore[unused-async]
            return reply

        async def us(request: Any, context: Any) -> Any:  # ruff: ignore[unused-async]
            yield reply

        async def su(request_iterator: Any, context: Any) -> Any:
            async for _ in request_iterator:
                pass
            return reply

        async def ss(request_iterator: Any, context: Any) -> Any:
            async for _ in request_iterator:
                yield reply

        return {
            "/probe.Svc/UU": grpc.unary_unary_rpc_method_handler(uu, **kw),
            "/probe.Svc/US": grpc.unary_stream_rpc_method_handler(us, **kw),
            "/probe.Svc/SU": grpc.stream_unary_rpc_method_handler(su, **kw),
            "/probe.Svc/SS": grpc.stream_stream_rpc_method_handler(ss, **kw),
        }.get(handler_call_details.method)


@pytest.mark.grpc
@pytest.mark.regression
class TestRequestIdsOnEveryCallShape:
    """The channel built by ``GrpcClientWrapper`` stamps request IDs on all four call shapes."""

    @pytest.fixture
    async def channel(self) -> Any:
        server = grpc.aio.server()
        server.add_generic_rpc_handlers((_EchoHandler(),))
        port = server.add_insecure_port("[::]:0")
        await server.start()
        wrapper = GrpcClientWrapper()
        chan = wrapper._init_channel(ClientConfig(host="localhost", port=port, security=SecurityMode.INSECURE))
        yield chan
        await chan.close()
        await server.stop(0)
        GrpcClientWrapper._channel_cache.clear()
        GrpcClientWrapper._ref_counts.clear()

    @staticmethod
    def _kw() -> dict[str, Any]:
        return {
            "request_serializer": struct_pb2.Struct.SerializeToString,
            "response_deserializer": struct_pb2.Struct.FromString,
        }

    @staticmethod
    async def _requests() -> Any:
        yield struct_pb2.Struct()
        yield struct_pb2.Struct()

    @staticmethod
    def _expected() -> dict[str, str]:
        return {"x-task-id": "t1", "x-setup-id": "setups:s", "x-mission-id": "missions:m"}

    async def test_unary_unary(self, channel: Any) -> None:
        token = RequestContext.bind("t1", "setups:s", "missions:m")
        try:
            got = await channel.unary_unary("/probe.Svc/UU", **self._kw())(struct_pb2.Struct())
        finally:
            RequestContext.reset(token)
        assert dict(got.items()) == self._expected()

    async def test_unary_stream(self, channel: Any) -> None:
        token = RequestContext.bind("t1", "setups:s", "missions:m")
        try:
            frames = [f async for f in channel.unary_stream("/probe.Svc/US", **self._kw())(struct_pb2.Struct())]
        finally:
            RequestContext.reset(token)
        assert [dict(f.items()) for f in frames] == [self._expected()]

    async def test_stream_unary(self, channel: Any) -> None:
        token = RequestContext.bind("t1", "setups:s", "missions:m")
        try:
            got = await channel.stream_unary("/probe.Svc/SU", **self._kw())(self._requests())
        finally:
            RequestContext.reset(token)
        assert dict(got.items()) == self._expected()

    async def test_stream_stream(self, channel: Any) -> None:
        token = RequestContext.bind("t1", "setups:s", "missions:m")
        try:
            frames = [f async for f in channel.stream_stream("/probe.Svc/SS", **self._kw())(self._requests())]
        finally:
            RequestContext.reset(token)
        assert [dict(f.items()) for f in frames] == [self._expected()] * 2

    async def test_no_ids_bound_sends_none(self, channel: Any) -> None:
        got = await channel.stream_unary("/probe.Svc/SU", **self._kw())(self._requests())
        assert dict(got.items()) == {}
