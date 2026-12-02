"""Request-ID propagation: ``RequestContext``, the client and server interceptors, the log filter.

The round-trip class runs the two interceptors against each other over a real ``grpc.aio`` server
for the four RPC kinds: the handler reports the ambient IDs it sees, so a wrong header name, a
handler wrapped as the wrong kind or an ID leaking between calls shows up in the reply.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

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
from tests.grpc_server.grpc_server_support import ProbeServer, ProbeStub

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.timeout(15)]


@pytest.mark.unit
class TestRequestContext:
    def test_bind_keeps_only_non_empty_ids_in_declaration_order(self) -> None:
        token = RequestContext.bind(mission_id="missions:m", task_id="t1")
        try:
            assert RequestContext.current() == {"task_id": "t1", "mission_id": "missions:m"}
            assert RequestContext.as_metadata() == [("x-task-id", "t1"), ("x-mission-id", "missions:m")]
        finally:
            RequestContext.reset(token)

        assert RequestContext.current() == {}
        assert RequestContext.as_metadata() == []

    def test_nested_bind_replaces_then_reset_restores_the_outer_ids(self) -> None:
        """An inner bind is not merged with the outer one, and its reset gives the outer IDs back."""
        outer = RequestContext.bind(task_id="outer", setup_id="setups:outer")
        inner = RequestContext.bind(task_id="inner")
        try:
            assert RequestContext.current() == {"task_id": "inner"}
            RequestContext.reset(inner)
            assert RequestContext.current() == {"task_id": "outer", "setup_id": "setups:outer"}
        finally:
            RequestContext.reset(outer)

        assert RequestContext.current() == {}

    @pytest.mark.concurrency
    async def test_ids_follow_the_task_that_bound_them(self) -> None:
        """A child task inherits the IDs bound before it started; what it binds stays its own."""
        seen: dict[str, dict[str, str]] = {}
        bound: list[str] = []
        both_bound = asyncio.Event()

        async def _child(name: str) -> None:
            seen[f"{name}:inherited"] = RequestContext.current()
            RequestContext.bind(task_id=name)
            bound.append(name)
            if len(bound) == 2:
                both_bound.set()
            await both_bound.wait()
            seen[name] = RequestContext.current()

        token = RequestContext.bind(mission_id="missions:parent")
        try:
            await asyncio.gather(_child("a"), _child("b"))
            assert RequestContext.current() == {"mission_id": "missions:parent"}
        finally:
            RequestContext.reset(token)

        assert seen == {
            "a:inherited": {"mission_id": "missions:parent"},
            "b:inherited": {"mission_id": "missions:parent"},
            "a": {"task_id": "a"},
            "b": {"task_id": "b"},
        }


@pytest.mark.unit
class TestClientAugment:
    @staticmethod
    def _details(metadata: Any = None) -> grpc.aio.ClientCallDetails:
        return grpc.aio.ClientCallDetails(
            method="/svc/Method", timeout=7.5, metadata=metadata, credentials=None, wait_for_ready=True
        )

    def test_unbound_context_returns_the_details_untouched(self) -> None:
        details = self._details(grpc.aio.Metadata(("x-idempotency-key", "k")))

        assert RequestIdClientInterceptor._augment(details) is details

    def test_ids_are_appended_after_the_caller_metadata_and_the_call_options_kept(self) -> None:
        token = RequestContext.bind(task_id="t1", setup_id="setups:s", mission_id="missions:m")
        try:
            augmented = RequestIdClientInterceptor._augment(
                self._details(grpc.aio.Metadata(("x-idempotency-key", "k"), ("trace-bin", b"\x00\x01")))
            )
        finally:
            RequestContext.reset(token)

        assert list(augmented.metadata) == [
            ("x-idempotency-key", "k"),
            ("trace-bin", b"\x00\x01"),
            ("x-task-id", "t1"),
            ("x-setup-id", "setups:s"),
            ("x-mission-id", "missions:m"),
        ]
        assert (augmented.method, augmented.timeout, augmented.wait_for_ready) == ("/svc/Method", 7.5, True)

    def test_metadata_is_created_when_the_call_had_none(self) -> None:
        token = RequestContext.bind(setup_id="setups:s")
        try:
            augmented = RequestIdClientInterceptor._augment(self._details(None))
        finally:
            RequestContext.reset(token)

        assert list(augmented.metadata) == [("x-setup-id", "setups:s")]

    @pytest.mark.parametrize("existing_key", ["x-task-id", "X-Task-Id"])
    def test_an_id_the_caller_already_set_wins_and_the_others_are_still_added(self, existing_key: str) -> None:
        token = RequestContext.bind(task_id="ambient", mission_id="missions:m")
        try:
            augmented = RequestIdClientInterceptor._augment(
                self._details(grpc.aio.Metadata((existing_key, "explicit")))
            )
        finally:
            RequestContext.reset(token)

        assert list(augmented.metadata) == [(existing_key, "explicit"), ("x-mission-id", "missions:m")]


class _Echo:
    """Handlers of the four RPC kinds; each reply is the ambient IDs the handler sees."""

    @staticmethod
    def ids() -> struct_pb2.Struct:
        return ProbeServer.struct(dict(RequestContext.current()))

    @staticmethod
    async def Unary(_request: Any, _context: Any) -> Any:
        await asyncio.sleep(0)
        return _Echo.ids()

    @staticmethod
    async def UnaryFails(_request: Any, context: Any) -> Any:
        await context.abort(grpc.StatusCode.FAILED_PRECONDITION, str(sorted(RequestContext.current().items())))

    @staticmethod
    async def StreamOut(_request: Any, _context: Any) -> Any:
        for _ in range(3):
            await asyncio.sleep(0)
            yield _Echo.ids()

    @staticmethod
    async def UploadIn(request_iterator: Any, _context: Any) -> Any:
        seen = [dict(RequestContext.current()) async for _ in request_iterator]
        return ProbeServer.struct({"per_message": seen, "after": dict(RequestContext.current())})

    @staticmethod
    async def ChatBoth(request_iterator: Any, _context: Any) -> Any:
        async for _ in request_iterator:
            yield _Echo.ids()


@pytest.fixture
async def stub() -> AsyncIterator[ProbeStub]:
    names = ["Unary", "UnaryFails", "StreamOut", "UploadIn", "ChatBoth"]
    behaviors = {name: _Echo.__dict__[name].__func__ for name in names}
    async with ProbeServer(behaviors, interceptors=[RequestIdServerInterceptor()]) as server:
        channel = grpc.aio.insecure_channel(
            f"127.0.0.1:{server.port}", interceptors=RequestIdClientInterceptor.for_every_call()
        )
        try:
            yield ProbeStub(channel, names)
        finally:
            await channel.close()


@pytest.mark.grpc
@pytest.mark.wire
class TestRoundTrip:
    IDS = {"task_id": "task-1", "setup_id": "setups:s1", "mission_id": "missions:m1"}  # ruff: ignore[mutable-class-default]
    HEADERS = (("x-task-id", "task-1"), ("x-setup-id", "setups:s1"), ("x-mission-id", "missions:m1"))
    KINDS = (("Unary", 1), ("StreamOut", 3), ("UploadIn", 3), ("ChatBoth", 2))

    @staticmethod
    async def _messages() -> AsyncIterator[struct_pb2.Struct]:
        for _ in range(2):
            yield struct_pb2.Struct()

    async def _call(self, stub: ProbeStub, kind: str, metadata: Any = None) -> list[dict[str, Any]]:
        """Run one RPC of ``kind`` and return, per reply, the IDs the handler saw."""
        if kind == "Unary":
            return [dict(await stub.Unary(struct_pb2.Struct(), metadata=metadata))]
        if kind == "StreamOut":
            return [dict(reply) async for reply in stub.StreamOut(struct_pb2.Struct(), metadata=metadata)]
        if kind == "UploadIn":
            reply = await stub.UploadIn(self._messages(), metadata=metadata)
            return [dict(seen) for seen in reply["per_message"]] + [dict(reply["after"])]
        return [dict(reply) async for reply in stub.ChatBoth(self._messages(), metadata=metadata)]

    @pytest.mark.parametrize(("kind", "replies"), KINDS)
    async def test_server_binds_the_id_headers_for_the_whole_call(
        self, stub: ProbeStub, kind: str, replies: int
    ) -> None:
        """Headers sent by any client (no SDK interceptor involved) are ambient for every message of the call."""
        assert await self._call(stub, kind, self.HEADERS) == [self.IDS] * replies

    @pytest.mark.parametrize(("kind", "replies"), KINDS)
    async def test_client_sends_the_ambient_ids_on_every_kind_of_call(
        self, stub: ProbeStub, kind: str, replies: int
    ) -> None:
        """Contract: "Append ambient request IDs as ``x-*`` metadata on every outbound call"."""
        token = RequestContext.bind(**self.IDS)
        try:
            seen = await self._call(stub, kind)
        finally:
            RequestContext.reset(token)

        assert seen == [self.IDS] * replies

    @pytest.mark.parametrize("kind", [kind for kind, _ in KINDS])
    async def test_a_call_without_ids_sees_none_even_after_a_call_that_had_some(
        self, stub: ProbeStub, kind: str
    ) -> None:
        """The server resets the IDs when a call ends: the next call on the connection starts clean."""
        assert await self._call(stub, kind, self.HEADERS) != []

        assert set(map(frozenset, await self._call(stub, kind))) == {frozenset()}

    async def test_only_the_ids_that_were_bound_travel(self, stub: ProbeStub) -> None:
        token = RequestContext.bind(setup_id="setups:only")
        try:
            assert await self._call(stub, "Unary") == [{"setup_id": "setups:only"}]
        finally:
            RequestContext.reset(token)

    async def test_ids_are_bound_while_a_failing_handler_runs(self, stub: ProbeStub) -> None:
        token = RequestContext.bind(task_id="task-1", mission_id="missions:m1")
        try:
            with pytest.raises(grpc.aio.AioRpcError) as error:
                await stub.UnaryFails(struct_pb2.Struct())
        finally:
            RequestContext.reset(token)

        assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
        assert error.value.details() == "[('mission_id', 'missions:m1'), ('task_id', 'task-1')]"
        assert await self._call(stub, "Unary") == [{}]

    @pytest.mark.concurrency
    async def test_concurrent_calls_of_mixed_kinds_keep_their_own_ids(self, stub: ProbeStub) -> None:
        """Server side: 24 interleaved calls, each with its own headers, none sees a neighbour's."""
        kinds = [kind for kind, _ in self.KINDS]

        results = await asyncio.gather(
            *(
                self._call(stub, kinds[i % 4], (("x-task-id", f"task-{i}"), ("x-mission-id", f"missions:{i % 3}")))
                for i in range(24)
            )
        )

        for index, seen in enumerate(results):
            assert (
                seen == [{"task_id": f"task-{index}", "mission_id": f"missions:{index % 3}"}] * self.KINDS[index % 4][1]
            )

    @pytest.mark.concurrency
    async def test_concurrent_client_tasks_send_their_own_ambient_ids(self, stub: ProbeStub) -> None:
        async def _one(index: int) -> list[dict[str, Any]]:
            RequestContext.bind(task_id=f"task-{index}", mission_id=f"missions:{index % 3}")
            await asyncio.sleep(0)
            return await self._call(stub, "Unary")

        results = await asyncio.gather(*(_one(i) for i in range(24)))

        assert results == [[{"task_id": f"task-{i}", "mission_id": f"missions:{i % 3}"}] for i in range(24)]


@pytest.mark.grpc
@pytest.mark.edge_case
class TestForeignHeaders:
    """Headers the interceptor does not own (tracing, custom ``*-bin``) must not change the call's outcome."""

    @pytest.mark.parametrize(
        ("headers", "seen"),
        [
            ((("x-task-id", "task-1"), ("trace-bin", b"\xff\x00\x9c")), {"task_id": "task-1"}),
            ((("x-cloud-trace-bin", b"\x00\x80\xfe\xff"),), {}),
        ],
        ids=["with_ids", "without_ids"],
    )
    @pytest.mark.xfail(
        strict=True,
        reason="BUG: RequestIdServerInterceptor decodes every inbound metadata value as UTF-8; a binary header "
        "that is not UTF-8 (grpc-trace-bin, any *-bin) raises UnicodeDecodeError and the RPC fails with UNKNOWN",
    )
    async def test_binary_header_that_is_not_utf8_does_not_fail_the_call(
        self, stub: ProbeStub, headers: Any, seen: dict[str, str]
    ) -> None:
        reply = await stub.Unary(struct_pb2.Struct(), metadata=headers, timeout=5)

        assert dict(reply) == seen

    async def test_utf8_binary_header_and_unrelated_text_headers_are_ignored(self, stub: ProbeStub) -> None:
        reply = await stub.Unary(
            struct_pb2.Struct(),
            metadata=(("x-user-id", "u-1"), ("trace-bin", b"ascii"), ("x-mission-id", "missions:m1")),
        )

        assert dict(reply) == {"mission_id": "missions:m1"}


@pytest.mark.unit
class TestServerInterceptorWrapping:
    @staticmethod
    async def _intercept(handler: Any, metadata: Any) -> Any:
        async def _continuation(_details: Any) -> Any:  # ruff: ignore[unused-async]
            return handler

        class _CallDetails(grpc.HandlerCallDetails):
            method = "/svc/Method"
            invocation_metadata = metadata

        return await RequestIdServerInterceptor().intercept_service(_continuation, _CallDetails())

    async def test_unknown_method_stays_unknown(self) -> None:
        assert await self._intercept(None, [("x-task-id", "t1")]) is None

    @pytest.mark.parametrize("metadata", [None, (), [("x-user-id", "u1"), ("x-task-id", "")]])
    async def test_handler_is_returned_as_is_when_no_id_header_has_a_value(self, metadata: Any) -> None:
        async def _behavior(request: Any, context: Any) -> Any:  # ruff: ignore[unused-async]
            return request

        handler = grpc.unary_unary_rpc_method_handler(_behavior)

        assert await self._intercept(handler, metadata) is handler

    async def test_wrapped_handler_keeps_its_kind_and_serializers_and_resets_after_an_error(self) -> None:
        async def _behavior(request: Any, context: Any) -> Any:  # ruff: ignore[unused-async]
            msg = f"boom with {RequestContext.current()}"
            raise RuntimeError(msg)

        handler = grpc.unary_unary_rpc_method_handler(
            _behavior,
            request_deserializer=struct_pb2.Struct.FromString,
            response_serializer=struct_pb2.Struct.SerializeToString,
        )

        wrapped = await self._intercept(handler, [("x-mission-id", b"missions:m")])

        assert (wrapped.request_streaming, wrapped.response_streaming) == (False, False)
        assert wrapped.request_deserializer is handler.request_deserializer
        assert wrapped.response_serializer is handler.response_serializer
        with pytest.raises(RuntimeError, match=r"boom with \{'mission_id': 'missions:m'\}"):
            await wrapped.unary_unary(struct_pb2.Struct(), None)
        assert RequestContext.current() == {}

    @pytest.mark.parametrize("fail_after", [None, 1], ids=["exhausted", "failed_mid_stream"])
    async def test_wrapped_stream_binds_for_every_message_and_resets_when_it_ends(self, fail_after: int | None) -> None:
        """Driven in the caller's own task: the IDs exist while the stream runs and are gone once it ends."""

        async def _behavior(request: Any, context: Any) -> Any:  # ruff: ignore[unused-async]
            for index in range(3):
                if index == fail_after:
                    msg = "stream broke"
                    raise RuntimeError(msg)
                yield dict(RequestContext.current())

        handler = grpc.unary_stream_rpc_method_handler(_behavior)
        wrapped = await self._intercept(handler, [("x-task-id", "t9"), ("x-setup-id", "setups:s9")])
        seen: list[dict[str, str]] = []

        if fail_after is None:
            seen.extend([message async for message in wrapped.unary_stream(struct_pb2.Struct(), None)])
        else:
            with pytest.raises(RuntimeError, match="stream broke"):
                async for message in wrapped.unary_stream(struct_pb2.Struct(), None):
                    seen.append(message)  # ruff: ignore[manual-list-comprehension]

        assert (wrapped.request_streaming, wrapped.response_streaming) == (False, True)
        assert seen == [{"task_id": "t9", "setup_id": "setups:s9"}] * (3 if fail_after is None else fail_after)
        assert RequestContext.current() == {}


@pytest.mark.unit
class TestLogFilter:
    @staticmethod
    def _record() -> logging.LogRecord:
        return logging.LogRecord("n", logging.INFO, "p", 1, "msg", None, None)

    def test_ambient_ids_are_added_and_an_explicit_extra_is_kept(self) -> None:
        token = RequestContext.bind(task_id="ambient-task", setup_id="setups:s")
        try:
            record = self._record()
            record.task_id = "explicit"

            assert RequestIdLogFilter().filter(record) is True
        finally:
            RequestContext.reset(token)

        assert (record.task_id, record.setup_id) == ("explicit", "setups:s")
        assert "mission_id" not in record.__dict__

    def test_unbound_context_adds_nothing_and_never_drops_the_record(self) -> None:
        record = self._record()

        assert RequestIdLogFilter().filter(record) is True
        assert not {"task_id", "setup_id", "mission_id"} & set(record.__dict__)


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
        await GrpcClientWrapper.close_all_cached_channels()
        await server.stop(0)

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
