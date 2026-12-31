"""BaseServer on real listening sockets: what a client reaches after start, and after stop.

Every server here is created by ``BaseServer`` itself from the ``SERVER_*`` environment, bound to a
free loopback port, and queried over the wire: health statuses, both reflection services, the
interceptor chain, TLS and mutual TLS with certificates signed by a throwaway CA. No ``grpc.server``
is patched, so a wrong argument to grpc shows as a call that fails.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import socket
import threading
import time
import warnings
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.module.v1 import module_dto_pb2, module_service_pb2, module_service_pb2_grpc
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from google.protobuf import struct_pb2
from grpc_health.v1 import health_pb2, health_pb2_grpc
from grpc_reflection.v1alpha import reflection_pb2

from digitalkin.grpc_servers._base_server import BaseServer
from digitalkin.grpc_servers.exceptions import ConfigurationError, SecurityError, ServerStateError, ServicerError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.settings.certificate import get_certificate_settings
from digitalkin.models.settings.server.server import get_server_settings
from tests.grpc_server.grpc_server_support import ProbeClient

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from pathlib import Path
    from typing import Self

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.timeout(30)]

MODULE_SERVICE = "agentic_mesh_protocol.module.v1.ModuleService"
HEALTH = "grpc.health.v1.Health"
REFLECTION_NAMES = ["grpc.reflection.v1alpha.ServerReflection", "grpc.reflection.v1.ServerReflection"]


class _Server(BaseServer):
    """Concrete ``BaseServer``: registers the protocol's ModuleService, plus what the test adds."""

    def __init__(self, interceptors: Any = None, more: Callable[[_Server], None] | None = None) -> None:
        super().__init__(interceptors)
        self.more = more

    def _register_servicers(self) -> None:
        self.register_servicer(
            module_service_pb2_grpc.ModuleServiceServicer(),
            module_service_pb2_grpc.add_ModuleServiceServicer_to_server,
            service_descriptor=module_service_pb2.DESCRIPTOR,
        )
        if self.more is not None:
            self.more(self)


class _SlowInput(module_service_pb2_grpc.ModuleServiceServicer):
    """Answers ``GetModuleInput`` half a second after the call arrives; ``entered`` is set on arrival.

    The async server gets a coroutine handler, the sync server a blocking one.
    """

    def __init__(self, mode: str) -> None:
        self.entered = threading.Event()
        if mode == "sync":
            self.GetModuleInput = self._blocking  # type: ignore[method-assign]

    async def GetModuleInput(self, request: Any, context: Any) -> Any:
        self.entered.set()
        await asyncio.sleep(0.5)
        return module_dto_pb2.GetModuleInputResponse()

    def _blocking(self, request: Any, context: Any) -> Any:
        self.entered.set()
        time.sleep(0.5)
        return module_dto_pb2.GetModuleInputResponse()


class _SlowServer(_Server):
    """``BaseServer`` serving ``_SlowInput`` as its ModuleService."""

    def __init__(self, mode: str) -> None:
        super().__init__()
        self.servicer = _SlowInput(mode)

    def _register_servicers(self) -> None:
        self.register_servicer(
            self.servicer,
            module_service_pb2_grpc.add_ModuleServiceServicer_to_server,
            service_descriptor=module_service_pb2.DESCRIPTOR,
        )


class _Relay:
    """TCP relay between a client and the server; counts the bytes the server sends back."""

    def __init__(self, upstream_port: int) -> None:
        self.upstream_port = upstream_port
        self.downstream = 0
        self.port = 0
        self._server: asyncio.Server | None = None
        self._pumps: set[asyncio.Task[None]] = set()

    async def __aenter__(self) -> Self:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_exc: object) -> None:
        assert self._server is not None
        self._server.close()
        for pump in self._pumps:
            pump.cancel()
        await asyncio.gather(*self._pumps, return_exceptions=True)

    async def _accept(self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        server_reader, server_writer = await asyncio.open_connection("127.0.0.1", self.upstream_port)
        for pump in (
            self._pump(client_reader, server_writer, downstream=False),
            self._pump(server_reader, client_writer, downstream=True),
        ):
            self._pumps.add(asyncio.ensure_future(pump))

    async def _pump(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, downstream: bool) -> None:
        try:
            while chunk := await reader.read(65536):
                if downstream:
                    self.downstream += len(chunk)
                writer.write(chunk)
                await writer.drain()
        finally:
            writer.close()


class _BigReply(grpc.GenericRpcHandler):
    """``/probe.Svc/Big``: answers a Struct holding 200 000 identical characters."""

    def __init__(self) -> None:
        self._handler = grpc.unary_unary_rpc_method_handler(
            self.big,
            request_deserializer=struct_pb2.Struct.FromString,
            response_serializer=struct_pb2.Struct.SerializeToString,
        )

    def service(self, handler_call_details: grpc.HandlerCallDetails) -> Any:
        return self._handler if handler_call_details.method == "/probe.Svc/Big" else None

    async def big(self, request: Any, context: Any) -> Any:
        reply = struct_pb2.Struct()
        reply["text"] = "a" * 200_000
        return reply


class _Listen:
    """Points the ``SERVER_*`` settings at a free loopback port and talks to what listens there."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, mode: str = "async", **env: str) -> None:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.port = probe.getsockname()[1]
        monkeypatch.setenv("SERVER_CHANNEL_HOST", "127.0.0.1")
        monkeypatch.setenv("SERVER_CHANNEL_PORT", str(self.port))
        monkeypatch.setenv("SERVER_CHANNEL_COMMUNICATION_MODE", mode)
        monkeypatch.setenv("SERVER_CHANNEL_SECURITY", "insecure")
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        get_server_settings.cache_clear()
        get_certificate_settings.cache_clear()
        self.channels: list[grpc.aio.Channel] = []

    def channel(self, credentials: grpc.ChannelCredentials | None = None) -> grpc.aio.Channel:
        if credentials is None:
            channel = grpc.aio.insecure_channel(f"127.0.0.1:{self.port}")
        else:
            channel = grpc.aio.secure_channel(f"localhost:{self.port}", credentials)
        self.channels.append(channel)
        return channel

    async def health(self, service: str = "", credentials: grpc.ChannelCredentials | None = None) -> str:
        """Health status of ``service`` as a client reads it, or the status code of the failed call."""
        try:
            reply = await health_pb2_grpc.HealthStub(self.channel(credentials)).Check(
                health_pb2.HealthCheckRequest(service=service), timeout=3
            )
        except grpc.aio.AioRpcError as error:
            return error.code().name
        return health_pb2.HealthCheckResponse.ServingStatus.Name(reply.status)

    async def reflected_services(self, reflection_service: str) -> list[str] | str:
        call = self.channel().stream_stream(
            f"/{reflection_service}/ServerReflectionInfo",
            request_serializer=reflection_pb2.ServerReflectionRequest.SerializeToString,
            response_deserializer=reflection_pb2.ServerReflectionResponse.FromString,
        )(iter([reflection_pb2.ServerReflectionRequest(list_services="")]), timeout=3)
        try:
            return [service.name async for reply in call for service in reply.list_services_response.service]
        except grpc.aio.AioRpcError as error:
            return error.code().name

    async def reflection_status(self, reflection_service: str) -> str:
        """Status of a reflection call that sends no message: ``OK`` when served, ``UNIMPLEMENTED`` when not.

        Streaming a request into an unregistered method races the server's UNIMPLEMENTED reply and can
        surface as INTERNAL (RST_STREAM); a call that only half-closes cannot race.
        """
        call = self.channel().stream_stream(
            f"/{reflection_service}/ServerReflectionInfo",
            request_serializer=reflection_pb2.ServerReflectionRequest.SerializeToString,
            response_deserializer=reflection_pb2.ServerReflectionResponse.FromString,
        )(iter(()), timeout=3)
        try:
            async for _ in call:
                pass
        except grpc.aio.AioRpcError as error:
            return error.code().name
        return "OK"

    async def close(self) -> None:
        for channel in self.channels:
            await channel.close()


@pytest.fixture
async def listen(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Callable[..., _Listen]]:
    opened: list[_Listen] = []

    def _listen(mode: str = "async", **env: str) -> _Listen:
        opened.append(_Listen(monkeypatch, mode, **env))
        return opened[-1]

    yield _listen
    for endpoint in opened:
        await endpoint.close()
    await GrpcClientWrapper.close_all_cached_channels()


@pytest.mark.unit
class TestRegisterServicer:
    def test_registering_before_the_server_exists_is_refused_and_tracks_nothing(self) -> None:
        server = _Server()

        with pytest.raises(ServicerError, match=r"^Server must be created before registering servicers$"):
            server._register_servicers()

        assert (server._servicers, server._service_names) == ([], [])

    async def test_failed_registration_tracks_neither_the_servicer_nor_its_names(
        self, listen: Callable[..., _Listen]
    ) -> None:
        listen()
        server = _Server()
        server.server = server._create_server()

        def _refuse(_servicer: Any, _server: Any) -> None:
            msg = "duplicate method"
            raise ValueError(msg)

        with pytest.raises(ServicerError, match=r"^Failed to register servicer: duplicate method$") as error:
            server.register_servicer(
                object(), _refuse, service_descriptor=module_service_pb2.DESCRIPTOR, service_names=["a.B"]
            )

        assert isinstance(error.value.__cause__, ValueError)
        assert (server._servicers, server._service_names) == ([], [])

    async def test_names_from_explicit_lists_and_descriptors_are_kept_once_in_first_seen_order(
        self, listen: Callable[..., _Listen]
    ) -> None:
        listen()
        server = _Server()
        server.server = server._create_server()
        first, second = object(), object()

        server.register_servicer(first, lambda _s, _g: None, service_names=["z.Last", MODULE_SERVICE, "z.Last"])
        server.register_servicer(
            second,
            lambda _s, _g: None,
            service_descriptor=module_service_pb2.DESCRIPTOR,
            service_names=["a.First"],
        )
        server.register_servicer(second, lambda _s, _g: None, service_descriptor=health_pb2.DESCRIPTOR)

        assert server._service_names == ["z.Last", MODULE_SERVICE, "a.First", HEALTH]
        assert server._servicers == [first, second, second]


@pytest.mark.contract
class TestServing:
    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_started_server_reports_every_registered_service_healthy_and_no_other(
        self, listen: Callable[..., _Listen], mode: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        endpoint = listen(mode)
        server = _Server()

        with caplog.at_level("INFO", logger="digitalkin"):
            await server.start_async()
        address = get_server_settings().channel.address
        assert [m for m in caplog.messages if "started" in m] == [f"Server started on {address}"]
        statuses = {name: await endpoint.health(name) for name in ("", MODULE_SERVICE, HEALTH, "unknown.Service")}
        await server.stop_async()

        assert statuses == {"": "SERVING", MODULE_SERVICE: "SERVING", HEALTH: "SERVING", "unknown.Service": "NOT_FOUND"}

    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_both_reflection_versions_list_the_same_services(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        """v1-first clients (Postman 10+) and v1alpha clients (grpcurl) must discover the same services."""
        endpoint = listen(mode)
        server = _Server()

        await server.start_async()
        listed = [await endpoint.reflected_services(name) for name in REFLECTION_NAMES]
        await server.stop_async()

        assert sorted(listed[0]) == sorted([MODULE_SERVICE, HEALTH, *REFLECTION_NAMES])
        assert listed[1] == listed[0]

    async def test_reflection_can_be_switched_off_without_touching_the_services(
        self, listen: Callable[..., _Listen]
    ) -> None:
        endpoint = listen(SERVER_REFLECTION="false")
        server = _Server()

        await server.start_async()
        statuses = [await endpoint.reflection_status(name) for name in REFLECTION_NAMES]
        health = await endpoint.health(MODULE_SERVICE)
        await server.stop_async()

        assert statuses == ["UNIMPLEMENTED", "UNIMPLEMENTED"]
        assert health == "SERVING"

    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_reflection_probe_without_a_message_is_answered_when_reflection_is_on(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        """The probe used above tells a served reflection service (OK) from an absent one."""
        endpoint = listen(mode)
        server = _Server()

        await server.start_async()
        statuses = [await endpoint.reflection_status(name) for name in REFLECTION_NAMES]
        await server.stop_async()

        assert statuses == ["OK", "OK"]

    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_message_size_limit_from_the_environment_is_enforced_by_the_server(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        """The limit is read from an env string: grpcio would silently ignore it if it were not an int."""
        endpoint = listen(mode, SERVER_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH="1024")
        server = _Server()

        await server.start_async()
        outcomes = [await endpoint.health("s" * size) for size in (900, 1100)]
        await server.stop_async()

        assert outcomes == ["NOT_FOUND", "RESOURCE_EXHAUSTED"]

    async def test_request_ids_are_bound_before_the_caller_interceptors_run_in_their_order(
        self, listen: Callable[..., _Listen]
    ) -> None:
        """The async server installs the request-ID interceptor first, then the caller's, in order."""
        seen: list[tuple[str, str | None]] = []

        class _Recorder(grpc.aio.ServerInterceptor):
            def __init__(self, label: str) -> None:
                self.label = label

            async def intercept_service(self, continuation: Any, handler_call_details: Any) -> Any:
                handler = await continuation(handler_call_details)
                if handler_call_details.method != "/probe.Svc/Echo":
                    return handler
                inner = handler.unary_unary

                async def _recording(request: Any, context: Any) -> Any:
                    seen.append((self.label, RequestContext.current().get("task_id")))
                    return await inner(request, context)

                return grpc.unary_unary_rpc_method_handler(
                    _recording,
                    request_deserializer=handler.request_deserializer,
                    response_serializer=handler.response_serializer,
                )

        async def _echo(request: Any, _context: Any) -> Any:  # ruff: ignore[unused-async]
            seen.append(("handler", RequestContext.current().get("task_id")))
            return request

        handler = grpc.unary_unary_rpc_method_handler(
            _echo,
            request_deserializer=struct_pb2.Struct.FromString,
            response_serializer=struct_pb2.Struct.SerializeToString,
        )
        generic = grpc.method_handlers_generic_handler("probe.Svc", {"Echo": handler})
        endpoint = listen()
        server = _Server(
            interceptors=[_Recorder("first"), _Recorder("second")],
            more=lambda s: s.register_servicer(generic, lambda g, srv: srv.add_generic_rpc_handlers((g,))),
        )

        await server.start_async()
        echo = endpoint.channel().unary_unary(
            "/probe.Svc/Echo",
            request_serializer=struct_pb2.Struct.SerializeToString,
            response_deserializer=struct_pb2.Struct.FromString,
        )
        await echo(struct_pb2.Struct(), metadata=(("x-task-id", "task-7"),), timeout=3)
        await server.stop_async()

        assert seen == [("first", "task-7"), ("second", "task-7"), ("handler", "task-7")]

    async def test_sync_server_runs_the_caller_interceptors_and_nothing_else(
        self, listen: Callable[..., _Listen]
    ) -> None:
        """A ``grpc.aio`` interceptor cannot run in ``grpc.server``: sync mode gets the caller's list only."""
        methods: list[str] = []

        class _Recorder(grpc.ServerInterceptor):
            def intercept_service(self, continuation: Any, handler_call_details: Any) -> Any:
                methods.append(handler_call_details.method)
                return continuation(handler_call_details)

        endpoint = listen("sync")
        server = _Server(interceptors=[_Recorder()])

        await server.start_async()
        status = await endpoint.health(MODULE_SERVICE)
        await server.stop_async()

        assert status == "SERVING"
        assert methods == ["/grpc.health.v1.Health/Check"]


@pytest.mark.wire
class TestCompression:
    @pytest.mark.parametrize(("compression", "compressed"), [("gzip", True), ("deflate", True), ("none", False)])
    async def test_replies_cross_the_wire_with_the_configured_compression(
        self, listen: Callable[..., _Listen], compression: str, compressed: bool
    ) -> None:
        """``SERVER_GRPC_COMPRESSION`` (gzip by default) shrinks a compressible reply on the wire."""
        endpoint = listen(SERVER_GRPC_COMPRESSION=compression)
        server = _Server(more=lambda created: created.server.add_generic_rpc_handlers((_BigReply(),)))
        await server.start_async()
        async with _Relay(endpoint.port) as relay, grpc.aio.insecure_channel(f"127.0.0.1:{relay.port}") as channel:
            reply = await channel.unary_unary(
                "/probe.Svc/Big",
                request_serializer=struct_pb2.Struct.SerializeToString,
                response_deserializer=struct_pb2.Struct.FromString,
            )(struct_pb2.Struct(), timeout=5)
        await server.stop_async()

        assert len(reply["text"]) == 200_000
        assert (relay.downstream < 20_000) is compressed, f"{relay.downstream} bytes on the wire"


@pytest.mark.lifecycle
class TestStartStop:
    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_stopped_server_refuses_calls_forgets_itself_and_closes_the_cached_channels(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        endpoint = listen(mode)
        server = _Server()
        await server.start_async()
        cached = ProbeClient(endpoint.port, [])._channel
        before = await endpoint.health()

        await server.stop_async(grace=0.2)
        await server.stop_async()

        assert before == "SERVING"
        # A sync server's stop returns before its grace ends: a call landing then is cancelled, not refused.
        assert await endpoint.health() in ({"UNAVAILABLE"} if mode == "async" else {"UNAVAILABLE", "CANCELLED"})
        assert server.server is None
        assert cached.get_state() == grpc.ChannelConnectivity.SHUTDOWN

    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_port_already_taken_fails_the_start_and_leaves_no_server(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        endpoint = listen(mode)
        server = _Server()
        with socket.socket() as squatter:
            squatter.bind(("127.0.0.1", endpoint.port))
            squatter.listen()

            with pytest.raises(ConfigurationError, match=r"^Failed to create server: Failed to add insecure port: "):
                await server.start_async()

        assert server.server is None
        assert server._servicers == []

    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_server_that_fails_to_start_is_a_state_error_and_can_still_be_stopped(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        """A start refused by grpc is reported as ``ServerStateError``; the server can then be stopped."""

        class _RefusesToStart(_Server):
            def _create_server(self) -> Any:
                created = super()._create_server()
                if mode == "async":

                    async def _start() -> None:  # ruff: ignore[unused-async]
                        msg = "no worker threads"
                        raise RuntimeError(msg)

                else:

                    def _start() -> None:
                        msg = "no worker threads"
                        raise RuntimeError(msg)

                created.start = _start
                return created

        endpoint = listen(mode)
        server = _RefusesToStart()

        with pytest.raises(ServerStateError, match=r"^Failed to start server: no worker threads$") as error:
            await server.start_async()
        refused = await endpoint.health()
        await server.stop_async()

        assert isinstance(error.value.__cause__, RuntimeError)
        assert refused != "SERVING"
        assert server.server is None

    async def test_a_restart_serves_again_without_duplicating_the_service_names(
        self, listen: Callable[..., _Listen]
    ) -> None:
        endpoint = listen()
        server = _Server()

        await server.start_async()
        await server.stop_async()
        await server.start_async()
        listed = await endpoint.reflected_services(REFLECTION_NAMES[0])
        await server.stop_async()

        assert sorted(listed) == sorted([MODULE_SERVICE, HEALTH, *REFLECTION_NAMES])
        assert server._service_names == [MODULE_SERVICE, HEALTH]

    async def test_await_termination_returns_when_the_async_server_stops(self, listen: Callable[..., _Listen]) -> None:
        listen()
        server = _Server()
        await server.start_async()
        waiting = asyncio.ensure_future(server.await_termination())
        await asyncio.sleep(0.05)
        still_waiting = not waiting.done()
        server.wait_for_termination()

        await server.stop_async()
        await asyncio.wait_for(waiting, timeout=3)

        assert still_waiting

    async def test_wait_for_termination_blocks_until_the_sync_server_stops(
        self, listen: Callable[..., _Listen]
    ) -> None:
        listen("sync")
        server = _Server()
        await server.start_async()
        await asyncio.wait_for(server.await_termination(), timeout=1)
        waiting = asyncio.ensure_future(asyncio.to_thread(server.wait_for_termination))
        await asyncio.sleep(0.05)
        still_waiting = not waiting.done()

        await server.stop_async()
        await asyncio.wait_for(waiting, timeout=3)

        assert still_waiting

    async def test_termination_waits_return_at_once_when_nothing_was_started(
        self, listen: Callable[..., _Listen]
    ) -> None:
        listen()
        server = _Server()

        server.wait_for_termination()
        await asyncio.wait_for(server.await_termination(), timeout=1)
        server.stop()

        assert server.server is None

    def test_blocking_start_and_stop_serve_a_sync_server_without_an_event_loop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A sync server's ``stop()`` returns before its grace period ends.

        A call that reaches it in that window is cancelled when the grace ends instead of refused, so both
        codes mean "not served".
        """
        endpoint = _Listen(monkeypatch, "sync")
        server = _Server()

        server.start()
        with grpc.insecure_channel(f"127.0.0.1:{endpoint.port}") as channel:
            check = health_pb2_grpc.HealthStub(channel).Check
            started = check(health_pb2.HealthCheckRequest(service=MODULE_SERVICE), timeout=3).status
            server.stop(grace=0.2)
            with pytest.raises(grpc.RpcError) as error:
                check(health_pb2.HealthCheckRequest(), timeout=3)

        assert started == health_pb2.HealthCheckResponse.SERVING
        assert error.value.code() in {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.CANCELLED}
        assert server.server is None

    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_a_graceful_stop_lets_the_call_in_flight_finish(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        """``grace`` is the time the calls already running get before the server cuts them."""
        endpoint = listen(mode)
        server = _SlowServer(mode)
        await server.start_async()
        stub = module_service_pb2_grpc.ModuleServiceStub(endpoint.channel())
        in_flight = asyncio.ensure_future(stub.GetModuleInput(module_dto_pb2.GetModuleInputRequest(), timeout=5))
        assert await asyncio.to_thread(server.servicer.entered.wait, 3)

        await server.stop_async(grace=3)
        reply = await in_flight

        assert reply == module_dto_pb2.GetModuleInputResponse()
        assert await endpoint.health() == "UNAVAILABLE"

    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_calls_beyond_the_concurrency_limit_are_refused_while_the_limit_is_in_use(
        self, listen: Callable[..., _Listen], mode: str
    ) -> None:
        endpoint = listen(mode, SERVER_MAX_CONCURRENT_RPCS="1")
        server = _SlowServer(mode)
        await server.start_async()
        stub = module_service_pb2_grpc.ModuleServiceStub(endpoint.channel())
        in_flight = asyncio.ensure_future(stub.GetModuleInput(module_dto_pb2.GetModuleInputRequest(), timeout=5))
        assert await asyncio.to_thread(server.servicer.entered.wait, 3)

        refused = await endpoint.health()
        reply = await in_flight
        await server.stop_async()

        assert refused == "RESOURCE_EXHAUSTED"
        assert reply == module_dto_pb2.GetModuleInputResponse()

    def test_a_graceful_blocking_stop_lets_the_call_in_flight_finish(self, monkeypatch: pytest.MonkeyPatch) -> None:
        endpoint = _Listen(monkeypatch, "sync")
        server = _SlowServer("sync")
        server.start()
        with grpc.insecure_channel(f"127.0.0.1:{endpoint.port}") as channel:
            in_flight = module_service_pb2_grpc.ModuleServiceStub(channel).GetModuleInput.future(
                module_dto_pb2.GetModuleInputRequest(), timeout=5
            )
            assert server.servicer.entered.wait(3)
            server.stop(grace=3)
            reply = in_flight.result()

        assert reply == module_dto_pb2.GetModuleInputResponse()
        assert server.server is None

    def test_blocking_start_and_stop_drive_an_async_server_on_the_event_loop_the_caller_set(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The async server runs on the caller's current loop; ``stop()`` also closes the cached channels."""
        endpoint = _Listen(monkeypatch, "async")
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            server = _Server()
            server.start()
            cached = ProbeClient(endpoint.port, [])._channel
            before = loop.run_until_complete(endpoint.health(MODULE_SERVICE))
            server.stop(grace=0.2)
            after = loop.run_until_complete(endpoint.health())
            closed = cached.get_state()
            loop.run_until_complete(endpoint.close())
        finally:
            asyncio.set_event_loop(None)
            loop.close()

        assert (before, after) == ("SERVING", "UNAVAILABLE")
        assert server.server is None
        assert closed == grpc.ChannelConnectivity.SHUTDOWN

    def test_blocking_start_serves_an_async_server_when_the_caller_set_no_event_loop(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        endpoint = _Listen(monkeypatch, "async")
        server = _Server()
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", DeprecationWarning)
                server.start()
                loop = asyncio.get_event_loop()
            state = loop.run_until_complete(endpoint.health(MODULE_SERVICE))
            server.stop(grace=0.2)
            loop.run_until_complete(endpoint.close())
            loop.close()
        finally:
            asyncio.set_event_loop(None)

        assert state == "SERVING"
        assert server.server is None

    def test_blocking_stop_of_a_sync_server_closes_the_cached_channels(self, monkeypatch: pytest.MonkeyPatch) -> None:
        endpoint = _Listen(monkeypatch, "sync")
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            server = _Server()
            server.start()
            cached = ProbeClient(endpoint.port, [])._channel
            server.stop(grace=0.2)
            closed = cached.get_state()
            loop.run_until_complete(GrpcClientWrapper.close_all_cached_channels())
        finally:
            asyncio.set_event_loop(None)
            loop.close()

        assert server.server is None
        assert closed == grpc.ChannelConnectivity.SHUTDOWN


class _Pki:
    """A throwaway CA with one server certificate for ``localhost`` and one client certificate."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        ca_key, ca = self._issue("test-ca", None, None)
        server_key, server = self._issue("localhost", ca, ca_key)
        client_key, client = self._issue("client", ca, ca_key)
        self.ca_pem = ca.public_bytes(serialization.Encoding.PEM)
        self.client_pem = client.public_bytes(serialization.Encoding.PEM)
        self.client_key_pem = self._key_pem(client_key)
        (directory / "server.key").write_bytes(self._key_pem(server_key))
        (directory / "server.crt").write_bytes(server.public_bytes(serialization.Encoding.PEM))
        (directory / "ca.crt").write_bytes(self.ca_pem)

    @staticmethod
    def _key_pem(key: ec.EllipticCurvePrivateKey) -> bytes:
        return key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )

    @staticmethod
    def _issue(common_name: str, issuer: Any, issuer_key: Any) -> tuple[ec.EllipticCurvePrivateKey, Any]:
        key = ec.generate_private_key(ec.SECP256R1())
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
        now = dt.datetime.now(dt.timezone.utc)
        builder = (
            x509
            .CertificateBuilder()
            .subject_name(name)
            .issuer_name(name if issuer is None else issuer.subject)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - dt.timedelta(days=1))
            .not_valid_after(now + dt.timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=issuer is None, path_length=None), critical=True)
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(common_name)]), critical=False)
        )
        return key, builder.sign(key if issuer_key is None else issuer_key, hashes.SHA256())

    def explicit(self, *, root: bool) -> dict[str, str]:
        paths = {
            "SERVER_CHANNEL_CREDENTIALS__KEY_PATH": str(self.directory / "server.key"),
            "SERVER_CHANNEL_CREDENTIALS__CERT_PATH": str(self.directory / "server.crt"),
        }
        if root:
            paths["SERVER_CHANNEL_CREDENTIALS__ROOT_CERT_PATH"] = str(self.directory / "ca.crt")
        return paths

    def anonymous_client(self) -> grpc.ChannelCredentials:
        return grpc.ssl_channel_credentials(self.ca_pem)

    def certified_client(self) -> grpc.ChannelCredentials:
        return grpc.ssl_channel_credentials(self.ca_pem, self.client_key_pem, self.client_pem)


@pytest.fixture
def pki(tmp_path: Path) -> _Pki:
    return _Pki(tmp_path)


@pytest.mark.security
class TestSecurePort:
    """TLS always; client certificates are demanded only under ``SERVER_CHANNEL_MTLS``."""

    @pytest.mark.parametrize(
        ("source", "mtls", "anonymous"),
        [
            ("explicit", False, "SERVING"),
            ("volume", False, "SERVING"),
            ("volume", True, "UNAVAILABLE"),
            ("explicit_with_root", True, "UNAVAILABLE"),
            ("explicit_with_root", False, "SERVING"),
        ],
    )
    @pytest.mark.parametrize("mode", ["async", "sync"])
    async def test_who_gets_in(
        self, listen: Callable[..., _Listen], pki: _Pki, mode: str, source: str, mtls: bool, anonymous: str
    ) -> None:
        env = {"CERTIFICATE_CERT_VOLUME": str(pki.directory)}
        if source != "volume":
            env = pki.explicit(root=source == "explicit_with_root")
        endpoint = listen(mode, SERVER_CHANNEL_SECURITY="secure", SERVER_CHANNEL_MTLS=str(mtls).lower(), **env)
        server = _Server()

        await server.start_async()
        outcomes = {
            "plaintext": await endpoint.health(),
            "anonymous": await endpoint.health(credentials=pki.anonymous_client()),
            "certified": await endpoint.health(credentials=pki.certified_client()),
        }
        await server.stop_async()

        assert outcomes == {"plaintext": "UNAVAILABLE", "anonymous": anonymous, "certified": "SERVING"}

    async def test_client_trusting_another_ca_does_not_get_in(
        self, listen: Callable[..., _Listen], pki: _Pki, tmp_path: Path
    ) -> None:
        (tmp_path / "other").mkdir()
        stranger = _Pki(tmp_path / "other")
        endpoint = listen(SERVER_CHANNEL_SECURITY="secure", **pki.explicit(root=False))
        server = _Server()

        await server.start_async()
        outcome = await endpoint.health(credentials=stranger.anonymous_client())
        await server.stop_async()

        assert outcome == "UNAVAILABLE"

    @pytest.mark.parametrize("missing", ["volume", "explicit_path"])
    async def test_missing_key_or_certificate_fails_the_start_with_a_security_error(
        self, listen: Callable[..., _Listen], tmp_path: Path, missing: str
    ) -> None:
        env = {"CERTIFICATE_CERT_VOLUME": str(tmp_path / "empty")}
        if missing == "explicit_path":
            env = {"SERVER_CHANNEL_CREDENTIALS__KEY_PATH": str(tmp_path / "absent.key")}
        listen(SERVER_CHANNEL_SECURITY="secure", **env)
        server = _Server()

        with pytest.raises(SecurityError):
            await server.start_async()

    @pytest.mark.parametrize("missing", ["volume", "explicit_path"])
    async def test_secure_mode_without_its_files_never_falls_back_to_a_plaintext_port(
        self, listen: Callable[..., _Listen], tmp_path: Path, missing: str
    ) -> None:
        env = {"CERTIFICATE_CERT_VOLUME": str(tmp_path / "empty")}
        if missing == "explicit_path":
            env = {"SERVER_CHANNEL_CREDENTIALS__KEY_PATH": str(tmp_path / "absent.key")}
        endpoint = listen(SERVER_CHANNEL_SECURITY="secure", **env)
        server = _Server()

        with pytest.raises((SecurityError, ConfigurationError)) as error:
            await server.start_async()

        assert isinstance(error.value, SecurityError) or isinstance(error.value.__cause__, SecurityError)
        assert server.server is None
        assert await endpoint.health() == "UNAVAILABLE"
