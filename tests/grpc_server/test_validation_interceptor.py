"""ValidationServerInterceptor: inbound unary requests are checked against their ``buf.validate`` rules.

The rules are the protocol's own (``agentic_mesh_protocol``), evaluated by the real ``protovalidate``;
only the two validator-defect cases and the violation cap inject an error object, because no real
request produces them. ``TestOnTheWire`` serves real handlers behind the interceptor to see the
status a client receives; ``ModuleServicer`` behind it is covered in ``test_module_service.py``.
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

import celpy
import grpc
import protovalidate
import pytest
from agentic_mesh_protocol.module.v1 import module_dto_pb2
from agentic_mesh_protocol.setup.v1 import setup_messages_pb2
from google.protobuf import struct_pb2
from grpc_health.v1 import health_pb2, health_pb2_grpc
from grpc_health.v1.health import HealthServicer

from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.grpc_servers.module_server import ModuleServer
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.server.server import get_server_settings
from tests.grpc_server.grpc_server_support import ProbeModule

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.grpc, pytest.mark.validation, pytest.mark.timeout(15)]


class _AbortedError(Exception):
    """Raised by the context stand-in, as ``ServicerContext.abort`` raises in grpc."""


class _Context:
    """Servicer context recording the abort."""

    def __init__(self) -> None:
        self.aborted: tuple[grpc.StatusCode, str] | None = None

    async def abort(self, code: grpc.StatusCode, details: str) -> None:
        self.aborted = (code, details)
        raise _AbortedError


class _Servicer:
    """Async handlers counting what reached them."""

    def __init__(self) -> None:
        self.received: list[Any] = []
        self.threads: list[bool] = []

    async def unary(self, request: Any, context: Any) -> str:
        self.received.append(request)
        return "ok"

    async def stream(self, request: Any, context: Any) -> Any:
        self.received.append(request)
        for chunk in ("a", "b", "c"):
            yield chunk

    @staticmethod
    async def drain(responses: Any, into: list[Any]) -> None:
        """Append one by one: a response produced before an abort must still be visible."""
        async for response in responses:
            into.append(response)  # ruff: ignore[manual-list-comprehension]

    @staticmethod
    async def wrap(handler: Any) -> Any:
        async def _continuation(_details: Any) -> Any:  # ruff: ignore[unused-async]
            return handler

        class _CallDetails(grpc.HandlerCallDetails):
            method = "/svc/Method"
            invocation_metadata = ()

        return await ValidationServerInterceptor().intercept_service(_continuation, _CallDetails())


class _Requests:
    @staticmethod
    def valid_config() -> module_dto_pb2.ConfigSetupModuleRequest:
        content = struct_pb2.Struct()
        content.update({"model": "gpt", "notes": "x" * 2000})
        return module_dto_pb2.ConfigSetupModuleRequest(
            mission_id="missions:1",
            setup_version=setup_messages_pb2.SetupVersion(
                id="setup_versions:1", setup_id="setups:1", version="v1", content=content
            ),
            content=content,
        )


@pytest.mark.contract
class TestUnaryRequests:
    async def test_valid_request_reaches_the_servicer_untouched(self) -> None:
        servicer, context = _Servicer(), _Context()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(servicer.unary))
        request = module_dto_pb2.GetModuleInputRequest(module_id="modules:x")

        assert await wrapped.unary_unary(request, context) == "ok"
        assert servicer.received == [request]
        assert servicer.received[0] is request
        assert context.aborted is None

    @pytest.mark.parametrize(
        ("request_message", "details"),
        [
            (
                module_dto_pb2.GetModuleInputRequest(),
                "invalid GetModuleInputRequest: module_id: value is required",
            ),
            (
                module_dto_pb2.GetModuleInputRequest(module_id="a b"),
                (
                    "invalid GetModuleInputRequest: module_id: must be at least 9 characters; "
                    "module_id: does not have prefix `modules:`"
                ),
            ),
            (
                module_dto_pb2.ConfigSetupModuleRequest(),
                (
                    "invalid ConfigSetupModuleRequest: mission_id: value is required; "
                    "setup_version: value is required; content: value is required"
                ),
            ),
        ],
        ids=["missing", "two_rules_one_field", "three_fields"],
    )
    async def test_invalid_request_aborts_listing_each_violation_in_order(
        self, request_message: Any, details: str
    ) -> None:
        servicer, context = _Servicer(), _Context()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(servicer.unary))

        with pytest.raises(_AbortedError):
            await wrapped.unary_unary(request_message, context)

        assert context.aborted == (grpc.StatusCode.INVALID_ARGUMENT, details)
        assert servicer.received == []

    async def test_violation_inside_a_nested_message_is_named_by_its_dotted_path(self) -> None:
        request = _Requests.valid_config()
        # setup_id stays required on SetupVersion; content became optional with the draft protos (AMP PR #45).
        request.setup_version.setup_id = ""
        servicer, context = _Servicer(), _Context()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(servicer.unary))

        with pytest.raises(_AbortedError):
            await wrapped.unary_unary(request, context)

        assert context.aborted == (
            grpc.StatusCode.INVALID_ARGUMENT,
            "invalid ConfigSetupModuleRequest: setup_version.setup_id: value is required",
        )
        assert servicer.received == []

    async def test_wrapped_handler_keeps_the_serializers_of_the_original(self) -> None:
        handler = grpc.unary_unary_rpc_method_handler(
            _Servicer().unary,
            request_deserializer=module_dto_pb2.GetModuleInputRequest.FromString,
            response_serializer=module_dto_pb2.GetModuleInputResponse.SerializeToString,
        )

        wrapped = await _Servicer.wrap(handler)

        assert wrapped is not handler
        assert (wrapped.request_streaming, wrapped.response_streaming) == (False, False)
        assert wrapped.request_deserializer is handler.request_deserializer
        assert wrapped.response_serializer is handler.response_serializer


@pytest.mark.contract
class TestServerStreamRequests:
    async def test_valid_request_yields_every_response_in_order(self) -> None:
        servicer = _Servicer()
        wrapped = await _Servicer.wrap(grpc.unary_stream_rpc_method_handler(servicer.stream))

        responses = [r async for r in wrapped.unary_stream(_Requests.valid_config(), _Context())]

        assert responses == ["a", "b", "c"]
        assert (wrapped.request_streaming, wrapped.response_streaming) == (False, True)

    async def test_invalid_request_aborts_before_the_servicer_generator_starts(self) -> None:
        servicer, context = _Servicer(), _Context()
        wrapped = await _Servicer.wrap(grpc.unary_stream_rpc_method_handler(servicer.stream))

        produced: list[Any] = []
        with pytest.raises(_AbortedError):
            await _Servicer.drain(
                wrapped.unary_stream(module_dto_pb2.GetModuleInputRequest(module_id="x"), context), produced
            )

        assert produced == []

        assert context.aborted[0] == grpc.StatusCode.INVALID_ARGUMENT
        assert context.aborted[1].startswith("invalid GetModuleInputRequest: module_id: ")
        assert servicer.received == []


@pytest.mark.edge_case
class TestPassThrough:
    """Handlers the interceptor must not wrap: request streams, sync handlers, unknown methods."""

    async def test_request_streaming_handlers_are_returned_as_they_are(self) -> None:
        async def _stream_unary(request_iterator: Any, context: Any) -> str:  # ruff: ignore[unused-async]
            return "ok"

        async def _stream_stream(request_iterator: Any, context: Any) -> Any:  # ruff: ignore[unused-async]
            yield "ok"

        for handler in (
            grpc.stream_unary_rpc_method_handler(_stream_unary),
            grpc.stream_stream_rpc_method_handler(_stream_stream),
        ):
            assert await _Servicer.wrap(handler) is handler

    async def test_unknown_method_stays_unknown(self) -> None:
        assert await _Servicer.wrap(None) is None

    @pytest.mark.parametrize(
        "handler",
        [
            grpc.unary_unary_rpc_method_handler(lambda _request, _context: "ok"),
            grpc.unary_stream_rpc_method_handler(lambda _request, _context: iter(["ok"])),
        ],
        ids=["unary_unary", "unary_stream"],
    )
    async def test_sync_handler_is_left_to_the_migration_thread_pool(self, handler: Any) -> None:
        assert await _Servicer.wrap(handler) is handler


@pytest.mark.security
class TestValidatorDefects:
    """A rule that cannot run is a server defect: INTERNAL, and the rule's text stays on the server."""

    @pytest.mark.parametrize(
        "error",
        [protovalidate.CompilationError("secret cel"), celpy.CELEvalError("secret cel")],
        ids=["compile", "evaluate"],
    )
    async def test_defect_aborts_internal_with_a_fixed_message(
        self, monkeypatch: pytest.MonkeyPatch, error: Exception
    ) -> None:
        def _defect(_request: Any) -> None:
            raise error

        monkeypatch.setattr(protovalidate, "validate", _defect)
        servicer, context = _Servicer(), _Context()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(servicer.unary))

        with pytest.raises(_AbortedError):
            await wrapped.unary_unary(module_dto_pb2.GetModuleInputRequest(module_id="modules:x"), context)

        assert context.aborted == (grpc.StatusCode.INTERNAL, "could not validate GetModuleInputRequest")
        assert servicer.received == []

    async def test_any_other_error_is_not_dressed_up_as_a_validation_outcome(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _bug(_request: Any) -> None:
            msg = "bug"
            raise AttributeError(msg)

        monkeypatch.setattr(protovalidate, "validate", _bug)
        servicer, context = _Servicer(), _Context()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(servicer.unary))

        with pytest.raises(AttributeError, match="bug"):
            await wrapped.unary_unary(module_dto_pb2.GetModuleInputRequest(module_id="modules:x"), context)

        assert context.aborted is None
        assert servicer.received == []

    async def test_only_the_first_ten_violations_are_reported_in_order(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Twelve distinct violations, some on a nested path and some with a rule id only."""

        class _Element:
            def __init__(self, name: str) -> None:
                self.field_name = name

        class _Violation:
            def __init__(self, index: int) -> None:
                path = [] if index % 4 == 0 else [_Element("items"), _Element(f"f{index}")]
                field = type("Field", (), {"elements": path})
                self.proto = type(
                    "Proto", (), {"field": field, "rule_id": f"rule.{index}", "message": f"broken {index}"}
                )

        def _twelve(_request: Any) -> None:
            msg = "invalid"
            raise protovalidate.ValidationError(msg, [_Violation(i) for i in range(12)])

        monkeypatch.setattr(protovalidate, "validate", _twelve)
        context = _Context()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(_Servicer().unary))

        with pytest.raises(_AbortedError):
            await wrapped.unary_unary(module_dto_pb2.GetModuleInputRequest(module_id="modules:x"), context)

        reported = context.aborted[1].removeprefix("invalid GetModuleInputRequest: ").split("; ")
        assert reported == [
            "rule.0: broken 0",
            "items.f1: broken 1",
            "items.f2: broken 2",
            "items.f3: broken 3",
            "rule.4: broken 4",
            "items.f5: broken 5",
            "items.f6: broken 6",
            "items.f7: broken 7",
            "rule.8: broken 8",
            "items.f9: broken 9",
        ]


@pytest.mark.edge_case
class TestOffload:
    """Requests larger than ``validation_offload_bytes`` are validated off the event loop, the rest on it."""

    @pytest.mark.parametrize(
        ("slack", "off_loop"), [(0, False), (-1, True), (1, False)], ids=["equal", "over", "under"]
    )
    async def test_threshold_is_strictly_greater_than(
        self, monkeypatch: pytest.MonkeyPatch, slack: int, off_loop: bool
    ) -> None:
        request = _Requests.valid_config()
        monkeypatch.setattr(get_server_settings().grpc, "validation_offload_bytes", request.ByteSize() + slack)
        loop_thread = threading.current_thread()
        seen: list[bool] = []
        real_validate = protovalidate.validate

        def _validate(message: Any) -> None:
            seen.append(threading.current_thread() is not loop_thread)
            real_validate(message)

        monkeypatch.setattr(protovalidate, "validate", _validate)
        servicer = _Servicer()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(servicer.unary))

        assert await wrapped.unary_unary(request, _Context()) == "ok"
        assert seen == [off_loop]

    async def test_offloaded_validation_still_rejects_an_invalid_request(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(get_server_settings().grpc, "validation_offload_bytes", 0)
        request = _Requests.valid_config()
        request.mission_id = ""
        servicer, context = _Servicer(), _Context()
        wrapped = await _Servicer.wrap(grpc.unary_unary_rpc_method_handler(servicer.unary))

        with pytest.raises(_AbortedError):
            await wrapped.unary_unary(request, context)

        assert context.aborted == (
            grpc.StatusCode.INVALID_ARGUMENT,
            "invalid ConfigSetupModuleRequest: mission_id: value is required",
        )
        assert servicer.received == []


class _Wire:
    """A real server behind the interceptor: one async unary method and the sync health service."""

    def __init__(self) -> None:
        self.received: list[str] = []
        self.server = grpc.aio.server(interceptors=[ValidationServerInterceptor()])
        handler = grpc.unary_unary_rpc_method_handler(
            self.get_input,
            request_deserializer=module_dto_pb2.GetModuleInputRequest.FromString,
            response_serializer=module_dto_pb2.GetModuleInputResponse.SerializeToString,
        )
        self.server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler("probe.Svc", {"Get": handler}),))
        health = HealthServicer()
        health.set("", health_pb2.HealthCheckResponse.SERVING)
        health_pb2_grpc.add_HealthServicer_to_server(health, self.server)
        self.channel: Any = None

    async def get_input(self, request: Any, context: Any) -> Any:
        self.received.append(request.module_id)
        return module_dto_pb2.GetModuleInputResponse()

    async def call(self, module_id: str) -> Any:
        method = self.channel.unary_unary(
            "/probe.Svc/Get",
            request_serializer=module_dto_pb2.GetModuleInputRequest.SerializeToString,
            response_deserializer=module_dto_pb2.GetModuleInputResponse.FromString,
        )
        return await method(module_dto_pb2.GetModuleInputRequest(module_id=module_id), timeout=5)


@pytest.fixture
async def wire() -> AsyncIterator[_Wire]:
    served = _Wire()
    port = served.server.add_insecure_port("127.0.0.1:0")
    await served.server.start()
    served.channel = grpc.aio.insecure_channel(f"127.0.0.1:{port}")
    yield served
    await served.channel.close()
    await served.server.stop(None)


@pytest.mark.contract
class TestOnTheWire:
    async def test_client_receives_invalid_argument_and_the_servicer_only_sees_valid_requests(
        self, wire: _Wire
    ) -> None:
        await wire.call("modules:first")
        with pytest.raises(grpc.aio.AioRpcError) as error:
            await wire.call("modules")
        await wire.call("modules:third")

        assert error.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert error.value.details() == (
            "invalid GetModuleInputRequest: module_id: must be at least 9 characters; "
            "module_id: does not have prefix `modules:`"
        )
        assert wire.received == ["modules:first", "modules:third"]

    async def test_sync_health_check_is_served_through_the_interceptor(self, wire: _Wire) -> None:
        """The SDK registers grpc_health's synchronous HealthServicer on the aio server."""
        response = await health_pb2_grpc.HealthStub(wire.channel).Check(health_pb2.HealthCheckRequest(), timeout=5)

        assert response.status == health_pb2.HealthCheckResponse.SERVING


@pytest.mark.unit
class TestModuleServerWiring:
    """``ModuleServer`` puts the validation interceptor first on an async server, and none on a sync one."""

    @staticmethod
    def _local(monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr("sys.argv", ["module"])
        monkeypatch.setenv("SERVICE_MODE", "local")
        get_module_settings.cache_clear()

    @pytest.mark.usefixtures("server_config_async_insecure")
    def test_validation_leads_the_caller_interceptors_in_their_order(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._local(monkeypatch)
        first, second = ValidationServerInterceptor(), ValidationServerInterceptor()

        server = ModuleServer(ProbeModule, interceptors=[first, second])

        assert type(server._interceptors[0]) is ValidationServerInterceptor
        assert server._interceptors[0] not in {first, second}
        assert server._interceptors[1:] == [first, second]
        assert [type(i) for i in ModuleServer(ProbeModule)._interceptors] == [ValidationServerInterceptor]

    @pytest.mark.usefixtures("server_config_sync_insecure")
    def test_sync_server_keeps_only_the_caller_interceptors(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``grpc.server`` cannot run a ``grpc.aio`` interceptor."""
        self._local(monkeypatch)

        class _SyncInterceptor(grpc.ServerInterceptor):
            def intercept_service(self, continuation: Any, handler_call_details: Any) -> Any:
                return continuation(handler_call_details)

        custom = _SyncInterceptor()

        assert ModuleServer(ProbeModule, interceptors=[custom])._interceptors == [custom]
        assert ModuleServer(ProbeModule)._interceptors == []
