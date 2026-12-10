"""``GrpcCommunication`` schema lookups against a real ModuleService (``ModuleResult`` envelope).

A real in-process gRPC server runs a scripted ModuleService (the target module, a peer) behind the SDK's
``ValidationServerInterceptor``, so the requests the client builds must pass the protocol's ``buf.validate`` rules
(``module_id`` is required) exactly as on a real target module, and every schema crosses a real protobuf Struct.
"""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.module.v1 import module_dto_pb2, module_messages_pb2, module_service_pb2_grpc
from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from google.protobuf import struct_pb2

from digitalkin.grpc_servers.exceptions import ServerError
from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.models.grpc_servers.models import ClientConfig, SecurityMode
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.communication.default_communication import DefaultCommunication
from digitalkin.services.communication.exceptions import CommunicationServiceError
from digitalkin.services.communication.grpc_communication import GrpcCommunication

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]

MODULE_ID = "modules:target"
KINDS = {
    "GetModuleInput": "input",
    "GetModuleOutput": "output",
    "GetModuleSetup": "setup",
    "GetModuleSecret": "secret",
    "GetModuleCost": "cost",
}


class _ScriptedModule(module_service_pb2_grpc.ModuleServiceServicer):
    """Target module: answers each schema RPC with its own schema, an ``OperationError`` or a gRPC status."""

    def __init__(
        self,
        failing: frozenset[str] = frozenset(),
        aborting: frozenset[str] = frozenset(),
        hanging: frozenset[str] = frozenset(),
    ) -> None:
        self.failing = failing
        self.aborting = aborting
        self.hanging = hanging
        self.released = asyncio.Event()
        self.requests: list[tuple[str, str, bool]] = []

    @staticmethod
    def schema(kind: str) -> dict[str, Any]:
        """A schema only ``kind`` has: a swapped or shared answer cannot compare equal."""
        return {
            "title": f"{kind}-schema",
            "type": "object",
            "required": [f"{kind}_id", "payload"],
            "properties": {
                f"{kind}_id": {"type": "string", "minLength": 1, "default": None},
                "payload": {"anyOf": [{"type": "number", "maximum": 2.5e300}, {"type": "null"}]},
                "ratio": {"type": "number", "multipleOf": 0.1},
                "empty": {},
                "tags": [],
            },
            "additionalProperties": False,
        }

    async def _result(self, rpc: str, request: Any, context: Any, field: str, kind: str) -> Any:
        self.requests.append((rpc, request.module_id, request.llm_format))
        if rpc in self.hanging:
            await self.released.wait()
        if rpc in self.aborting:
            await context.abort(grpc.StatusCode.UNAVAILABLE, f"{rpc} unavailable")
        if rpc in self.failing:
            return module_messages_pb2.ModuleResult(
                identifier=request.module_id,
                error=bulk_pb2.OperationError(code="SCHEMA_UNAVAILABLE", message=f"{rpc} failed"),
            )
        schema = struct_pb2.Struct()
        schema.update(self.schema(kind))
        return module_messages_pb2.ModuleResult(identifier=request.module_id, **{field: schema})

    async def GetModuleInput(self, request: Any, context: Any) -> Any:
        return module_dto_pb2.GetModuleInputResponse(
            result=await self._result("GetModuleInput", request, context, "input_schema", "input")
        )

    async def GetModuleOutput(self, request: Any, context: Any) -> Any:
        return module_dto_pb2.GetModuleOutputResponse(
            result=await self._result("GetModuleOutput", request, context, "output_schema", "output")
        )

    async def GetModuleSetup(self, request: Any, context: Any) -> Any:
        return module_dto_pb2.GetModuleSetupResponse(
            result=await self._result("GetModuleSetup", request, context, "setup_schema", "setup")
        )

    async def GetModuleSecret(self, request: Any, context: Any) -> Any:
        return module_dto_pb2.GetModuleSecretResponse(
            result=await self._result("GetModuleSecret", request, context, "secret_schema", "secret")
        )

    async def GetModuleCost(self, request: Any, context: Any) -> Any:
        return module_dto_pb2.GetModuleCostResponse(
            result=await self._result("GetModuleCost", request, context, "cost_schema", "cost")
        )

    async def GetConfigSetupModule(self, request: Any, context: Any) -> Any:
        return module_dto_pb2.GetConfigSetupModuleResponse(
            result=await self._result("GetConfigSetupModule", request, context, "config_setup_schema", "config")
        )


@pytest.fixture
async def serve() -> AsyncIterator[Any]:
    """Start ``_ScriptedModule`` servers behind the validation interceptor, stopped on teardown.

    Yields:
        A factory that starts a server for a servicer and returns its port.
    """
    servers: list[grpc.aio.Server] = []

    async def _start(servicer: _ScriptedModule) -> int:
        server = grpc.aio.server(interceptors=[ValidationServerInterceptor()])
        module_service_pb2_grpc.add_ModuleServiceServicer_to_server(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        servers.append(server)
        return port

    yield _start
    for server in servers:
        await server.stop(grace=0.1)


@pytest.fixture
async def comm() -> AsyncIterator[GrpcCommunication]:
    client = GrpcCommunication(
        mission_id="missions:test",
        setup_id="setups:test",
        setup_version_id="setup_versions:test",
        client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
    )
    yield client
    await client.close()


@pytest.mark.contract
@pytest.mark.grpc
class TestGetModuleSchemas:
    @pytest.mark.parametrize("llm_format", [True, False])
    async def test_each_schema_comes_from_its_own_rpc_and_only_cost_ignores_llm_format(
        self, serve: Any, comm: GrpcCommunication, llm_format: bool
    ) -> None:
        servicer = _ScriptedModule()
        port = await serve(servicer)

        schemas = await comm.get_module_schemas("127.0.0.1", port, module_id=MODULE_ID, llm_format=llm_format)

        assert schemas == {kind: _ScriptedModule.schema(kind) for kind in KINDS.values()}
        assert sorted(servicer.requests) == sorted(
            (rpc, MODULE_ID, llm_format and rpc != "GetModuleCost") for rpc in KINDS
        )

    @pytest.mark.parametrize("rpc", list(KINDS))
    async def test_an_operation_error_on_any_one_schema_fails_the_whole_read(
        self, serve: Any, comm: GrpcCommunication, rpc: str
    ) -> None:
        port = await serve(_ScriptedModule(failing=frozenset({rpc})))

        with pytest.raises(CommunicationServiceError, match=rf"^modules:target: SCHEMA_UNAVAILABLE {rpc} failed$"):
            await comm.get_module_schemas("127.0.0.1", port, module_id=MODULE_ID)

    @pytest.mark.chaos
    @pytest.mark.parametrize("rpc", ["GetModuleInput", "GetModuleSecret", "GetModuleCost"])
    async def test_a_grpc_failure_on_any_one_schema_is_not_turned_into_a_partial_answer(
        self, serve: Any, comm: GrpcCommunication, rpc: str
    ) -> None:
        """Raw status or the SDK client's ``ServerError``: either way the failing RPC is named, nothing is answered."""
        port = await serve(_ScriptedModule(aborting=frozenset({rpc})))

        with pytest.raises((grpc.aio.AioRpcError, ServerError)) as exc_info:
            await comm.get_module_schemas("127.0.0.1", port, module_id=MODULE_ID)

        if isinstance(exc_info.value, grpc.aio.AioRpcError):
            assert (exc_info.value.code(), exc_info.value.details()) == (
                grpc.StatusCode.UNAVAILABLE,
                f"{rpc} unavailable",
            )
        else:
            assert f"{rpc} unavailable" in str(exc_info.value)

    @pytest.mark.validation
    @pytest.mark.parametrize("module_id", ["", "not-a-module-id", "setups:not-a-module", "modules:"])
    async def test_a_module_id_the_protocol_refuses_is_rejected_by_the_target(
        self, serve: Any, comm: GrpcCommunication, module_id: str
    ) -> None:
        servicer = _ScriptedModule()
        port = await serve(servicer)

        with pytest.raises(grpc.aio.AioRpcError) as exc_info:
            await comm.get_module_schemas("127.0.0.1", port, module_id=module_id)

        assert exc_info.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert servicer.requests == []


@pytest.mark.contract
@pytest.mark.grpc
class TestGetModuleConfigSchema:
    @pytest.mark.parametrize("llm_format", [True, False])
    async def test_it_reads_the_config_setup_schema_and_no_other(
        self, serve: Any, comm: GrpcCommunication, llm_format: bool
    ) -> None:
        servicer = _ScriptedModule()
        port = await serve(servicer)

        schema = await comm.get_module_config_schema("127.0.0.1", port, module_id=MODULE_ID, llm_format=llm_format)

        assert schema == _ScriptedModule.schema("config")
        assert servicer.requests == [("GetConfigSetupModule", MODULE_ID, llm_format)]

    async def test_an_operation_error_raises_instead_of_answering_an_empty_schema(
        self, serve: Any, comm: GrpcCommunication
    ) -> None:
        """``{}`` means "no schema, skip validation" to callers: a failed read must not look like it."""
        port = await serve(_ScriptedModule(failing=frozenset({"GetConfigSetupModule"})))

        with pytest.raises(
            CommunicationServiceError, match=r"^modules:target: SCHEMA_UNAVAILABLE GetConfigSetupModule failed$"
        ):
            await comm.get_module_config_schema("127.0.0.1", port, module_id=MODULE_ID)


@pytest.mark.edge_case
@pytest.mark.grpc
class TestSchemaReadDeadline:
    """A schema read is a unary client call, so ``CLIENT_TIMEOUT`` bounds it.

    docs/operations.md, Timeouts: "Unary client call deadline | ``CLIENT_TIMEOUT`` | 30.0 s".
    """

    @pytest.mark.parametrize(
        ("method", "rpc"),
        [
            pytest.param("get_module_schemas", "GetModuleCost", id="schemas"),
            pytest.param("get_module_config_schema", "GetConfigSetupModule", id="config-schema"),
        ],
    )
    async def test_a_schema_rpc_the_target_never_answers_fails_after_the_client_timeout(
        self, monkeypatch: pytest.MonkeyPatch, serve: Any, comm: GrpcCommunication, method: str, rpc: str
    ) -> None:
        monkeypatch.setenv("CLIENT_TIMEOUT", "0.3")
        get_client_settings.cache_clear()
        servicer = _ScriptedModule(hanging=frozenset({rpc}))
        port = await serve(servicer)
        read = comm.get_module_schemas if method == "get_module_schemas" else comm.get_module_config_schema
        outcome: BaseException | None = None

        started = time.monotonic()
        try:
            await asyncio.wait_for(read("127.0.0.1", port, module_id=MODULE_ID), timeout=3.0)
        except Exception as exc:  # whichever error the client raises for its own deadline
            outcome = exc
        finally:
            servicer.released.set()
        elapsed = time.monotonic() - started

        assert rpc in [name for name, _, _ in servicer.requests]
        assert outcome is not None
        assert not isinstance(outcome, TimeoutError), "the read hung until the test gave up on it"
        assert elapsed < 2.0


@pytest.mark.parity
class TestDefaultCommunicationSchemas:
    @pytest.mark.grpc
    async def test_local_mode_answers_the_same_schema_keys_as_grpc(self, serve: Any, comm: GrpcCommunication) -> None:
        port = await serve(_ScriptedModule())
        remote = await comm.get_module_schemas("127.0.0.1", port, module_id=MODULE_ID)

        local = await DefaultCommunication("missions:m", "setups:s", "setup_versions:v").get_module_schemas(
            "127.0.0.1", 1, module_id=MODULE_ID
        )

        assert local == {key: {} for key in remote}

    @pytest.mark.parametrize("llm_format", [True, False])
    async def test_local_mode_answers_an_empty_schema_for_every_kind(self, llm_format: bool) -> None:
        local = await DefaultCommunication("missions:m", "setups:s", "setup_versions:v").get_module_schemas(
            "127.0.0.1", 1, module_id=MODULE_ID, llm_format=llm_format
        )

        # every kind the contract and the gRPC client answer, cost included, and no other key
        assert local == {"input": {}, "output": {}, "setup": {}, "secret": {}, "cost": {}}

    async def test_local_mode_has_no_config_schema_so_validation_is_skipped(self) -> None:
        schema = await DefaultCommunication("missions:m", "setups:s", "setup_versions:v").get_module_config_schema(
            "127.0.0.1", 1, module_id=MODULE_ID, llm_format=True
        )

        assert schema == {}
