"""The real registry client dialled to a real server holding the registry double (not a test module)."""

from __future__ import annotations

from typing import Any, ClassVar

from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from agentic_mesh_protocol.registry.v1 import registry_messages_pb2, registry_service_pb2_grpc
from tests.services.registry.backend_peer import BackendPeer
from tests.services.registry.mock_registry_servicer import MockRegistryServicer
from typing_extensions import Self

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.services.registry.grpc_registry import GrpcRegistry


class RegistryWire:
    """One test's ``GrpcRegistry``, the peer it dials and the catalog behind it.

    ``client`` is the production client on a production channel (SDK interceptors, retry loop,
    circuit breaker); only the registry is a double. ``peer`` records what crossed the wire and
    scripts refusals; ``backend`` is the catalog a test seeds and reads back.
    """

    # The seven schemas RegisterModuleRequest requires, each one distinct so a swap is seen.
    SCHEMAS: ClassVar[dict[str, dict[str, Any]]] = {
        "input_schema": {"title": "In", "type": "object", "required": ["query"]},
        "select_input_schema": {"title": "SelectIn", "oneOf": [{"const": "message"}]},
        "output_schema": {"title": "Out", "type": "object"},
        "setup_schema": {"title": "Setup", "properties": {"depth": {"type": "integer", "default": 3}}},
        "secret_schema": {},
        "config_setup_schema": {"title": "ConfigSetup"},
        "cost_schema": {"title": "Cost", "properties": {"tokens": {"unit": "token"}}},
    }

    client: GrpcRegistry

    def __init__(self) -> None:
        self.backend = MockRegistryServicer()
        self.peer = BackendPeer()
        registry_service_pb2_grpc.add_RegistryServiceServicer_to_server(self.backend, self.peer.server)

    async def __aenter__(self) -> Self:
        """Start the peer, then dial it with the client under test."""
        await self.peer.__aenter__()
        self.client = GrpcRegistry("missions:caller", "setups:caller", "setup_versions:caller", self.peer.config())
        return self

    async def __aexit__(self, *exc: object) -> None:
        """Close the client's pooled channels before the peer goes away."""
        await GrpcClientWrapper.close_all_cached_channels()
        await self.peer.__aexit__(*exc)

    @staticmethod
    def refusal(identifier: str, code: str, message: str) -> registry_messages_pb2.RegistryResult:
        """A ``RegistryResult`` whose outcome is an ``OperationError``, as the registry refuses one item."""
        return registry_messages_pb2.RegistryResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=message)
        )
