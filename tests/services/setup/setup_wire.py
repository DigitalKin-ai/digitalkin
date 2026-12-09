"""The real setup client dialled to a real server holding the backend double (not a test module)."""

from __future__ import annotations

from typing import Any, ClassVar

from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from agentic_mesh_protocol.setup.v1 import (
    setup_dto_pb2,
    setup_messages_pb2,
    setup_service_pb2_grpc,
    setup_version_dto_pb2,
    setup_version_service_pb2_grpc,
)
from tests.services.registry.backend_peer import BackendPeer
from tests.services.setup.mock_setup_servicer import MockSetupServicer
from typing_extensions import Self

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.services.setup.grpc_setup import GrpcSetup


class SetupWire:
    """One test's ``GrpcSetup``, the peer it dials and the backend state behind it.

    ``client`` is the production client on a production channel (SDK interceptors, retry loop,
    circuit breaker); only the backend is a double. ``peer`` records what crossed the wire and
    scripts refusals; ``backend`` is the store a test reads to see what a call really changed.
    """

    # Every RPC-backed method with a payload that passes the client-side guards, for the tests
    # that script the peer's answer and so need no stored setup.
    CALLS: ClassVar[tuple[tuple[str, str, dict[str, Any]], ...]] = (
        ("get_setup", "GetSetup", {"setup_id": "setups:s1"}),
        ("list_setups", "ListSetups", {}),
        ("create_setup", "CreateSetup", {"name": "n", "content": {"a": 1}}),
        ("update_setup", "UpdateSetup", {"setup_id": "setups:s1", "name": "n", "content": {"a": 1}}),
        ("delete_setup", "DeleteSetup", {"setup_id": "setups:s1"}),
        ("change_visibility", "ChangeVisibility", {"setup_id": "setups:s1", "visibility": "public"}),
        ("create_setup_version", "CreateSetupVersion", {"setup_id": "setups:s1", "version": "2", "content": {}}),
        ("get_setup_version", "GetSetupVersion", {"setup_version_id": "setup_versions:v1"}),
        ("update_setup_version", "UpdateSetupVersion", {"setup_version_id": "setup_versions:v1", "version": "2"}),
        ("delete_setup_version", "DeleteSetupVersion", {"setup_version_id": "setup_versions:v1"}),
        ("list_setup_versions", "ListSetupVersions", {"setup_id": "setups:s1"}),
        (
            "set_current_setup_version",
            "SetCurrentSetupVersion",
            {"setup_id": "setups:s1", "setup_version_id": "setup_versions:v1"},
        ),
    )

    # The response message of each RPC answering one ``SetupResult``.
    RESPONSES: ClassVar[dict[str, type]] = {
        "GetSetup": setup_dto_pb2.GetSetupResponse,
        "CreateSetup": setup_dto_pb2.CreateSetupResponse,
        "UpdateSetup": setup_dto_pb2.UpdateSetupResponse,
        "DeleteSetup": setup_dto_pb2.DeleteSetupResponse,
        "ChangeVisibility": setup_dto_pb2.ChangeVisibilityResponse,
        "CreateSetupVersion": setup_version_dto_pb2.CreateSetupVersionResponse,
        "GetSetupVersion": setup_version_dto_pb2.GetSetupVersionResponse,
        "UpdateSetupVersion": setup_version_dto_pb2.UpdateSetupVersionResponse,
        "DeleteSetupVersion": setup_version_dto_pb2.DeleteSetupVersionResponse,
        "SetCurrentSetupVersion": setup_version_dto_pb2.SetCurrentSetupVersionResponse,
    }

    def __init__(self) -> None:
        self.backend = MockSetupServicer()
        self.peer = BackendPeer()
        setup_service_pb2_grpc.add_SetupServiceServicer_to_server(self.backend, self.peer.server)
        setup_version_service_pb2_grpc.add_SetupVersionServiceServicer_to_server(self.backend, self.peer.server)
        self.client = GrpcSetup()

    async def __aenter__(self) -> Self:
        """Start the peer, then dial it with the client under test."""
        await self.peer.__aenter__()
        self.client.__post_init__(self.peer.config())
        return self

    async def __aexit__(self, *exc: object) -> None:
        """Close the client's pooled channels before the peer goes away."""
        await GrpcClientWrapper.close_all_cached_channels()
        await self.peer.__aexit__(*exc)

    @staticmethod
    def refusal(identifier: str, code: str, message: str) -> setup_messages_pb2.SetupResult:
        """A ``SetupResult`` whose outcome is an ``OperationError``, as the backend refuses one item."""
        return setup_messages_pb2.SetupResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=message)
        )

    @staticmethod
    def setup_message(setup_id: str, **fields: Any) -> setup_messages_pb2.Setup:
        """A complete ``Setup`` as a backend answers it; ``fields`` override or add to it."""
        described: dict[str, Any] = {
            "id": setup_id,
            "name": f"name of {setup_id}",
            "organization_id": "organizations:o",
            "owner_id": "users:u",
            "module_id": "modules:m",
            "status": "READY",
            "visibility": "PRIVATE",
            "current_setup_version": SetupWire.version_message(f"setup_versions:of-{setup_id[7:]}", setup_id),
        }
        return setup_messages_pb2.Setup(**{**described, **fields})

    @staticmethod
    def version_message(version_id: str, setup_id: str, **fields: Any) -> setup_messages_pb2.SetupVersion:
        """A complete ``SetupVersion`` as a backend answers it; ``fields`` override or add to it."""
        described: dict[str, Any] = {
            "id": version_id,
            "setup_id": setup_id,
            "version": "1.0.0",
            "content": {"a": 1},
            "created_at": {"seconds": 1767225600},
        }
        return setup_messages_pb2.SetupVersion(**{**described, **fields})
