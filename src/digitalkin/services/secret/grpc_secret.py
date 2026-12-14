"""Digital Kin Secret Service gRPC Client (wraps UserProfileService.GetSetupSecret)."""

from typing import Any

import grpc
from agentic_mesh_protocol.user_profile.v1 import (
    user_profile_dto_pb2,
    user_profile_service_pb2_grpc,
)

from digitalkin.grpc_servers.exceptions import ServerError
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.services.secret.exceptions import SecretServiceError
from digitalkin.services.secret.secret_strategy import SecretStrategy
from digitalkin.utils.proto_utils import ProtoUtils


class GrpcSecret(SecretStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC client for setup secrets (backed by the UserProfileService)."""

    service_name: str = "UserProfileService"
    failed_call_as_service_error = True

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        client_config: ClientConfig,
    ) -> None:
        """Initialize the secret service.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version
            client_config: Client configuration for gRPC connection
        """
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id)
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(user_profile_service_pb2_grpc.UserProfileServiceStub)
        logger.debug("Channel client 'Secret' initialized successfully")

    async def close(self) -> None:
        """Release this instance's pooled gRPC channel ref."""
        await self.close_channel()

    async def get_secret(self) -> dict[str, Any] | None:
        """Resolve the secret object attached to this setup.

        The service answers the keys the module's secret schema declares and the user bound: ``{}``
        when it declares none, an optional key without binding absent.

        Returns:
            The secret values (strings), or None when the service answers ``NOT_FOUND``, as a status
            (unknown mission or setup) or as the result's error.

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
            SecretServiceError: If a required key has no binding (FAILED_PRECONDITION), the gRPC
                operation fails, or the answer holds another error or no secret.
        """  # ruff: ignore[docstring-missing-exception]
        async with self.handle_grpc_errors("GetSetupSecret", SecretServiceError):
            request = user_profile_dto_pb2.GetSetupSecretRequest(setup_id=self.setup_id, mission_id=self.mission_id)
            try:
                response = await self.exec_grpc_query("GetSetupSecret", request)
            except ServerError as e:
                # The service answers its refusals as gRPC statuses: exec_grpc_query chains the RpcError.
                cause = e.__cause__
                if not isinstance(cause, grpc.aio.AioRpcError):
                    raise
                if cause.code() == grpc.StatusCode.FAILED_PRECONDITION:
                    # TODO(validate): SECRET-UNBOUND-KEY a required key without binding raises naming the keys
                    logger.warning(
                        "[VALIDATE SECRET-UNBOUND-KEY] GetSetupSecret setup_id=%s mission_id=%s: %s",
                        self.setup_id,
                        self.mission_id,
                        cause.details(),
                    )
                    msg = (
                        f"Setup {self.setup_id} declares a required secret key the user of {self.mission_id} "
                        f"has not bound: {cause.details()}"
                    )
                    raise SecretServiceError(msg) from e
                if cause.code() != grpc.StatusCode.NOT_FOUND:
                    raise
                # TODO(validate): SECRET-NOT-FOUND-STATUS an unknown mission or setup (NOT_FOUND status) reads as None
                logger.info(
                    "[VALIDATE SECRET-NOT-FOUND-STATUS] secret fetch: setup_id=%s mission_id=%s status=NOT_FOUND %s",
                    self.setup_id,
                    self.mission_id,
                    cause.details(),
                )
                return None
            outcome = response.result.WhichOneof("outcome")
            if outcome == "error" and response.result.error.code == "NOT_FOUND":
                logger.info(
                    "secret fetch: setup_id=%s mission_id=%s error=%s %s",
                    self.setup_id,
                    self.mission_id,
                    response.result.error.code,
                    response.result.error.message,
                )
                return None
            if outcome != "secret":
                # TODO(validate): SECRET-OUTCOME-RAISED an error other than NOT_FOUND, or no secret, raises
                logger.warning(
                    "[VALIDATE SECRET-OUTCOME-RAISED] GetSetupSecret for setup_id=%s answered %s, not a secret",
                    self.setup_id,
                    outcome,
                )
                self.raise_on_error(response.result, SecretServiceError)
                msg = f"GetSetupSecret answered {outcome} for {self.setup_id}, not a secret"
                raise SecretServiceError(msg)
            return ProtoUtils.proto_to_dict(response.result.secret, with_defaults=True)
