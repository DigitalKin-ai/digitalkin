"""Digital Kin UserProfile Service gRPC Client."""

from typing import Any, Literal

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
from digitalkin.services.user_profile.exceptions import ResourceNotFoundError, UserProfileServiceError
from digitalkin.services.user_profile.user_profile_strategy import UserProfileStrategy
from digitalkin.utils.proto_utils import ProtoUtils


class GrpcUserProfile(UserProfileStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC client implementation for the UserProfile service."""

    service_name: str = "UserProfileService"
    failed_call_as_service_error = True

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        client_config: ClientConfig,
    ) -> None:
        """Initialize the user profile service.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version
            client_config: Client configuration for gRPC connection
        """
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id)
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(user_profile_service_pb2_grpc.UserProfileServiceStub)
        logger.debug("Channel client 'UserProfile' initialized successfully")

    async def close(self) -> None:
        """Release this instance's pooled gRPC channel ref."""
        await self.close_channel()

    async def get_user_profile(self) -> dict[str, Any] | None:
        """Get user profile by mission_id (which maps to user_id).

        Returns:
            User profile data, or None when the service answers ``NOT_FOUND``, as a status (the
            service's answer for a mission without profile) or as the result's error.

        Raises:
            PermissionDeniedError: If the service rejects the call with PERMISSION_DENIED.
            UserProfileServiceError: If the gRPC operation fails, or the answer holds another error or no profile.
        """  # ruff: ignore[docstring-missing-exception]
        async with self.handle_grpc_errors("GetUserProfile", UserProfileServiceError):
            request = user_profile_dto_pb2.GetUserProfileRequest(mission_id=self.mission_id)
            try:
                response = await self.exec_grpc_query("GetUserProfile", request)
            except ServerError as e:
                # The service answers a missing profile as a gRPC status: exec_grpc_query chains the RpcError.
                cause = e.__cause__
                if not isinstance(cause, grpc.aio.AioRpcError) or cause.code() != grpc.StatusCode.NOT_FOUND:
                    raise
                # TODO(validate): USER-PROFILE-NOT-FOUND-STATUS a mission without profile (NOT_FOUND status) is None
                logger.warning(
                    "[VALIDATE USER-PROFILE-NOT-FOUND-STATUS] No user profile found for mission_id: %s (status %s)",
                    self.mission_id,
                    cause.details(),
                )
                return None

            outcome = response.result.WhichOneof("outcome")
            if outcome == "error" and response.result.error.code == "NOT_FOUND":
                logger.warning(
                    "No user profile found for mission_id: %s (%s %s)",
                    self.mission_id,
                    response.result.error.code,
                    response.result.error.message,
                )
                return None
            if outcome != "profile":
                # TODO(validate): USER-PROFILE-OUTCOME-RAISED an error other than NOT_FOUND, or no profile, raises
                logger.warning(
                    "[VALIDATE USER-PROFILE-OUTCOME-RAISED] GetUserProfile for %s answered %s, not a profile",
                    self.mission_id,
                    outcome,
                )
                self.raise_on_error(response.result, UserProfileServiceError)
                msg = f"GetUserProfile answered {outcome} for {self.mission_id}, not a profile"
                raise UserProfileServiceError(msg)

            user_profile_dict = ProtoUtils.proto_to_dict(response.result.profile, with_defaults=True)
            # mission_cost rides on the response, not on the profile: the running total the
            # mission has spent so far. Folded in here so callers keep a single dict to read.
            user_profile_dict["mission_cost"] = response.mission_cost

            logger.debug("Retrieved user profile for mission_id: %s", self.mission_id)
            return user_profile_dict

    async def check_resource_access(
        self,
        resource: Literal["setup_id", "module_id", "mission_id", "storage_id", "file_id"],
        resource_id: str,
    ) -> bool:
        """Check whether the caller may access a resource (e.g. a setup).

        Args:
            resource: The ``CheckResourceAccessRequest.resource`` oneof field naming the resource kind.
            resource_id: The resource identifier (e.g. the setup_id).

        Returns:
            True if access is granted, False otherwise.

        Raises:
            ResourceNotFoundError: The service answers the ``NOT_FOUND`` status: it holds no such resource, or
                the id is not a plain ``table:id``. Raised past the handler, which would re-raise it as its base.
            UserProfileServiceError: If the gRPC operation fails.
        """  # ruff: ignore[docstring-missing-exception]
        async with self.handle_grpc_errors("CheckResourceAccess", UserProfileServiceError):
            request = user_profile_dto_pb2.CheckResourceAccessRequest(**{resource: resource_id})
            try:
                return (await self.exec_grpc_query("CheckResourceAccess", request)).allowed
            except ServerError as e:
                cause = e.__cause__
                if not isinstance(cause, grpc.aio.AioRpcError) or cause.code() != grpc.StatusCode.NOT_FOUND:
                    raise
                details = cause.details()
        # TODO(validate): ACCESS-CHECK-NOT-FOUND a setup unknown to the access check ends as not found, not denied
        logger.info(
            "[VALIDATE ACCESS-CHECK-NOT-FOUND] %s %s unknown to the access check: %s", resource, resource_id, details
        )
        msg = f"{resource} {resource_id} not found: {details}"
        raise ResourceNotFoundError(msg)
