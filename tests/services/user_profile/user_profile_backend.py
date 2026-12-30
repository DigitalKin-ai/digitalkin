"""In-process UserProfileService backend for the user-profile and secret tests (not a test module).

A real ``grpc.aio`` server on loopback: every request crosses the wire, is checked against its
``buf.validate`` rules as the services provider does, and is answered from a store of protobuf
messages. Nothing here imports the SDK strategies, so a test holds the client to the protocol and
not to itself.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any

import grpc
import grpc.aio
import protovalidate
from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from agentic_mesh_protocol.user_profile.v1 import (
    user_profile_dto_pb2,
    user_profile_messages_pb2,
    user_profile_service_pb2_grpc,
)
from google.protobuf import struct_pb2

from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import ControlFlow, GrpcCompression, SecurityMode

if TYPE_CHECKING:
    from typing_extensions import Self


class UserProfileBackend(user_profile_service_pb2_grpc.UserProfileServiceServicer):
    """UserProfileService speaking the published protocol over a real channel.

    Like the services provider, it answers a missing profile, an unknown setup and a required secret
    key without binding as gRPC statuses (NOT_FOUND, NOT_FOUND, FAILED_PRECONDITION), never in the
    result; ``not_found_in_band`` switches the two NOT_FOUND answers to the in-band form the protocol
    also allows.

    Attributes:
        profiles: ``mission_id`` to the profile of the user who owns the mission.
        mission_costs: ``mission_id`` to the running total reported next to the profile.
        secrets: ``setup_id`` to the secret object attached to the setup (``{}``: the module declares no key).
        required: ``setup_id`` to the secret keys its module declares required.
        not_found_in_band: Answer an absent profile or setup with a NOT_FOUND ``OperationError`` on an OK status.
        grants: ``(resource kind, resource id)`` pairs the caller may access.
        absent: ``(resource kind, resource id)`` pairs the backend does not hold: answered with the NOT_FOUND
            status, as Horizon's access service answers an unknown record and a malformed id.
        calls: ``(rpc name, request)`` of every call that reached the backend, in order.
        faults: ``rpc name`` to a queue of ``(status, details)``; one entry is consumed per call.
        answers: ``rpc name`` to a queue of scripted responses returned as is.
    """

    def __init__(self) -> None:
        self.profiles: dict[str, user_profile_messages_pb2.UserProfile] = {}
        self.mission_costs: dict[str, float] = {}
        self.secrets: dict[str, struct_pb2.Struct] = {}
        self.required: dict[str, list[str]] = {}
        self.not_found_in_band = False
        self.grants: set[tuple[str, str]] = set()
        self.absent: set[tuple[str, str]] = set()
        self.calls: list[tuple[str, Any]] = []
        self.faults: dict[str, list[tuple[grpc.StatusCode, str]]] = {}
        self.answers: dict[str, list[Any]] = {}
        self.port = 0
        self._server = grpc.aio.server()
        user_profile_service_pb2_grpc.add_UserProfileServiceServicer_to_server(self, self._server)

    async def __aenter__(self) -> Self:
        """Bind a free loopback port and start serving."""
        self.port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Stop serving at once."""
        await self._server.stop(None)

    def config(self) -> ClientConfig:
        """Client configuration dialling this backend."""
        return ClientConfig(
            host="127.0.0.1",
            port=self.port,
            mode=ControlFlow.ASYNC,
            security=SecurityMode.INSECURE,
            compression=GrpcCompression.NONE,
        )

    def named(self, rpc: str) -> list[Any]:
        """Requests of one RPC, in arrival order."""
        return [request for name, request in self.calls if name == rpc]

    def store_secret(self, setup_id: str, values: dict[str, Any]) -> None:
        """Attach a secret object to a setup, as a ``google.protobuf.Struct``."""
        secret = struct_pb2.Struct()
        secret.update(values)
        self.secrets[setup_id] = secret

    @staticmethod
    def refusal(identifier: str, code: str, message: str) -> user_profile_messages_pb2.UserProfileResult:
        """A result whose outcome is an ``OperationError``."""
        return user_profile_messages_pb2.UserProfileResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=message)
        )

    async def _enter(self, rpc: str, request: Any, context: grpc.aio.ServicerContext) -> None:
        """Record the call, refuse an invalid request, then fail with the next scripted status.

        The ``INVALID_ARGUMENT`` details list every violation as ``field.path:rule_id``.
        """
        self.calls.append((rpc, request))
        try:
            protovalidate.validate(request)
        except protovalidate.ValidationError as error:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "; ".join(
                    f"{'.'.join(element.field_name for element in (violation.proto.field.elements if violation.proto.field else ()))}:"
                    f"{violation.proto.rule_id}"
                    for violation in error.violations
                ),
            )
        if self.faults.get(rpc):
            code, details = self.faults[rpc].pop(0)
            await context.abort(code, details)

    async def GetUserProfile(
        self, request: user_profile_dto_pb2.GetUserProfileRequest, context: grpc.aio.ServicerContext
    ) -> user_profile_dto_pb2.GetUserProfileResponse:
        await self._enter("GetUserProfile", request, context)
        if self.answers.get("GetUserProfile"):
            return self.answers["GetUserProfile"].pop(0)
        profile = self.profiles.get(request.mission_id)
        if profile is None and self.not_found_in_band:
            return user_profile_dto_pb2.GetUserProfileResponse(
                result=self.refusal(request.mission_id, "NOT_FOUND", f"no user profile for {request.mission_id}")
            )
        if profile is None:
            await context.abort(
                grpc.StatusCode.NOT_FOUND, f"No user profile found for mission ID: {request.mission_id}"
            )
        return user_profile_dto_pb2.GetUserProfileResponse(
            result=user_profile_messages_pb2.UserProfileResult(identifier=profile.user_id, profile=profile),
            mission_cost=self.mission_costs.get(request.mission_id, 0.0),
        )

    async def GetSetupSecret(
        self, request: user_profile_dto_pb2.GetSetupSecretRequest, context: grpc.aio.ServicerContext
    ) -> user_profile_dto_pb2.GetSetupSecretResponse:
        await self._enter("GetSetupSecret", request, context)
        if self.answers.get("GetSetupSecret"):
            return self.answers["GetSetupSecret"].pop(0)
        secret = self.secrets.get(request.setup_id)
        if secret is None and self.not_found_in_band:
            return user_profile_dto_pb2.GetSetupSecretResponse(
                result=self.refusal(request.setup_id, "NOT_FOUND", f"no secret for {request.setup_id}")
            )
        if secret is None:
            await context.abort(grpc.StatusCode.NOT_FOUND, f"Setup not found: {request.setup_id}")
        missing = [key for key in self.required.get(request.setup_id, []) if key not in secret.fields]
        if missing:
            await context.abort(
                grpc.StatusCode.FAILED_PRECONDITION, f"Missing required secret bindings: {', '.join(missing)}"
            )
        return user_profile_dto_pb2.GetSetupSecretResponse(
            result=user_profile_messages_pb2.UserProfileResult(identifier=request.setup_id, secret=secret)
        )

    async def CheckResourceAccess(
        self, request: user_profile_dto_pb2.CheckResourceAccessRequest, context: grpc.aio.ServicerContext
    ) -> user_profile_dto_pb2.CheckResourceAccessResponse:
        await self._enter("CheckResourceAccess", request, context)
        if self.answers.get("CheckResourceAccess"):
            return self.answers["CheckResourceAccess"].pop(0)
        kind = request.WhichOneof("resource")
        if kind is None:
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "resource:required")
        resource_id = {
            "setup_id": request.setup_id,
            "module_id": request.module_id,
            "mission_id": request.mission_id,
            "storage_id": request.storage_id,
            "file_id": request.file_id,
        }[kind]
        # Horizon (access.service.ts loadOwnership): an id that is not a plain ``table:id`` record id, or a record
        # it does not hold, raises ResourceNotFoundError, answered NOT_FOUND (user-profile/index.ts:183-185).
        if (kind, resource_id) in self.absent or re.fullmatch(
            r"[a-zA-Z_][a-zA-Z0-9_]*:[A-Za-z0-9_-]+", resource_id
        ) is None:
            await context.abort(
                grpc.StatusCode.NOT_FOUND,
                f"Resource not found: RESOURCE_TYPE_{kind.removesuffix('_id').upper()}/{resource_id}",
            )
        return user_profile_dto_pb2.CheckResourceAccessResponse(allowed=(kind, resource_id) in self.grants)
