"""In-memory double of the setup backend: SetupService + SetupVersionService (not a test module).

Written from the protocol — the ``buf.validate`` rules of each request and response and the
``SetupResult`` outcome (``setup`` | ``version`` | ``error``) — and from Horizon's handlers
(services-provider ``grpc/services/setup``, ``setup-version``), importing nothing from the SDK. A
parity test therefore holds ``DefaultSetup`` to this double and not to the SDK's own code, and a
request the SDK builds wrongly is refused here the way the server-side validation interceptor
refuses it: with ``INVALID_ARGUMENT``. As Horizon, a missing setup, version or structure key is
answered with the ``NOT_FOUND`` status, never in-band, and ``structure_key`` is resolved by
Horizon's ``structure-key.ts`` rules, which know no quoted key. DeleteSetup archives as Horizon does
(``setup/index.ts:364``): the row stays, a second delete archives it again and answers OK, and the
setup and its versions are then answered NOT_FOUND by the read and version routes.

Owner, organization and module are "derived from the request context": the three attributes of
the same names stand for the caller's context, and a test changes them to act as another caller.
"""

from __future__ import annotations

import datetime as dt
import re
from typing import TYPE_CHECKING, Any

import grpc
import protovalidate
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.setup.v1 import (
    setup_dto_pb2,
    setup_enums_pb2,
    setup_messages_pb2,
    setup_service_pb2_grpc,
    setup_version_dto_pb2,
    setup_version_service_pb2_grpc,
)
from google.protobuf import json_format

if TYPE_CHECKING:
    from google.protobuf.message import Message


class MockSetupServicer(
    setup_service_pb2_grpc.SetupServiceServicer,
    setup_version_service_pb2_grpc.SetupVersionServiceServicer,
):
    """Both setup services over one store, every request and response checked against its rules."""

    def __init__(self) -> None:
        super().__init__()
        self.setups: dict[str, setup_messages_pb2.Setup] = {}
        # Every version cut per setup, oldest first — what ListSetupVersions pages over.
        self.versions: dict[str, list[setup_messages_pb2.SetupVersion]] = {}
        self.organization_id = "organizations:ctx"
        self.owner_id = "users:ctx"
        self.module_id = "modules:ctx"
        self._serial = 0

    def _next_id(self, prefix: str) -> str:
        self._serial += 1
        return f"{prefix}{self._serial:04d}"

    @staticmethod
    def _refused(request: Message, context: grpc.ServicerContext) -> bool:
        """Answer ``INVALID_ARGUMENT`` to a request breaking its ``buf.validate`` rules."""
        try:
            protovalidate.validate(request)
        except protovalidate.ValidationError as error:
            broken = "; ".join(
                ".".join(
                    element.field_name for element in (violation.proto.field.elements if violation.proto.field else ())
                )
                + f" [{violation.proto.rule_id}]"
                for violation in error.violations
            )
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details(f"invalid {request.DESCRIPTOR.name}: {broken}")
            return True
        return False

    @staticmethod
    def _conforming(response: Any) -> Any:
        """Check the double's own answer against the response rules a real backend obeys."""
        protovalidate.validate(response)
        return response

    @staticmethod
    def _error(identifier: str, code: str, message: str) -> setup_messages_pb2.SetupResult:
        return setup_messages_pb2.SetupResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=message)
        )

    @staticmethod
    def _not_found(context: grpc.ServicerContext, response: type[Any], message: str) -> Any:
        """Answer the ``NOT_FOUND`` status with Horizon's message, as it answers a missing setup, version or key."""
        context.set_code(grpc.StatusCode.NOT_FOUND)
        context.set_details(message)
        return response()

    def _live(self, setup_id: str) -> setup_messages_pb2.Setup | None:
        """The stored setup, or None when absent or ARCHIVED: Horizon answers both NOT_FOUND."""
        setup = self.setups.get(setup_id)
        return None if setup is None or setup.status == setup_enums_pb2.ARCHIVED else setup

    def _find_version(
        self, setup_version_id: str
    ) -> tuple[setup_messages_pb2.Setup, list[setup_messages_pb2.SetupVersion], setup_messages_pb2.SetupVersion] | None:
        return next(
            (
                (self.setups[setup_id], history, version)
                for setup_id, history in self.versions.items()
                if self._live(setup_id) is not None
                for version in history
                if version.id == setup_version_id
            ),
            None,
        )

    def _cut(
        self, setup_id: str, revision: setup_messages_pb2.SetupRevision, label: str = ""
    ) -> setup_messages_pb2.SetupVersion:
        history = self.versions.setdefault(setup_id, [])
        version = setup_messages_pb2.SetupVersion(
            id=self._next_id("setup_versions:"),
            setup_id=setup_id,
            version=label or f"1.0.{len(history)}",
            documentation=revision.documentation,
            content=revision.content,
            created_at=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=self._serial),
        )
        if revision.HasField("structure"):
            version.structure.CopyFrom(revision.structure)
        history.append(version)
        return version

    @staticmethod
    def resolve(document: dict[str, Any], path: str) -> tuple[bool, Any]:
        """Read ``structure_key`` as Horizon's ``resolveAtPath`` (services-provider setup/structure-key.ts).

        The whole path matching a top-level key wins; otherwise ``[n]`` is read as ``.n.``, the path is split
        on ``.`` (empty segments dropped) and walked, objects by name, arrays by integer index. No quoting.

        Returns:
            ``(True, value)`` when the path names something, ``(False, None)`` otherwise.
        """
        if path in document:
            return True, document[path]
        segments = [segment for segment in re.sub(r"\[(\d+)\]", r".\1.", path).split(".") if segment]
        node: Any = document
        for segment in segments:
            if isinstance(node, list):
                if not segment.isdigit() or int(segment) >= len(node):
                    return False, None
                node = node[int(segment)]
            elif isinstance(node, dict) and segment in node:
                node = node[segment]
            else:
                return False, None
        return bool(segments), node

    def CreateSetup(
        self, request: setup_dto_pb2.CreateSetupRequest, context: grpc.ServicerContext
    ) -> setup_dto_pb2.CreateSetupResponse:
        if self._refused(request, context):
            return setup_dto_pb2.CreateSetupResponse()
        setup_id = self._next_id("setups:")
        setup = setup_messages_pb2.Setup(
            id=setup_id,
            name=request.name,
            organization_id=self.organization_id,
            owner_id=self.owner_id,
            module_id=request.module_id or self.module_id,
            status="READY",
            visibility=request.visibility or "PRIVATE",
        )
        setup.current_setup_version.CopyFrom(self._cut(setup_id, request.revision))
        self.setups[setup_id] = setup
        return self._conforming(
            setup_dto_pb2.CreateSetupResponse(result=setup_messages_pb2.SetupResult(identifier=setup_id, setup=setup))
        )

    def GetSetup(
        self, request: setup_dto_pb2.GetSetupRequest, context: grpc.ServicerContext
    ) -> setup_dto_pb2.GetSetupResponse:
        if self._refused(request, context):
            return setup_dto_pb2.GetSetupResponse()
        stored = self._live(request.setup_id)
        if stored is None:
            return self._not_found(
                context, setup_dto_pb2.GetSetupResponse, f"Setup not found with id {request.setup_id}"
            )
        served = setup_messages_pb2.Setup()
        served.CopyFrom(stored)
        if request.HasField("version"):
            # A label pins the read to the version carrying it, whichever one is current.
            pinned = next((v for v in reversed(self.versions[stored.id]) if v.version == request.version), None)
            if pinned is None:
                return self._not_found(
                    context, setup_dto_pb2.GetSetupResponse, f"Setup {stored.id} has no version {request.version}"
                )
            served.current_setup_version.CopyFrom(pinned)
        if request.HasField("structure_key"):
            # Server-side projection: the content narrowed to {key as sent: value}, or the NOT_FOUND status.
            found, value = self.resolve(
                json_format.MessageToDict(served.current_setup_version.content), request.structure_key
            )
            if not found:
                return self._not_found(
                    context,
                    setup_dto_pb2.GetSetupResponse,
                    f"Setup {stored.id} has no structure key {request.structure_key}",
                )
            served.current_setup_version.content.Clear()
            served.current_setup_version.content.update({request.structure_key: value})
        return self._conforming(
            setup_dto_pb2.GetSetupResponse(result=setup_messages_pb2.SetupResult(identifier=stored.id, setup=served))
        )

    def UpdateSetup(
        self, request: setup_dto_pb2.UpdateSetupRequest, context: grpc.ServicerContext
    ) -> setup_dto_pb2.UpdateSetupResponse:
        if self._refused(request, context):
            return setup_dto_pb2.UpdateSetupResponse()
        setup = self.setups.get(request.setup_id)
        if setup is None:
            return self._not_found(
                context, setup_dto_pb2.UpdateSetupResponse, f"Setup not found with id {request.setup_id}"
            )
        if request.HasField("name"):
            setup.name = request.name
        if request.HasField("status"):
            setup.status = request.status
        if request.HasField("revision"):
            # A revision cuts a new version; the setup keeps serving the old one unless told otherwise.
            version = self._cut(setup.id, request.revision)
            if request.set_as_current:
                setup.current_setup_version.CopyFrom(version)
        return self._conforming(
            setup_dto_pb2.UpdateSetupResponse(result=setup_messages_pb2.SetupResult(identifier=setup.id, setup=setup))
        )

    def DeleteSetup(
        self, request: setup_dto_pb2.DeleteSetupRequest, context: grpc.ServicerContext
    ) -> setup_dto_pb2.DeleteSetupResponse:
        if self._refused(request, context):
            return setup_dto_pb2.DeleteSetupResponse()
        setup = self.setups.get(request.setup_id)
        if setup is None:
            return self._not_found(
                context, setup_dto_pb2.DeleteSetupResponse, f"Setup not found with id {request.setup_id}"
            )
        setup.status = setup_enums_pb2.ARCHIVED
        return self._conforming(
            setup_dto_pb2.DeleteSetupResponse(result=setup_messages_pb2.SetupResult(identifier=setup.id, setup=setup))
        )

    def ChangeVisibility(
        self, request: setup_dto_pb2.ChangeVisibilityRequest, context: grpc.ServicerContext
    ) -> setup_dto_pb2.ChangeVisibilityResponse:
        if self._refused(request, context):
            return setup_dto_pb2.ChangeVisibilityResponse()
        setup = self.setups.get(request.setup_id)
        if setup is None:
            return self._not_found(
                context, setup_dto_pb2.ChangeVisibilityResponse, f"Setup not found with id {request.setup_id}"
            )
        setup.visibility = request.visibility
        return self._conforming(
            setup_dto_pb2.ChangeVisibilityResponse(
                result=setup_messages_pb2.SetupResult(identifier=setup.id, setup=setup)
            )
        )

    def ListSetups(
        self, request: setup_dto_pb2.ListSetupsRequest, context: grpc.ServicerContext
    ) -> setup_dto_pb2.ListSetupsResponse:
        if self._refused(request, context):
            return setup_dto_pb2.ListSetupsResponse()
        matching = [
            setup
            for setup in self.setups.values()
            if (not request.HasField("organization_id") or setup.organization_id == request.organization_id)
            and (not request.HasField("owner_id") or setup.owner_id == request.owner_id)
            and (not request.HasField("module_id") or setup.module_id == request.module_id)
            # As the provider's listing query: ARCHIVED only when asked for.
            and (setup.status in request.statuses if request.statuses else setup.status != setup_enums_pb2.ARCHIVED)
        ]
        window = matching[request.pagination.offset : request.pagination.offset + (request.pagination.limit or 20)]
        return self._conforming(
            setup_dto_pb2.ListSetupsResponse(
                results=[setup_messages_pb2.SetupResult(identifier=s.id, setup=s) for s in window],
                bulk=bulk_pb2.BulkResponse(
                    total_processed=len(window),
                    pagination=pagination_pb2.PaginationResponse(total_count=len(matching)),
                ),
            )
        )

    def CreateSetupVersion(
        self, request: setup_version_dto_pb2.CreateSetupVersionRequest, context: grpc.ServicerContext
    ) -> setup_version_dto_pb2.CreateSetupVersionResponse:
        if self._refused(request, context):
            return setup_version_dto_pb2.CreateSetupVersionResponse()
        setup = self._live(request.setup_id)
        if setup is None:
            return self._not_found(
                context, setup_version_dto_pb2.CreateSetupVersionResponse, f"Setup not found with id {request.setup_id}"
            )
        version = self._cut(setup.id, request.revision, request.version)
        if request.set_as_current:
            setup.current_setup_version.CopyFrom(version)
        return self._conforming(
            setup_version_dto_pb2.CreateSetupVersionResponse(
                result=setup_messages_pb2.SetupResult(identifier=version.id, version=version)
            )
        )

    def GetSetupVersion(
        self, request: setup_version_dto_pb2.GetSetupVersionRequest, context: grpc.ServicerContext
    ) -> setup_version_dto_pb2.GetSetupVersionResponse:
        if self._refused(request, context):
            return setup_version_dto_pb2.GetSetupVersionResponse()
        found = self._find_version(request.setup_version_id)
        if found is None:
            return self._not_found(
                context,
                setup_version_dto_pb2.GetSetupVersionResponse,
                f"Setup version not found with id {request.setup_version_id}",
            )
        return self._conforming(
            setup_version_dto_pb2.GetSetupVersionResponse(
                result=setup_messages_pb2.SetupResult(identifier=found[2].id, version=found[2])
            )
        )

    def UpdateSetupVersion(
        self, request: setup_version_dto_pb2.UpdateSetupVersionRequest, context: grpc.ServicerContext
    ) -> setup_version_dto_pb2.UpdateSetupVersionResponse:
        if self._refused(request, context):
            return setup_version_dto_pb2.UpdateSetupVersionResponse()
        found = self._find_version(request.setup_version_id)
        if found is None:
            return self._not_found(
                context,
                setup_version_dto_pb2.UpdateSetupVersionResponse,
                f"Setup version not found with id {request.setup_version_id}",
            )
        setup, _, version = found
        if request.HasField("version"):
            version.version = request.version
        if request.HasField("content"):
            version.content.CopyFrom(request.content)
        if request.HasField("documentation"):
            version.documentation = request.documentation
        if request.HasField("structure"):
            version.structure.CopyFrom(request.structure)
        # Setup.current_setup_version holds a copy, so an edit of the active version is mirrored.
        if setup.current_setup_version.id == version.id:
            setup.current_setup_version.CopyFrom(version)
        return self._conforming(
            setup_version_dto_pb2.UpdateSetupVersionResponse(
                result=setup_messages_pb2.SetupResult(identifier=version.id, version=version)
            )
        )

    def DeleteSetupVersion(
        self, request: setup_version_dto_pb2.DeleteSetupVersionRequest, context: grpc.ServicerContext
    ) -> setup_version_dto_pb2.DeleteSetupVersionResponse:
        if self._refused(request, context):
            return setup_version_dto_pb2.DeleteSetupVersionResponse()
        found = self._find_version(request.setup_version_id)
        if found is None:
            return self._not_found(
                context,
                setup_version_dto_pb2.DeleteSetupVersionResponse,
                f"Setup version not found with id {request.setup_version_id}",
            )
        setup, history, version = found
        if setup.current_setup_version.id == version.id:
            return self._conforming(
                setup_version_dto_pb2.DeleteSetupVersionResponse(
                    result=self._error(version.id, "FAILED_PRECONDITION", "the version is the one its setup serves")
                )
            )
        history.remove(version)
        return self._conforming(
            setup_version_dto_pb2.DeleteSetupVersionResponse(
                result=setup_messages_pb2.SetupResult(identifier=version.id, version=version)
            )
        )

    def ListSetupVersions(
        self, request: setup_version_dto_pb2.ListSetupVersionsRequest, context: grpc.ServicerContext
    ) -> setup_version_dto_pb2.ListSetupVersionsResponse:
        if self._refused(request, context):
            return setup_version_dto_pb2.ListSetupVersionsResponse()
        setup = self._live(request.setup_id)
        if setup is None:
            return self._not_found(
                context, setup_version_dto_pb2.ListSetupVersionsResponse, f"Setup not found with id {request.setup_id}"
            )
        history = list(reversed(self.versions[request.setup_id]))
        window = history[request.pagination.offset : request.pagination.offset + (request.pagination.limit or 20)]
        return self._conforming(
            setup_version_dto_pb2.ListSetupVersionsResponse(
                results=[setup_messages_pb2.SetupResult(identifier=v.id, version=v) for v in window],
                bulk=bulk_pb2.BulkResponse(
                    total_processed=len(window),
                    pagination=pagination_pb2.PaginationResponse(total_count=len(history)),
                ),
                current_setup_version_id=setup.current_setup_version.id,
            )
        )

    def SetCurrentSetupVersion(
        self, request: setup_version_dto_pb2.SetCurrentSetupVersionRequest, context: grpc.ServicerContext
    ) -> setup_version_dto_pb2.SetCurrentSetupVersionResponse:
        if self._refused(request, context):
            return setup_version_dto_pb2.SetCurrentSetupVersionResponse()
        setup = self._live(request.setup_id)
        if setup is None:
            return self._not_found(
                context,
                setup_version_dto_pb2.SetCurrentSetupVersionResponse,
                f"Setup not found with id {request.setup_id}",
            )
        version = next((v for v in self.versions[request.setup_id] if v.id == request.setup_version_id), None)
        if version is None:
            return self._not_found(
                context,
                setup_version_dto_pb2.SetCurrentSetupVersionResponse,
                f"Setup {request.setup_id} has no version {request.setup_version_id}",
            )
        setup.current_setup_version.CopyFrom(version)
        return self._conforming(
            setup_version_dto_pb2.SetCurrentSetupVersionResponse(
                result=setup_messages_pb2.SetupResult(identifier=setup.id, setup=setup)
            )
        )
