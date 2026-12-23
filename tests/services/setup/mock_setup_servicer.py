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

A setup holds at most one draft (back design 2026-11-17, §6 and §8): an ``UpdateSetup`` with ``draft``
opens or edits it in place, held by the mission of the ``x-mission-id`` header and expiring an hour
after its last write. It sits beside ``versions``, so no listing or activation reaches it, and every
other write is refused with ``FAILED_PRECONDITION`` while it is live. A mission whose draft another one
replaced or deleted has its next plain write refused once (``draft_lost_mission_ids``); opening a draft again
clears that. Horizon reads the mission from the task context: here it is the ``x-mission-id`` header, else
``caller_mission``. An empty content is no version: refused on a draft or a publish, a plain rename otherwise.
"""

from __future__ import annotations

import datetime as dt
import re
import time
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
        # The open draft of a setup, if any: (the draft, the mission holding it, last write in epoch seconds).
        self.drafts: dict[str, tuple[setup_messages_pb2.SetupVersion, str, float]] = {}
        self.clock = time.time
        # The missions whose draft another caller closed, per setup, until they are told or open one again.
        self.lost: dict[str, set[str]] = {}
        # The mission of a call carrying no ``x-mission-id``; empty, the caller is taken for the draft's holder.
        self.caller_mission = ""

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

    @staticmethod
    def _precondition(context: grpc.ServicerContext, response: type[Any], message: str) -> Any:
        """Answer the ``FAILED_PRECONDITION`` status, as Horizon refuses by its draft rules (never in-band)."""
        context.set_code(grpc.StatusCode.FAILED_PRECONDITION)
        context.set_details(message)
        return response()

    def _mission(self, context: grpc.ServicerContext) -> str:
        """The mission calling: the ``x-mission-id`` header, else ``caller_mission``."""
        return next((value for key, value in context.invocation_metadata() if key == "x-mission-id"), "") or (
            self.caller_mission
        )

    def _live(self, setup_id: str) -> setup_messages_pb2.Setup | None:
        """The stored setup, or None when absent or ARCHIVED: Horizon answers both NOT_FOUND."""
        setup = self.setups.get(setup_id)
        return None if setup is None or setup.status == setup_enums_pb2.ARCHIVED else setup

    def _find_version(
        self, setup_version_id: str
    ) -> tuple[setup_messages_pb2.Setup, list[setup_messages_pb2.SetupVersion], setup_messages_pb2.SetupVersion] | None:
        found = next(
            (
                (self.setups[setup_id], history, version)
                for setup_id, history in self.versions.items()
                if self._live(setup_id) is not None
                for version in history
                if version.id == setup_version_id
            ),
            None,
        )
        return found or next(
            (
                (self.setups[setup_id], [], held[0])
                for setup_id, held in self.drafts.items()
                if self._live(setup_id) is not None and held[0].id == setup_version_id
            ),
            None,
        )

    def _served(self, setup: setup_messages_pb2.Setup) -> setup_messages_pb2.Setup:
        """A copy of the stored setup, its live draft (if any) pointed at."""
        served = setup_messages_pb2.Setup()
        served.CopyFrom(setup)
        held = self.drafts.get(setup.id)
        if held is not None:
            served.draft_setup_version_id = held[0].id
            served.draft_mission_id = held[1]
            served.draft_expires_at.FromSeconds(int(held[2]) + 3600)
        return served

    def _draft_blocks(self, setup_id: str, holder: str = "") -> str:
        """The §8 message when a draft blocks a write that does not hold it, else ``""``.

        An expired draft is replaced by any other mission's write, and stays its ``holder``'s.
        """
        held = self.drafts.get(setup_id)
        if held is not None and self.clock() - held[2] >= 3600 and held[1] != holder:
            del self.drafts[setup_id]
            self.lost.setdefault(setup_id, set()).add(held[1])
            held = None
        if held is None:
            return ""
        return (
            f"another version of this setup is already being edited (draft {held[0].id}, expires "
            f"{dt.datetime.fromtimestamp(held[2] + 3600, dt.timezone.utc).isoformat()}); no other "
            "version can be written until it is published, deleted or expired. Do not retry: ask "
            "the user whether to delete this draft"
        )

    def _cut(
        self,
        setup_id: str,
        revision: setup_messages_pb2.SetupRevision,
        label: str = "",
        *,
        draft: bool = False,
        version_id: str = "",
    ) -> setup_messages_pb2.SetupVersion:
        """Cut a version; a draft has no label and stays out of the history, ``version_id`` reuses a draft's id."""
        history = self.versions.setdefault(setup_id, [])
        version = setup_messages_pb2.SetupVersion(
            id=version_id or self._next_id("setup_versions:"),
            setup_id=setup_id,
            draft=draft,
            version="" if draft else label or f"1.0.{len(history)}",
            documentation=revision.documentation,
            content=revision.content,
            created_at=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=self._serial),
        )
        if revision.HasField("structure"):
            version.structure.CopyFrom(revision.structure)
        if not draft:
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
        served = self._served(stored)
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
        if request.draft and request.name:
            # Horizon (DEV-940) refuses any name on a draft write, even the setup's own.
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details(
                "update_setup_request.draft_without_name: a draft write cannot rename the setup: "
                "publish the draft first"
            )
            return setup_dto_pb2.UpdateSetupResponse()
        written_id = ""
        empty = not request.revision.content.fields
        if empty and (request.draft or request.HasField("setup_version_id") or not request.name):
            context.set_code(grpc.StatusCode.INVALID_ARGUMENT)
            context.set_details("content is required to write a version")
            return setup_dto_pb2.UpdateSetupResponse()
        if not empty:
            mission = self._mission(context)
            lost = self.lost.get(setup.id, set())
            if not request.draft and not request.HasField("setup_version_id") and mission in lost:
                lost.discard(mission)
                return self._precondition(
                    context,
                    setup_dto_pb2.UpdateSetupResponse,
                    "your draft of this service was replaced or deleted by another write: your last edits were not "
                    "published. Read the service again (get) before writing",
                )
            blocked = self._draft_blocks(setup.id, mission)
            held = self.drafts.get(setup.id)
            asked = request.setup_version_id if request.HasField("setup_version_id") else ""
            if asked and (held is None or held[0].id != asked):
                return self._not_found(
                    context,
                    setup_dto_pb2.UpdateSetupResponse,
                    "this draft no longer exists (published, deleted or replaced after it expired); "
                    "write again without setup_version_id",
                )
            if not asked and blocked and (not request.draft or held[1] != mission):  # type: ignore[index]
                return self._precondition(context, setup_dto_pb2.UpdateSetupResponse, blocked)
            # The draft written in place: the one asked for, or the one this mission resumes.
            slot = asked or (held[0].id if held is not None else "")
            if request.draft:
                owner = held[1] if held is not None and slot else mission
                version = self._cut(setup.id, request.revision, draft=True, version_id=slot)
                self.drafts[setup.id] = (version, owner, self.clock())
                self.lost.get(setup.id, set()).discard(owner)
            else:
                version = self._cut(setup.id, request.revision, version_id=slot)
                self.drafts.pop(setup.id, None)
                if request.set_as_current:
                    setup.current_setup_version.CopyFrom(version)
            written_id = version.id
        # A draft write never renames: the name lands with the version that publishes it.
        if request.HasField("name") and not request.draft:
            setup.name = request.name
        if request.HasField("status"):
            setup.status = request.status
        served = self._served(setup)
        # Unset keeps the answer carrying the content, as before the field existed.
        if request.HasField("return_content") and not request.return_content:
            served.current_setup_version.ClearField("content")
        return self._conforming(
            setup_dto_pb2.UpdateSetupResponse(
                result=setup_messages_pb2.SetupResult(identifier=setup.id, setup=served),
                setup_version_id=written_id or None,
            )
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
        blocked = self._draft_blocks(setup.id)
        if blocked:
            return self._precondition(context, setup_version_dto_pb2.CreateSetupVersionResponse, blocked)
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
        if version.draft:
            return self._conforming(
                setup_version_dto_pb2.UpdateSetupVersionResponse(
                    result=self._error(version.id, "FAILED_PRECONDITION", "a draft is written through UpdateSetup")
                )
            )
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
        # The backend deletes drafts only: a draft goes with its pointer, a published version is refused.
        setup, _, version = found
        if version.draft:
            holder = self.drafts.pop(setup.id)[1]
            if self._mission(context) not in {"", holder}:
                self.lost.setdefault(setup.id, set()).add(holder)
            return self._conforming(
                setup_version_dto_pb2.DeleteSetupVersionResponse(
                    result=setup_messages_pb2.SetupResult(identifier=version.id, version=version)
                )
            )
        return self._precondition(
            context,
            setup_version_dto_pb2.DeleteSetupVersionResponse,
            f"Version {version.id} is published: only a draft can be deleted",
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
        held = self.drafts.get(setup.id)
        if held is not None and held[0].id == request.setup_version_id:
            return self._precondition(
                context,
                setup_version_dto_pb2.SetCurrentSetupVersionResponse,
                f"Version {held[0].id} is a draft and cannot be set as current: publish it first",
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
