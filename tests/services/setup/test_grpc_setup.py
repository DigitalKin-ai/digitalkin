"""GrpcSetup against the SetupService + SetupVersionService protocol, over a real channel.

The client is the production one (SDK channel, interceptors, retry loop); the backend is the
double of ``mock_setup_servicer``, which checks every request against its ``buf.validate`` rules.
A test reads the request that crossed the wire and the state the backend ended in, and scripts
the peer when it needs an answer the double would never build.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import logging
import math
import operator
import re
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.setup.v1 import setup_dto_pb2, setup_enums_pb2, setup_messages_pb2, setup_version_dto_pb2
from pydantic import ValidationError
from tests.services.registry.backend_peer import BackendPeer
from tests.services.setup.setup_wire import SetupWire

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError, TransientServerError
from digitalkin.models.services.registry import RegistrySetupStatus
from digitalkin.models.services.storage import Visibility
from digitalkin.services.setup.exceptions import SetupNotFoundError, SetupServiceError
from digitalkin.services.setup.grpc_setup import GrpcSetup
from digitalkin.services.setup.setup_strategy import SetupVersionData

if TYPE_CHECKING:
    from collections.abc import Callable

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(20)]


@pytest.mark.contract
class TestRequestsOnTheWire:
    """Each method sends one request, holding exactly what its payload describes."""

    @pytest.mark.parametrize(
        ("call", "rpc", "expected"),
        [
            pytest.param(
                lambda client, ids: client.get_setup({"setup_id": ids["setup"]}),
                "GetSetup",
                lambda ids: setup_dto_pb2.GetSetupRequest(setup_id=ids["setup"]),
                id="get",
            ),
            pytest.param(
                # Both are proto3 optional with min_len 1: "" must stay unset, not travel as a value.
                lambda client, ids: client.get_setup({"setup_id": ids["setup"], "version": "", "structure_key": ""}),
                "GetSetup",
                lambda ids: setup_dto_pb2.GetSetupRequest(setup_id=ids["setup"]),
                id="get-empty-optionals-stay-unset",
            ),
            pytest.param(
                # Horizon resolves no quoted key: a path holding a dotted key below the top is read whole.
                lambda client, ids: client.get_setup({
                    "setup_id": ids["setup"],
                    "version": "1.0.0",
                    "structure_key": 'limits["max.tokens"]',
                }),
                "GetSetup",
                lambda ids: setup_dto_pb2.GetSetupRequest(setup_id=ids["setup"], version="1.0.0"),
                id="get-pinned-and-resolved-here",
            ),
            pytest.param(
                # A quoted top-level key travels bare: Horizon matches the whole text against a top-level key.
                lambda client, ids: client.get_setup({
                    "setup_id": ids["setup"],
                    "version": "1.0.0",
                    "structure_key": '["limits"]',
                }),
                "GetSetup",
                lambda ids: setup_dto_pb2.GetSetupRequest(
                    setup_id=ids["setup"], version="1.0.0", structure_key="limits"
                ),
                id="get-pinned-and-projected",
            ),
            pytest.param(
                lambda client, _ids: client.list_setups({}),
                "ListSetups",
                lambda _ids: setup_dto_pb2.ListSetupsRequest(
                    pagination=pagination_pb2.PaginationRequest(limit=20, offset=0)
                ),
                id="list-defaults",
            ),
            pytest.param(
                # Absent filters stay unset: "" would break the id prefix rules.
                lambda client, _ids: client.list_setups({
                    "organization_id": "",
                    "owner_id": None,
                    "module_id": "",
                    "statuses": [],
                    "limit": None,
                    "offset": None,
                }),
                "ListSetups",
                lambda _ids: setup_dto_pb2.ListSetupsRequest(
                    pagination=pagination_pb2.PaginationRequest(limit=20, offset=0)
                ),
                id="list-empty-filters-stay-unset",
            ),
            pytest.param(
                # SetupStatus was renumbered: a member, a lower-case name and a mixed-case name
                # all reach the wire by name, in the order given.
                lambda client, _ids: client.list_setups({
                    "organization_id": "organizations:ctx",
                    "owner_id": "users:ctx",
                    "module_id": "modules:ctx",
                    "statuses": [RegistrySetupStatus.PAUSED, "ready", "Configuration_Succeeded"],
                    "limit": 7,
                    "offset": 3,
                }),
                "ListSetups",
                lambda _ids: setup_dto_pb2.ListSetupsRequest(
                    organization_id="organizations:ctx",
                    owner_id="users:ctx",
                    module_id="modules:ctx",
                    statuses=["PAUSED", "READY", "CONFIGURATION_SUCCEEDED"],
                    pagination=pagination_pb2.PaginationRequest(limit=7, offset=3),
                ),
                id="list-filtered",
            ),
            pytest.param(
                # Owner, organisation, module and visibility derive server-side: the keys a caller
                # adds for them never reach the request.
                lambda client, _ids: client.create_setup({
                    "name": "Brand voice",
                    "content": {"llm": {"provider": "litellm"}, "tools": [{"name": "a"}], "enabled": False},
                    "documentation": "the house voice",
                    "structure": {"llm.provider": "which backend routes the call"},
                    "module_id": "modules:other",
                    "owner_id": "users:other",
                    "visibility": "public",
                }),
                "CreateSetup",
                lambda _ids: setup_dto_pb2.CreateSetupRequest(
                    name="Brand voice",
                    revision=setup_messages_pb2.SetupRevision(
                        content={"llm": {"provider": "litellm"}, "tools": [{"name": "a"}], "enabled": False},
                        structure={"llm.provider": "which backend routes the call"},
                        documentation="the house voice",
                    ),
                ),
                id="create",
            ),
            pytest.param(
                lambda client, _ids: client.create_service_setup(
                    "Nikita", {"branding": True}, "brand voice service", {"branding": "on or off"}
                ),
                "CreateSetup",
                lambda _ids: setup_dto_pb2.CreateSetupRequest(
                    name="Nikita",
                    revision=setup_messages_pb2.SetupRevision(
                        content={"branding": True},
                        structure={"branding": "on or off"},
                        documentation="brand voice service",
                    ),
                ),
                id="create-service-setup",
            ),
            pytest.param(
                # UpdateSetup cuts a version rather than editing in place: without the flag the
                # setup would keep serving the old content.
                lambda client, ids: client.update_setup({
                    "setup_id": ids["setup"],
                    "name": "renamed",
                    "content": {"a": 2},
                    "documentation": "revised",
                    "structure": {"a": "the a knob"},
                    "status": "paused",
                }),
                "UpdateSetup",
                lambda ids: setup_dto_pb2.UpdateSetupRequest(
                    setup_id=ids["setup"],
                    name="renamed",
                    revision=setup_messages_pb2.SetupRevision(
                        content={"a": 2}, structure={"a": "the a knob"}, documentation="revised"
                    ),
                    set_as_current=True,
                ),
                id="update-activates-by-default",
            ),
            pytest.param(
                lambda client, ids: client.update_setup({
                    "setup_id": ids["setup"],
                    "name": "renamed",
                    "content": {},
                    "structure": {"a": "the a knob"},
                    "set_as_current": False,
                }),
                "UpdateSetup",
                lambda ids: setup_dto_pb2.UpdateSetupRequest(
                    setup_id=ids["setup"],
                    name="renamed",
                    revision=setup_messages_pb2.SetupRevision(content={}, structure={"a": "the a knob"}),
                    set_as_current=False,
                ),
                id="update-staged",
            ),
            pytest.param(
                lambda client, ids: client.delete_setup({"setup_id": ids["setup"]}),
                "DeleteSetup",
                lambda ids: setup_dto_pb2.DeleteSetupRequest(setup_id=ids["setup"]),
                id="delete",
            ),
            pytest.param(
                lambda client, ids: client.change_visibility({"setup_id": ids["setup"], "visibility": "Internal"}),
                "ChangeVisibility",
                lambda ids: setup_dto_pb2.ChangeVisibilityRequest(setup_id=ids["setup"], visibility="INTERNAL"),
                id="visibility-any-case",
            ),
            pytest.param(
                lambda client, ids: client.create_setup_version({
                    "setup_id": ids["setup"],
                    "version": "3.0.0",
                    "content": {"a": 3},
                    "documentation": "third cut",
                    "structure": {"a": "the a knob"},
                }),
                "CreateSetupVersion",
                lambda ids: setup_version_dto_pb2.CreateSetupVersionRequest(
                    setup_id=ids["setup"],
                    version="3.0.0",
                    revision=setup_messages_pb2.SetupRevision(
                        content={"a": 3}, structure={"a": "the a knob"}, documentation="third cut"
                    ),
                    set_as_current=False,
                ),
                id="create-version-staged-by-default",
            ),
            pytest.param(
                lambda client, ids: client.create_setup_version({
                    "setup_id": ids["setup"],
                    "version": "3.0.0",
                    "content": {"a": 3},
                    "structure": {"a": "the a knob"},
                    "set_as_current": True,
                }),
                "CreateSetupVersion",
                lambda ids: setup_version_dto_pb2.CreateSetupVersionRequest(
                    setup_id=ids["setup"],
                    version="3.0.0",
                    revision=setup_messages_pb2.SetupRevision(content={"a": 3}, structure={"a": "the a knob"}),
                    set_as_current=True,
                ),
                id="create-version-activated",
            ),
            pytest.param(
                lambda client, ids: client.get_setup_version({"setup_version_id": ids["staged"]}),
                "GetSetupVersion",
                lambda ids: setup_version_dto_pb2.GetSetupVersionRequest(setup_version_id=ids["staged"]),
                id="get-version",
            ),
            pytest.param(
                # Only the supplied field is set; the server leaves an unset one unchanged.
                lambda client, ids: client.update_setup_version({
                    "setup_version_id": ids["staged"],
                    "version": "2.0.1",
                    "content": None,
                    "documentation": None,
                    "structure": None,
                }),
                "UpdateSetupVersion",
                lambda ids: setup_version_dto_pb2.UpdateSetupVersionRequest(
                    setup_version_id=ids["staged"], version="2.0.1"
                ),
                id="update-version-label-only",
            ),
            pytest.param(
                # An empty documentation, content or map is a real value (it clears the field); an
                # empty label is not (min_len 1) and stays unset.
                lambda client, ids: client.update_setup_version({
                    "setup_version_id": ids["staged"],
                    "version": "",
                    "content": {},
                    "documentation": "",
                    "structure": {},
                }),
                "UpdateSetupVersion",
                lambda ids: setup_version_dto_pb2.UpdateSetupVersionRequest(
                    setup_version_id=ids["staged"], content={}, documentation="", structure={}
                ),
                id="update-version-clearing-values",
            ),
            pytest.param(
                # The proto floors limit at 1: an unset or zero limit must not reach the wire as 0.
                lambda client, ids: client.list_setup_versions({"setup_id": ids["setup"], "limit": 0}),
                "ListSetupVersions",
                lambda ids: setup_version_dto_pb2.ListSetupVersionsRequest(
                    setup_id=ids["setup"], pagination=pagination_pb2.PaginationRequest(limit=20, offset=0)
                ),
                id="list-versions-defaults",
            ),
            pytest.param(
                lambda client, ids: client.list_setup_versions({"setup_id": ids["setup"], "limit": 1, "offset": 1}),
                "ListSetupVersions",
                lambda ids: setup_version_dto_pb2.ListSetupVersionsRequest(
                    setup_id=ids["setup"], pagination=pagination_pb2.PaginationRequest(limit=1, offset=1)
                ),
                id="list-versions-window",
            ),
            pytest.param(
                lambda client, ids: client.set_current_setup_version({
                    "setup_id": ids["setup"],
                    "setup_version_id": ids["staged"],
                }),
                "SetCurrentSetupVersion",
                lambda ids: setup_version_dto_pb2.SetCurrentSetupVersionRequest(
                    setup_id=ids["setup"], setup_version_id=ids["staged"]
                ),
                id="set-current",
            ),
        ],
    )
    async def test_one_request_holding_exactly_the_payload(
        self, wire: SetupWire, call: Callable[..., Any], rpc: str, expected: Callable[..., Any]
    ) -> None:
        """Message equality covers presence, so a field sent empty instead of unset fails here.

        The double validates each request as the server interceptor does: a request breaking a
        ``buf.validate`` rule would come back ``INVALID_ARGUMENT`` and fail the call.
        """
        setup = await wire.client.create_setup({"name": "seeded", "content": {"limits": {"max.tokens": 8000}}})
        staged = await wire.client.create_setup_version({
            "setup_id": setup.id,
            "version": "2.0.0",
            "content": {"k": "staged"},
        })
        wire.peer.calls.clear()
        ids = {"setup": setup.id, "current": setup.current_setup_version.id, "staged": staged.id}

        await call(wire.client, ids)

        assert wire.peer.calls == [(rpc, expected(ids))]

    @pytest.mark.parametrize("method", ["create_setup", "update_setup", "create_setup_version"])
    async def test_no_map_is_sent_when_the_caller_supplies_none(self, wire: SetupWire, method: str) -> None:
        """``None`` is "cut without a map", ``{}`` is "a carried empty map" (``SetupVersionData``).

        Omitting ``structure`` "leaves the new revision without one", so the revision must travel
        with the field unset and read back as ``None``.
        """
        setup = await wire.client.create_setup({"name": "seeded", "content": {"a": 1}, "structure": {"a": "knob"}})
        wire.peer.calls.clear()

        written = await operator.methodcaller(
            method, {"setup_id": setup.id, "name": "n", "version": "2.0.0", "content": {"a": 2}, "set_as_current": True}
        )(wire.client)

        ((_, request),) = wire.peer.calls
        assert not request.revision.HasField("structure")
        version = written if isinstance(written, SetupVersionData) else written.current_setup_version
        assert version.structure is None

    @pytest.mark.parametrize(
        ("limit", "sent"),
        [(None, 20), (0, 20), (1, 1), (100, 100), (101, 100), (5000, 100), ("7", 7)],
    )
    @pytest.mark.parametrize(
        ("method", "rpc"), [("list_setups", "ListSetups"), ("list_setup_versions", "ListSetupVersions")]
    )
    async def test_a_listing_keeps_the_limit_within_the_proto_bounds(
        self, wire: SetupWire, method: str, rpc: str, limit: object, sent: int
    ) -> None:
        """``PaginationRequest.limit`` is 1..100 (AIP-158): 0 asks for 20, above 100 is lowered, never sent."""
        seeded = await wire.client.create_setup({"name": "seeded", "content": {}})

        await operator.methodcaller(method, {"setup_id": seeded.id, "limit": limit, "offset": 4})(wire.client)

        (request,) = wire.peer.sent(rpc)
        assert (request.pagination.limit, request.pagination.offset) == (sent, 4)

    @pytest.mark.parametrize("limit", [-1, -3, "-7"])
    @pytest.mark.parametrize("method", ["list_setups", "list_setup_versions"])
    async def test_a_negative_limit_is_refused_before_any_call(
        self, wire: SetupWire, method: str, limit: object
    ) -> None:
        with pytest.raises(ValueError, match=r"^limit is -\d+; a page holds 1 to 100 items"):
            await operator.methodcaller(method, {"setup_id": "setups:s1", "limit": limit})(wire.client)

        assert wire.peer.calls == []

    @pytest.mark.parametrize(("length", "sent_length", "ends"), [(512, 512, "x"), (513, 512, "…"), (4000, 512, "…")])
    @pytest.mark.parametrize("method", ["create_setup", "update_setup", "create_setup_version", "update_setup_version"])
    async def test_a_description_is_bounded_and_nothing_else_of_the_map_is_touched(
        self, wire: SetupWire, method: str, length: int, sent_length: int, ends: str
    ) -> None:
        """The map is stored as written with only each description's length bounded.

        An entry naming a key the content lacks is kept: the agent owns the map.
        """
        setup = await wire.client.create_setup({"name": "seeded", "content": {"a": 1}})
        wire.peer.calls.clear()

        await operator.methodcaller(
            method,
            {
                "setup_id": setup.id,
                "setup_version_id": setup.current_setup_version.id,
                "name": "n",
                "version": "2.0.0",
                "content": {"a": 2},
                "structure": {"absent.key": "not in this document", "a": "x" * length},
            },
        )(wire.client)

        ((_, request),) = wire.peer.calls
        structure = request.structure if method == "update_setup_version" else request.revision.structure
        assert sorted(structure) == ["a", "absent.key"]
        assert structure["absent.key"] == "not in this document"
        assert (len(structure["a"]), structure["a"][-1], structure["a"][:511]) == (sent_length, ends, "x" * 511)


@pytest.mark.wire
class TestResultsFromTheBackend:
    """What the backend answers becomes SDK models, or an error naming what was wrong."""

    async def test_a_created_setup_is_read_whole(self, wire: SetupWire) -> None:
        """Every field, the renamed ones included: ``organization_id`` and ``created_at`` on the wire."""
        content = {"llm": {"provider": "litellm", "temperature": 0.25}, "tools": [{"name": "a"}, {"name": "b"}]}

        created = await wire.client.create_setup({
            "name": "Brand voice",
            "content": content,
            "documentation": "the house voice",
            "structure": {"llm.provider": "which backend routes the call"},
        })

        assert created.model_dump() == {
            "id": "setups:0001",
            "name": "Brand voice",
            "organisation_id": "organizations:ctx",
            "owner_id": "users:ctx",
            "module_id": "modules:ctx",
            "current_setup_version": {
                "id": "setup_versions:0002",
                "setup_id": "setups:0001",
                "version": "1.0.0",
                "draft": False,
                "documentation": "the house voice",
                "content": content,
                "structure": {"llm.provider": "which backend routes the call"},
                "creation_date": dt.datetime(2026, 1, 1, 0, 0, 2, tzinfo=dt.timezone.utc),
            },
            "status": RegistrySetupStatus.READY,
            "visibility": Visibility.PRIVATE,
            "draft_setup_version_id": None,
            "draft_mission_id": None,
            "draft_expires_at": None,
        }

    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            ("READY", RegistrySetupStatus.READY),
            ("DRAFT", RegistrySetupStatus.DRAFT),
            ("VALIDATING", RegistrySetupStatus.VALIDATING),
            ("CONFIGURATION_SUCCEEDED", RegistrySetupStatus.CONFIGURATION_SUCCEEDED),
            (0, RegistrySetupStatus.UNSPECIFIED),
            # A number this SDK's protocol pin does not know, as a newer backend can send.
            (42, RegistrySetupStatus.UNSPECIFIED),
        ],
    )
    async def test_status_is_read_by_name_and_an_unmirrored_one_is_unspecified(
        self, wire: SetupWire, status: object, expected: RegistrySetupStatus
    ) -> None:
        """SetupStatus was renumbered (DRAFT 0 → 1, READY 2 → 3): reading the number would shift every status."""
        wire.peer.answer(
            "GetSetup",
            setup_dto_pb2.GetSetupResponse(
                result=setup_messages_pb2.SetupResult(
                    identifier="setups:s1", setup=SetupWire.setup_message("setups:s1", status=status)
                )
            ),
        )

        assert (await wire.client.get_setup({"setup_id": "setups:s1"})).status is expected

    @pytest.mark.parametrize(
        ("visibility", "expected"),
        [
            ("PUBLIC", Visibility.PUBLIC),
            ("INTERNAL", Visibility.INTERNAL),
            ("PRIVATE", Visibility.PRIVATE),
            (0, Visibility.UNSPECIFIED),
            # A number this SDK's protocol pin does not know, as a newer backend can send.
            (9, Visibility.UNSPECIFIED),
        ],
    )
    async def test_visibility_is_read_by_name_and_an_unmirrored_one_is_unspecified(
        self, wire: SetupWire, visibility: object, expected: Visibility
    ) -> None:
        """``SetupData``: "an empty or unmirrored value becomes UNSPECIFIED", for visibility as for status."""
        wire.peer.answer(
            "GetSetup",
            setup_dto_pb2.GetSetupResponse(
                result=setup_messages_pb2.SetupResult(
                    identifier="setups:s1", setup=SetupWire.setup_message("setups:s1", visibility=visibility)
                )
            ),
        )

        assert (await wire.client.get_setup({"setup_id": "setups:s1"})).visibility is expected

    @pytest.mark.parametrize(
        ("structure", "expected"),
        [(None, None), ({}, {}), ({"a": "the a knob"}, {"a": "the a knob"})],
    )
    async def test_an_unset_map_reads_as_none_and_an_empty_one_as_empty(
        self, wire: SetupWire, structure: dict[str, str] | None, expected: dict[str, str] | None
    ) -> None:
        version = SetupWire.version_message("setup_versions:v1", "setups:s1", structure=structure)
        wire.peer.answer(
            "GetSetupVersion",
            setup_version_dto_pb2.GetSetupVersionResponse(
                result=setup_messages_pb2.SetupResult(identifier=version.id, version=version)
            ),
        )

        assert (await wire.client.get_setup_version({"setup_version_id": version.id})).structure == expected

    @pytest.mark.parametrize(
        ("method", "rpc", "payload"),
        [
            ("get_setup", "GetSetup", {"setup_id": "setups:s1"}),
            ("create_setup", "CreateSetup", {"name": "n", "content": {"a": 1}}),
            ("update_setup", "UpdateSetup", {"setup_id": "setups:s1", "name": "n", "content": {"a": 1}}),
            ("change_visibility", "ChangeVisibility", {"setup_id": "setups:s1", "visibility": "public"}),
            (
                "set_current_setup_version",
                "SetCurrentSetupVersion",
                {"setup_id": "setups:s1", "setup_version_id": "setup_versions:v1"},
            ),
        ],
    )
    @pytest.mark.parametrize(
        ("setup", "message"),
        [
            pytest.param(
                setup_messages_pb2.Setup(id="setups:s1", name="n", module_id="modules:m"),
                "setup 'setups:s1' returned without a setup version",
                id="no-version",
            ),
            pytest.param(
                # Identity but no content Struct: the shape production returned (archetype-ada,
                # 2026-09-08/09) when the pinned protocol had the field one number off.
                setup_messages_pb2.Setup(
                    id="setups:s1",
                    name="n",
                    current_setup_version=setup_messages_pb2.SetupVersion(
                        id="setup_versions:01ABC", setup_id="setups:s1", version="1.0.0"
                    ),
                ),
                "setup 'setups:s1' version 'setup_versions:01ABC' arrived with no content",
                id="no-content",
            ),
        ],
    )
    async def test_a_setup_without_version_or_content_is_refused_by_name(
        self,
        wire: SetupWire,
        method: str,
        rpc: str,
        payload: dict[str, Any],
        setup: setup_messages_pb2.Setup,
        message: str,
    ) -> None:
        """Never a bare pydantic "Field required" that names neither the setup nor the version."""
        wire.peer.answer(
            rpc,
            SetupWire.RESPONSES[rpc](result=setup_messages_pb2.SetupResult(identifier="setups:s1", setup=setup)),
        )

        with pytest.raises(SetupServiceError) as refused:
            await operator.methodcaller(method, payload)(wire.client)

        assert str(refused.value) == message

    async def test_an_empty_but_present_content_is_a_configuration(self, wire: SetupWire) -> None:
        """``{}`` is legitimate; only an unset Struct is the failure above."""
        wire.peer.answer(
            "GetSetup",
            setup_dto_pb2.GetSetupResponse(
                result=setup_messages_pb2.SetupResult(
                    identifier="setups:s1",
                    setup=SetupWire.setup_message(
                        "setups:s1",
                        current_setup_version=SetupWire.version_message("setup_versions:v1", "setups:s1", content={}),
                    ),
                )
            ),
        )

        assert (await wire.client.get_setup({"setup_id": "setups:s1"})).current_setup_version.content == {}

    async def test_a_version_without_created_at_is_a_value_error_naming_the_field(self, wire: SetupWire) -> None:
        """An unset Timestamp is dropped like an unset Struct; the model requires it."""
        version = setup_messages_pb2.SetupVersion(
            id="setup_versions:v1", setup_id="setups:s1", version="1.0.0", content={"a": 1}
        )
        wire.peer.answer(
            "GetSetupVersion",
            setup_version_dto_pb2.GetSetupVersionResponse(
                result=setup_messages_pb2.SetupResult(identifier=version.id, version=version)
            ),
        )

        with pytest.raises(
            ValueError, match=r"(?s)^Validation failed for Get Setup Version: .*creation_date\n\s+Field required"
        ) as refused:
            await wire.client.get_setup_version({"setup_version_id": version.id})

        assert type(refused.value) is ValueError
        assert isinstance(refused.value.__cause__, ValidationError)

    @pytest.mark.parametrize(
        ("method", "rpc", "payload"),
        [
            ("get_setup", "GetSetup", {"setup_id": "setups:s1"}),
            ("create_setup", "CreateSetup", {"name": "n", "content": {"a": 1}}),
            ("update_setup", "UpdateSetup", {"setup_id": "setups:s1", "name": "n", "content": {"a": 1}}),
            ("change_visibility", "ChangeVisibility", {"setup_id": "setups:s1", "visibility": "public"}),
            ("create_setup_version", "CreateSetupVersion", {"setup_id": "setups:s1", "version": "2", "content": {}}),
            ("get_setup_version", "GetSetupVersion", {"setup_version_id": "setup_versions:v1"}),
            ("update_setup_version", "UpdateSetupVersion", {"setup_version_id": "setup_versions:v1", "version": "2"}),
            (
                "set_current_setup_version",
                "SetCurrentSetupVersion",
                {"setup_id": "setups:s1", "setup_version_id": "setup_versions:v1"},
            ),
        ],
    )
    @pytest.mark.parametrize(
        ("code", "detail"),
        [
            ("NOT_FOUND", "no such record"),
            ("PERMISSION_DENIED", "not yours"),
            ("ALREADY_EXISTS", "name taken"),
            ("INTERNAL", "index unavailable"),
        ],
    )
    async def test_an_error_outcome_raises_with_its_identifier_code_and_message(
        self, wire: SetupWire, method: str, rpc: str, payload: dict[str, Any], code: str, detail: str
    ) -> None:
        """An in-band refusal is a ``SetupServiceError`` whatever its code, a denial included."""
        wire.peer.answer(rpc, SetupWire.RESPONSES[rpc](result=SetupWire.refusal("records:r1", code, detail)))

        with pytest.raises(SetupServiceError) as refused:
            await operator.methodcaller(method, payload)(wire.client)

        assert type(refused.value) is SetupServiceError
        assert str(refused.value) == f"records:r1: {code} {detail}"

    @pytest.mark.parametrize("code", ["NOT_FOUND", "FAILED_PRECONDITION", "PERMISSION_DENIED"])
    async def test_a_refused_setup_deletion_is_false_and_logged_with_its_reason(
        self, wire: SetupWire, caplog: pytest.LogCaptureFixture, code: str
    ) -> None:
        wire.peer.answer("DeleteSetup", setup_dto_pb2.DeleteSetupResponse(result=SetupWire.refusal("r1", code, "kept")))

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            deleted = await wire.client.delete_setup({"setup_id": "setups:s1"})

        assert deleted is False
        assert [r.getMessage() for r in caplog.records if "deletion refused" in r.getMessage()] == [
            f"Setup 'setups:s1' deletion refused: {code} kept"
        ]

    @pytest.mark.parametrize("code", ["NOT_FOUND", "FAILED_PRECONDITION", "PERMISSION_DENIED"])
    async def test_a_refused_version_deletion_raises_its_reason(self, wire: SetupWire, code: str) -> None:
        refusal = SetupWire.refusal("setup_versions:v1", code, "kept")
        wire.peer.answer("DeleteSetupVersion", setup_version_dto_pb2.DeleteSetupVersionResponse(result=refusal))

        with pytest.raises(SetupServiceError, match=f"setup_versions:v1: {code} kept"):
            await wire.client.delete_setup_version({"setup_version_id": "setup_versions:v1"})

    async def test_a_page_keeps_its_readable_setups_in_order_and_the_backend_total(
        self, wire: SetupWire, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A refused item and a setup with no version yet are dropped, each logged with its content.

        The dropped ones come first and in the middle, and ``total_count`` stays the backend's:
        a page shorter than its limit is therefore not the last page.
        """
        wire.peer.answer(
            "ListSetups",
            setup_dto_pb2.ListSetupsResponse(
                results=[
                    SetupWire.refusal("setups:broken", "INTERNAL", "index unavailable"),
                    setup_messages_pb2.SetupResult(identifier="setups:b", setup=SetupWire.setup_message("setups:b")),
                    setup_messages_pb2.SetupResult(
                        identifier="setups:bare",
                        setup=setup_messages_pb2.Setup(id="setups:bare", name="bare", module_id="modules:m"),
                    ),
                    setup_messages_pb2.SetupResult(identifier="setups:a", setup=SetupWire.setup_message("setups:a")),
                ],
                bulk=bulk_pb2.BulkResponse(
                    total_processed=4, total_failed=1, pagination=pagination_pb2.PaginationResponse(total_count=37)
                ),
            ),
        )

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            page = await wire.client.list_setups({"limit": 4})

        assert [s.id for s in page.setups] == ["setups:b", "setups:a"]
        assert page.total_count == 37
        assert [r.getMessage() for r in caplog.records if "dropped" in r.getMessage()] == [
            "ListSetups dropped result setups:broken: INTERNAL index unavailable",
            "ListSetups dropped setup setups:bare (bare): no setup version yet",
        ]

    async def test_a_version_page_keeps_its_readable_versions_and_the_serving_id(
        self, wire: SetupWire, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The serving version is not the first of the page: it is read from its own field."""
        wire.peer.answer(
            "ListSetupVersions",
            setup_version_dto_pb2.ListSetupVersionsResponse(
                results=[
                    setup_messages_pb2.SetupResult(
                        identifier="setup_versions:v3",
                        version=SetupWire.version_message("setup_versions:v3", "setups:s1", version="3"),
                    ),
                    SetupWire.refusal("setup_versions:v2", "INTERNAL", "row unreadable"),
                    setup_messages_pb2.SetupResult(
                        identifier="setup_versions:v1",
                        version=SetupWire.version_message("setup_versions:v1", "setups:s1", version="1"),
                    ),
                ],
                bulk=bulk_pb2.BulkResponse(
                    total_processed=3, total_failed=1, pagination=pagination_pb2.PaginationResponse(total_count=12)
                ),
                current_setup_version_id="setup_versions:v1",
            ),
        )

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            page = await wire.client.list_setup_versions({"setup_id": "setups:s1"})

        assert [(v.id, v.version) for v in page.setup_versions] == [
            ("setup_versions:v3", "3"),
            ("setup_versions:v1", "1"),
        ]
        assert (page.total_count, page.current_setup_version_id) == (12, "setup_versions:v1")
        assert [r.getMessage() for r in caplog.records if "dropped" in r.getMessage()] == [
            "ListSetupVersions dropped result setup_versions:v2: INTERNAL row unreadable"
        ]

    @pytest.mark.parametrize(
        "unreadable",
        [
            pytest.param(
                SetupWire.version_message("setup_versions:bad", "setups:bad", content={"ratio": float("nan")}),
                id="non-finite-number",
            ),
            pytest.param(
                setup_messages_pb2.SetupVersion(
                    id="setup_versions:bad", setup_id="setups:bad", version="1.0.0", created_at={"seconds": 1}
                ),
                id="no-content",
            ),
            pytest.param(
                setup_messages_pb2.SetupVersion(
                    id="setup_versions:bad", setup_id="setups:bad", version="1.0.0", content={"a": 1}
                ),
                id="no-created-at",
            ),
        ],
    )
    @pytest.mark.parametrize("listing", ["list_setups", "list_setup_versions"])
    async def test_one_unreadable_item_does_not_take_the_readable_ones_of_its_page_down(
        self, wire: SetupWire, listing: str, unreadable: setup_messages_pb2.SetupVersion
    ) -> None:
        """The decisive item sits between two readable ones, which must come back in order.

        The contract is silent on such an item: the policy it states for an unusable list item is
        "dropped and logged", so the bad item may be dropped (or, for NaN, kept as the registry
        client keeps it); what may not happen is losing the readable ones and the backend's total.
        """
        if listing == "list_setups":
            results = [
                setup_messages_pb2.SetupResult(identifier="setups:b", setup=SetupWire.setup_message("setups:b")),
                setup_messages_pb2.SetupResult(
                    identifier="setups:bad",
                    setup=SetupWire.setup_message("setups:bad", current_setup_version=unreadable),
                ),
                setup_messages_pb2.SetupResult(identifier="setups:a", setup=SetupWire.setup_message("setups:a")),
            ]
            wire.peer.answer(
                "ListSetups",
                setup_dto_pb2.ListSetupsResponse(
                    results=results,
                    bulk=bulk_pb2.BulkResponse(pagination=pagination_pb2.PaginationResponse(total_count=9)),
                ),
            )
            page = await wire.client.list_setups({})
            read = [s.id for s in page.setups if s.id != "setups:bad"]
            assert (read, page.total_count) == (["setups:b", "setups:a"], 9)
        else:
            results = [
                setup_messages_pb2.SetupResult(
                    identifier=version_id, version=SetupWire.version_message(version_id, "setups:s1")
                )
                for version_id in ("setup_versions:v3", "setup_versions:v1")
            ]
            results.insert(1, setup_messages_pb2.SetupResult(identifier=unreadable.id, version=unreadable))
            wire.peer.answer(
                "ListSetupVersions",
                setup_version_dto_pb2.ListSetupVersionsResponse(
                    results=results,
                    bulk=bulk_pb2.BulkResponse(pagination=pagination_pb2.PaginationResponse(total_count=9)),
                    current_setup_version_id="setup_versions:v1",
                ),
            )
            versions = await wire.client.list_setup_versions({"setup_id": "setups:s1"})
            read = [v.id for v in versions.setup_versions if v.id != "setup_versions:bad"]
            assert (read, versions.total_count, versions.current_setup_version_id) == (
                ["setup_versions:v3", "setup_versions:v1"],
                9,
                "setup_versions:v1",
            )


@pytest.mark.validation
class TestRefusedBeforeTheWire:
    """A payload the client can tell is wrong is a ``ValueError`` and no request leaves."""

    @pytest.mark.parametrize(
        ("method", "payload", "message"),
        [
            ("get_setup", {}, "setup_id is required"),
            ("get_setup", {"setup_id": "", "structure_key": "a"}, "setup_id is required"),
            ("create_setup", {"content": {"a": 1}}, "name and content (object) are required"),
            ("create_setup", {"name": "", "content": {"a": 1}}, "name and content (object) are required"),
            ("create_setup", {"name": "x"}, "name and content (object) are required"),
            ("create_setup", {"name": "x", "content": None}, "name and content (object) are required"),
            ("create_setup", {"name": "x", "content": '{"a": 1}'}, "name and content (object) are required"),
            ("create_setup", {"name": "x", "content": [{"a": 1}]}, "name and content (object) are required"),
            ("update_setup", {"name": "x", "content": {}}, "setup_id, name and content (object) are required"),
            (
                "update_setup",
                {"setup_id": "setups:s1", "name": "", "content": {}},
                "setup_id, name and content (object) are required",
            ),
            (
                "update_setup",
                {"setup_id": "setups:s1", "name": "x", "content": [1]},
                "setup_id, name and content (object) are required",
            ),
            ("delete_setup", {}, "setup_id is required for deletion"),
            ("change_visibility", {"visibility": "public"}, "setup_id is required"),
            (
                "change_visibility",
                {"setup_id": "setups:s1"},
                "invalid visibility 'None'; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "setups:s1", "visibility": ""},
                "invalid visibility ''; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "setups:s1", "visibility": "unspecified"},
                "invalid visibility 'unspecified'; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "setups:s1", "visibility": "PUBLIC "},
                "invalid visibility 'PUBLIC '; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "setups:s1", "visibility": "org"},
                "invalid visibility 'org'; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "setups:s1", "visibility": 1},
                "invalid visibility '1'; use 'public', 'private' or 'internal'",
            ),
            (
                "list_setups",
                {"statuses": [RegistrySetupStatus.READY, RegistrySetupStatus.UNSPECIFIED]},
                "each must name a defined setup status",
            ),
            ("list_setups", {"statuses": ["READY", "bogus"]}, "each must name a defined setup status"),
            ("list_setups", {"statuses": ["unspecified"]}, "each must name a defined setup status"),
            # A proto number is not a name: 3 is READY on the wire and must not be read as one.
            ("list_setups", {"statuses": [3]}, "each must name a defined setup status"),
            (
                "create_setup_version",
                {"version": "2.0.0", "content": {}},
                "setup_id, version and content (object) are required",
            ),
            (
                "create_setup_version",
                {"setup_id": "setups:s1", "content": {}},
                "setup_id, version and content (object) are required",
            ),
            (
                "create_setup_version",
                {"setup_id": "setups:s1", "version": "", "content": {}},
                "setup_id, version and content (object) are required",
            ),
            (
                "create_setup_version",
                {"setup_id": "setups:s1", "version": "2.0.0"},
                "setup_id, version and content (object) are required",
            ),
            (
                "create_setup_version",
                {"setup_id": "setups:s1", "version": "2.0.0", "content": "not-a-dict"},
                "setup_id, version and content (object) are required",
            ),
            ("get_setup_version", {}, "setup_version_id is required"),
            ("update_setup_version", {"version": "2"}, "setup_version_id is required"),
            (
                "update_setup_version",
                {"setup_version_id": "setup_versions:v1"},
                "at least one of version, content, documentation or structure is required",
            ),
            (
                # An empty label is no label: the request's CEL rule would refuse the empty update.
                "update_setup_version",
                {"setup_version_id": "setup_versions:v1", "version": ""},
                "at least one of version, content, documentation or structure is required",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "setup_versions:v1", "content": None, "documentation": None, "structure": None},
                "at least one of version, content, documentation or structure is required",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "setup_versions:v1", "content": "not-a-dict"},
                "content must be an object",
            ),
            ("delete_setup_version", {}, "setup_version_id is required for deletion"),
            ("list_setup_versions", {}, "setup_id is required"),
            ("set_current_setup_version", {"setup_id": "setups:s1"}, "setup_id and setup_version_id are required"),
            (
                "set_current_setup_version",
                {"setup_version_id": "setup_versions:v1"},
                "setup_id and setup_version_id are required",
            ),
        ],
    )
    async def test_an_incomplete_payload_never_reaches_the_backend(
        self, wire: SetupWire, method: str, payload: dict[str, Any], message: str
    ) -> None:
        with pytest.raises(ValueError, match=re.escape(message)) as refused:
            await operator.methodcaller(method, payload)(wire.client)

        assert type(refused.value) is ValueError
        assert wire.peer.calls == []

    @pytest.mark.parametrize(
        ("method", "payload"),
        [
            ("create_setup", {"name": "x"}),
            ("update_setup", {"setup_id": "setups:s1", "name": "x"}),
            ("create_setup_version", {"setup_id": "setups:s1", "version": "2.0.0"}),
            ("update_setup_version", {"setup_version_id": "setup_versions:v1"}),
        ],
    )
    @pytest.mark.parametrize(
        ("oversized", "message"),
        [
            pytest.param(
                {"content": {"output_format_spec": "x" * 4096}},
                "content field 'output_format_spec' is 4096 characters; it must stay under 4096",
                id="spec-at-the-top",
            ),
            pytest.param(
                # The decisive one is nested, behind a sibling that fits.
                {"content": {"agents": [{"output_format_spec": "ok"}, {"output_format_spec": "x" * 5000}]}},
                "content field 'agents.output_format_spec' is 5000 characters; it must stay under 4096",
                id="spec-nested-in-a-list",
            ),
            pytest.param(
                {"content": {"a": 1}, "documentation": "x" * 301},
                "documentation is 301 characters; the protocol caps it at 300",
                id="documentation",
            ),
        ],
    )
    async def test_an_oversized_field_is_a_value_error_and_nothing_is_written(
        self, wire: SetupWire, method: str, payload: dict[str, Any], oversized: dict[str, Any], message: str
    ) -> None:
        """An input guard stays a ``ValueError``: it must not turn into a ``SetupServiceError``."""
        with pytest.raises(ValueError, match=re.escape(message)) as refused:
            await operator.methodcaller(method, {**payload, **oversized})(wire.client)

        assert type(refused.value) is ValueError
        assert wire.peer.calls == []


@pytest.mark.edge_case
class TestGuardBoundaries:
    """The last accepted size reaches the backend; the guards do not refuse one character early."""

    @pytest.mark.parametrize("method", ["create_setup", "update_setup", "create_setup_version", "update_setup_version"])
    async def test_the_largest_spec_and_documentation_are_written_as_given(self, wire: SetupWire, method: str) -> None:
        """4095 characters of ``output_format_spec`` and 300 of documentation are within bounds.

        A non-string ``output_format_spec`` is left to the schema check, whatever its size.
        """
        setup = await wire.client.create_setup({"name": "seeded", "content": {"a": 1}})
        content = {"output_format_spec": "s" * 4095, "nested": [{"output_format_spec": ["x"] * 5000}]}

        written = await operator.methodcaller(
            method,
            {
                "setup_id": setup.id,
                "setup_version_id": setup.current_setup_version.id,
                "name": "n",
                "version": "2.0.0",
                "content": content,
                "documentation": "d" * 300,
            },
        )(wire.client)

        version = written if isinstance(written, SetupVersionData) else written.current_setup_version
        assert (version.content, version.documentation) == (content, "d" * 300)


@pytest.mark.contract
class TestDraftsOnTheWire:
    """``write_revision`` sends the draft fields and the mission header, and reads no content back."""

    @staticmethod
    def payload(setup_id: str, **fields: Any) -> dict[str, Any]:
        return {"setup_id": setup_id, "name": "n", "content": {"v": 1}, "mission_id": "missions:m1", **fields}

    async def test_write_revision_sends_draft_fields_and_mission_header(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        wire.peer.calls.clear()
        wire.peer.metadata.clear()

        opened = await wire.client.write_revision(self.payload(setup.id, draft=True, documentation="doc"))
        await wire.client.write_revision(
            self.payload(setup.id, draft=True, setup_version_id=opened.setup_version_id, set_as_current=False)
        )

        revision = setup_messages_pb2.SetupRevision(content={"v": 1}, documentation="doc")
        assert wire.peer.calls[0] == (
            "UpdateSetup",
            setup_dto_pb2.UpdateSetupRequest(
                setup_id=setup.id, revision=revision, set_as_current=False, draft=True, return_content=False
            ),
        )
        assert not wire.peer.calls[0][1].HasField("name")
        assert wire.peer.calls[1][1].setup_version_id == opened.setup_version_id
        assert [meta["x-mission-id"] for meta in wire.peer.metadata] == ["missions:m1", "missions:m1"]


    async def test_draft_write_returns_the_expiry_it_set(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})

        written = await wire.client.write_revision(self.payload(setup.id, draft=True))
        held = await wire.client.get_setup({"setup_id": setup.id})
        published = await wire.client.write_revision(
            self.payload(setup.id, setup_version_id=written.setup_version_id)
        )

        assert written.draft_expires_at is not None
        assert written.draft_expires_at == held.draft_expires_at
        assert published.draft_expires_at is None

    async def test_non_draft_write_without_mission_sends_no_mission_header(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        wire.peer.metadata.clear()

        await wire.client.write_revision(self.payload(setup.id, mission_id=""))

        assert [meta.get("x-mission-id") for meta in wire.peer.metadata] == [None]

    async def test_non_draft_write_keeps_set_as_current(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        wire.peer.calls.clear()

        written = await wire.client.write_revision(self.payload(setup.id, mission_id=""))

        request = wire.peer.calls[0][1]
        assert (request.set_as_current, request.draft, request.return_content) == (True, False, False)
        assert (
            await wire.client.get_setup({"setup_id": setup.id})
        ).current_setup_version.id == written.setup_version_id

    async def test_write_revision_returns_written_id_without_content(self, wire: SetupWire, caplog: Any) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})

        with caplog.at_level(logging.INFO):
            opened = await wire.client.write_revision(self.payload(setup.id, draft=True))
            published = await wire.client.write_revision(
                self.payload(setup.id, setup_version_id=opened.setup_version_id, set_as_current=True)
            )

        assert (opened.setup_id, opened.version, opened.draft) == (setup.id, "", True)
        assert opened.setup_version_id.startswith("setup_versions:")
        assert (published.setup_version_id, published.version, published.draft) == (
            opened.setup_version_id,
            "1.0.1",
            False,
        )
        served = await wire.client.get_setup({"setup_id": setup.id})
        assert served.current_setup_version.id == published.setup_version_id
        assert served.current_setup_version.content == {"v": 1}
        assert caplog.text.count("[VALIDATE SETUP-WRITE-LEAN]") == 2

    async def test_publish_without_set_as_current_keeps_the_serving_version(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        opened = await wire.client.write_revision(self.payload(setup.id, draft=True))

        published = await wire.client.write_revision(
            self.payload(setup.id, setup_version_id=opened.setup_version_id, set_as_current=False)
        )

        page = await wire.client.list_setup_versions({"setup_id": setup.id})
        assert page.current_setup_version_id == setup.current_setup_version.id
        # The label is read off the setup's current version, so a version published without
        # set_as_current is answered with its id only.
        assert (published.version, published.draft) == ("", False)
        assert published.setup_version_id in [version.id for version in page.setup_versions]

    async def test_get_setup_reads_draft_fields(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        assert (setup.draft_setup_version_id, setup.draft_mission_id, setup.draft_expires_at) == (None, None, None)
        opened = await wire.client.write_revision(self.payload(setup.id, draft=True))

        served = await wire.client.get_setup({"setup_id": setup.id})

        assert served.current_setup_version.id == setup.current_setup_version.id
        assert (served.draft_setup_version_id, served.draft_mission_id) == (opened.setup_version_id, "missions:m1")
        assert served.draft_expires_at is not None
        draft = await wire.client.get_setup_version({"setup_version_id": opened.setup_version_id})
        assert (draft.draft, draft.version, draft.content) == (True, "", {"v": 1})
        listed = await wire.client.list_setup_versions({"setup_id": setup.id})
        assert [version.id for version in listed.setup_versions] == [setup.current_setup_version.id]

    async def test_failed_precondition_text_reaches_caller(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        text = "another version of this setup is already being edited. Do not retry: ask the user"
        wire.peer.answer("UpdateSetup", (grpc.StatusCode.FAILED_PRECONDITION, text))

        with pytest.raises(ServerError) as refused:
            await wire.client.write_revision(self.payload(setup.id, draft=True))

        assert text in str(refused.value)

    async def test_another_missions_draft_refuses_and_a_stale_id_is_not_found(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        opened = await wire.client.write_revision(self.payload(setup.id, draft=True))

        with pytest.raises(ServerError, match="already being edited"):
            await wire.client.write_revision(self.payload(setup.id, draft=True, mission_id="missions:m2"))
        with pytest.raises(ServerError, match="already being edited"):
            await wire.client.write_revision(self.payload(setup.id, mission_id="missions:m2"))
        with pytest.raises(SetupNotFoundError):
            await wire.client.write_revision(self.payload(setup.id, draft=True, setup_version_id="setup_versions:gone"))
        assert await wire.client.delete_setup_version({"setup_version_id": opened.setup_version_id}) is True
        assert (await wire.client.get_setup({"setup_id": setup.id})).draft_setup_version_id is None

    async def test_a_draft_write_without_a_mission_never_reaches_the_wire(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        wire.peer.calls.clear()

        with pytest.raises(ValueError, match="mission_id"):
            await wire.client.write_revision(self.payload(setup.id, draft=True, mission_id=""))

        assert wire.peer.calls == []

    async def test_a_draft_write_never_renames_and_a_publish_does(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})

        opened = await wire.client.write_revision(self.payload(setup.id, draft=True, name="draft name"))
        drafted = await wire.client.get_setup({"setup_id": setup.id})
        await wire.client.write_revision(
            self.payload(setup.id, setup_version_id=opened.setup_version_id, name="published name")
        )

        assert drafted.name == "seeded"
        assert (await wire.client.get_setup({"setup_id": setup.id})).name == "published name"

    @pytest.mark.parametrize("set_as_current", [True, False])
    async def test_an_older_back_without_the_written_id_falls_back_to_the_current_version(
        self, wire: SetupWire, caplog: Any, set_as_current: bool
    ) -> None:
        served = wire.setup_message(
            "setups:s1",
            current_setup_version=wire.version_message("setup_versions:v9", "setups:s1", version="1.0.9"),
        )
        wire.peer.answer(
            "UpdateSetup",
            setup_dto_pb2.UpdateSetupResponse(
                result=setup_messages_pb2.SetupResult(identifier="setups:s1", setup=served)
            ),
        )

        with caplog.at_level(logging.INFO):
            written = await wire.client.write_revision(
                self.payload("setups:s1", mission_id="", set_as_current=set_as_current)
            )

        if set_as_current:
            assert (written.setup_version_id, written.version) == ("setup_versions:v9", "1.0.9")
            assert "[VALIDATE SETUP-WRITE-ID-FALLBACK] setup setups:s1 answered no written id" in caplog.text
            assert "setup_versions:v9" in caplog.text
        else:
            assert (written.setup_version_id, written.version) == ("", "")
            assert "[VALIDATE SETUP-WRITE-ID-FALLBACK]" not in caplog.text

    async def test_deleting_a_draft_sends_its_id_alone(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        opened = await wire.client.write_revision(self.payload(setup.id, draft=True))
        wire.peer.calls.clear()

        assert await wire.client.delete_setup_version({"setup_version_id": opened.setup_version_id}) is True

        request = setup_version_dto_pb2.DeleteSetupVersionRequest(setup_version_id=opened.setup_version_id)
        assert wire.peer.calls == [("DeleteSetupVersion", request)]

    async def test_a_refused_version_deletion_raises_its_text(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})

        with pytest.raises(ServerError, match="is published: only a draft can be deleted"):
            await wire.client.delete_setup_version({"setup_version_id": setup.current_setup_version.id})
        with pytest.raises(SetupNotFoundError, match="Setup version not found"):
            await wire.client.delete_setup_version({"setup_version_id": "setup_versions:gone"})

    @pytest.mark.parametrize("fields", [{}, {"draft": True}, {"setup_version_id": "setup_versions:d"}])
    async def test_an_empty_content_is_refused_before_any_call(self, wire: SetupWire, fields: dict[str, Any]) -> None:
        """Horizon would answer a plain rename: a success that wrote no version."""
        with pytest.raises(ValueError, match="keep at least one key"):
            await wire.client.write_revision({**self.payload("setups:s1", **fields), "content": {}})

        assert wire.peer.calls == []

    async def test_an_expired_draft_stays_its_holders_until_another_mission_writes(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "seeded", "content": {"v": 0}})
        opened = await wire.client.write_revision(self.payload(setup.id, draft=True))
        opened_at = wire.backend.drafts[setup.id][2]

        wire.backend.clock = lambda: opened_at + 3599
        with pytest.raises(ServerError, match="already being edited"):
            await wire.client.write_revision(self.payload(setup.id, draft=True, mission_id="missions:m2"))
        wire.backend.clock = lambda: opened_at + 3600
        kept = await wire.client.write_revision(self.payload(setup.id, draft=True))
        wire.backend.clock = lambda: opened_at + 7200
        replaced = await wire.client.write_revision(self.payload(setup.id, draft=True, mission_id="missions:m2"))

        assert kept.setup_version_id == opened.setup_version_id
        assert replaced.setup_version_id != opened.setup_version_id
        with pytest.raises(SetupNotFoundError):
            await wire.client.get_setup_version({"setup_version_id": opened.setup_version_id})


@pytest.mark.security
class TestPermissionDenied:
    """A ``PERMISSION_DENIED`` status is never masked, on any method."""

    @pytest.mark.parametrize(("method", "rpc", "payload"), SetupWire.CALLS)
    async def test_a_denied_call_raises_permission_denied(
        self, wire: SetupWire, method: str, rpc: str, payload: dict[str, Any]
    ) -> None:
        """Not ``False`` from a deletion, not an empty page from a listing, not a wrapped service error."""
        wire.peer.answer(rpc, (grpc.StatusCode.PERMISSION_DENIED, "caller cannot touch this setup"))

        with pytest.raises(PermissionDeniedError) as denied:
            await operator.methodcaller(method, payload)(wire.client)

        assert type(denied.value) is PermissionDeniedError
        assert f"/{rpc}] caller cannot touch this setup" in str(denied.value)
        assert [name for name, _ in wire.peer.calls] == [rpc]


@pytest.mark.edge_case
class TestStatusFromTheBackend:
    """A gRPC status (not a result) surfaces as ``ServerError`` naming it, on every method."""

    @pytest.mark.parametrize(("method", "rpc", "payload"), SetupWire.CALLS)
    @pytest.mark.parametrize(
        "code",
        [
            grpc.StatusCode.INTERNAL,
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.FAILED_PRECONDITION,
            grpc.StatusCode.UNAUTHENTICATED,
        ],
    )
    async def test_a_status_is_a_server_error_carrying_code_and_details(
        self, wire: SetupWire, method: str, rpc: str, payload: dict[str, Any], code: grpc.StatusCode
    ) -> None:
        """A deletion does not answer ``False`` and a listing does not answer an empty page."""
        wire.peer.answer(rpc, (code, "the backend said why"))

        with pytest.raises(ServerError) as failed:
            await operator.methodcaller(method, payload)(wire.client)

        # A retryable status that outlasted the retries says no answer confirmed the call: a write may have landed.
        transient = code in {grpc.StatusCode.INTERNAL, grpc.StatusCode.UNAVAILABLE}
        assert type(failed.value) is (TransientServerError if transient else ServerError)
        assert f"SetupService.{rpc}] [{code.name}] the backend said why" in str(failed.value)

    @pytest.mark.parametrize(
        ("method", "payload", "broken"),
        [
            ("get_setup", {"setup_id": "bad"}, "setup_id [string.min_len]; setup_id [string.prefix]"),
            ("list_setups", {"organization_id": "org:bad"}, "organization_id [string.min_len]"),
            ("list_setups", {"offset": -1}, "pagination.offset [int32.gte]"),
            (
                "update_setup",
                {"setup_id": "setup_versions:0002", "name": "n", "content": {}},
                "setup_id [string.prefix]",
            ),
            ("delete_setup", {"setup_id": "modules:ctx"}, "setup_id [string.prefix]"),
            (
                "create_setup_version",
                {"setup_id": "setups:0001", "version": "v" * 129, "content": {}},
                "version [string.max_len]",
            ),
            ("get_setup_version", {"setup_version_id": "setups:0001"}, "setup_version_id [string.min_len]"),
            ("delete_setup_version", {"setup_version_id": "setups:0001"}, "setup_version_id [string.min_len]"),
            ("list_setup_versions", {"setup_id": "setups:0001", "offset": -1}, "pagination.offset [int32.gte]"),
            (
                # A real id of the wrong kind: the setup's own id where a version id belongs.
                "set_current_setup_version",
                {"setup_id": "setups:0001", "setup_version_id": "setups:0001"},
                "setup_version_id [string.min_len]",
            ),
            ("create_setup", {"name": "n" * 256, "content": {}}, "name [string.max_len]"),
        ],
    )
    async def test_a_request_breaking_a_proto_rule_is_refused_by_the_backend_naming_the_field(
        self, wire: SetupWire, method: str, payload: dict[str, Any], broken: str
    ) -> None:
        """The client does not check id prefixes or page offsets itself; the server's validation does."""
        await wire.client.create_setup({"name": "seeded", "content": {"a": 1}})
        stored = (dict(wire.backend.setups), {key: list(history) for key, history in wire.backend.versions.items()})

        with pytest.raises(ServerError) as failed:
            await operator.methodcaller(method, payload)(wire.client)

        assert type(failed.value) is ServerError
        assert "[INVALID_ARGUMENT] invalid" in str(failed.value)
        assert broken in str(failed.value)
        assert (wire.backend.setups, wire.backend.versions) == stored


@pytest.mark.unit
class TestErrorMapping:
    """``handle_grpc_errors`` decides, per exception class, what a caller of any method sees."""

    @pytest.mark.parametrize(
        "error",
        [
            PermissionDeniedError("[/SetupService/GetSetup] denied"),
            ServerError("[gRPC-client:SetupService.GetSetup] [NOT_FOUND] gone"),
            SetupServiceError("setups:s1: NOT_FOUND gone"),
        ],
    )
    async def test_an_already_normalised_error_passes_through_untouched(self, error: Exception) -> None:
        with pytest.raises(type(error)) as raised:
            async with GrpcSetup().handle_grpc_errors("Get Setup"):
                raise error

        assert raised.value is error

    @pytest.mark.parametrize(
        ("error", "expected_type", "message"),
        [
            (TimeoutError("slow"), SetupServiceError, "TimeoutError in Get Setup: slow"),
            (ConnectionResetError("peer reset"), SetupServiceError, "ConnectionResetError in Get Setup: peer reset"),
            (BrokenPipeError("pipe"), SetupServiceError, "BrokenPipeError in Get Setup: pipe"),
            (KeyError("k"), SetupServiceError, "Unexpected KeyError in Get Setup: 'k'"),
            # A ValueError raised inside the scope is not an input guard: it must not leak as one.
            (ValueError("bad"), SetupServiceError, "Unexpected ValueError in Get Setup: bad"),
            (
                grpc.aio.AioRpcError(grpc.StatusCode.ABORTED, grpc.aio.Metadata(), grpc.aio.Metadata(), "conflict"),
                ServerError,
                "gRPC Get Setup [ABORTED]: conflict",
            ),
        ],
    )
    async def test_a_raw_failure_is_mapped_by_class(
        self, error: Exception, expected_type: type[Exception], message: str
    ) -> None:
        with pytest.raises(expected_type) as raised:
            async with GrpcSetup().handle_grpc_errors("Get Setup"):
                raise error

        assert type(raised.value) is expected_type
        assert str(raised.value) == message
        assert raised.value.__cause__ is error

    async def test_a_cancellation_is_not_swallowed(self) -> None:
        with pytest.raises(asyncio.CancelledError):
            async with GrpcSetup().handle_grpc_errors("Get Setup"):
                raise asyncio.CancelledError


@pytest.mark.smoke
class TestVersionWorkflow:
    """The version services end to end: what each call returns and what the backend then holds."""

    async def test_stage_activate_edit_and_delete(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "voice", "content": {"v": 0}, "documentation": "first"})
        first = setup.current_setup_version.id

        staged_setup = await wire.client.update_setup({
            "setup_id": setup.id,
            "name": "voice v1",
            "content": {"v": 1},
            "documentation": "second",
            "set_as_current": False,
        })
        cut = await wire.client.create_setup_version({"setup_id": setup.id, "version": "9.0.0", "content": {"v": 2}})

        # Renamed at once, but still serving the first version: the two later ones are staged.
        assert (staged_setup.name, staged_setup.current_setup_version.id) == ("voice v1", first)
        page = await wire.client.list_setup_versions({"setup_id": setup.id})
        assert [(v.version, v.content, v.documentation) for v in page.setup_versions] == [
            ("9.0.0", {"v": 2}, ""),
            ("1.0.1", {"v": 1}, "second"),
            ("1.0.0", {"v": 0}, "first"),
        ]
        assert (page.total_count, page.current_setup_version_id) == (3, first)
        middle = page.setup_versions[1].id

        activated = await wire.client.set_current_setup_version({"setup_id": setup.id, "setup_version_id": middle})
        assert (activated.current_setup_version.id, activated.current_setup_version.content) == (middle, {"v": 1})

        edited = await wire.client.update_setup_version({"setup_version_id": middle, "content": {"v": 10}})
        served = await wire.client.get_setup({"setup_id": setup.id})
        # Edited in place: same id, same label and documentation, no version cut, and served at once.
        assert (edited.id, edited.version, edited.documentation, edited.content) == (
            middle,
            "1.0.1",
            "second",
            {"v": 10},
        )
        assert served.current_setup_version == edited
        assert len(wire.backend.versions[setup.id]) == 3

        # The backend deletes drafts only: neither the serving version nor a staged one goes.
        with pytest.raises(ServerError, match="only a draft can be deleted"):
            await wire.client.delete_setup_version({"setup_version_id": middle})
        with pytest.raises(ServerError, match="only a draft can be deleted"):
            await wire.client.delete_setup_version({"setup_version_id": cut.id})
        assert len(wire.backend.versions[setup.id]) == 3

    async def test_a_rollback_keeps_the_history_order_and_moves_only_the_serving_id(self, wire: SetupWire) -> None:
        setup = await wire.client.create_setup({"name": "n", "content": {"v": 0}, "structure": {"v": "the v knob"}})
        first = setup.current_setup_version.id
        for value in (1, 2):
            await wire.client.update_setup({"setup_id": setup.id, "name": "n", "content": {"v": value}})

        rolled = await wire.client.set_current_setup_version({"setup_id": setup.id, "setup_version_id": first})
        page = await wire.client.list_setup_versions({"setup_id": setup.id, "limit": 2})

        # The activated version brings its own map back; the page stays most recent first.
        assert (rolled.current_setup_version.content, rolled.current_setup_version.structure) == (
            {"v": 0},
            {"v": "the v knob"},
        )
        assert [v.content for v in page.setup_versions] == [{"v": 2}, {"v": 1}]
        assert (page.total_count, page.current_setup_version_id) == (3, first)

    async def test_a_version_of_another_setup_is_not_activated(self, wire: SetupWire) -> None:
        mine = await wire.client.create_setup({"name": "mine", "content": {"owner": "me"}})
        theirs = await wire.client.create_setup({"name": "theirs", "content": {"owner": "them"}})

        with pytest.raises(SetupNotFoundError) as refused:
            await wire.client.set_current_setup_version({
                "setup_id": mine.id,
                "setup_version_id": theirs.current_setup_version.id,
            })

        assert str(refused.value) == (
            "[gRPC-client:SetupService.SetCurrentSetupVersion] [NOT_FOUND] "
            f"Setup {mine.id} has no version {theirs.current_setup_version.id}"
        )
        assert wire.backend.setups[mine.id].current_setup_version.id == mine.current_setup_version.id

    async def test_deleting_a_setup_archives_only_that_setup(self, wire: SetupWire) -> None:
        """Horizon's soft delete: the row stays ARCHIVED, a second delete archives it again and is True."""
        kept = await wire.client.create_setup({"name": "kept", "content": {}})
        gone = await wire.client.create_setup({"name": "gone", "content": {}})

        assert await wire.client.delete_setup({"setup_id": gone.id}) is True
        assert await wire.client.delete_setup({"setup_id": gone.id}) is True

        assert {setup_id: setup.status for setup_id, setup in wire.backend.setups.items()} == {
            kept.id: setup_enums_pb2.READY,
            gone.id: setup_enums_pb2.ARCHIVED,
        }
        with pytest.raises(SetupNotFoundError, match=rf"\[NOT_FOUND\] Setup not found with id {gone.id}$"):
            await wire.client.get_setup({"setup_id": gone.id})

    async def test_a_listing_filters_by_the_callers_context_and_status(self, wire: SetupWire) -> None:
        """Foreign setups exist in the store; the page holds the matching ones and their count."""
        ours = [await wire.client.create_setup({"name": f"ours-{i}", "content": {"i": i}}) for i in range(3)]
        wire.backend.owner_id = "users:someone-else"
        await wire.client.create_setup({"name": "another owner", "content": {}})
        wire.backend.owner_id, wire.backend.module_id = "users:ctx", "modules:another"
        await wire.client.create_setup({"name": "another module", "content": {}})
        wire.backend.setups[ours[0].id].status = "PAUSED"

        page = await wire.client.list_setups({
            "owner_id": "users:ctx",
            "module_id": "modules:ctx",
            "statuses": ["ready"],
            "limit": 1,
            "offset": 1,
        })
        every = await wire.client.list_setups({})

        assert [(s.name, s.status, s.owner_id) for s in page.setups] == [
            ("ours-2", RegistrySetupStatus.READY, "users:ctx")
        ]
        assert page.total_count == 2
        assert ([s.name for s in every.setups], every.total_count) == (
            ["ours-0", "ours-1", "ours-2", "another owner", "another module"],
            5,
        )
        assert every.setups[0].status is RegistrySetupStatus.PAUSED


@pytest.mark.lifecycle
class TestChannelRelease:
    """``close`` releases this client's ref on the pooled channel; the last ref closes it."""

    async def test_a_closed_client_reaches_the_backend_no_more(self, wire: SetupWire) -> None:
        created = await wire.client.create_setup({"name": "n", "content": {"a": 1}})

        await wire.client.close()

        with pytest.raises(SetupServiceError, match="Channel is closed"):
            await wire.client.get_setup({"setup_id": created.id})

        assert [rpc for rpc, _ in wire.peer.calls] == ["CreateSetup"]


@pytest.mark.regression
class TestContentThroughAStruct:
    """The wire carries content as a Struct, which holds every number as a double."""

    @pytest.mark.parametrize(
        "read",
        [
            pytest.param(lambda _client, setup, _version: setup.current_setup_version, id="create-result"),
            pytest.param(lambda client, setup, _version: client.get_setup({"setup_id": setup.id}), id="get_setup"),
            pytest.param(lambda client, _setup, _version: client.list_setups({}), id="list_setups"),
            pytest.param(
                lambda client, setup, _version: client.get_setup_version({
                    "setup_version_id": setup.current_setup_version.id
                }),
                id="get_setup_version",
            ),
            pytest.param(
                lambda client, setup, _version: client.list_setup_versions({"setup_id": setup.id}),
                id="list_setup_versions",
            ),
            pytest.param(
                lambda client, setup, _version: client.update_setup_version({
                    "setup_version_id": setup.current_setup_version.id,
                    "documentation": "relabelled",
                }),
                id="update_setup_version",
            ),
            pytest.param(
                lambda client, setup, _version: client.change_visibility({
                    "setup_id": setup.id,
                    "visibility": "public",
                }),
                id="change_visibility",
            ),
        ],
    )
    async def test_whole_numbers_read_back_as_int_on_every_read_path(
        self, wire: SetupWire, read: Callable[..., Any]
    ) -> None:
        """A stored ``1`` arrived as ``1.0`` (magicbox 2026-11-25); from 2**53 on a number stays a float.

        ``2**53 + 1`` has no double: it is written as ``2**53`` and reads back as that float.
        """
        written = {
            "id": 3,
            "price": 9.5,
            "negative": -2,
            "zero": 0.0,
            "flag": True,
            "none": None,
            "text": "1",
            "edge": 2**53,
            "lowest": -(2**53),
            "lossy": 2**53 + 1,
            "beyond": 2**53 + 2,
            "huge": 2**60,
            "big_float": 1e300,
            "products": [{"id": 1, "tags": [1, 2.25, [3.0, {"deep": 7}]]}],
            "pair": (4, 5.5),
        }
        setup = await wire.client.create_setup({"name": "numbers", "content": written})

        answer = read(wire.client, setup, None)
        answer = answer if isinstance(answer, SetupVersionData) else await answer
        version = (
            answer
            if isinstance(answer, SetupVersionData)
            else answer.setups[0].current_setup_version
            if "setups" in type(answer).model_fields
            else answer.setup_versions[0]
            if "setup_versions" in type(answer).model_fields
            else answer.current_setup_version
        )

        assert BackendPeer.typed(version.content) == BackendPeer.typed({
            "id": 3,
            "price": 9.5,
            "negative": -2,
            "zero": 0,
            "flag": True,
            "none": None,
            "text": "1",
            "edge": float(2**53),
            "lowest": float(-(2**53)),
            "lossy": float(2**53),
            "beyond": float(2**53 + 2),
            "huge": float(2**60),
            "big_float": 1e300,
            "products": [{"id": 1, "tags": [1, 2.25, [3, {"deep": 7}]]}],
            "pair": [4, 5.5],
        })

    async def test_a_creation_that_raises_has_created_nothing(self, wire: SetupWire) -> None:
        """A Struct carries NaN; ``MessageToDict`` refuses it. The caller must not be told a stored write failed.

        Either outcome is sound: refused before the wire, or created and returned. What is not: an
        error after the backend stored the setup, which a retrying caller turns into duplicates.
        """
        try:
            created = await wire.client.create_setup({"name": "ratios", "content": {"ratio": float("nan")}})
        except (ValueError, SetupServiceError):
            assert wire.backend.setups == {}
        else:
            assert math.isnan(created.current_setup_version.content["ratio"])

    @pytest.mark.parametrize(
        ("key", "projected"),
        [
            ("llm.provider", "litellm"),
            ('limits["max.tokens"]', 8000),
            ("tools[1].name", "second"),
            ("tools[1]", {"name": "second", "retries": 2}),
            ("tools", [{"name": "first", "retries": 1}, {"name": "second", "retries": 2}]),
            ("enabled", False),
            ("count", 0),
            ("note", None),
        ],
    )
    async def test_a_projected_read_holds_the_one_path_with_its_numbers_as_int(
        self, wire: SetupWire, key: str, projected: object
    ) -> None:
        """A falsy value is a value: only a path the content lacks is refused."""
        setup = await wire.client.create_setup({
            "name": "n",
            "content": {
                "llm": {"provider": "litellm"},
                "limits": {"max.tokens": 8000},
                "tools": [{"name": "first", "retries": 1}, {"name": "second", "retries": 2}],
                "enabled": False,
                "count": 0,
                "note": None,
            },
            "structure": {"llm.provider": "which backend"},
        })

        read = await wire.client.get_setup({"setup_id": setup.id, "structure_key": key})

        assert BackendPeer.typed(read.current_setup_version.content) == BackendPeer.typed({key: projected})
        assert read.current_setup_version.structure == {"llm.provider": "which backend"}
        assert read.current_setup_version.id == setup.current_setup_version.id

    @pytest.mark.parametrize("key", ["llm.model", "tools[2]", "tools.name", "llm.provider.deep", "nope"])
    async def test_a_path_the_content_lacks_is_refused_as_not_found(self, wire: SetupWire, key: str) -> None:
        setup = await wire.client.create_setup({
            "name": "n",
            "content": {"llm": {"provider": "litellm"}, "tools": [{"name": "first"}, {"name": "second"}]},
        })

        with pytest.raises(SetupNotFoundError) as refused:
            await wire.client.get_setup({"setup_id": setup.id, "structure_key": key})

        assert str(refused.value) in {
            f"[gRPC-client:SetupService.GetSetup] [NOT_FOUND] Setup {setup.id} has no structure key {key}",
            f"setup_id = {setup.id}: no path {key} in the configuration",
        }
