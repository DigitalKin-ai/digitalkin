"""Field numbers the SDK depends on, pinned so a renumber fails here and not in production.

Protocol 1.0.2.dev2 inserted ``documentation`` at ``SetupVersion`` field 4, pushing ``content``
to 5 and ``creation_date`` to 6. A client on the previous pin decodes such a message WITHOUT
error — ``content`` reads as absent and ``creation_date`` as epoch, because a Struct and a
Timestamp are both length-delimited and protobuf skips the mismatch. That shipped: archetype-ada
on 1.0.4.dev1 failed every setup read against a newer backend with a bare "content Field
required" (2026-09-08/09).

Nothing in the SDK can detect that at runtime. These tests are the detector: bumping the pin to
a protocol that moves a field the SDK reads breaks the suite immediately.

The validation-proto restructure renumbered ``Setup`` and ``SetupVersion`` again (``structure``
now at 6 on the version, ``created_at`` at 7) and wrapped every response in a ``SetupResult``;
the numbers below are that layout.
"""

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.module.v1 import module_enums_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.registry.v1 import registry_dto_pb2, registry_messages_pb2
from agentic_mesh_protocol.setup.v1 import setup_dto_pb2, setup_enums_pb2, setup_messages_pb2, setup_version_dto_pb2

pytestmark = [pytest.mark.comp_services, pytest.mark.contract]


@pytest.mark.wire
class TestMessageFieldNumbers:
    """Every message the setup and registry strategies encode or decode, by name and number."""

    @pytest.mark.parametrize(
        ("message", "expected"),
        [
            (
                setup_messages_pb2.SetupVersion,
                {
                    "id": 1,
                    "setup_id": 2,
                    "version": 3,
                    "documentation": 4,
                    "content": 5,
                    "structure": 6,
                    "created_at": 7,
                    "draft": 8,
                },
            ),
            (
                setup_messages_pb2.Setup,
                {
                    "id": 1,
                    "organization_id": 2,
                    "owner_id": 3,
                    "module_id": 4,
                    "name": 5,
                    "status": 6,
                    "visibility": 7,
                    "current_setup_version": 8,
                    "draft_setup_version_id": 9,
                    "draft_mission_id": 10,
                    "draft_expires_at": 11,
                },
            ),
            (setup_messages_pb2.SetupRevision, {"content": 1, "structure": 2, "documentation": 3}),
            (setup_messages_pb2.SetupResult, {"identifier": 1, "setup": 2, "version": 3, "error": 4}),
            (setup_dto_pb2.GetSetupRequest, {"setup_id": 1, "version": 2, "structure_key": 3}),
            (setup_dto_pb2.CreateSetupRequest, {"name": 1, "revision": 2, "module_id": 3, "visibility": 4}),
            (
                setup_dto_pb2.UpdateSetupRequest,
                {
                    "setup_id": 1,
                    "name": 2,
                    "status": 3,
                    "revision": 4,
                    "set_as_current": 5,
                    "draft": 6,
                    "setup_version_id": 7,
                    "return_content": 8,
                },
            ),
            (setup_dto_pb2.DeleteSetupRequest, {"setup_id": 1}),
            (setup_dto_pb2.ChangeVisibilityRequest, {"setup_id": 1, "visibility": 2}),
            (
                setup_dto_pb2.ListSetupsRequest,
                {"organization_id": 1, "owner_id": 2, "module_id": 3, "statuses": 4, "pagination": 5},
            ),
            (setup_dto_pb2.ListSetupsResponse, {"results": 1, "bulk": 2}),
            (setup_dto_pb2.GetSetupResponse, {"result": 1}),
            (setup_dto_pb2.CreateSetupResponse, {"result": 1}),
            (setup_dto_pb2.UpdateSetupResponse, {"result": 1, "setup_version_id": 2}),
            (setup_dto_pb2.ChangeVisibilityResponse, {"result": 1}),
            (setup_dto_pb2.DeleteSetupResponse, {"result": 1}),
            (
                setup_version_dto_pb2.CreateSetupVersionRequest,
                {"setup_id": 1, "version": 2, "revision": 3, "set_as_current": 4},
            ),
            (setup_version_dto_pb2.GetSetupVersionRequest, {"setup_version_id": 1}),
            (
                setup_version_dto_pb2.UpdateSetupVersionRequest,
                {"setup_version_id": 1, "version": 2, "content": 3, "documentation": 4, "structure": 5},
            ),
            (setup_version_dto_pb2.DeleteSetupVersionRequest, {"setup_version_id": 1}),
            (setup_version_dto_pb2.ListSetupVersionsRequest, {"setup_id": 1, "version": 2, "pagination": 3}),
            (setup_version_dto_pb2.SetCurrentSetupVersionRequest, {"setup_id": 1, "setup_version_id": 2}),
            (setup_version_dto_pb2.CreateSetupVersionResponse, {"result": 1}),
            (setup_version_dto_pb2.GetSetupVersionResponse, {"result": 1}),
            (setup_version_dto_pb2.UpdateSetupVersionResponse, {"result": 1}),
            (setup_version_dto_pb2.DeleteSetupVersionResponse, {"result": 1}),
            (
                setup_version_dto_pb2.ListSetupVersionsResponse,
                {"results": 1, "bulk": 2, "current_setup_version_id": 3},
            ),
            (setup_version_dto_pb2.SetCurrentSetupVersionResponse, {"result": 1}),
            (pagination_pb2.PaginationRequest, {"order": 1, "descending": 2, "limit": 3, "offset": 4}),
            (pagination_pb2.PaginationResponse, {"total_count": 1, "page": 2, "per_page": 3, "total_pages": 4}),
            (bulk_pb2.BulkResponse, {"total_processed": 1, "total_failed": 2, "pagination": 3}),
            (bulk_pb2.OperationError, {"code": 1, "message": 2}),
        ],
    )
    def test_setup_message_numbers_are_unchanged(self, message: type, expected: dict[str, int]) -> None:
        assert {field.name: field.number for field in message.DESCRIPTOR.fields} == expected

    @pytest.mark.parametrize(
        ("message", "expected"),
        [
            (
                registry_messages_pb2.RegistryResult,
                {
                    "identifier": 1,
                    "module_descriptor": 2,
                    "setup_descriptor": 3,
                    "module_summary": 4,
                    "setup_summary": 5,
                    "error": 6,
                },
            ),
            (
                registry_messages_pb2.ModuleDescriptor,
                {
                    "id": 1,
                    "name": 2,
                    "type": 3,
                    "version": 4,
                    "address": 5,
                    "port": 6,
                    "status": 7,
                    "visibility": 8,
                    "organization_id": 9,
                    "owner_id": 10,
                    "documentation": 11,
                    "tags": 12,
                    "input_schema": 13,
                    "output_schema": 14,
                    "setup_schema": 15,
                    "secret_schema": 16,
                    "cost_schema": 17,
                    "created_at": 18,
                    "updated_at": 19,
                },
            ),
            (
                registry_messages_pb2.ModuleSummary,
                {
                    "id": 1,
                    "name": 2,
                    "type": 3,
                    "version": 4,
                    "status": 5,
                    "visibility": 6,
                    "organization_id": 7,
                    "documentation": 8,
                    "tags": 9,
                },
            ),
            (
                registry_messages_pb2.SetupDescriptor,
                {
                    "id": 1,
                    "name": 2,
                    "documentation": 3,
                    "status": 4,
                    "visibility": 5,
                    "organization_id": 6,
                    "owner_id": 7,
                    "card_id": 8,
                    "setup_version_id": 9,
                    "setup_version": 10,
                    "config": 11,
                    "tags": 12,
                    "module": 13,
                },
            ),
            (registry_dto_pb2.GetModuleRequest, {"module_id": 1}),
            (registry_dto_pb2.GetModuleResponse, {"result": 1}),
            (registry_dto_pb2.GetSetupRequest, {"setup_id": 1}),
            (registry_dto_pb2.GetSetupResponse, {"result": 1}),
            (registry_dto_pb2.HeartbeatRequest, {"module_id": 1}),
            (registry_dto_pb2.HeartbeatResponse, {"status": 1}),
            (
                registry_dto_pb2.RegisterModuleRequest,
                {
                    "module_id": 1,
                    "address": 2,
                    "port": 3,
                    "version": 4,
                    "type": 5,
                    "documentation": 6,
                    "input_schema": 7,
                    "select_input_schema": 8,
                    "output_schema": 9,
                    "setup_schema": 10,
                    "secret_schema": 11,
                    "config_setup_schema": 12,
                    "cost_schema": 13,
                },
            ),
            (registry_dto_pb2.RegisterModuleResponse, {"result": 1}),
            (
                registry_dto_pb2.SearchModulesRequest,
                {
                    "query": 1,
                    "module_ids": 2,
                    "module_types": 3,
                    "statuses": 4,
                    "visibilities": 5,
                    "tags": 6,
                    "pagination": 7,
                },
            ),
            (registry_dto_pb2.SearchModulesResponse, {"results": 1, "bulk": 2}),
            (
                registry_dto_pb2.SearchSetupsRequest,
                {
                    "query": 1,
                    "setup_ids": 2,
                    "module_ids": 3,
                    "module_types": 4,
                    "statuses": 5,
                    "visibilities": 6,
                    "tags": 7,
                    "pagination": 8,
                },
            ),
            (registry_dto_pb2.SearchSetupsResponse, {"results": 1, "bulk": 2}),
        ],
    )
    def test_registry_message_numbers_are_unchanged(self, message: type, expected: dict[str, int]) -> None:
        assert {field.name: field.number for field in message.DESCRIPTOR.fields} == expected

    @pytest.mark.parametrize(
        ("message", "outcome"),
        [
            (setup_messages_pb2.SetupResult, ["setup", "version", "error"]),
            (
                registry_messages_pb2.RegistryResult,
                ["module_descriptor", "setup_descriptor", "module_summary", "setup_summary", "error"],
            ),
        ],
    )
    def test_a_result_is_one_outcome_among_these(self, message: type, outcome: list[str]) -> None:
        """The clients branch on ``WhichOneof("outcome")``: a member moved out of it would read as unset."""
        assert [field.name for field in message.DESCRIPTOR.oneofs_by_name["outcome"].fields] == outcome


@pytest.mark.regression
class TestRenumberedBefore:
    """Layouts that already moved once, recorded so the next move is a decision and not a surprise."""

    def test_setup_summary_numbers_are_unchanged(self) -> None:
        """``structure`` took field 12 in 1.0.2, displacing ``tags`` to 13 — a break vs 1.0.1."""
        assert {field.name: field.number for field in registry_messages_pb2.SetupSummary.DESCRIPTOR.fields} == {
            "id": 1,
            "name": 2,
            "documentation": 3,
            "status": 4,
            "visibility": 5,
            "organization_id": 6,
            "module_id": 7,
            "module_name": 8,
            "module_type": 9,
            "setup_version_id": 10,
            "setup_version": 11,
            "structure": 12,
            "tags": 13,
        }

    @pytest.mark.parametrize(
        ("proto_enum", "expected"),
        [
            (
                # DRAFT used to be 0: the SDK maps the status by name, never by these numbers.
                setup_enums_pb2.SetupStatus,
                {
                    "SETUP_STATUS_UNSPECIFIED": 0,
                    "DRAFT": 1,
                    "WAITING_FOR_APPROVAL": 2,
                    "READY": 3,
                    "PAUSED": 4,
                    "FAILED": 5,
                    "ARCHIVED": 6,
                    "NEEDS_CONFIGURATION": 7,
                    "CONFIGURATION_FAILED": 8,
                    "CONFIGURATION_SUCCEEDED": 9,
                    "VALIDATING": 10,
                },
            ),
            (common_enums_pb2.Visibility, {"VISIBILITY_UNSPECIFIED": 0, "PUBLIC": 1, "PRIVATE": 2, "INTERNAL": 3}),
            (
                module_enums_pb2.ModuleType,
                {"MODULE_TYPE_UNSPECIFIED": 0, "ARCHETYPE": 1, "TOOL_MODULE": 2, "SERVICE": 3},
            ),
            (
                module_enums_pb2.ModuleStatus,
                {"MODULE_STATUS_UNSPECIFIED": 0, "READY": 1, "ACTIVE": 2, "ARCHIVED": 3},
            ),
        ],
    )
    def test_enum_values_are_unchanged(self, proto_enum: object, expected: dict[str, int]) -> None:
        assert {value.name: value.number for value in proto_enum.DESCRIPTOR.values} == expected
