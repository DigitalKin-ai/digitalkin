"""The facade enums mirror the proto enums, number for number."""

import enum

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from google.protobuf.internal.enum_type_wrapper import EnumTypeWrapper

from digitalkin.services.graph.client import enums

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(10)]


class Mirror:
    """Which facade enum mirrors which proto enum."""

    PAIRS: tuple[tuple[type[enum.IntEnum], EnumTypeWrapper], ...] = (
        (enums.Scope, graph_enums_pb2.GraphScope),
        (enums.GraphStatus, graph_enums_pb2.GraphStatus),
        (enums.RdfFormat, graph_enums_pb2.RdfFormat),
        (enums.SchemaMode, graph_enums_pb2.SchemaMode),
        (enums.QueryForm, graph_enums_pb2.QueryForm),
        (enums.TruncationReason, graph_enums_pb2.TruncationReason),
        (enums.ImportMode, graph_enums_pb2.ImportMode),
        (enums.GateStage, graph_enums_pb2.GateStage),
        (enums.GatePassRule, graph_enums_pb2.GatePassRule),
        (enums.GateSeverity, graph_enums_pb2.GateSeverity),
        (enums.GateScopeClass, graph_enums_pb2.GateScopeClass),
        (enums.GateStatus, graph_enums_pb2.GateStatus),
        (enums.ValidationVerdict, graph_enums_pb2.ValidationVerdict),
        (enums.VersionKind, graph_enums_pb2.VersionKind),
        (enums.GraphAction, graph_enums_pb2.GraphAction),
        (enums.AclEntryOrigin, graph_enums_pb2.AclEntryOrigin),
        (enums.AclEntryState, graph_enums_pb2.AclEntryState),
        (enums.ResponsibleChangeReason, graph_enums_pb2.ResponsibleChangeReason),
        (enums.QueryParameterKind, graph_enums_pb2.QueryParameterKind),
        (enums.Visibility, common_enums_pb2.Visibility),
        (enums.OrgRole, common_enums_pb2.OrgRole),
    )
    INTERNAL = ("ChunkCompression", "ExportDestination", "GraphErrorReason", "SolutionEncoding")

    @staticmethod
    def facades() -> list[type[enum.Enum]]:
        """Every enum the facade module defines."""
        return [e for e in vars(enums).values() if isinstance(e, enum.EnumType) and e.__module__ == enums.__name__]


@pytest.mark.wire
class TestMirrorsProto:
    @pytest.mark.parametrize(("facade", "proto"), Mirror.PAIRS)
    def test_same_names_and_numbers(self, facade: type[enum.IntEnum], proto: EnumTypeWrapper) -> None:
        assert {m.name: m.value for m in facade} == {name: number for name, number in proto.items() if number != 0}

    def test_every_graph_enum_has_a_facade_or_stays_internal(self) -> None:
        mirrored = {
            proto.DESCRIPTOR.name for _, proto in Mirror.PAIRS if proto.DESCRIPTOR.file is graph_enums_pb2.DESCRIPTOR
        }
        assert sorted(set(graph_enums_pb2.DESCRIPTOR.enum_types_by_name) - mirrored) == sorted(Mirror.INTERNAL)

    def test_unspecified_has_no_member(self) -> None:
        zeros = [f"{e.__name__}.{m.name}" for e in Mirror.facades() for m in e if m.value == 0]
        assert (len(Mirror.facades()), zeros) == (len(Mirror.PAIRS) + 1, [])


@pytest.mark.contract
class TestFacadeOnlyEnum:
    def test_change_kind(self) -> None:
        assert [(m.name, m.value) for m in enums.ChangeKind] == [("ADDED", 1), ("REMOVED", 2)]
