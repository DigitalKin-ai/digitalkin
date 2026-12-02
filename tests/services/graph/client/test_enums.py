"""The facade enums mirror the proto enums, number for number."""

import enum

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.client import enums


class TestMirrorsProto:
    @pytest.mark.parametrize(
        ("facade", "proto"),
        [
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
        ],
    )
    def test_same_names_and_numbers(self, facade: type[enum.IntEnum], proto) -> None:
        wanted = {name: number for name, number in proto.items() if number != 0}
        assert {m.name: m.value for m in facade} == wanted

    def test_unspecified_has_no_member(self) -> None:
        members = [m for e in vars(enums).values() if isinstance(e, enum.EnumType) for m in e]
        assert members
        assert all(m.value != 0 for m in members)


class TestFacadeOnlyEnum:
    def test_change_kind(self) -> None:
        assert [m.name for m in enums.ChangeKind] == ["ADDED", "REMOVED"]
