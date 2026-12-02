"""Compiled gates registered and enforced through DefaultGraph (RegisterGates, create, ApplyPatch, Validate)."""

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build
from tests.services.graph.rules.helpers import ONTOLOGY, SHAPES, Harness, P

from digitalkin.services.graph import GateViolationError
from digitalkin.services.graph.rules import RuleCompiler

USERS = graph_enums_pb2.USERS


class Wire:
    @staticmethod
    def term(t) -> graph_messages_pb2.Term:
        if isinstance(t, ox.NamedNode):
            return graph_messages_pb2.Term(iri=t.value)
        lit = graph_messages_pb2.Literal(lexical=t.value, datatype=t.datatype.value)
        if t.language:
            lit = graph_messages_pb2.Literal(lexical=t.value, language=t.language)
        return graph_messages_pb2.Term(literal=lit)

    @classmethod
    def patch(cls, ttl: str, **kw) -> graph_dto_pb2.ApplyPatchRequest:
        ops = [
            graph_messages_pb2.PatchOperation(
                add=graph_messages_pb2.Triple(
                    subject=cls.term(t.subject), predicate=cls.term(t.predicate), object=cls.term(t.object)
                )
            )
            for t in Harness.triples(ttl)
        ]
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref("g", USERS), patch=graph_messages_pb2.PatchBody(operations=ops), **kw
        )


class TestThroughDefaultGraph:
    @pytest.fixture
    async def graph(self, alice):
        rules = RuleCompiler.compile(ontology=ONTOLOGY, shapes=SHAPES, strict_builtins=False)
        assert len(rules.gates) <= 64
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=rules.gates))).gate_set_sha256
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("g", USERS), gate_set_sha256=sha, schema_mode=graph_enums_pb2.OPEN))
        return alice

    async def test_registration_fills_class_and_sha(self, graph) -> None:
        listed = await graph.list_gates(graph_dto_pb2.ListGatesRequest(graph=Build.ref("g", USERS)))
        assert listed.gates
        assert all(g.sparql_sha256 and g.scope_class == graph_enums_pb2.LOCAL for g in listed.gates)

    async def test_valid_patch_commits(self, graph) -> None:
        r = await graph.apply_patch(Wire.patch(P + 'ex:a a ex:Person ; ex:name "Ann" ; ex:age 3 .'))
        assert r.gate_report.passed
        assert all(v.status == graph_enums_pb2.PASS for v in r.gate_report.verdicts)

    async def test_violation_blocks_with_the_failing_gate_and_row(self, graph) -> None:
        with pytest.raises(GateViolationError) as info:
            await graph.apply_patch(Wire.patch(P + "ex:a a ex:Person ."))
        failed = [v for v in info.value.gate_report.verdicts if v.status == graph_enums_pb2.FAIL]
        assert [v.gate_id.split(":")[0] for v in failed] == ["SHACL-MINCOUNT"]
        assert failed[0].rows[0]["focus"] == "<http://example.org/a>"
        assert not failed[0].over_budget

    async def test_warning_commits_and_audit_reports_it(self, graph) -> None:
        data = P + 'ex:a a ex:Person ; ex:name "Ann" ; ex:knows ex:r . ex:r a ex:Thing .'
        assert (await graph.apply_patch(Wire.patch(data))).gate_report.passed
        result = await graph.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref("g", USERS), whole_graph=True))
        assert result.verdict == graph_enums_pb2.AUDIT_PASS
        assert any(v.status == graph_enums_pb2.FAIL and v.severity == graph_enums_pb2.WARNING for v in result.report.verdicts)
