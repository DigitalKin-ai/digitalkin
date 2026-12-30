"""Delta evaluation never lets an incremental write commit what a whole-graph audit would refuse.

A LOCAL gate runs only on the nodes a patch touches. On an inverse path the focus is the OBJECT of the changed
triple, so the touched set holds both ends of every changed triple; longer paths are compiled as PATH gates and
evaluated on the whole graph.
"""

from typing import ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2
from tests.services.graph.rules.helpers import Rules, Wire

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GateViolationError
from digitalkin.services.graph.rules import RuleCompiler

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Paths:
    """One ``sh:maxCount 1`` shape per path kind: (path, first write, second write that adds a second value, class)."""

    ONTOLOGY: ClassVar[str] = (
        Rules.P + "ex:Person a owl:Class . ex:knows a owl:ObjectProperty . ex:worksAt a owl:ObjectProperty . "
        "ex:city a owl:ObjectProperty ."
    )
    CASES: ClassVar[dict[str, tuple[str, str, str, int, str]]] = {
        "inverse": (
            "[ sh:inversePath ex:knows ]",
            "ex:a a ex:Person . ex:x ex:knows ex:a .",
            "ex:y ex:knows ex:a .",
            graph_enums_pb2.LOCAL,
            "^(<http://example.org/knows>)",
        ),
        "sequence": (
            "( ex:worksAt ex:city )",
            "ex:a a ex:Person ; ex:worksAt ex:co . ex:co ex:city ex:paris .",
            "ex:co ex:city ex:lyon .",
            graph_enums_pb2.PATH,
            "(<http://example.org/worksAt>/<http://example.org/city>)",
        ),
    }


@pytest.mark.contract
class TestIncrementalWritesMatchTheAudit:
    @pytest.mark.parametrize("case", sorted(Paths.CASES))
    async def test_a_second_value_reached_through_another_subject_is_refused_and_the_graph_stays_valid(
        self, alice: DefaultGraph, db: EmbeddedGraphDb, case: str
    ) -> None:
        path, first, second, scope, written = Paths.CASES[case]
        db.clock = lambda: 0.0
        shapes = (
            Rules.P
            + f"ex:S a sh:NodeShape ; sh:targetClass ex:Person ; sh:property [ sh:path {path} ; sh:maxCount 1 ] ."
        )
        (gate,) = RuleCompiler.compile(ontology=Paths.ONTOLOGY, shapes=shapes, strict_builtins=False).gates
        assert gate.scope_class == scope
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
        await alice.create_graph(Wire.create("g", sha))
        committed = await alice.apply_patch(Wire.patch(Rules.P + first))
        assert Wire.outcome(committed.gate_report) == [(gate.gate_id, "PASS")]
        head = (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Wire.ref()))).graph

        with pytest.raises(GateViolationError) as info:
            await alice.apply_patch(Wire.patch(Rules.P + second))

        (verdict,) = info.value.gate_report.verdicts
        assert (verdict.gate_id, verdict.status, verdict.row_count, verdict.delta_only) == (
            gate.gate_id,
            graph_enums_pb2.FAIL,
            1,
            scope == graph_enums_pb2.LOCAL,
        )
        assert [dict(r) for r in verdict.rows] == [
            {"focus": "<http://example.org/a>", "count": f'"2"^^<{Rules.XSD}integer>'}
        ]
        assert list(verdict.hints) == [f'{gate.gate_id}: sh:maxCount "1"^^<{Rules.XSD}integer> on {written}']
        after = (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Wire.ref()))).graph
        assert (after.version, after.triple_count) == (head.version, head.triple_count)
        audit = await alice.validate(Wire.audit())
        assert (audit.verdict, Wire.outcome(audit.report)) == (graph_enums_pb2.AUDIT_PASS, [(gate.gate_id, "PASS")])
