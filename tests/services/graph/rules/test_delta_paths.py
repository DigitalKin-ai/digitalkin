"""Delta evaluation never lets an incremental write commit what a whole-graph audit would refuse.

A LOCAL gate runs only on the nodes a patch touches. On an inverse path the focus is the OBJECT of the changed
triple, so the touched set holds both ends of every changed triple; longer paths are compiled as PATH gates and
evaluated on the whole graph.
"""

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2
from tests.services.graph.conftest import Build
from tests.services.graph.rules.test_default_graph_gates import Wire

from digitalkin.services.graph import GateViolationError
from digitalkin.services.graph.rules import RuleCompiler

USERS = graph_enums_pb2.USERS
P = (
    "@prefix ex: <http://example.org/> . @prefix sh: <http://www.w3.org/ns/shacl#> . "
    "@prefix owl: <http://www.w3.org/2002/07/owl#> .\n"
)
ONTOLOGY = P + "ex:Person a owl:Class . ex:knows a owl:ObjectProperty . ex:worksAt a owl:ObjectProperty . "
ONTOLOGY += "ex:city a owl:ObjectProperty ."

CASES = {
    "inverse": (
        "[ sh:inversePath ex:knows ]",
        "ex:a a ex:Person . ex:x ex:knows ex:a .",
        "ex:y ex:knows ex:a .",
    ),
    "sequence": (
        "( ex:worksAt ex:city )",
        "ex:a a ex:Person ; ex:worksAt ex:co . ex:co ex:city ex:paris .",
        "ex:co ex:city ex:lyon .",
    ),
}


class TestIncrementalWritesMatchTheAudit:
    @pytest.mark.parametrize("case", sorted(CASES))
    async def test_second_value_is_refused_and_the_graph_stays_valid(self, alice, case: str) -> None:
        path, first, second = CASES[case]
        shapes = (
            P + f"ex:S a sh:NodeShape ; sh:targetClass ex:Person ; sh:property [ sh:path {path} ; sh:maxCount 1 ] ."
        )
        rules = RuleCompiler.compile(ontology=ONTOLOGY, shapes=shapes, strict_builtins=False)
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=rules.gates))).gate_set_sha256
        ref = Build.ref("g", USERS)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, gate_set_sha256=sha, schema_mode=graph_enums_pb2.OPEN))
        await alice.apply_patch(Wire.patch(P + first))

        with pytest.raises(GateViolationError):
            await alice.apply_patch(Wire.patch(P + second))

        audit = await alice.validate(graph_dto_pb2.ValidateRequest(ref=ref, whole_graph=True))
        assert audit.verdict == graph_enums_pb2.AUDIT_PASS
