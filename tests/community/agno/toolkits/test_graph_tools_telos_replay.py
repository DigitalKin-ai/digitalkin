"""Replay of the kit ``telos-lite-kg-strict/chat/4_full_check.md`` (23 calls) through GraphTools on DefaultGraph.

The kit is the e2e check of the retired ``tool-rdf-kg``. Here its scenario runs against the local graph service with
the TELOS ontology compiled to gates. Steps 3 and 4 tested the old tool's name-based access policy and are not
replayed; step 1's old sha256 and gate count are replaced by the pinned hash and the compiled gates.
"""

import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, TripleIn
from tests.community.agno.toolkits.graph_support import Look, Out, Refusals, Setup

pytestmark = [
    pytest.mark.service_knowledge_graph,
    pytest.mark.timeout(60),
    pytest.mark.skipif(
        not (
            Path("/home/gmx/Documents/Code/digitalkin-sandbox/kits/telos-lite-kg-strict/chat/4_full_check.md").is_file()
            and Path(
                "/home/gmx/Documents/Code/digitalkin-sandbox/kits/telos-lite-kg-strict/upload/"
                "2b_kg_knowledge_file_ontology_FALLBACK.ttl"
            ).is_file()
        ),
        reason="telos-lite-kg-strict kit not readable",
    ),
]


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


class Kit:
    """The kit files, its ontology made strict-profile, its custom rule and the lot of steps 5 and 6."""

    ROOT: ClassVar[Path] = Path("/home/gmx/Documents/Code/digitalkin-sandbox/kits/telos-lite-kg-strict")
    NOT_REPLAYED: ClassVar[dict[int, str]] = {
        3: "edit on the 'scratch' graph: the name-based writable policy (telos_*) is gone, access is the service ACL",
        4: "edit on the 'ontology' graph: there is no ontology graph, the ontology is pinned by hash",
    }

    @classmethod
    def ontology(cls) -> str:
        """The kit ontology, ``kg:AcyclicProperty`` declared a class as the strict profile wants.

        Returns:
            Turtle text.
        """
        return (
            (cls.ROOT / "upload" / "2b_kg_knowledge_file_ontology_FALLBACK.ttl")
            .read_text()
            .replace("kg:AcyclicProperty rdfs:subClassOf owl:ObjectProperty .", "kg:AcyclicProperty a owl:Class .")
        )

    @staticmethod
    def not_empty() -> graph_messages_pb2.GateDefinition:
        """The kit rule: the data holds a cut (a whole-graph read stopping at its first match, so it lists its stages).

        Returns:
            The gate.
        """
        return graph_messages_pb2.GateDefinition(
            gate_id="TELOS-NOT-EMPTY",
            sparql="ASK { GRAPH {{data}} { ?c a <kin://kg/Cut> } }",
            pass_when=graph_enums_pb2.ASK_TRUE,
            stages=[graph_enums_pb2.STAGE_EDIT, graph_enums_pb2.STAGE_IMPORT, graph_enums_pb2.STAGE_AUDIT],
        )

    @staticmethod
    def t(s: str, p: str, o: str) -> TripleIn:
        """A triple of bare names.

        Args:
            s: Subject.
            p: Predicate.
            o: Object.

        Returns:
            The triple.
        """
        return TripleIn(subject=s, predicate=p, object=o)

    @classmethod
    def batch(cls) -> dict[str, list[Any]]:
        """The lot of steps 5 and 6: a cut, two steps, a capability, a clause, a characteristic and a plan.

        Returns:
            ``add_entities`` and ``add_triples``.
        """
        t = cls.t
        return {
            "add_entities": [
                EntityIn(
                    uri="cut_1",
                    rdf_type="Cut",
                    properties=[t("cut_1", "hasStep", "step_a"), t("cut_1", "hasStep", "step_b")],
                ),
                EntityIn(uri="step_a", rdf_type="Step"),
                EntityIn(uri="step_b", rdf_type="Step", properties=[t("step_b", "dependsOn", "step_a")]),
                EntityIn(
                    uri="cap_web",
                    rdf_type="Capability",
                    properties=[t("cap_web", "healthStatus", "OK"), t("cap_web", "registrySetupId", "setups:demo")],
                ),
                EntityIn(uri="clause_1", rdf_type="Clause", properties=[t("clause_1", "hasCharacteristic", "char_ok")]),
                EntityIn(
                    uri="char_ok",
                    rdf_type="Characteristic",
                    properties=[t("char_ok", "targetValue", "0.9"), t("char_ok", "measurableBy", "precision")],
                ),
                EntityIn(uri="plan_1", rdf_type="Plan", properties=[t("plan_1", "stopCondition", "5 faits extraits")]),
            ],
            "add_triples": [
                t("step_a", "hasCapability", "cap_web"),
                t("step_a", "hasClause", "clause_1"),
                t("step_a", "hasPlan", "plan_1"),
            ],
        }


@pytest.mark.unit
class TestKitIsTheScenarioReplayed:
    def test_the_kit_has_the_23_calls(self) -> None:
        numbered = re.findall(r"^(\d+)\. ", (Kit.ROOT / "chat" / "4_full_check.md").read_text(), flags=re.MULTILINE)
        assert [int(n) for n in numbered][:23] == list(range(1, 24))

    def test_only_the_two_access_policy_steps_are_left_out(self) -> None:
        assert list(Kit.NOT_REPLAYED) == [3, 4]


@pytest.mark.regression
class TestFullCheck:
    """The 23 calls, one after the other, on graph ``telos_check``; every refusal leaves the graph as step 6 wrote it."""

    GRAPH: ClassVar[str] = "telos_check"

    @staticmethod
    def gate_refusal(raw: str, gates: list[tuple[str, list[dict[str, str]]]], patch: list[dict[str, Any]]) -> None:
        """Assert a blocking-gate refusal: its failed gates with their rows, and its patch.

        Args:
            raw: The tool return value.
            gates: ``(gate id, rows)`` of each failed gate.
            patch: The patch.
        """
        refusal = Out.refused(raw)
        assert (refusal["family"], refusal["reason"], refusal["detail"]) == (
            "gate_violation",
            "GATE_VIOLATION",
            "a blocking gate failed",
        )
        assert ([(g["gate"], g["rows"]) for g in refusal["gates"]], refusal["patch"]) == (gates, patch)
        assert Out.summary(raw)["gates"] == {"passed": 10 - len(gates), "failed": len(gates)}

    async def test_the_23_calls(self) -> None:
        kit = await Setup.strict(Setup.graph(), [Kit.not_empty()], ontology=Kit.ontology())
        graph, t, gate = self.GRAPH, Kit.t, self.gate_refusal

        assert Out.ok(await kit.describe())["graphs"] == []
        first = Out.ok(await kit.describe("steps", graph_id=graph))
        assert (first["graph"]["exists"], first["graph"]["mode"], first["graph"]["iri_policy"]) == (
            False,
            "strict",
            "reject_slash",
        )
        assert [g["gate"] for g in first["gates"]] == [
            "ACYCLIC",
            "CARDINALITY",
            "CLOSED-VOCAB",
            "FUNCTIONAL",
            "IRI-NO-SLASH",
            "NON-EMPTY",
            "RANGE",
            "SCHEMA-DOMAIN",
            "SCHEMA-FROZEN",
            "TELOS-NOT-EMPTY",
        ]

        verdict = Out.of(await kit.validate(graph, **Kit.batch()))
        assert (verdict["output"]["verdict"], verdict["metadata"]["summary"]["gates"]) == (
            "WOULD_PASS",
            {"passed": 10, "failed": 0},
        )
        assert Out.ok(await kit.describe())["graphs"] == []
        written = Out.ok(await kit.edit(graph, expected_version=0, **Kit.batch()))
        assert (written["graph_version"], written["triples"], written["created"]) == (1, 19, True)
        stored = await Look.ntriples(kit, graph)
        assert await Look.head(kit, graph) == (1, 19)

        assert Out.refused(await kit.schema(graph, classes=[ClassDef(uri="Foo")]))["reason"] == "SCHEMA_LOCKED"
        step_c = [EntityIn(uri="step_c", rdf_type="Step")]
        assert Out.refused(await kit.edit(graph, add_entities=step_c))["reason"] == "EXPECTED_VERSION_REQUIRED"
        conflict = Out.refused(await kit.edit(graph, add_entities=step_c, expected_version=0))
        assert (conflict["reason"], conflict["versions"]) == ("VERSION_CONFLICT", {"expected": 0, "actual": 1})
        integer = "^^<http://www.w3.org/2001/XMLSchema#integer>"
        gate(
            await kit.edit(
                graph, add_entities=[EntityIn(uri="char_bad", rdf_type="Characteristic")], expected_version=1
            ),
            [
                (
                    "CARDINALITY",
                    [
                        {
                            "s": "<kin://kg/char_bad>",
                            "count": f'"0"{integer}',
                            "p": "<kin://kg/targetValue>",
                            "focus": "<kin://kg/char_bad>",
                            "kind": '"exact"',
                            "limit": f'"1"{integer}',
                        }
                    ],
                )
            ],
            [{"action": "add_value", "subject": "char_bad", "predicate": "targetValue", "datatype": "xsd:double"}],
        )
        gate(
            await kit.edit(graph, add_triples=[t("step_a", "dependsOn", "step_b")], expected_version=1),
            [("ACYCLIC:dependsOn", [{"node": "<kin://kg/step_a>"}, {"node": "<kin://kg/step_b>"}])],
            [
                {
                    "action": "remove_edge",
                    "triple": {"subject": "step_a", "predicate": "dependsOn", "object": "step_b"},
                    "why": "closes a cycle",
                }
            ],
        )
        typed = EntityIn(
            uri="char_typed", rdf_type="Characteristic", properties=[t("char_typed", "targetValue", "beaucoup")]
        )
        assert Out.refused(await kit.edit(graph, add_entities=[typed], expected_version=1)) == Refusals.local(
            "object",
            "LITERAL_FORMAT",
            "'object' is not a valid double lexical form",
            ["write a double value such as 0.95, or drop the datatype to store text"],
        )
        functional = {"s": "<kin://kg/cap_web>", "p": "<kin://kg/healthStatus>", "focus": "<kin://kg/cap_web>"}
        gate(
            await kit.edit(graph, add_triples=[t("cap_web", "healthStatus", "DOWN")], expected_version=1),
            [("FUNCTIONAL", [functional])],
            [
                {
                    "action": "replace_value",
                    "how": "remove the old value in remove_triples, then add the new one in the same edit",
                    "row": functional,
                }
            ],
        )
        gate(
            await kit.edit(graph, add_triples=[t("step_a", "ownerName", "Bob")], expected_version=1),
            [("CLOSED-VOCAB", [{"kind": '"predicate"', "term": "<kin://kg/ownerName>", "focus": "<kin://kg/step_a>"}])],
            [{"action": "replace_term", "term": "ownerName", "alternatives": []}],
        )
        owl_class = "<http://www.w3.org/2002/07/owl#Class>"
        gate(
            await kit.edit(graph, add_entities=[EntityIn(uri="NewThing", rdf_type="owl:Class")], expected_version=1),
            [
                ("CLOSED-VOCAB", [{"kind": '"class"', "term": owl_class, "focus": "<kin://kg/NewThing>"}]),
                (
                    "SCHEMA-FROZEN",
                    [
                        {
                            "s": "<kin://kg/NewThing>",
                            "p": "<http://www.w3.org/1999/02/22-rdf-syntax-ns#type>",
                            "o": owl_class,
                            "focus": "<kin://kg/NewThing>",
                        }
                    ],
                ),
            ],
            [],
        )
        gate(
            await kit.edit(graph, add_triples=[t("cap_web", "hasCapability", "cap_web")], expected_version=1),
            [
                (
                    "SCHEMA-DOMAIN",
                    [
                        {
                            "domain": "<kin://kg/Step>",
                            "s": "<kin://kg/cap_web>",
                            "p": "<kin://kg/hasCapability>",
                            "focus": "<kin://kg/cap_web>",
                        }
                    ],
                )
            ],
            [{"action": "type_subject", "subject": "cap_web", "needs_type": ["Step"]}],
        )
        gate(
            await kit.edit(graph, add_triples=[t("step_b", "dependsOn", "cap_web")], expected_version=1),
            [
                (
                    "RANGE",
                    [
                        {
                            "range": "<kin://kg/Step>",
                            "s": "<kin://kg/step_b>",
                            "p": "<kin://kg/dependsOn>",
                            "o": "<kin://kg/cap_web>",
                            "focus": "<kin://kg/step_b>",
                        }
                    ],
                )
            ],
            [{"action": "use_class", "subject": "step_b", "predicate": "dependsOn", "expected": "Step"}],
        )
        slash = [EntityIn(uri="step/c", rdf_type="Step")]
        assert Out.refused(await kit.edit(graph, add_entities=slash, expected_version=1)) == Refusals.local(
            "uri",
            "IRI_CONVENTION",
            "'uri' holds a bare name with '/'; the IRI policy forbids it",
            ["write the name with '_' instead of '/': step_c"],
        )
        gate(
            await kit.edit(graph, remove_entities=["cut_1", "char_ok"], expected_version=1),
            [("TELOS-NOT-EMPTY", [])],
            [],
        )
        assert await Look.ntriples(kit, graph) == stored

        typo = Out.refused(await kit.search([graph], sparql="SELECT ?c ?v WHERE { ?c kg:targetvalue ?v }"))
        assert (typo["reason"], typo["closest"]) == ("QUERY_REJECTED", {"kg:targetvalue": ["kg:targetValue"]})
        inspected = Out.ok(
            await kit.inspect(
                graph, uris=["step_a", "step/c", "dependson"], sparql="SELECT ?s WHERE { ?s kg:dependsOn+ ?o }"
            )
        )
        assert [(x["input"], x["conforms"], x.get("closest"), x["used_as"]) for x in inspected["terms"]] == [
            ("step_a", True, ["Step", "hasStep"], ["object", "subject"]),
            ("step/c", False, ["Step", "hasStep"], []),
            ("dependson", True, ["dependsOn"], []),
        ]
        assert inspected["query"] == {"valid": True, "form": "SELECT", "variables": ["s"]}
        rows = Out.ok(await kit.search([graph], sparql="SELECT ?s ?o WHERE { ?s kg:dependsOn ?o }"))["rows"]
        assert rows == [{"s": "step_b", "o": "step_a"}]

        assert await Look.head(kit, graph) == (1, 19)
        assert await Look.ntriples(kit, graph) == stored
