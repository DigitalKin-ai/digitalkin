"""Replay of the kit ``telos-lite-kg-strict/chat/4_full_check.md`` (23 calls) through GraphTools on DefaultGraph.

The kit is the e2e check of the retired ``tool-rdf-kg``. Here its scenario runs against the local graph service with
the TELOS ontology compiled to gates. Steps the toolkit cannot do locally are listed in ``NOT_REPLAYED``
and step 1's old sha256 / gate count is replaced by the pinned hash and compiled gates.
"""

import re
from collections.abc import Iterator
from pathlib import Path

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, TripleIn
from digitalkin.services.graph import DefaultGraph
from tests.community.agno.toolkits.graph_support import Out, Setup

KIT = Path("/home/gmx/Documents/Code/digitalkin-sandbox/kits/telos-lite-kg-strict")
CHECK = KIT / "chat" / "4_full_check.md"
ONTOLOGY = KIT / "upload" / "2b_kg_knowledge_file_ontology_FALLBACK.ttl"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(not (CHECK.is_file() and ONTOLOGY.is_file()), reason="telos-lite-kg-strict kit not readable"),
]

NOT_REPLAYED = {
    3: "edit on the 'scratch' graph -> GraphAccessDeniedError: the name-based writable policy (telos_*) is gone, access is the ACL of the service",
    4: "edit on the 'ontology' graph -> GraphAccessDeniedError: there is no ontology graph, the ontology is pinned by hash",
}


def telos_ontology() -> str:
    return ONTOLOGY.read_text().replace(
        "kg:AcyclicProperty rdfs:subClassOf owl:ObjectProperty .", "kg:AcyclicProperty a owl:Class ."
    )


def not_empty_gate() -> graph_messages_pb2.GateDefinition:
    return graph_messages_pb2.GateDefinition(
        gate_id="TELOS-NOT-EMPTY",
        sparql="ASK { GRAPH {{data}} { ?c a <kin://kg/Cut> } }",
        pass_when=graph_enums_pb2.ASK_TRUE,
    )


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


@pytest.fixture
async def kit() -> GraphTools:
    return await Setup.strict(Setup.graph(), [not_empty_gate()], ontology=telos_ontology())


def t(s: str, p: str, o: str, **kw: object) -> TripleIn:
    return TripleIn(subject=s, predicate=p, object=o, **kw)


def batch() -> dict[str, list]:
    """Step 5/6 lot."""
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


class TestKitIsTheScenarioReplayed:
    def test_the_kit_has_the_23_calls(self) -> None:
        numbered = re.findall(r"^(\d+)\. ", CHECK.read_text(), flags=re.MULTILINE)
        assert [int(n) for n in numbered][:23] == list(range(1, 24))

    def test_the_two_steps_left_out_are_access_policy_of_the_old_tool(self) -> None:
        assert set(NOT_REPLAYED) == {3, 4}


async def test_full_check(kit: GraphTools) -> None:
    """The 23 calls, one after the other, on graph telos_check."""
    graph = "telos_check"
    version = {"now": 0}

    def refusal(raw: str, reason: str, *, family: str | None = None, gate: str | None = None) -> dict:
        got = Out.refused(raw)
        assert got["reason"] == reason, got
        if family:
            assert got["family"] == family
        if gate:
            assert any(g["gate"].startswith(gate) for g in got["gates"]), got["gates"]
        return got

    async def unchanged() -> None:
        assert Out.ok(await kit.describe(graph_id=graph, budget_tokens=60))["graph"]["version"] == version["now"]

    # Part 1 -- configuration. 1: the graph is absent, describe shows the pinned rules.
    assert "telos_check" not in {g["graph_id"] for g in Out.ok(await kit.describe())["graphs"]}
    first = Out.ok(await kit.describe("steps", graph_id=graph))
    assert first["graph"]["mode"] == "strict"
    assert first["graph"]["iri_policy"] == "reject_slash"
    assert first["graph"]["exists"] is False
    names = {g["gate"] for g in first["gates"]}
    assert {"ONT-ACYCLIC", "ONT-CLOSED-VOCAB", "ONT-RANGE", "TELOS-NOT-EMPTY"} <= names
    # 2: schema is locked once the graph is strict (checked below, after the graph exists).

    # Part 3 -- valid write. 5: validate.
    verdict = Out.of(await kit.validate(graph, **batch()))
    assert verdict["output"]["verdict"] == "WOULD_PASS"
    assert verdict["metadata"]["summary"]["gates"]["failed"] == 0
    assert verdict["metadata"]["summary"]["gates"]["passed"] >= 10
    # 6: edit with expected_version 0 -> version 1.
    written = Out.of(await kit.edit(graph, expected_version=0, **batch()))
    assert written["output"]["graph_version"] == 1
    version["now"] = 1
    # 7: describe.
    seven = Out.ok(await kit.describe(graph_id=graph, budget_tokens=100))
    assert seven["graph"]["version"] == 1
    triples = seven["graph"]["triples"]
    assert triples == written["output"]["triples"]

    # 2 (graph strict): schema is refused.
    refusal(await kit.schema(graph, classes=[ClassDef(uri="Foo")]), "SCHEMA_LOCKED")
    await unchanged()

    # Part 4 -- refusals; the version stays 1 after each.
    step_c = [EntityIn(uri="step_c", rdf_type="Step")]
    refusal(await kit.edit(graph, add_entities=step_c), "EXPECTED_VERSION_REQUIRED", family="version_conflict")  # 8
    await unchanged()
    conflict = refusal(await kit.edit(graph, add_entities=step_c, expected_version=0), "VERSION_CONFLICT")  # 9
    assert conflict["versions"] == {"expected": 0, "actual": 1}
    await unchanged()
    bad = refusal(  # 10
        await kit.edit(graph, add_entities=[EntityIn(uri="char_bad", rdf_type="Characteristic")], expected_version=1),
        "GATE_VIOLATION",
        gate="ONT-CARD-MIN",
    )
    assert any(p["action"] == "add_value" and p["predicate"] == "targetValue" for p in bad["patch"])
    await unchanged()
    cycle = refusal(  # 11
        await kit.edit(graph, add_triples=[t("step_a", "dependsOn", "step_b")], expected_version=1),
        "GATE_VIOLATION",
        gate="ONT-ACYCLIC",
    )
    assert any(p["action"] == "remove_edge" for p in cycle["patch"])
    await unchanged()
    typed = refusal(  # 12: refused locally, before any call, as a literal-format error
        await kit.edit(
            graph,
            add_entities=[
                EntityIn(
                    uri="char_typed", rdf_type="Characteristic", properties=[t("char_typed", "targetValue", "beaucoup")]
                )
            ],
            expected_version=1,
        ),
        "LITERAL_FORMAT",
        family="invalid_input",
    )
    assert "double" in typed["hints"][0]
    await unchanged()
    refusal(  # 13
        await kit.edit(graph, add_triples=[t("cap_web", "healthStatus", "DOWN")], expected_version=1),
        "GATE_VIOLATION",
        gate="ONT-FUNCTIONAL",
    )
    await unchanged()
    refusal(  # 14
        await kit.edit(graph, add_triples=[t("step_a", "ownerName", "Bob")], expected_version=1),
        "GATE_VIOLATION",
        gate="ONT-CLOSED-VOCAB",
    )
    await unchanged()
    refusal(  # 15 (closed vocabulary only)
        await kit.edit(graph, add_entities=[EntityIn(uri="NewThing", rdf_type="owl:Class")], expected_version=1),
        "GATE_VIOLATION",
    )
    await unchanged()
    refusal(  # 16
        await kit.edit(graph, add_triples=[t("cap_web", "hasCapability", "cap_web")], expected_version=1),
        "GATE_VIOLATION",
        gate="ONT-DOMAIN",
    )
    await unchanged()
    refusal(  # 17
        await kit.edit(graph, add_triples=[t("step_b", "dependsOn", "cap_web")], expected_version=1),
        "GATE_VIOLATION",
        gate="ONT-RANGE",
    )
    await unchanged()
    slash = refusal(  # 18
        await kit.edit(graph, add_entities=[EntityIn(uri="step/c", rdf_type="Step")], expected_version=1),
        "IRI_CONVENTION",
    )
    assert "step_c" in slash["hints"][0]
    await unchanged()
    refusal(  # 19
        await kit.edit(graph, remove_entities=["cut_1", "char_ok"], expected_version=1),
        "GATE_VIOLATION",
        gate="TELOS-NOT-EMPTY",
    )
    await unchanged()

    # Part 5 -- queries.
    typo = refusal(  # 20
        await kit.search([graph], sparql="SELECT ?c ?v WHERE { ?c kg:targetvalue ?v }"),
        "QUERY_REJECTED",
        family="query_refused",
    )
    assert typo["closest"] == {"kg:targetvalue": ["kg:targetValue"]}
    twenty_one = Out.ok(
        await kit.inspect(
            graph, uris=["step_a", "step/c", "dependson"], sparql="SELECT ?s WHERE { ?s kg:dependsOn+ ?o }"
        )
    )
    by_input = {x["input"]: x for x in twenty_one["terms"]}
    assert by_input["step_a"]["used_as"]
    assert by_input["step/c"]["conforms"] is False
    assert by_input["dependson"]["closest"][0] == "dependsOn"
    assert twenty_one["query"]["valid"] is True
    rows = Out.ok(await kit.search([graph], sparql="SELECT ?s ?o WHERE { ?s kg:dependsOn ?o }"))["rows"]  # 22
    assert rows == [{"s": "step_b", "o": "step_a"}]

    # Part 6 -- 23: same version, same triples as at step 7.
    last = Out.ok(await kit.describe(graph_id=graph, budget_tokens=100))
    assert (last["graph"]["version"], last["graph"]["triples"]) == (1, triples)
