"""define_rules: an LLM-written ontology and SPARQL rules make a graph strict, then every write is checked."""

from collections.abc import Iterator
from unittest.mock import AsyncMock

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2

from digitalkin.community.agno.toolkits.graph import EntityIn, GraphTools, TripleIn
from digitalkin.services.graph import DefaultGraph
from tests.community.agno.toolkits.graph_support import Out, Setup

pytestmark = pytest.mark.unit

ONTOLOGY = """
kg:Project a owl:Class .
kg:Task a owl:Class .
kg:hasTask a owl:ObjectProperty ; rdfs:domain kg:Project ; rdfs:range kg:Task .
kg:title a owl:DatatypeProperty , owl:FunctionalProperty ; rdfs:domain kg:Task ; rdfs:range xsd:string .
"""

NEEDS_TITLE = {
    "gate_id": "TASK-NEEDS-TITLE",
    "sparql": "SELECT ?focus WHERE { ?focus a kg:Task FILTER NOT EXISTS { ?focus kg:title ?t } }",
    "description": "every task has a title",
}

TASK = EntityIn(uri="t1", rdf_type="Task", properties=[TripleIn(predicate="title", object="Write")])


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


def admin() -> DefaultGraph:
    return DefaultGraph(
        "missions:m1",
        "setups:s1",
        "setup_versions:sv-0000000001",
        user_id="users:carol",
        organization_id="organizations:acme-00000000",
        org_role=common_enums_pb2.ORG_ADMIN,
        db=Setup.db,
    )


async def version(kit: GraphTools, graph: str, scope: str = "user") -> int:
    return Out.ok(await kit.describe(graph_id=graph, scope=scope))["graph"]["version"]


class TestDefine:
    async def test_creates_a_strict_graph_in_the_user_scope(self) -> None:
        kit = GraphTools(Setup.graph())
        out = Out.ok(await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE]))
        assert out["created"] is True
        assert out["gate_set_sha256"]
        described = Out.ok(await kit.describe(graph_id="plan"))
        assert described["graph"]["mode"] == "strict"
        assert described["graph"]["scope"] == "user"
        assert {"CLOSED-VOCAB", "TASK-NEEDS-TITLE"} <= {g["gate"] for g in described["gates"]}

    async def test_same_rules_again_change_nothing(self) -> None:
        kit = GraphTools(Setup.graph())
        first = Out.ok(await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE]))
        again = Out.ok(await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE]))
        assert again["unchanged"] is True
        assert again["graph_version"] == first["graph_version"]

    async def test_bad_turtle_is_refused(self) -> None:
        kit = GraphTools(Setup.graph())
        refusal = Out.refused(
            await kit.define_rules("plan", "kg:Task a owl:Class .\nkg:Step a owl:Class\nkg:x a owl:Class .")
        )
        assert refusal["reason"] == "RULES_INVALID"
        assert refusal["hints"][0].startswith("ontology 3:1: A dot is expected")

    async def test_a_nondeterministic_rule_is_refused(self) -> None:
        kit = GraphTools(Setup.graph())
        rand = {"gate_id": "r", "sparql": "ASK { FILTER(RAND() < 0.5) }", "pass_when": "ask_true", "description": "x"}
        refusal = Out.refused(await kit.define_rules("plan", ONTOLOGY, gates=[rand]))
        assert refusal["reason"] == "RULES_INVALID"
        assert "RAND" in refusal["hints"][0]
        assert Out.refused(await kit.describe(graph_id="plan"))["family"] == "not_found"

    async def test_a_malformed_rule_is_invalid_input(self) -> None:
        kit = GraphTools(Setup.graph())
        refusal = Out.refused(await kit.define_rules("plan", ONTOLOGY, gates=[{"gate_id": "x"}]))
        assert refusal["reason"] == "CHANGE_MALFORMED"

    async def test_an_open_graph_is_refused_with_the_migration_hint(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.import_graph("notes", content="@prefix kg: <kin://kg/> . kg:a kg:p kg:b ."))
        refusal = Out.refused(await kit.define_rules("notes", ONTOLOGY))
        assert refusal["reason"] == "RULES_INVALID"
        assert any(h.startswith("graph: ") and "import_graph" in h for h in refusal["hints"])


class TestDryRun:
    async def test_every_problem_is_placed_in_the_agent_text(self) -> None:
        kit = GraphTools(Setup.graph())
        typo = {**NEEDS_TITLE, "sparql": NEEDS_TITLE["sparql"].replace("kg:title", "kg:titel")}
        unclosed = {"gate_id": "OPEN", "sparql": "SELECT ?x WHERE { ?x a kg:Task ", "description": "x"}
        asked = {"gate_id": "FORM", "sparql": "ASK { ?x a kg:Task }", "description": "x"}
        onto = ONTOLOGY + "kg:x owl:equivalentClass kg:Task .\n"
        out = Out.ok(await kit.define_rules("plan", onto, gates=[typo, unclosed, asked], dry_run=True))
        assert out["passes"] is False
        by_where = {p["where"]: p for p in out["problems"]}
        assert by_where["ontology"]["line"] == 6
        assert "equivalentClass" in by_where["ontology"]["excerpt"]
        assert by_where["gates[0] TASK-NEEDS-TITLE"]["fix"] == "use kg:title"
        assert by_where["gates[1] OPEN"]["line"] == 1
        assert by_where["gates[1] OPEN"]["excerpt"].endswith("▶")
        assert "ASK" in by_where["gates[2] FORM"]["problem"]
        assert Out.refused(await kit.describe(graph_id="plan"))["family"] == "not_found"

    async def test_a_valid_definition_writes_nothing(self) -> None:
        kit = GraphTools(Setup.graph())
        out = Out.ok(await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE], dry_run=True))
        assert out["passes"] is True
        assert {"CLOSED-VOCAB", "NON-EMPTY", "RANGE"} <= set(out["builtins"])
        assert "NON-EMPTY" in out["note"]
        assert Out.refused(await kit.describe(graph_id="plan"))["family"] == "not_found"

    async def test_the_audit_shows_the_stored_data_the_new_rules_break(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", ONTOLOGY))
        head = await version(kit, "plan")
        Out.ok(await kit.edit("plan", add_entities=[EntityIn(uri="t2", rdf_type="Task")], expected_version=head))
        out = Out.ok(await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE], dry_run=True))
        assert out["passes"] is False
        assert [g["gate"] for g in out["audit"]] == ["TASK-NEEDS-TITLE"]
        assert await version(kit, "plan") == head + 1


class TestServiceBuiltins:
    async def test_the_rules_of_an_empty_strict_graph_change(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", ONTOLOGY))
        head = await version(kit, "plan")
        out = Out.ok(await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE]))
        assert out["gate_set_sha256"]
        assert out["graph_version"] == head + 1

    async def test_an_untyped_edit_of_an_empty_strict_graph_is_refused_before_the_write(self) -> None:
        graph = Setup.graph()
        kit = GraphTools(graph)
        Out.ok(await kit.define_rules("plan", ONTOLOGY))
        head = await version(kit, "plan")
        graph.apply_patch = AsyncMock(wraps=graph.apply_patch)  # type: ignore[method-assign]
        untyped = [TripleIn(subject="t1", predicate="title", object="x")]
        refused = Out.refused(await kit.edit("plan", add_triples=untyped, expected_version=head))
        assert refused["reason"] == "NO_TYPED_ENTITY"
        assert "'add_entities'" in refused["message"]
        graph.apply_patch.assert_not_awaited()
        Out.ok(await kit.edit("plan", add_entities=[TASK], expected_version=head))
        graph.apply_patch.assert_awaited_once()

    async def test_an_untyped_edit_never_creates_a_strict_graph(self) -> None:
        kit = await Setup.strict(Setup.graph())
        refused = Out.refused(await kit.edit("plan", add_triples=[TripleIn(subject="s1", predicate="note", object="x")]))
        assert refused["reason"] == "NO_TYPED_ENTITY"
        assert Out.ok(await kit.describe(graph_id="plan"))["graph"]["exists"] is False

    async def test_a_refusal_carries_the_service_hint(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", ONTOLOGY))
        task = EntityIn(uri="t1", rdf_type="Task", properties=[TripleIn(predicate="titel", object="x")])
        refused = Out.refused(await kit.edit("plan", add_entities=[task], expected_version=await version(kit, "plan")))
        (vocab,) = [g for g in refused["gates"] if g["gate"] == "CLOSED-VOCAB"]
        assert vocab["hints"] == ["<kin://kg/titel> is not a declared property. Did you mean <kin://kg/title>?"]


class TestEnforced:
    async def test_writes_follow_the_ontology_and_the_rules(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE]))
        head = await version(kit, "plan")
        undeclared = await kit.edit(
            "plan",
            add_entities=[EntityIn(uri="t1", rdf_type="Task", properties=[TripleIn(predicate="owner", object="bob")])],
            expected_version=head,
        )
        assert Out.refused(undeclared)["family"] == "gate_violation"
        untitled = await kit.edit("plan", add_entities=[EntityIn(uri="t2", rdf_type="Task")], expected_version=head)
        assert any(g["gate"] == "TASK-NEEDS-TITLE" for g in Out.refused(untitled)["gates"])
        assert await version(kit, "plan") == head
        assert Out.ok(await kit.edit("plan", add_entities=[TASK], expected_version=head))["graph_version"] == head + 1

    async def test_schema_is_locked(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", ONTOLOGY))
        assert Out.refused(await kit.schema("plan", classes=[]))["reason"] == "SCHEMA_LOCKED"

    async def test_new_rules_audit_the_stored_data(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", ONTOLOGY))
        head = await version(kit, "plan")
        Out.ok(await kit.edit("plan", add_entities=[EntityIn(uri="t2", rdf_type="Task")], expected_version=head))
        refused = await kit.define_rules("plan", ONTOLOGY, gates=[NEEDS_TITLE])
        assert any(g["gate"] == "TASK-NEEDS-TITLE" for g in Out.refused(refused)["gates"])
        assert await version(kit, "plan") == head + 1


class TestScopes:
    async def test_a_personal_graph_is_invisible_to_another_user(self) -> None:
        alice, bob = GraphTools(Setup.graph("alice")), GraphTools(Setup.graph("bob"))
        Out.ok(await alice.define_rules("plan", ONTOLOGY))
        assert Out.refused(await bob.describe(graph_id="plan"))["family"] == "not_found"
        Out.ok(await bob.define_rules("plan", ONTOLOGY))  # bob's own personal graph, same name

    async def test_organization_rules_are_set_by_an_admin_and_read_by_members(self) -> None:
        carol, bob = GraphTools(admin()), GraphTools(Setup.graph("bob"))
        Out.ok(await carol.define_rules("shared", ONTOLOGY, scope="organization"))
        head = await version(carol, "shared", "organization")
        assert await version(bob, "shared", "organization") == head
        written = await bob.edit("shared", scope="organization", add_entities=[TASK], expected_version=head)
        assert Out.refused(written)["family"] == "permission"
        rules = await bob.define_rules("shared", ONTOLOGY, gates=[NEEDS_TITLE], scope="organization")
        assert Out.refused(rules)["family"] == "permission"
        Out.ok(await carol.edit("shared", scope="organization", add_entities=[TASK], expected_version=head))
