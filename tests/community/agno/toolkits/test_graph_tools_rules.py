"""define_rules: an LLM-written ontology and SPARQL rules make a graph strict, then every write is checked."""

from collections.abc import Iterator
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, TripleIn
from tests.community.agno.toolkits.graph_support import Look, Out, Recorder, Refusals, Setup, Telos

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_community, pytest.mark.timeout(60)]


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


class Plan:
    """A two-class ontology written as an agent would (no prefix lines) and one custom rule."""

    ONTOLOGY: ClassVar[str] = """
kg:Project a owl:Class .
kg:Task a owl:Class .
kg:hasTask a owl:ObjectProperty ; rdfs:domain kg:Project ; rdfs:range kg:Task .
kg:title a owl:DatatypeProperty , owl:FunctionalProperty ; rdfs:domain kg:Task ; rdfs:range xsd:string .
"""
    NEEDS_TITLE: ClassVar[dict[str, str]] = {
        "gate_id": "TASK-NEEDS-TITLE",
        "sparql": "SELECT ?focus WHERE { ?focus a kg:Task FILTER NOT EXISTS { ?focus kg:title ?t } }",
        "description": "every task has a title",
    }
    ONTOLOGY_SHA: ClassVar[str] = "44309d65535bb7549df41f6a223edeac10c21660f9171264dbad30ad4489a384"
    GATE_SET_SHA: ClassVar[str] = "bc6f5a0799c05ebc60c92b8c51b1609149387979936a2ba297104ca8834054c8"
    BUILTINS: ClassVar[list[str]] = [
        "CLOSED-VOCAB",
        "SCHEMA-FROZEN",
        "NON-EMPTY",
        "SCHEMA-DOMAIN",
        "RANGE",
        "CARDINALITY",
        "FUNCTIONAL",
        "IRI-NO-SLASH",
    ]
    NOTE: ClassVar[str] = (
        "the graph starts empty: its first edit adds an entity typed with a declared class (NON-EMPTY)"
    )

    @staticmethod
    def task(uri: str = "t1", title: str | None = "Write") -> EntityIn:
        """A task, titled unless ``title`` is ``None``.

        Args:
            uri: Its name.
            title: Its title.

        Returns:
            The entity.
        """
        props = [TripleIn(predicate="title", object=title)] if title is not None else []
        return EntityIn(uri=uri, rdf_type="Task", properties=props)

    @staticmethod
    def defined(version: int, *, gates: bool = True, created: bool = True, **extra: Any) -> dict[str, Any]:
        """The output of a define_rules that wrote.

        Args:
            version: The graph version after it.
            gates: A gate set is bound.
            created: The call created the graph.
            **extra: Other keys.

        Returns:
            The output.
        """
        out: dict[str, Any] = {"passes": True, "dry_run": False, "ontology_sha256": Plan.ONTOLOGY_SHA}
        if gates:
            out["gate_set_sha256"] = Plan.GATE_SET_SHA
        return {
            **out,
            "graph_version": version,
            "created": created,
            "unchanged": False,
            "builtins": Plan.BUILTINS,
            "problems": [],
            **extra,
        }


@pytest.mark.contract
class TestDefine:
    async def test_it_creates_a_strict_graph_enforcing_the_rules_and_the_builtins(self) -> None:
        kit = GraphTools(Setup.graph())
        env = Out.of(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE]))
        assert env == {
            "output": Plan.defined(1, note=Plan.NOTE),
            "metadata": {
                "success": True,
                "tool": "define_rules",
                "summary": {"operation": "define_rules", "graph": "plan", "scope": "user", "version": 1},
            },
        }
        described = Out.ok(await kit.describe(graph_id="plan", budget_tokens=100_000))
        assert {k: described["graph"][k] for k in ("scope", "exists", "version", "triples", "mode", "last_gates")} == {
            "scope": "user",
            "exists": True,
            "version": 1,
            "triples": 0,
            "mode": "strict",
            "last_gates": {"passed": 0, "failed": 0},
        }
        assert described["gates"] == Telos.gates(
            *sorted(n for n in Telos.GATE_TEXT if n != "ACYCLIC"), custom={"TASK-NEEDS-TITLE": "every task has a title"}
        )
        assert described["classes"] == [{"class": "Project"}, {"class": "Task"}]

    async def test_the_same_rules_again_change_nothing(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE]))
        again = Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE]))
        assert again == {**Plan.defined(1, created=False), "unchanged": True}
        assert await Look.head(kit, "plan") == (1, 0)

    async def test_new_rules_on_an_empty_strict_graph_write_a_version(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY))
        env = Out.of(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE]))
        assert env["output"] == Plan.defined(2, created=False)
        assert env["metadata"]["summary"] == {
            "operation": "define_rules",
            "graph": "plan",
            "scope": "user",
            "version": 2,
            "shard": "local",
            "gates": {"passed": 8, "failed": 0},
        }


@pytest.mark.validation
class TestDefineInputs:
    """Rules that cannot be pinned are refused with every problem placed in the text; nothing is created."""

    async def test_turtle_that_does_not_parse(self) -> None:
        kit = GraphTools(Setup.graph())
        raw = await kit.define_rules("plan", "kg:Task a owl:Class .\nkg:Step a owl:Class\nkg:x a owl:Class .")
        assert Out.refused(raw) == Refusals.local(
            "ontology",
            "RULES_INVALID",
            "1 problem(s) in the rules; nothing was pinned or bound",
            [
                (
                    "ontology 3:1: A dot is expected at the end of statements | ▶kg:x a owl:Class . | fix: end every "
                    "statement with ' .' (the statement before this line lacks it)"
                )
            ],
        )
        assert Out.summary(raw) == {"operation": "define_rules", "graph": "plan", "scope": "user"}

    async def test_a_nondeterministic_rule(self) -> None:
        kit = GraphTools(Setup.graph())
        rand = {"gate_id": "r", "sparql": "ASK { FILTER(RAND() < 0.5) }", "pass_when": "ask_true", "description": "x"}
        assert Out.refused(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[rand])) == Refusals.local(
            "gates",
            "RULES_INVALID",
            "1 problem(s) in the rules; nothing was pinned or bound",
            [
                (
                    "gates[0] R: gate uses functions outside the function matrix: RAND: not reproducible (its value "
                    "differs between runs) | fix: use deterministic SPARQL 1.1 functions only (no RAND, UUID, STRUUID, "
                    "BNODE)"
                )
            ],
        )
        assert Out.ok(await kit.describe())["graphs"] == []

    async def test_a_malformed_rule(self) -> None:
        kit = GraphTools(Setup.graph())
        assert Out.refused(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[{"gate_id": "x"}])) == Refusals.local(
            "gates",
            "CHANGE_MALFORMED",
            "'gates.0.sparql' is malformed: Field required",
            ["send gates as [{gate_id, sparql, pass_when, description}]"],
        )

    async def test_an_open_graph_gets_the_migration_path(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.import_graph("notes", content="@prefix kg: <kin://kg/> . kg:a kg:p kg:b ."))
        assert Out.refused(await kit.define_rules("notes", Plan.ONTOLOGY)) == Refusals.local(
            "graph",
            "RULES_INVALID",
            "1 problem(s) in the rules; nothing was pinned or bound",
            [
                (
                    "graph: graph notes is open: rules bind to a strict graph only | fix: call define_rules with a new "
                    "graph_id, then export_graph this graph and import_graph it into the new one: every triple is "
                    "checked against the rules"
                )
            ],
        )
        assert await Look.head(kit, "notes") == (1, 1)


@pytest.mark.lifecycle
class TestDryRun:
    """A dry run reports what a definition would do and never pins, binds or writes."""

    async def test_every_problem_is_placed_in_the_agent_text(self) -> None:
        kit = GraphTools(Setup.graph())
        typo = {**Plan.NEEDS_TITLE, "sparql": Plan.NEEDS_TITLE["sparql"].replace("kg:title", "kg:titel")}
        unclosed = {"gate_id": "OPEN", "sparql": "SELECT ?x WHERE { ?x a kg:Task ", "description": "x"}
        asked = {"gate_id": "FORM", "sparql": "ASK { ?x a kg:Task }", "description": "x"}
        onto = Plan.ONTOLOGY + "kg:x owl:equivalentClass kg:Task .\n"
        out = Out.ok(await kit.define_rules("plan", onto, gates=[typo, unclosed, asked], dry_run=True))
        assert out == {
            "passes": False,
            "dry_run": True,
            "created": False,
            "unchanged": False,
            "builtins": [],
            "problems": [
                {
                    "where": "ontology",
                    "line": 6,
                    "excerpt": "kg:x owl:equivalentClass kg:Task .",
                    "problem": "predicate <http://www.w3.org/2002/07/owl#equivalentClass> is outside the strict profile",
                    "fix": (
                        "keep to the strict profile: owl:Class, owl:ObjectProperty / owl:DatatypeProperty, "
                        "rdfs:subClassOf, rdfs:subPropertyOf, rdfs:domain, rdfs:range, owl:inverseOf, "
                        "owl:FunctionalProperty, cardinality restrictions (owl:Restriction + owl:onProperty + "
                        "owl:min/max/cardinality) and kg:AcyclicProperty"
                    ),
                },
                {
                    "where": "gates[0] TASK-NEEDS-TITLE",
                    "line": 1,
                    "excerpt": "SELECT ?focus WHERE { ?focus a kg:Task FILTER NOT EXISTS { ?focus kg:titel ?t } }",
                    "problem": "kg:titel is not declared in the ontology",
                    "fix": "use kg:title",
                },
                {
                    "where": "gates[1] OPEN",
                    "line": 1,
                    "column": 32,
                    "excerpt": "SELECT ?x WHERE { ?x a kg:Task ▶",
                    "problem": "invalid SPARQL",
                    "fix": "check braces, dots and terms here (prefixes kg, rdf, rdfs, owl, xsd are known)",
                },
                {
                    "where": "gates[2] FORM",
                    "problem": "pass_when empty does not fit an ASK",
                    "fix": "ASK takes ask_true or ask_false; SELECT takes empty (it lists the offending nodes)",
                },
            ],
        }
        assert Out.ok(await kit.describe())["graphs"] == []

    async def test_a_valid_definition_writes_nothing(self) -> None:
        kit = GraphTools(Setup.graph())
        out = Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE], dry_run=True))
        assert out == {
            "passes": True,
            "dry_run": True,
            "created": False,
            "unchanged": False,
            "builtins": Plan.BUILTINS,
            "problems": [],
            "note": Plan.NOTE,
        }
        assert Out.ok(await kit.describe())["graphs"] == []

    async def test_the_audit_shows_the_stored_data_the_new_rules_break(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY))
        Out.ok(await kit.edit("plan", add_entities=[Plan.task("t2", None)], expected_version=1))
        out = Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE], dry_run=True))
        assert out == {
            "passes": False,
            "dry_run": True,
            "ontology_sha256": Plan.ONTOLOGY_SHA,
            "gate_set_sha256": Plan.GATE_SET_SHA,
            "graph_version": 2,
            "created": False,
            "unchanged": False,
            "builtins": Plan.BUILTINS,
            "problems": [],
            "audit": [
                {
                    "gate": "TASK-NEEDS-TITLE",
                    "status": "FAIL",
                    "severity": "BLOCKING",
                    "row_count": 1,
                    "rows": [{"focus": "<kin://kg/t2>"}],
                    "hints": ["TASK-NEEDS-TITLE: every task has a title"],
                }
            ],
        }
        assert await Look.head(kit, "plan") == (2, 1)


@pytest.mark.contract
class TestEnforced:
    """Once defined, the ontology and the rules check every write; the head moves only on a passing write."""

    async def test_an_untyped_edit_of_an_empty_strict_graph_is_refused_before_the_write(self) -> None:
        graph = Setup.graph(engine=Recorder)
        kit = GraphTools(graph)
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY))
        untyped = [TripleIn(subject="t1", predicate="title", object="x")]
        env = Out.of(await kit.edit("plan", add_triples=untyped, expected_version=1))
        assert env["metadata"]["refusal"] == Refusals.local(
            "add_entities",
            "NO_TYPED_ENTITY",
            "the graph is strict and empty: an edit that adds no typed entity is refused (NON-EMPTY)",
            ["add at least one entity in add_entities, its rdf_type a class of the ontology (describe lists them)"],
        )
        assert graph.of(graph_dto_pb2.ApplyPatchRequest) == []
        Out.ok(await kit.edit("plan", add_entities=[Plan.task()], expected_version=1))
        assert [r.expected_version for r in graph.of(graph_dto_pb2.ApplyPatchRequest)] == [1]

    async def test_an_untyped_edit_never_creates_a_strict_graph(self) -> None:
        kit = await Setup.strict(Setup.graph())
        untyped = [TripleIn(subject="s1", predicate="note", object="x")]
        assert Out.refused(await kit.edit("plan", add_triples=untyped))["reason"] == "NO_TYPED_ENTITY"
        assert Out.ok(await kit.describe())["graphs"] == []

    async def test_a_misspelt_property_names_the_declared_one(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY))
        task = EntityIn(uri="t1", rdf_type="Task", properties=[TripleIn(predicate="titel", object="x")])
        env = Out.of(await kit.edit("plan", add_entities=[task], expected_version=1))
        assert env["metadata"]["refusal"] == Refusals.service(
            "gate_violation",
            "GATE_VIOLATION",
            "a blocking gate failed",
            gates=[
                {
                    "gate": "CLOSED-VOCAB",
                    "status": "FAIL",
                    "severity": "BLOCKING",
                    "row_count": 1,
                    "rows": [{"kind": '"predicate"', "term": "<kin://kg/titel>", "focus": "<kin://kg/t1>"}],
                    "hints": ["<kin://kg/titel> is not a declared property. Did you mean <kin://kg/title>?"],
                }
            ],
            patch=[{"action": "replace_term", "term": "titel", "with": "title", "alternatives": []}],
        )
        assert env["metadata"]["summary"]["gates"] == {"passed": 7, "failed": 1}
        assert await Look.head(kit, "plan") == (1, 0)

    async def test_an_undeclared_property_and_a_broken_rule_are_refused_then_a_good_write_passes(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE]))
        owner = EntityIn(
            uri="t1",
            rdf_type="Task",
            properties=[TripleIn(predicate="title", object="Write"), TripleIn(predicate="owner", object="bob")],
        )
        undeclared = Out.refused(await kit.edit("plan", add_entities=[owner], expected_version=1))
        assert ([g["gate"] for g in undeclared["gates"]], undeclared["gates"][0]["hints"], undeclared["patch"]) == (
            ["CLOSED-VOCAB"],
            ["<kin://kg/owner> is not a declared property. Read the ontology for the declared terms."],
            [{"action": "replace_term", "term": "owner", "alternatives": []}],
        )
        untitled = Out.refused(await kit.edit("plan", add_entities=[Plan.task("t2", None)], expected_version=1))
        assert [(g["gate"], g["rows"]) for g in untitled["gates"]] == [
            ("TASK-NEEDS-TITLE", [{"focus": "<kin://kg/t2>"}])
        ]
        assert await Look.head(kit, "plan") == (1, 0)
        written = Out.ok(await kit.edit("plan", add_entities=[Plan.task()], expected_version=1))
        assert (written["graph_version"], written["triples"]) == (2, 2)

    async def test_schema_is_locked(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY))
        assert Out.refused(await kit.schema("plan", classes=[ClassDef(uri="Extra")])) == Refusals.service(
            "gate_violation",
            "SCHEMA_LOCKED",
            "The ontology of this graph is pinned (strict mode); schema cannot change it.",
            hints=[
                "call describe to read the pinned ontology and write data with edit; change the rules with define_rules"
            ],
        )

    async def test_new_rules_the_stored_data_breaks_are_refused(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.define_rules("plan", Plan.ONTOLOGY))
        Out.ok(await kit.edit("plan", add_entities=[Plan.task("t2", None)], expected_version=1))
        env = Out.of(await kit.define_rules("plan", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE]))
        assert env["metadata"]["refusal"] == Refusals.service(
            "gate_violation",
            "GATE_VIOLATION",
            "the graph fails the new rules",
            gates=[
                {
                    "gate": "TASK-NEEDS-TITLE",
                    "status": "FAIL",
                    "severity": "BLOCKING",
                    "row_count": 1,
                    "rows": [{"focus": "<kin://kg/t2>"}],
                    "hints": ["TASK-NEEDS-TITLE: every task has a title"],
                }
            ],
        )
        assert env["metadata"]["summary"] == {
            "operation": "define_rules",
            "graph": "plan",
            "scope": "user",
            "version": 2,
            "gates": {"passed": 7, "failed": 1},
        }
        assert await Look.head(kit, "plan") == (2, 1)


@pytest.mark.security
class TestScopes:
    async def test_a_personal_graph_is_invisible_to_another_user_who_can_use_the_name(self) -> None:
        alice, bob = GraphTools(Setup.graph("alice")), GraphTools(Setup.graph("bob"))
        Out.ok(await alice.define_rules("plan", Plan.ONTOLOGY))
        assert Out.refused(await bob.describe(graph_id="plan")) == Refusals.service(
            "not_found", "GRAPH_NOT_FOUND", "graph plan not found"
        )
        assert Out.ok(await bob.define_rules("plan", Plan.ONTOLOGY))["created"] is True
        Out.ok(await bob.edit("plan", add_entities=[Plan.task()], expected_version=1))
        assert (await Look.head(alice, "plan"), await Look.head(bob, "plan")) == ((1, 0), (2, 2))

    async def test_organization_rules_are_set_by_an_admin_and_only_read_by_members(self) -> None:
        carol = GraphTools(Setup.graph("carol", role=common_enums_pb2.ORG_ADMIN))
        bob = GraphTools(Setup.graph("bob"))
        Out.ok(await carol.define_rules("shared", Plan.ONTOLOGY, scope="organization"))
        assert await Look.head(bob, "shared", "organization") == (1, 0)
        written = await bob.edit("shared", scope="organization", add_entities=[Plan.task()], expected_version=1)
        assert Out.refused(written) == Refusals.service(
            "permission", "ROLE_DENIED", "editing an organization graph takes an admin role or an EDIT entry"
        )
        rules = await bob.define_rules("shared", Plan.ONTOLOGY, gates=[Plan.NEEDS_TITLE], scope="organization")
        assert Out.refused(rules) == Refusals.service(
            "permission", "NOT_RESPONSIBLE", "SET_RULES is reserved to the graph's responsible and the admins"
        )
        assert await Look.head(carol, "shared", "organization") == (1, 0)
        Out.ok(await carol.edit("shared", scope="organization", add_entities=[Plan.task()], expected_version=1))
        assert await Look.head(bob, "shared", "organization") == (2, 2)
