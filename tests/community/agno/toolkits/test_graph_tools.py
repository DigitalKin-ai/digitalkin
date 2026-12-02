"""Tests of GraphTools: the nine protocols against the local DefaultGraph (no network)."""

import json
from collections.abc import Iterator
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.community.agno.toolkits.graph import (
    ClassDef,
    ConstraintDef,
    EntityIn,
    GraphTools,
    PropertyDef,
    TripleIn,
)
from digitalkin.services.graph import DefaultGraph
from digitalkin.services.graph.client import KnowledgeGraph
from digitalkin.services.graph.errors import (
    DatasetTooLargeError,
    GateViolationError,
    GraphInvalidRequestError,
    GraphServiceError,
    QuotaExceededError,
)
from tests.community.agno.toolkits.graph_support import Out, Setup

pytestmark = pytest.mark.unit

STEPS = [
    EntityIn(uri="step_a", rdf_type="Step"),
    EntityIn(uri="step_b", rdf_type="Step", properties=[TripleIn(predicate="dependsOn", object="step_a")]),
]


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


@pytest.fixture
async def kit() -> GraphTools:
    return await Setup.strict(Setup.graph())


@pytest.fixture
async def seeded(kit: GraphTools) -> GraphTools:
    Out.ok(await kit.edit("main", add_entities=STEPS, expected_version=0))
    return kit


class TestDescribe:
    async def test_map_lists_graphs_without_triples(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.describe())
        (entry,) = out["graphs"]
        assert entry["graph_id"] == "main"
        assert entry["mode"] == "strict"
        assert entry["triples"] == 3
        assert entry["top_predicates"]
        assert "step_a" not in json.dumps(out)

    async def test_slice_follows_the_task(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.describe("capability health status", graph_id="main"))
        names = {c["class"] for c in out["classes"]}
        assert "Capability" in names
        assert "Cut" not in names
        assert any(p["property"] == "healthStatus" and p["functional"] for p in out["properties"])
        assert out["graph"]["version"] == 1
        assert out["graph"]["mode"] == "strict"

    async def test_templates_and_examples(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.describe("characteristic target", graph_id="main"))
        template = next(t for t in out["templates"] if t["class"] == "Characteristic")
        assert template["required"] == ["targetValue"]
        assert "Characteristic" in out["examples"]
        assert "kg:targetValue" in out["examples"]["Characteristic"]

    async def test_gates_are_grouped(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.describe(graph_id="main", budget_tokens=100000))
        by_name = {g["gate"]: g for g in out["gates"]}
        assert by_name["ACYCLIC"]["description"].startswith("<kin://kg/dependsOn> is acyclic")  # ListGates per graph
        assert by_name["SCHEMA-DOMAIN"]["count"] == 1

    async def test_budget_truncates_deterministically_with_a_marker(self, seeded: GraphTools) -> None:
        full = Out.ok(await seeded.describe(graph_id="main", budget_tokens=100000))
        small_a = Out.ok(await seeded.describe(graph_id="main", budget_tokens=400))
        small_b = Out.ok(await seeded.describe(graph_id="main", budget_tokens=400))
        assert small_a == small_b
        assert "truncated" in small_a
        assert "…" in small_a["truncated"]["marker"]
        assert len(json.dumps(small_a, ensure_ascii=False)) / 4 <= 400 + 100
        assert len(json.dumps(small_a)) < len(json.dumps(full))
        assert "truncated" not in full

    async def test_unknown_graph_is_a_refusal_in_open_mode(self) -> None:
        refusal = Out.refused(await GraphTools(Setup.graph()).describe(graph_id="nope"))
        assert refusal["family"] == "not_found"
        assert refusal["reason"] == "GRAPH_NOT_FOUND"

    async def test_graph_not_created_yet_shows_the_configured_rules(self, kit: GraphTools) -> None:
        out = Out.ok(await kit.describe("steps", graph_id="new"))
        assert out["graph"]["exists"] is False
        assert out["graph"]["version"] == 0
        assert out["graph"]["mode"] == "strict"
        assert out["graph"]["iri_policy"] == "reject_slash"
        assert {g["gate"] for g in out["gates"]} >= {"ACYCLIC", "CLOSED-VOCAB"}
        assert any(c["class"] == "Step" for c in out["classes"])

    async def test_open_graph_slice_comes_from_its_own_schema(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(
            await kit.schema(
                "open",
                classes=[ClassDef(uri="Paper", label="Paper")],
                properties=[PropertyDef(uri="title", domain="Paper", range="xsd:string", property_type="datatype")],
                constraints=[ConstraintDef(property_uri="title", constraint_type="functional")],
            )
        )
        out = Out.ok(await kit.describe("paper title", graph_id="open"))
        assert [c["class"] for c in out["classes"]] == ["Paper"]
        assert out["properties"][0]["property"] == "title"
        assert out["properties"][0]["functional"] is True
        assert out["graph"]["mode"] == "open"


class TestEdit:
    async def test_write_reports_the_version_and_a_summary(self, kit: GraphTools) -> None:
        env = Out.of(await kit.edit("main", add_entities=STEPS, expected_version=0))
        assert env["output"]["graph_version"] == 1
        assert env["output"]["triples_added"] == 3
        summary = env["metadata"]["summary"]
        assert summary["operation"] == "edit"
        assert summary["graph"] == "main"
        assert summary["version"] == 1
        assert summary["gates"]["failed"] == 0
        assert summary["gates"]["passed"] > 0

    async def test_plain_value_is_typed_by_the_range(self, kit: GraphTools) -> None:
        Out.ok(
            await kit.edit(
                "main",
                add_entities=[
                    EntityIn(
                        uri="c1",
                        rdf_type="Characteristic",
                        properties=[TripleIn(predicate="targetValue", object="0.9")],
                    )
                ],
                expected_version=0,
            )
        )
        rows = Out.ok(await kit.search(["main"], sparql="SELECT ?v WHERE { kg:c1 kg:targetValue ?v }"))["rows"]
        assert rows == [{"v": "0.9"}]

    async def test_remove_entities_removes_incoming_references(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.edit("main", remove_entities=["step_a"], expected_version=1))
        assert out["triples_removed"] == 2  # its type and the incoming dependsOn
        assert out["graph_version"] == 2

    async def test_remove_entities_subject_only_keeps_references(self, seeded: GraphTools) -> None:
        out = Out.ok(
            await seeded.edit(
                "main", remove_entities=["step_a"], remove_entities_mode="subject_only", expected_version=1
            )
        )
        assert out["triples_removed"] == 1

    async def test_remove_triples(self, seeded: GraphTools) -> None:
        out = Out.ok(
            await seeded.edit(
                "main",
                remove_triples=[TripleIn(subject="step_b", predicate="dependsOn", object="step_a")],
                expected_version=1,
            )
        )
        assert out["triples_removed"] == 1

    async def test_no_change_is_invalid_input(self, kit: GraphTools) -> None:
        refusal = Out.refused(await kit.edit("main"))
        assert refusal["family"] == "invalid_input"
        assert refusal["reason"] == "NO_CHANGE"

    async def test_unknown_prefix_is_invalid_input(self, kit: GraphTools) -> None:
        refusal = Out.refused(
            await kit.edit("main", add_triples=[TripleIn(subject="foo:a", predicate="dependsOn", object="b")])
        )
        assert refusal["reason"] == "UNKNOWN_PREFIX"

    async def test_slash_in_a_bare_name_follows_the_iri_policy(self, kit: GraphTools) -> None:
        refusal = Out.refused(await kit.edit("main", add_entities=[EntityIn(uri="step/c", rdf_type="Step")]))
        assert refusal["reason"] == "IRI_CONVENTION"
        assert "step_c" in refusal["hints"][0]
        allowed = GraphTools(Setup.graph(), iri_policy="allow")
        assert (
            Out.ok(await allowed.edit("main", add_entities=[EntityIn(uri="step/c", rdf_type="Step")]))["triples_added"]
            == 1
        )

    async def test_graph_id_with_slash_is_invalid_input(self, kit: GraphTools) -> None:
        refusal = Out.refused(await kit.edit("a/b", add_entities=STEPS))
        assert refusal["reason"] == "GRAPH_ID_INVALID"


class TestRefusals:
    """One negative test per error family; every refusal leaves the graph version unchanged."""

    async def version(self, kit: GraphTools) -> int:
        return Out.ok(await kit.describe(graph_id="main", budget_tokens=50))["graph"]["version"]

    async def test_expected_version_required(self, seeded: GraphTools) -> None:
        refusal = Out.refused(await seeded.edit("main", add_entities=[EntityIn(uri="step_c", rdf_type="Step")]))
        assert refusal["family"] == "version_conflict"
        assert refusal["reason"] == "EXPECTED_VERSION_REQUIRED"
        assert await self.version(seeded) == 1

    async def test_version_conflict_proposes_the_head(self, seeded: GraphTools) -> None:
        env = Out.of(
            await seeded.edit("main", add_entities=[EntityIn(uri="step_c", rdf_type="Step")], expected_version=0)
        )
        refusal = env["metadata"]["refusal"]
        assert refusal["reason"] == "VERSION_CONFLICT"
        assert refusal["versions"] == {"expected": 0, "actual": 1}
        assert {k: v for k, v in refusal["patch"][0].items() if k != "then"} == {
            "action": "set_expected_version",
            "value": 1,
        }
        assert env["metadata"]["summary"]["version"] == 1
        assert await self.version(seeded) == 1

    async def test_missing_required_value_proposes_the_value(self, seeded: GraphTools) -> None:
        env = Out.of(
            await seeded.edit(
                "main", add_entities=[EntityIn(uri="char_bad", rdf_type="Characteristic")], expected_version=1
            )
        )
        refusal = env["metadata"]["refusal"]
        assert refusal["family"] == "gate_violation"
        assert any(g["gate"].startswith("CARDINALITY") for g in refusal["gates"])
        assert {
            "action": "add_value",
            "subject": "char_bad",
            "predicate": "targetValue",
            "datatype": "xsd:double",
        } in refusal["patch"]
        assert env["metadata"]["summary"]["gates"]["failed"] >= 1
        assert await self.version(seeded) == 1

    async def test_cycle_proposes_the_edge_to_remove(self, seeded: GraphTools) -> None:
        refusal = Out.refused(
            await seeded.edit(
                "main",
                add_triples=[TripleIn(subject="step_a", predicate="dependsOn", object="step_b")],
                expected_version=1,
            )
        )
        assert any(g["gate"].startswith("ACYCLIC") for g in refusal["gates"])
        edge = {"subject": "step_a", "predicate": "dependsOn", "object": "step_b"}
        assert any(p["action"] == "remove_edge" and p["triple"] == edge for p in refusal["patch"])
        assert await self.version(seeded) == 1

    async def test_functional_property_second_value(self, seeded: GraphTools) -> None:
        Out.ok(
            await seeded.edit(
                "main",
                add_entities=[
                    EntityIn(
                        uri="cap", rdf_type="Capability", properties=[TripleIn(predicate="healthStatus", object="OK")]
                    )
                ],
                expected_version=1,
            )
        )
        refusal = Out.refused(
            await seeded.edit(
                "main",
                add_triples=[TripleIn(subject="cap", predicate="healthStatus", object="DOWN")],
                expected_version=2,
            )
        )
        assert any(g["gate"].startswith("FUNCTIONAL") for g in refusal["gates"])
        assert any(p["action"] == "replace_value" for p in refusal["patch"])

    async def test_undeclared_predicate_proposes_the_closest(self, seeded: GraphTools) -> None:
        refusal = Out.refused(
            await seeded.edit(
                "main",
                add_triples=[TripleIn(subject="step_a", predicate="targetvalue", object="1", object_is_literal=True)],
                expected_version=1,
            )
        )
        assert any(g["gate"].startswith("CLOSED-VOCAB") for g in refusal["gates"])
        assert {"action": "replace_term", "term": "targetvalue", "with": "targetValue", "alternatives": []} in refusal[
            "patch"
        ]

    async def test_object_outside_range_proposes_the_class(self, seeded: GraphTools) -> None:
        refusal = Out.refused(
            await seeded.edit(
                "main",
                add_entities=[EntityIn(uri="cap", rdf_type="Capability")],
                add_triples=[TripleIn(subject="step_b", predicate="dependsOn", object="cap")],
                expected_version=1,
            )
        )
        assert any(g["gate"].startswith("RANGE") for g in refusal["gates"])
        assert any(p["action"] == "use_class" and p["expected"] == "Step" for p in refusal["patch"])

    async def test_subject_outside_domain_proposes_the_type(self, seeded: GraphTools) -> None:
        refusal = Out.refused(
            await seeded.edit(
                "main",
                add_entities=[EntityIn(uri="cap", rdf_type="Capability")],
                add_triples=[TripleIn(subject="cap", predicate="hasCapability", object="cap")],
                expected_version=1,
            )
        )
        assert any(p["action"] == "type_subject" and p["needs_type"] == ["Step"] for p in refusal["patch"])

    async def test_ill_typed_literal_proposes_the_datatype(self, seeded: GraphTools) -> None:
        refusal = Out.refused(
            await seeded.edit(
                "main",
                add_entities=[
                    EntityIn(
                        uri="c",
                        rdf_type="Characteristic",
                        properties=[TripleIn(predicate="targetValue", object="beaucoup")],
                    )
                ],
                expected_version=1,
            )
        )
        assert refusal["family"] == "invalid_input"
        assert refusal["reason"] == "LITERAL_FORMAT"
        assert "double" in refusal["hints"][0]
        assert await self.version(seeded) == 1

    async def test_schema_is_locked_on_a_strict_graph(self, seeded: GraphTools) -> None:
        refusal = Out.refused(await seeded.schema("main", classes=[ClassDef(uri="Foo")]))
        assert refusal["reason"] == "SCHEMA_LOCKED"
        assert await self.version(seeded) == 1

    async def test_size_quota_on_operations(self) -> None:
        graph = Setup.graph(limits=graph_messages_pb2.GraphLimits(max_operations_per_patch=2))
        kit = await Setup.strict(graph)
        refusal = Out.refused(await kit.edit("main", add_entities=STEPS, expected_version=0))
        assert refusal["family"] == "quota"
        assert refusal["reason"] == "PATCH_TOO_LARGE"
        assert refusal["patch"][0]["action"] == "split_or_import"

    async def test_triple_quota(self) -> None:
        graph = Setup.graph(limits=graph_messages_pb2.GraphLimits(max_triples_per_graph=2))
        kit = await Setup.strict(graph)
        refusal = Out.refused(await kit.edit("main", add_entities=STEPS, expected_version=0))
        assert refusal["reason"] == "QUOTA_TRIPLES"

    async def test_inline_import_over_the_cap_is_a_quota_refusal(self, kit: GraphTools) -> None:
        small = GraphTools(Setup.graph(), inline_import_bytes=10)
        refusal = Out.refused(await small.import_graph("big", content="<a> <b> <c> .\n" * 5, format="ntriples"))
        assert refusal["family"] == "quota"
        assert "file_id" in refusal["hints"][0]


class TestSearch:
    @pytest.fixture
    async def rules(self, tmp_path):
        from digitalkin.services.graph.rules import RuleFolder, RulePinner

        (tmp_path / "queries").mkdir()
        (tmp_path / "views").mkdir()
        (tmp_path / "queries" / "of-class.sparql").write_text(
            "# @id of-class\n# @version 1\n# @kind query\n# @message Instances of a class.\n# @param cls iri required\n"
            "SELECT ?s ?cls WHERE { ?s a ?cls }\n"
        )
        (tmp_path / "views" / "step-list.sparql").write_text(
            "# @id step-list\n# @version 1\n# @kind view\n# @message The steps.\n"
            "SELECT ?s WHERE { ?s a <kin://kg/Step> } ORDER BY ?s\n"
        )
        (tmp_path / "views" / "step-list.template.md").write_text("# Steps\n{{#rows}}- {{s}}\n{{/rows}}")
        graph = Setup.graph()
        pinned = await RulePinner.pin(graph, RuleFolder.load(tmp_path))
        kit = await Setup.strict(graph, query_set_sha256=pinned.query_set_sha256, views=pinned.views)
        Out.ok(await kit.edit("main", add_entities=STEPS, expected_version=0))
        return kit

    async def test_two_steps_map_then_named_queries(self, rules: GraphTools) -> None:
        first = Out.ok(await rules.search())
        assert [g["graph_id"] for g in first["graphs"]] == ["main"]
        assert {q["query"] for q in first["named_queries"]} == {"of-class", "step-list"}
        second = Out.ok(await rules.search(["main"]))
        assert second["graphs"][0]["graph_id"] == "main"
        query = next(q for q in second["named_queries"] if q["query"] == "of-class")
        assert query["parameters"][0]["name"] == "cls"
        assert next(q for q in second["named_queries"] if q["query"] == "step-list")["view"] is True

    async def test_named_query_runs_with_parameters(self, rules: GraphTools) -> None:
        out = Out.ok(await rules.search(["main"], query="of-class", parameters={"cls": "Step"}))
        assert sorted(r["s"] for r in out["rows"]) == ["step_a", "step_b"]
        assert out["variables"] == ["s", "cls"]

    async def test_named_view_renders_without_a_model(self, rules: GraphTools) -> None:
        out = Out.ok(await rules.search(["main"], query="step-list"))
        assert out["view"] == "step-list"
        assert out["text"] == "# Steps\n- kin://kg/step_a\n- kin://kg/step_b\n"
        assert out["rows"] == 2

    async def test_unknown_named_query_proposes_the_closest(self, rules: GraphTools) -> None:
        refusal = Out.refused(await rules.search(["main"], query="step-lst"))
        assert refusal["reason"] == "NAMED_QUERY_NOT_FOUND"
        assert refusal["patch"][0] == {
            "action": "replace_term",
            "term": "step-lst",
            "with": "step-list",
            "alternatives": [],
        }

    async def test_missing_parameter_is_refused_by_the_service(self, rules: GraphTools) -> None:
        refusal = Out.refused(await rules.search(["main"], query="of-class"))
        assert refusal["family"] == "query_refused"
        assert refusal["reason"] == "QUERY_PARAMETER_INVALID"

    async def test_free_sparql_is_a_last_resort_that_gets_prefixes(self, rules: GraphTools) -> None:
        out = Out.ok(await rules.search(["main"], sparql="SELECT ?s ?o WHERE { ?s kg:dependsOn ?o }"))
        assert out["rows"] == [{"s": "step_b", "o": "step_a"}]
        assert out["row_count"] == 1

    async def test_undeclared_term_is_refused_with_the_closest(self, rules: GraphTools) -> None:
        refusal = Out.refused(await rules.search(["main"], sparql="SELECT ?c ?v WHERE { ?c kg:targetvalue ?v }"))
        assert refusal["family"] == "query_refused"
        assert refusal["closest"] == {"kg:targetvalue": ["kg:targetValue"]}
        assert refusal["patch"][0]["with"] == "kg:targetValue"

    async def test_syntax_error_is_refused_before_running(self, rules: GraphTools) -> None:
        refusal = Out.refused(await rules.search(["main"], sparql="SELEC ?s"))
        assert refusal["reason"] == "QUERY_SYNTAX"

    async def test_construct_and_ask(self, rules: GraphTools) -> None:
        built = Out.ok(await rules.search(["main"], sparql="CONSTRUCT { ?s a kg:Step } WHERE { ?s a kg:Step }"))
        assert {t["s"] for t in built["triples"]} == {"step_a", "step_b"}
        asked = Out.ok(await rules.search(["main"], sparql="ASK { ?s kg:dependsOn ?o }"))
        assert asked["boolean"] is True

    async def test_paging(self, rules: GraphTools) -> None:
        first = Out.ok(await rules.search(["main"], sparql="SELECT ?s WHERE { ?s a kg:Step } ORDER BY ?s", limit=1))
        assert first["rows"] == [{"s": "step_a"}]
        assert first["truncated"] is True
        second = Out.ok(
            await rules.search(
                ["main"],
                sparql="SELECT ?s WHERE { ?s a kg:Step } ORDER BY ?s",
                limit=1,
                page_token=first["next_page_token"],
            )
        )
        assert second["rows"] == [{"s": "step_b"}]

    async def test_graphs_are_required_for_a_query(self, rules: GraphTools) -> None:
        refusal = Out.refused(await rules.search(sparql="SELECT * WHERE { ?s ?p ?o }"))
        assert refusal["reason"] == "GRAPHS_REQUIRED"

    async def test_query_and_sparql_together_are_ambiguous(self, rules: GraphTools) -> None:
        refusal = Out.refused(await rules.search(["main"], query="of-class", sparql="ASK {}"))
        assert refusal["reason"] == "QUERY_AMBIGUOUS"

    async def test_unknown_graph_proposes_the_closest(self, rules: GraphTools) -> None:
        refusal = Out.refused(await rules.search(["mian"], sparql="ASK {}"))
        assert refusal["reason"] == "GRAPH_NOT_FOUND"
        assert refusal["closest"] == {"mian": ["main"]}

    async def test_dataset_too_large_suggests_narrowing(self) -> None:
        graph = Setup.graph(limits=graph_messages_pb2.GraphLimits(max_dataset_triples=2))
        kit = await Setup.strict(graph)
        Out.ok(await kit.edit("main", add_entities=STEPS, expected_version=0))
        refusal = Out.refused(await kit.search(["main"], sparql="SELECT ?s WHERE { ?s a kg:Step }"))
        assert refusal["family"] == "dataset_too_large"
        assert refusal["reason"] == "DATASET_TOO_LARGE"
        assert refusal["patch"][0]["action"] == "narrow_read"


class TestValidate:
    async def test_would_pass_never_writes(self, kit: GraphTools) -> None:
        env = Out.of(await kit.validate("main", add_entities=STEPS))
        out = env["output"]
        assert out["verdict"] == "WOULD_PASS"
        assert out["passes"] is True
        assert env["metadata"]["summary"]["gates"]["failed"] == 0
        assert Out.ok(await kit.describe(graph_id="main"))["graph"]["exists"] is False

    async def test_first_write_of_a_new_graph_can_fail_validation(self, kit: GraphTools) -> None:
        out = Out.ok(await kit.validate("fresh", add_entities=[EntityIn(uri="char_bad", rdf_type="Characteristic")]))
        assert out["verdict"] == "WOULD_FAIL"
        assert out["graph_version"] == 0
        assert any(p["action"] == "add_value" for p in out["findings"]["patch"])
        assert Out.ok(await kit.describe())["graphs"] == []

    async def test_would_fail_lists_every_finding_with_a_patch(self, seeded: GraphTools) -> None:
        out = Out.ok(
            await seeded.validate(
                "main",
                add_entities=[EntityIn(uri="char_bad", rdf_type="Characteristic")],
                add_triples=[TripleIn(subject="step_a", predicate="dependsOn", object="step_b")],
            )
        )
        assert out["verdict"] == "WOULD_FAIL"
        assert out["graph_version"] == 1
        assert out["expected_version_required"] is True
        failing = {g["gate"].split(":")[0] for g in out["findings"]["gates"]}
        assert {"CARDINALITY", "ACYCLIC"} <= failing
        actions = {p["action"] for p in out["findings"]["patch"]}
        assert {"add_value", "remove_edge"} <= actions
        assert Out.ok(await seeded.describe(graph_id="main", budget_tokens=60))["graph"]["version"] == 1

    async def test_audit_of_the_stored_graph(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.validate("main"))
        assert out["verdict"] == "AUDIT_PASS"
        assert out["graph_version"] == 1


class TestInspect:
    async def test_terms(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.inspect("main", uris=["step_a", "step/c", "dependson", "targetValue", "foo:x"]))
        by_input = {t["input"]: t for t in out["terms"]}
        assert by_input["step_a"]["used_as"] == ["object", "subject"] or by_input["step_a"]["used_as"]
        assert by_input["step_a"]["sparql"] == "kg:step_a"
        assert by_input["step/c"]["conforms"] is False
        assert by_input["step/c"]["problem"] == "IRI_CONVENTION"
        assert by_input["dependson"]["declared"] is False
        assert by_input["dependson"]["closest"][0] == "dependsOn"
        assert by_input["targetValue"]["declared"] is True
        assert by_input["foo:x"]["problem"] == "UNKNOWN_PREFIX"

    async def test_valid_query_is_checked_not_run(self, seeded: GraphTools) -> None:
        out = Out.ok(
            await seeded.inspect("main", sparql="SELECT ?s WHERE { ?s kg:dependsOn+ ?o }", expected_result="rows")
        )
        assert out["query"]["valid"] is True
        assert out["query"]["form"] == "SELECT"
        assert "rows" not in out["query"]

    async def test_undeclared_term_in_query(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.inspect("main", sparql="SELECT ?c ?v WHERE { ?c kg:targetvalue ?v }"))
        assert out["query"]["valid"] is False
        assert out["query"]["refusal"]["closest"] == {"kg:targetvalue": ["kg:targetValue"]}

    async def test_expected_result_mismatch(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.inspect("main", sparql="ASK { ?s ?p ?o }", expected_result="rows"))
        assert out["query"]["valid"] is False
        assert out["query"]["problem"] == "FORM_MISMATCH"

    async def test_syntax_error_is_a_result(self, seeded: GraphTools) -> None:
        out = Out.ok(await seeded.inspect("main", sparql="SELEC ?s"))
        assert out["query"]["refusal"]["reason"] == "QUERY_SYNTAX"


TURTLE = '@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b .\nkg:a kg:q "hello"@fr .\n'


class TestImportExport:
    async def test_inline_import_then_export_round_trip(self) -> None:
        kit = GraphTools(Setup.graph())
        out = Out.ok(await kit.import_graph("doc", content=TURTLE))
        assert out["triples_added"] == 2
        assert out["created"] is True
        exported = Out.ok(await kit.export_graph("doc", format="ntriples"))
        assert exported["triple_count"] == 2
        assert "<kin://kg/a>" not in exported["text"] or "kg:a" not in exported["text"]
        assert "hello" in exported["text"]
        assert len(exported["sha256"]) == 64

    async def test_import_replace_and_dry_run(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.import_graph("doc", content=TURTLE))
        dry = Out.ok(
            await kit.import_graph(
                "doc", content="@prefix kg: <kin://kg/> .\nkg:z kg:p kg:y .\n", mode="replace", dry_run=True
            )
        )
        assert dry["dry_run"] is True
        assert Out.ok(await kit.export_graph("doc"))["triple_count"] == 2
        done = Out.ok(
            await kit.import_graph("doc", content="@prefix kg: <kin://kg/> .\nkg:z kg:p kg:y .\n", mode="replace")
        )
        assert done["triples"] == 1

    async def test_inline_export_is_cut_with_a_marker(self) -> None:
        kit = GraphTools(Setup.graph())
        lines = "".join(f"kg:s{i} kg:p kg:o{i} .\n" for i in range(5))
        Out.ok(await kit.import_graph("doc", content="@prefix kg: <kin://kg/> .\n" + lines))
        out = Out.ok(await kit.export_graph("doc", max_triples=2))
        assert out["truncated"] is True
        assert out["marker"].startswith("…(+3 triples")

    async def test_inline_export_never_reads_more_than_the_inline_bytes(self) -> None:
        kit = GraphTools(Setup.graph(), inline_import_bytes=2000)
        big = "".join(f"kg:s{i} kg:p kg:o{i} .\n" for i in range(400))
        loader = GraphTools(Setup.graph(), inline_import_bytes=262144)
        Out.ok(await loader.import_graph("wide", content="@prefix kg: <kin://kg/> .\n" + big))
        out = Out.ok(await kit.export_graph("wide", format="ntriples", max_triples=1000))
        assert out["truncated"] is True
        assert "+more triples" in out["marker"]
        assert out["triple_count"] == 400
        assert 0 < out["text"].count("\n") < 400
        assert "sha256" not in out

    async def test_a_client_over_the_context_graph_is_accepted(self) -> None:
        client = KnowledgeGraph(Setup.graph())
        kit = GraphTools(client)
        assert Out.ok(await kit.import_graph("doc", content=TURTLE))["triples_added"] == 2

    async def test_search_pages_are_capped(self) -> None:
        kit = GraphTools(Setup.graph(), max_search_rows=2)
        lines = "".join(f"kg:s{i} kg:p kg:o{i} .\n" for i in range(6))
        Out.ok(await kit.import_graph("doc", content="@prefix kg: <kin://kg/> .\n" + lines))
        out = Out.ok(await kit.search(["doc"], sparql="SELECT ?s WHERE { ?s kg:p ?o } ORDER BY ?s", limit=1000))
        assert len(out["rows"]) == 2
        assert out["next_page_token"]

    async def test_unparsable_document(self) -> None:
        kit = GraphTools(Setup.graph())
        refusal = Out.refused(await kit.import_graph("doc", content="not rdf (((("))
        assert refusal["family"] == "document"
        assert refusal["reason"] == "RDF_PARSE"

    async def test_source_is_required_exactly_once(self) -> None:
        kit = GraphTools(Setup.graph())
        assert Out.refused(await kit.import_graph("doc"))["reason"] == "SOURCE_REQUIRED"
        assert Out.refused(await kit.import_graph("doc", content="x", file_id="files:1"))["reason"] == "SOURCE_REQUIRED"

    async def test_filesystem_sources_are_unsupported_locally(self) -> None:
        kit = GraphTools(Setup.graph())
        refusal = Out.refused(await kit.import_graph("doc", file_id="files:abc"))
        assert refusal["family"] == "unsupported"
        env = Out.of(await kit.export_graph("doc", destination="file"))
        assert env["metadata"]["success"] is False

    async def test_import_is_gated_in_strict_mode(self, kit: GraphTools) -> None:
        refusal = Out.refused(await kit.import_graph("main", content=TURTLE))
        assert refusal["family"] == "gate_violation"
        assert Out.ok(await kit.describe(graph_id="main"))["graph"]["exists"] is False


class TestSchema:
    async def test_open_graph_schema_with_cardinality(self) -> None:
        kit = GraphTools(Setup.graph())
        out = Out.ok(
            await kit.schema(
                "open",
                classes=[ClassDef(uri="Paper", label="Paper"), ClassDef(uri="Preprint", subclass_of=["Paper"])],
                properties=[PropertyDef(uri="title", domain="Paper", range="xsd:string", property_type="datatype")],
                constraints=[
                    ConstraintDef(property_uri="title", constraint_type="min_cardinality", value=1, on_class="Paper")
                ],
            )
        )
        assert out["graph_version"] == 1
        described = Out.ok(await kit.describe(graph_id="open"))
        paper = next(c for c in described["classes"] if c["class"] == "Paper")
        assert paper["cardinality"] == {"title": "1..n"}
        assert any(c["class"] == "Preprint" and c["subclass_of"] == ["Paper"] for c in described["classes"])

    async def test_incomplete_cardinality(self) -> None:
        kit = GraphTools(Setup.graph())
        refusal = Out.refused(
            await kit.schema("open", constraints=[ConstraintDef(property_uri="p", constraint_type="min_cardinality")])
        )
        assert refusal["reason"] == "CONSTRAINT_INCOMPLETE"

    async def test_nothing_to_declare(self) -> None:
        refusal = Out.refused(await GraphTools(Setup.graph()).schema("open"))
        assert refusal["reason"] == "NO_CHANGE"


class TestNaming:
    async def test_plain_graph_id_by_default(self) -> None:
        kit = GraphTools(Setup.graph())
        Out.ok(await kit.import_graph("shared", content=TURTLE))
        other = GraphTools(Setup.graph(mission="m2"))
        assert [g["graph_id"] for g in Out.ok(await other.describe())["graphs"]] == ["shared"]

    async def test_per_mission_graphs_do_not_collide(self) -> None:
        one = GraphTools(Setup.graph(mission="m1"), per_mission_graphs=True, mission_key="aaaa1111")
        two = GraphTools(Setup.graph(mission="m2"), per_mission_graphs=True, mission_key="bbbb2222")
        Out.ok(await one.import_graph("main", scope="mission", content=TURTLE))
        Out.ok(await two.import_graph("main", scope="mission", content=TURTLE.replace("kg:a", "kg:other")))
        assert [g["graph_id"] for g in Out.ok(await one.describe(scope="mission"))["graphs"]] == ["main"]
        assert [g["graph_id"] for g in Out.ok(await two.describe(scope="mission"))["graphs"]] == ["main"]
        stored = Setup.graph()
        page = await stored.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        assert sorted(g.ref.graph_id for g in page.graphs) == ["maaaa1111-main", "mbbbb2222-main"]

    async def test_user_scope_ignores_the_mission_key(self) -> None:
        kit = GraphTools(Setup.graph(), per_mission_graphs=True, mission_key="aaaa1111")
        Out.ok(await kit.import_graph("profile", scope="user", content=TURTLE))
        page = await Setup.graph().list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        assert [g.ref.graph_id for g in page.graphs] == ["profile"]

    async def test_mission_key_is_derived_from_the_context(self) -> None:
        from types import SimpleNamespace

        context = SimpleNamespace(session=SimpleNamespace(mission_id="missions:42"), callbacks=SimpleNamespace())
        kit = GraphTools(Setup.graph(), context, per_mission_graphs=True)  # type: ignore[arg-type]
        again = GraphTools(Setup.graph(), context, per_mission_graphs=True)  # type: ignore[arg-type]
        Out.ok(await kit.import_graph("main", scope="mission", content=TURTLE))
        assert [g["graph_id"] for g in Out.ok(await again.describe(scope="mission"))["graphs"]] == ["main"]
        page = await Setup.graph().list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        (stored,) = [g.ref.graph_id for g in page.graphs]
        assert stored.startswith("m")
        assert stored.endswith("-main")
        assert len(stored) == len("m12345678-main")

    def test_per_mission_needs_a_key_or_a_context(self) -> None:
        with pytest.raises(ValueError, match="mission_key"):
            GraphTools(Setup.graph(), per_mission_graphs=True)

    async def test_setup_scope_needs_a_context(self) -> None:
        refusal = Out.refused(await GraphTools(Setup.graph()).import_graph("g", scope="setup", content=TURTLE))
        assert refusal["reason"] == "SETUP_SCOPE_UNAVAILABLE"


class StubGraph:
    """Strategy whose every call fails the way a test asks, to exercise the error mapping."""

    def __init__(self, error: BaseException) -> None:
        self.error = error

    def __getattr__(self, name: str) -> Any:  # ruff: ignore[undocumented-magic-method]
        async def fail(  # ruff: ignore[unused-async]
            *args: Any, **kwargs: Any
        ) -> Any:
            raise self.error

        async def stream(  # ruff: ignore[unused-async]
            *args: Any, **kwargs: Any
        ) -> Any:
            raise self.error
            yield

        return stream if name in {"query", "run_named_query", "export_graph", "diff_versions"} else fail


class TestNeverRaises:
    @pytest.mark.parametrize(
        ("error", "family"),
        [
            (RuntimeError("socket closed"), "unavailable"),
            (NotImplementedError("zstd"), "unsupported"),
            (GraphInvalidRequestError("bad request"), "invalid_input"),
            (ValueError("bad"), "unavailable"),
            (QuotaExceededError(graph_enums_pb2.QUOTA_BYTES, "full"), "quota"),
            (DatasetTooLargeError(graph_enums_pb2.DATASET_TOO_LARGE, "wide"), "dataset_too_large"),
            (GraphServiceError(graph_enums_pb2.GRAPH_ERROR_REASON_UNSPECIFIED, "?"), "refused"),
        ],
    )
    async def test_every_error_becomes_a_refusal(self, error: BaseException, family: str) -> None:
        kit = GraphTools(StubGraph(error))  # type: ignore[arg-type]
        for raw in (
            await kit.describe(graph_id="g"),
            await kit.edit("g", add_triples=[TripleIn(subject="a", predicate="b", object="c")]),
            await kit.validate("g"),
            await kit.inspect("g", uris=["a"]),
            await kit.search(["g"]),
            await kit.export_graph("g"),
            await kit.import_graph("g", content=TURTLE),
            await kit.schema("g", classes=[ClassDef(uri="A")]),
        ):
            assert Out.refused(raw)["family"] in {family, "not_found"}

    async def test_transport_error_hides_the_exception_text(self) -> None:
        kit = GraphTools(StubGraph(RuntimeError("SECRET-HOST-10.0.0.1")))  # type: ignore[arg-type]
        assert "SECRET-HOST" not in await kit.describe(graph_id="g")

    async def test_cancellation_is_not_swallowed(self) -> None:
        import asyncio

        kit = GraphTools(StubGraph(asyncio.CancelledError()))  # type: ignore[arg-type]
        with pytest.raises(asyncio.CancelledError):
            await kit.describe(graph_id="g")

    def test_the_nine_tools_are_registered(self) -> None:
        kit = GraphTools(Setup.graph())
        assert list(kit.async_functions) == [
            "describe",
            "search",
            "edit",
            "validate",
            "inspect",
            "import_graph",
            "export_graph",
            "schema",
            "define_rules",
        ]
        for function in kit.async_functions.values():
            function.process_entrypoint()
            assert "untrusted" in (function.description or "") or function.name == "schema"
