"""A rules folder end to end against DefaultGraph: load, replay the suites, pin, render views, folder-level errors."""

import json
import shutil
import time
from pathlib import Path

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build

from digitalkin.services.graph import GateViolationError
from digitalkin.services.graph.rules import (
    Problem,
    RuleFolder,
    RulePinner,
    SparqlFileError,
    SuiteFailedError,
    ViewRenderer,
    ViewTemplate,
)

FIXTURES = Path(__file__).parent / "fixtures" / "rules_folder"
TL = "http://example.org/telos/"
PREFIX = f"@prefix tl: <{TL}> .\n"
DATA = (
    PREFIX
    + """
tl:alice tl:name "Alice" .
tl:p1 a tl:Playbook ; tl:title "Onboarding" ; tl:section "Ops" ; tl:order 1 ; tl:owner tl:alice .
tl:p2 a tl:Playbook ; tl:title "Escalation" ; tl:section "Ops" ; tl:order 2 .
tl:p3 a tl:Playbook ; tl:title "Pricing" ; tl:section "Sales" ; tl:order 1 ; tl:owner tl:alice .
tl:c1 tl:title "Delegation" ; tl:path "01" ; tl:level 0 ; tl:summary "root concept" .
tl:c1a tl:parent tl:c1 ; tl:title "Choose a delegate" ; tl:path "01.01" ; tl:level 1 .
tl:c1a1 tl:parent tl:c1a ; tl:title "List candidates" ; tl:path "01.01.01" ; tl:level 2 .
tl:c1a2 tl:parent tl:c1a ; tl:title "Check availability" ; tl:path "01.01.02" ; tl:level 2 .
tl:c1b tl:parent tl:c1 ; tl:title "Brief the delegate" ; tl:path "01.02" ; tl:level 1 .
tl:c2 tl:title "Other concept" ; tl:path "02" ; tl:level 0 .
"""
)


class Seed:
    @staticmethod
    def term(t) -> graph_messages_pb2.Term:
        if isinstance(t, ox.NamedNode):
            return graph_messages_pb2.Term(iri=t.value)
        return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=t.value, datatype=t.datatype.value))

    @classmethod
    def ops(cls, ttl: str) -> list[graph_messages_pb2.PatchOperation]:
        return [
            graph_messages_pb2.PatchOperation(
                add=graph_messages_pb2.Triple(
                    subject=cls.term(q.triple.subject),
                    predicate=cls.term(q.triple.predicate),
                    object=cls.term(q.triple.object),
                )
            )
            for q in ox.parse(ttl.encode(), format=ox.RdfFormat.TURTLE)
        ]

    @classmethod
    async def graph(cls, graph, ttl: str = DATA, gate_sha: str = "") -> None:
        extra = {"gate_set_sha256": gate_sha} if gate_sha else {}
        extra["schema_mode"] = graph_enums_pb2.OPEN
        await graph.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("g"), **extra))
        if ttl:
            await graph.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref("g"), patch=graph_messages_pb2.PatchBody(operations=cls.ops(ttl))
                )
            )


class Case:
    @staticmethod
    def line(name: str, expect: str, add: str = "tl:z a tl:Playbook .", **extra: object) -> str:
        return json.dumps({"name": name, "add": PREFIX + add, "expect": expect, **extra}) + "\n"


def dataset() -> graph_dto_pb2.DatasetGraphs:
    return graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))])


class TestLoad:
    def test_fixture_folder_loads(self) -> None:
        folder = RuleFolder.load(FIXTURES)
        assert [g.id for g in folder.gates] == ["TELOS-ORDER-UNIQUE", "TELOS-PLAYBOOK-OWNER", "TELOS-TITLE-LENGTH"]
        assert [q.id for q in folder.queries] == ["playbooks-of-section"]
        assert [v.spec.id for v in folder.views] == ["concept-detail", "playbook-list"]
        assert len(folder.cases) == 3

    @pytest.fixture
    def copy(self, tmp_path) -> Path:
        shutil.copytree(FIXTURES, tmp_path / "rules")
        return tmp_path / "rules"

    def test_missing_folder(self, tmp_path) -> None:
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(tmp_path / "nope")
        assert e.value.problem is Problem.FOLDER_MISSING

    def test_empty_folder(self, tmp_path) -> None:
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(tmp_path)
        assert e.value.problem is Problem.EMPTY_FOLDER

    def test_unexpected_file(self, copy) -> None:
        (copy / "gates" / "notes.txt").write_text("x")
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(copy)
        assert e.value.problem is Problem.UNEXPECTED_FILE
        assert "notes.txt" in str(e.value)

    def test_hidden_files_are_ignored(self, copy) -> None:
        (copy / "gates" / ".DS_Store").write_text("x")
        RuleFolder.load(copy)

    def test_view_without_template(self, copy) -> None:
        (copy / "views" / "playbook-list.template.md").unlink()
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(copy)
        assert e.value.problem is Problem.VIEW_NO_TEMPLATE
        assert "playbook-list.template.md" in e.value.detail

    def test_template_without_view(self, copy) -> None:
        (copy / "views" / "ghost.template.md").write_text("x")
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(copy)
        assert e.value.problem is Problem.TEMPLATE_ORPHAN

    def test_duplicate_ids_across_queries_and_views(self, copy) -> None:
        shutil.copy(copy / "queries" / "playbooks-of-section.sparql", copy / "views" / "dup.sparql")
        (copy / "views" / "dup.sparql").write_text(
            (copy / "views" / "playbook-list.sparql").read_text().replace("playbook-list", "playbooks-of-section")
        )
        (copy / "views" / "playbooks-of-section.template.md").write_text("{{#rows}}{{title}}{{/rows}}")
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(copy)
        assert e.value.problem is Problem.DUPLICATE_ID

    def test_duplicate_gate_id(self, copy) -> None:
        text = (copy / "gates" / "playbook-owner.sparql").read_text()
        (copy / "gates" / "again.sparql").write_text(text)
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(copy)
        assert e.value.problem is Problem.DUPLICATE_ID

    def test_more_than_64_gates(self, copy) -> None:
        text = (copy / "gates" / "playbook-owner.sparql").read_text()
        for i in range(65):
            (copy / "gates" / f"g{i:02}.sparql").write_text(text.replace("TELOS-PLAYBOOK-OWNER", f"G{i}"))
        (copy / "gates" / "playbook-owner.sparql").unlink()
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(copy)
        assert e.value.problem is Problem.TOO_MANY

    def test_wrong_kind_folder_names_the_file(self, copy) -> None:
        shutil.move(copy / "gates" / "playbook-owner.sparql", copy / "queries" / "playbook-owner.sparql")
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(copy)
        assert e.value.problem is Problem.KIND_FOLDER_MISMATCH
        assert "playbook-owner.sparql" in str(e.value)


class TestPinAndReplay:
    async def test_register_replay_and_enforce_end_to_end(self, alice) -> None:
        await Seed.graph(alice, "")
        folder = RuleFolder.load(FIXTURES)
        pinned = await RulePinner.pin(alice, folder, replay_on=Build.ref("g"))
        assert len(pinned.gate_set_sha256) == 64
        assert len(pinned.query_set_sha256) == 64
        listed = await alice.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=pinned.query_set_sha256))
        assert [q.query_id for q in listed.queries] == ["concept-detail", "playbook-list", "playbooks-of-section"]
        gates = await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=pinned.gate_set_sha256))
        scopes = {g.gate_id: g.scope_class for g in gates.gates}
        assert scopes == {
            "TELOS-ORDER-UNIQUE": graph_enums_pb2.GLOBAL,
            "TELOS-PLAYBOOK-OWNER": graph_enums_pb2.LOCAL,
            "TELOS-TITLE-LENGTH": graph_enums_pb2.LOCAL,
        }

    async def test_pinned_gates_refuse_a_write(self, alice) -> None:
        folder = RuleFolder.load(FIXTURES)
        await Seed.graph(alice, "")
        pinned = await RulePinner.pin(alice, folder, replay_on=Build.ref("g"))
        await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(
                ref=Build.ref("bound"), gate_set_sha256=pinned.gate_set_sha256, schema_mode=graph_enums_pb2.OPEN
            )
        )
        bad = PREFIX + 'tl:x a tl:Playbook ; tl:title "No owner" ; tl:section "S" ; tl:order 1 .'
        with pytest.raises(GateViolationError) as e:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref("bound"), patch=graph_messages_pb2.PatchBody(operations=Seed.ops(bad))
                )
            )
        failed = [v.gate_id for v in e.value.gate_report.verdicts if v.status == graph_enums_pb2.FAIL]
        assert failed == ["TELOS-PLAYBOOK-OWNER"]

    async def test_a_failing_suite_blocks_pinning_and_registers_nothing(self, alice, tmp_path) -> None:
        shutil.copytree(FIXTURES, tmp_path / "rules")
        (tmp_path / "rules" / "tests" / "wrong.jsonl").write_text(Case.line("wrongly expected to pass", "pass"))
        await Seed.graph(alice, "")
        before = dict(alice.db.gate_sets), dict(alice.db.query_sets)
        with pytest.raises(SuiteFailedError) as e:
            await RulePinner.pin(alice, RuleFolder.load(tmp_path / "rules"), replay_on=Build.ref("g"))
        assert len(e.value.failures) == 1
        assert 'wrong.jsonl:1 "wrongly expected to pass": expected pass' in e.value.failures[0]
        assert (dict(alice.db.gate_sets), dict(alice.db.query_sets)) == before

    async def test_failing_set_mismatch_is_reported(self, alice, tmp_path) -> None:
        shutil.copytree(FIXTURES, tmp_path / "rules")
        (tmp_path / "rules" / "tests" / "playbook.jsonl").write_text(Case.line("n", "fail", failing=[]))
        await Seed.graph(alice, "")
        with pytest.raises(SuiteFailedError, match=r"expected failing gates \[\], got \['TELOS-PLAYBOOK-OWNER'\]"):
            await RulePinner.pin(alice, RuleFolder.load(tmp_path / "rules"), replay_on=Build.ref("g"))

    async def test_audit_case(self, alice, tmp_path) -> None:
        shutil.copytree(FIXTURES, tmp_path / "rules")
        (tmp_path / "rules" / "tests" / "playbook.jsonl").write_text(
            '{"name": "audit", "audit": true, "expect": "fail", "failing": ["TELOS-PLAYBOOK-OWNER"]}\n'
        )
        await Seed.graph(alice)  # DATA holds p2 without an owner
        await RulePinner.pin(alice, RuleFolder.load(tmp_path / "rules"), replay_on=Build.ref("g"))

    async def test_more_than_ten_gates_are_replayed_in_chunks(self, alice, tmp_path) -> None:
        shutil.copytree(FIXTURES, tmp_path / "rules")
        text = (tmp_path / "rules" / "gates" / "playbook-owner.sparql").read_text()
        for i in range(12):
            (tmp_path / "rules" / "gates" / f"extra{i:02}.sparql").write_text(
                text.replace("TELOS-PLAYBOOK-OWNER", f"EXTRA-{i}")
            )
        (tmp_path / "rules" / "tests" / "playbook.jsonl").write_text(Case.line("n", "fail"))
        await Seed.graph(alice, "")
        pinned = await RulePinner.pin(alice, RuleFolder.load(tmp_path / "rules"), replay_on=Build.ref("g"))
        assert pinned.gate_set_sha256

    async def test_suites_need_a_graph_to_replay_on(self, alice) -> None:
        with pytest.raises(ValueError, match="replay_on"):
            await RulePinner.pin(alice, RuleFolder.load(FIXTURES))

    async def test_gates_only_folder_without_suites(self, alice, tmp_path) -> None:
        shutil.copytree(FIXTURES / "gates", tmp_path / "gates")
        pinned = await RulePinner.pin(alice, RuleFolder.load(tmp_path))
        assert pinned.gate_set_sha256
        assert not pinned.query_set_sha256


class TestSuiteFormat:
    @pytest.mark.parametrize(
        ("line", "problem", "words"),
        [
            ("not json", Problem.SUITE_SYNTAX, "not valid JSON"),
            ("[1]", Problem.SUITE_SYNTAX, "JSON object"),
            ('{"name": "n", "expect": "pass", "audit": true, "extra": 1}', Problem.SUITE_SYNTAX, "unknown key 'extra'"),
            ('{"expect": "pass", "audit": true}', Problem.SUITE_SYNTAX, "name is required"),
            ('{"name": "n", "audit": true}', Problem.SUITE_SYNTAX, "expect is required"),
            ('{"name": "n", "expect": "maybe", "audit": true}', Problem.SUITE_SYNTAX, "expect is required"),
            ('{"name": "n", "expect": "pass"}', Problem.SUITE_SYNTAX, "not both and not neither"),
            (
                '{"name": "n", "expect": "pass", "audit": true, "add": ""}',
                Problem.SUITE_SYNTAX,
                "not both and not neither",
            ),
            ('{"name": "n", "expect": "pass", "audit": "yes"}', Problem.SUITE_SYNTAX, "audit is true or false"),
            (
                '{"name": "n", "expect": "pass", "audit": true, "failing": "G"}',
                Problem.SUITE_SYNTAX,
                "list of gate ids",
            ),
            ('{"name": "n", "expect": "pass", "add": 3}', Problem.SUITE_SYNTAX, "add is Turtle text"),
            (
                '{"name": "n", "expect": "pass", "add": "this is not turtle"}',
                Problem.SUITE_BAD_PATCH,
                "not valid Turtle",
            ),
        ],
    )
    def test_one_error_per_mistake(self, tmp_path, line, problem, words) -> None:
        (tmp_path / "tests").mkdir()
        (tmp_path / "tests" / "s.jsonl").write_text('{"name": "ok", "audit": true, "expect": "pass"}\n' + line + "\n")
        with pytest.raises(SparqlFileError) as e:
            RuleFolder.load(tmp_path)
        assert e.value.problem is problem
        assert e.value.line == 2
        assert words in e.value.detail
        assert "s.jsonl:2" in str(e.value)


class TestViews:
    @pytest.fixture
    async def pinned(self, alice):
        await Seed.graph(alice)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("scratch"), schema_mode=graph_enums_pb2.OPEN))
        return await RulePinner.pin(alice, RuleFolder.load(FIXTURES), replay_on=Build.ref("scratch"))

    async def test_playbook_list_groups_by_section(self, alice, pinned) -> None:
        view = await pinned.render(alice, "playbook-list", dataset())
        assert view.text == (
            "# Playbooks\n\n## Ops\n- Onboarding (Alice)\n- Escalation (unassigned)\n\n## Sales\n- Pricing (Alice)\n"
        )
        assert (view.row_count, view.truncated, view.version) == (3, False, "1")

    async def test_detail_view_indents_three_levels(self, alice, pinned) -> None:
        params = {"root": graph_messages_pb2.Term(iri=TL + "c1")}
        view = await pinned.render(alice, "concept-detail", dataset(), params)
        assert view.text == (
            f"Detail of {TL}c1\n\n"
            "- Delegation root concept\n"
            "  - Choose a delegate \n"
            "    - List candidates \n"
            "    - Check availability \n"
            "  - Brief the delegate \n"
        )

    async def test_same_data_same_text_twice_and_no_llm(self, alice, pinned, monkeypatch) -> None:
        for name in ("openai", "anthropic", "litellm"):
            monkeypatch.setitem(__import__("sys").modules, name, None)  # an import of an LLM client would fail
        params = {"root": graph_messages_pb2.Term(iri=TL + "c1")}
        first = await pinned.render(alice, "concept-detail", dataset(), params)
        second = await pinned.render(alice, "concept-detail", dataset(), params)
        assert first.text == second.text
        assert first.text_sha256 == second.text_sha256
        assert first.text.encode() == second.text.encode()

    async def test_row_limit_stops_with_the_truncation_marker(self, alice, pinned) -> None:
        view = await pinned.render(alice, "playbook-list", dataset(), limit=2)
        assert view.truncated
        assert view.row_count == 2
        assert view.text.endswith("[tronqué : limite de 2 lignes atteinte]\n")
        assert "Pricing" not in view.text

    async def test_required_parameter_is_enforced_by_the_query(self, alice, pinned) -> None:
        from digitalkin.services.graph import QueryRefusedError

        with pytest.raises(QueryRefusedError):
            await pinned.render(alice, "concept-detail", dataset())

    async def test_render_budget_for_1000_rows(self) -> None:
        folder = RuleFolder.load(FIXTURES)
        view = folder.views[0]  # concept-detail: indent + 3 columns per row
        rows = [{"depth": str(i % 3), "title": f"Step {i}", "summary": "s"} for i in range(1000)]
        best = min(self.timed(view, rows) for _ in range(5))
        assert best < 0.050

    @staticmethod
    def timed(view, rows) -> float:
        start = time.perf_counter()
        ViewRenderer.render(view, [dict(r) for r in rows], {"root": "r"})
        return time.perf_counter() - start


class TestTemplateErrors:
    VARS = ("section", "title", "depth")

    @pytest.mark.parametrize(
        ("text", "problem", "line", "words"),
        [
            ("{{#rows}}{{title}}", Problem.TEMPLATE_SYNTAX, 1, "never closed"),
            ("{{/rows}}", Problem.TEMPLATE_SYNTAX, 1, "closes nothing"),
            ("{{#rows}}\n{{/group}}", Problem.TEMPLATE_SYNTAX, 2, "but rows is open"),
            ("{{#rows}}{{#rows}}{{/rows}}{{/rows}}", Problem.TEMPLATE_SYNTAX, 1, "cannot be nested"),
            ("{{#group}}{{/group}}", Problem.TEMPLATE_SYNTAX, 1, "{{#group by=column}}"),
            ("{{#group by=nope}}{{/group}}", Problem.TEMPLATE_UNKNOWN_VARIABLE, 1, "not a column"),
            (
                "{{#group by=section}}{{#group by=section}}{{/group}}{{/group}}",
                Problem.TEMPLATE_SYNTAX,
                1,
                "already grouped",
            ),
            ("{{#if title}}x{{/if}}", Problem.TEMPLATE_SYNTAX, 1, "no conditions"),
            ("{{^rows}}x{{/rows}}", Problem.TEMPLATE_SYNTAX, 1, "no conditions"),
            ("{{title | upper}}", Problem.TEMPLATE_SYNTAX, 1, "no computation"),
            ("a\n{{{title}}}", Problem.TEMPLATE_SYNTAX, 2, "unbalanced"),
            ("a }} b", Problem.TEMPLATE_SYNTAX, 1, "unbalanced"),
            ("{{#rows}}{{nope}}{{/rows}}", Problem.TEMPLATE_UNKNOWN_VARIABLE, 1, "unknown variable 'nope'"),
            ("{{title}}", Problem.TEMPLATE_UNKNOWN_VARIABLE, 1, "only available inside"),
            ("{{#group by=section}}{{title}}{{/group}}", Problem.TEMPLATE_UNKNOWN_VARIABLE, 1, "only available inside"),
            ("{{indent}}", Problem.TEMPLATE_SYNTAX, 1, "inside {{#rows}}"),
        ],
    )
    def test_one_error_per_mistake(self, text, problem, line, words) -> None:
        with pytest.raises(SparqlFileError) as e:
            ViewTemplate.parse(Path("t.template.md"), text, self.VARS, ("p",))
        assert e.value.problem is problem
        assert e.value.line == line
        assert words in e.value.detail

    def test_indent_needs_a_depth_column(self) -> None:
        with pytest.raises(SparqlFileError, match="needs a depth column"):
            ViewTemplate.parse(Path("t"), "{{#rows}}{{indent}}{{/rows}}", ("title",), ())

    def test_non_integer_depth_fails_the_render_with_the_row(self) -> None:
        from digitalkin.services.graph.rules import ViewRenderError

        view = RuleFolder.load(FIXTURES).views[0]
        with pytest.raises(ViewRenderError, match="row 2: depth 'x'"):
            ViewRenderer.render(
                view, [{"depth": "0", "title": "a", "summary": ""}, {"depth": "x", "title": "b", "summary": ""}], {}
            )

    def test_standalone_block_tags_leave_no_blank_line(self) -> None:
        template = ViewTemplate.parse(Path("t"), "{{#rows}}\n- {{title}}\n{{/rows}}\n", ("title",), ())
        view = RuleFolder.load(FIXTURES).views[0].__class__(RuleFolder.load(FIXTURES).views[0].spec, template, "")
        assert ViewRenderer.render(view, [{"title": "a"}, {"title": "b"}], {}).text == "- a\n- b\n"
