"""A rules folder end to end against DefaultGraph: load, replay the suites, pin, render views, folder-level errors."""

import hashlib
import json
import shutil
import sys
import time
from pathlib import Path
from typing import ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.rules.helpers import Harness, Wire

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GateViolationError, QueryRefusedError
from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.rules import (
    PinnedRules,
    Problem,
    RuleFolder,
    RulePinner,
    SparqlFileError,
    SuiteFailedError,
    ViewFile,
    ViewRenderer,
    ViewRenderError,
    ViewTemplate,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Telos:
    """The fixture folder and the data its views read."""

    FIXTURES: ClassVar[Path] = Path(__file__).parent / "fixtures" / "rules_folder"
    TL: ClassVar[str] = "http://example.org/telos/"
    PREFIX: ClassVar[str] = "@prefix tl: <http://example.org/telos/> .\n"
    DATA: ClassVar[str] = (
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

    @classmethod
    def copy(cls, tmp_path: Path) -> Path:
        """A writable copy of the fixture folder."""
        shutil.copytree(cls.FIXTURES, tmp_path / "rules")
        return tmp_path / "rules"

    @classmethod
    def line(cls, name: str, expect: str, add: str = "tl:z a tl:Playbook .", **extra: object) -> str:
        """One suite line adding ``add``."""
        return json.dumps({"name": name, "add": cls.PREFIX + add, "expect": expect, **extra}) + "\n"

    @staticmethod
    def dataset(graph_id: str = "g") -> graph_dto_pb2.DatasetGraphs:
        """A dataset of one personal graph."""
        return graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Wire.ref(graph_id))])

    @staticmethod
    async def graph(alice: DefaultGraph, graph_id: str = "g", ttl: str = "") -> None:
        """Create an OPEN graph holding ``ttl``."""
        await alice.create_graph(Wire.create(graph_id))
        if ttl:
            await alice.apply_patch(Wire.patch(ttl, graph_id))

    @staticmethod
    def refused(call: object) -> SparqlFileError:
        """The ``SparqlFileError`` a zero-argument call raises."""
        with pytest.raises(SparqlFileError) as info:
            call()  # type: ignore[operator]
        return info.value


@pytest.fixture
def frozen(db: EmbeddedGraphDb) -> EmbeddedGraphDb:
    db.clock = lambda: 0.0
    return db


@pytest.mark.validation
class TestLoad:
    def test_fixture_folder_loads_every_file_in_name_order(self) -> None:
        folder = RuleFolder.load(Telos.FIXTURES)
        assert [g.id for g in folder.gates] == ["TELOS-ORDER-UNIQUE", "TELOS-PLAYBOOK-OWNER", "TELOS-TITLE-LENGTH"]
        assert [q.id for q in folder.queries] == ["playbooks-of-section"]
        assert [v.spec.id for v in folder.views] == ["concept-detail", "playbook-list"]
        assert [(c.line, c.name, c.audit, c.expect_pass, c.failing) for c in folder.cases] == [
            (1, "complete playbook passes", False, True, frozenset()),
            (2, "playbook without owner is refused", False, False, frozenset({"TELOS-PLAYBOOK-OWNER"})),
            (3, "short title only warns", False, True, frozenset({"TELOS-TITLE-LENGTH"})),
            (4, "duplicate order in a section is refused", False, False, frozenset({"TELOS-ORDER-UNIQUE"})),
        ]

    def test_missing_folder(self, tmp_path: Path) -> None:
        e = Telos.refused(lambda: RuleFolder.load(tmp_path / "nope"))
        assert (e.problem, e.path, e.line, e.detail) == (Problem.FOLDER_MISSING, tmp_path / "nope", 0, "not a folder")
        assert str(e) == f"{tmp_path / 'nope'}: FOLDER_MISSING: not a folder"

    def test_empty_folder(self, tmp_path: Path) -> None:
        e = Telos.refused(lambda: RuleFolder.load(tmp_path))
        assert (e.problem, e.path, e.detail) == (
            Problem.EMPTY_FOLDER,
            tmp_path,
            "no gates/, queries/, views/ or tests/ content",
        )

    def test_unexpected_file_is_named(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "gates" / "notes.txt").write_text("x")
        e = Telos.refused(lambda: RuleFolder.load(copy))
        assert (e.problem, e.path, e.detail) == (
            Problem.UNEXPECTED_FILE,
            copy / "gates" / "notes.txt",
            "unexpected file in gates/ (expected *.sparql)",
        )

    def test_hidden_files_are_ignored(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "gates" / ".DS_Store").write_text("x")
        assert [g.id for g in RuleFolder.load(copy).gates] == [g.id for g in RuleFolder.load(Telos.FIXTURES).gates]

    def test_view_without_template_names_the_expected_file(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "views" / "playbook-list.template.md").unlink()
        e = Telos.refused(lambda: RuleFolder.load(copy))
        assert (e.problem, e.path, e.detail) == (
            Problem.VIEW_NO_TEMPLATE,
            copy / "views" / "playbook-list.sparql",
            f"view playbook-list has no template; expected {copy / 'views' / 'playbook-list.template.md'}",
        )

    def test_template_without_view(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "views" / "ghost.template.md").write_text("x")
        e = Telos.refused(lambda: RuleFolder.load(copy))
        assert (e.problem, e.path, e.detail) == (
            Problem.TEMPLATE_ORPHAN,
            copy / "views" / "ghost.template.md",
            "no view with this id in views/",
        )

    def test_a_query_and_a_view_cannot_share_an_id(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "views" / "dup.sparql").write_text(
            (copy / "views" / "playbook-list.sparql").read_text().replace("playbook-list", "playbooks-of-section")
        )
        (copy / "views" / "playbooks-of-section.template.md").write_text("{{#rows}}{{title}}{{/rows}}")
        e = Telos.refused(lambda: RuleFolder.load(copy))
        assert (e.problem, e.path, e.detail) == (
            Problem.DUPLICATE_ID,
            copy,
            "query id playbooks-of-section is defined twice",
        )

    def test_duplicate_gate_id(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "gates" / "again.sparql").write_text((copy / "gates" / "playbook-owner.sparql").read_text())
        e = Telos.refused(lambda: RuleFolder.load(copy))
        assert (e.problem, e.detail) == (Problem.DUPLICATE_ID, "gate id TELOS-PLAYBOOK-OWNER is defined twice")

    @pytest.mark.parametrize(("extra", "refused"), [(61, False), (62, True)])
    def test_sixty_four_gates_load_and_sixty_five_are_refused(self, tmp_path: Path, extra: int, refused: bool) -> None:
        copy = Telos.copy(tmp_path)
        text = (copy / "gates" / "playbook-owner.sparql").read_text()
        for i in range(extra):
            (copy / "gates" / f"g{i:02}.sparql").write_text(text.replace("TELOS-PLAYBOOK-OWNER", f"G{i}"))
        if not refused:
            assert len(RuleFolder.load(copy).gates) == 64
            return
        e = Telos.refused(lambda: RuleFolder.load(copy))
        assert (e.problem, e.detail) == (Problem.TOO_MANY, "65 gates, over the 64 per registration")

    def test_a_gate_in_the_queries_folder_is_refused_on_its_kind_line(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        shutil.move(copy / "gates" / "playbook-owner.sparql", copy / "queries" / "playbook-owner.sparql")
        e = Telos.refused(lambda: RuleFolder.load(copy))
        assert (e.problem, e.path, e.line) == (
            Problem.KIND_FOLDER_MISMATCH,
            copy / "queries" / "playbook-owner.sparql",
            3,
        )

    def test_the_kind_mismatch_names_the_real_folder(self, tmp_path: Path) -> None:
        copy = Telos.copy(tmp_path)
        shutil.move(copy / "gates" / "playbook-owner.sparql", copy / "queries" / "playbook-owner.sparql")
        assert Telos.refused(lambda: RuleFolder.load(copy)).detail == "@kind gate in the queries folder"


@pytest.mark.contract
class TestPinAndReplay:
    async def test_pinning_registers_the_gates_and_the_queries_views_included(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb
    ) -> None:
        await Telos.graph(alice)
        folder = RuleFolder.load(Telos.FIXTURES)
        pinned = await RulePinner.pin(alice, folder, replay_on=Wire.ref())
        assert pinned.gate_set_sha256 == GraphDigests.gate_set([
            EmbeddedGates.describe(g.to_gate()) for g in folder.gates
        ])
        assert ([k[1] for k in frozen.gate_sets], [k[1] for k in frozen.query_sets]) == (
            [pinned.gate_set_sha256],
            [pinned.query_set_sha256],
        )
        assert sorted(pinned.views) == ["concept-detail", "playbook-list"]
        listed = await alice.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=pinned.query_set_sha256))
        assert [q.query_id for q in listed.queries] == ["concept-detail", "playbook-list", "playbooks-of-section"]
        gates = await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=pinned.gate_set_sha256))
        assert [(g.gate_id, g.scope_class, g.severity, g.description) for g in gates.gates] == [
            (
                "TELOS-ORDER-UNIQUE",
                graph_enums_pb2.LOCAL,
                graph_enums_pb2.BLOCKING,
                "PLAYBOOK_ORDER_DUPLICATE: Two playbooks of a section cannot share the same order.",
            ),
            (
                "TELOS-PLAYBOOK-OWNER",
                graph_enums_pb2.LOCAL,
                graph_enums_pb2.BLOCKING,
                "PLAYBOOK_NO_OWNER: A playbook needs an owner.",
            ),
            (
                "TELOS-TITLE-LENGTH",
                graph_enums_pb2.LOCAL,
                graph_enums_pb2.WARNING,
                "PLAYBOOK_SHORT_TITLE: A playbook title should have at least 3 characters.",
            ),
        ]

    async def test_pinned_gates_refuse_a_write_with_the_failing_gate_only(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb
    ) -> None:
        await Telos.graph(alice)
        pinned = await RulePinner.pin(alice, RuleFolder.load(Telos.FIXTURES), replay_on=Wire.ref())
        await alice.create_graph(Wire.create("bound", pinned.gate_set_sha256))
        bad = Telos.PREFIX + 'tl:ok a tl:Playbook ; tl:title "Owned" ; tl:section "S" ; tl:order 1 ; tl:owner tl:a . '
        bad += 'tl:x a tl:Playbook ; tl:title "No owner" ; tl:section "S" ; tl:order 2 .'
        with pytest.raises(GateViolationError) as e:
            await alice.apply_patch(Wire.patch(bad, "bound"))
        assert e.value.reason_name == "GATE_VIOLATION"
        assert Wire.outcome(e.value.gate_report) == [
            ("TELOS-ORDER-UNIQUE", "PASS"),
            ("TELOS-PLAYBOOK-OWNER", "FAIL"),
            ("TELOS-TITLE-LENGTH", "PASS"),
        ]
        assert [dict(r) for r in e.value.gate_report.verdicts[1].rows] == [{"focus": f"<{Telos.TL}x>"}]

    async def test_a_failing_suite_blocks_pinning_reports_every_failure_and_registers_nothing(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path
    ) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "tests" / "wrong.jsonl").write_text(
            Telos.line("wrongly expected to pass", "pass")
            + Telos.line("right", "fail")
            + Telos.line("wrong again", "pass")
        )
        await Telos.graph(alice)
        with pytest.raises(SuiteFailedError) as e:
            await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())
        wrong = copy / "tests" / "wrong.jsonl"
        assert e.value.failures == [
            f'{wrong}:1 "wrongly expected to pass": expected pass, got the opposite',
            f'{wrong}:3 "wrong again": expected pass, got the opposite',
        ]
        assert (frozen.gate_sets, frozen.query_sets) == ({}, {})

    async def test_a_failing_set_mismatch_is_reported(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path
    ) -> None:
        copy = Telos.copy(tmp_path)
        (copy / "tests" / "playbook.jsonl").write_text(Telos.line("n", "fail", failing=[]))
        await Telos.graph(alice)
        with pytest.raises(SuiteFailedError) as e:
            await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())
        assert e.value.failures == [
            f"{copy / 'tests' / 'playbook.jsonl'}:1 \"n\": expected failing gates [], got ['TELOS-PLAYBOOK-OWNER']"
        ]

    @pytest.mark.parametrize(("expect", "fails"), [("fail", False), ("pass", True)])
    async def test_an_audit_case_replays_on_the_whole_graph(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path, expect: str, fails: bool
    ) -> None:
        copy = Telos.copy(tmp_path)
        case = {"name": "audit", "audit": True, "expect": expect}
        if expect == "fail":
            case["failing"] = ["TELOS-PLAYBOOK-OWNER"]
        (copy / "tests" / "playbook.jsonl").write_text(json.dumps(case) + "\n")
        await Telos.graph(alice, ttl=Telos.DATA)
        if not fails:
            pinned = await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())
            assert [k[1] for k in frozen.gate_sets] == [pinned.gate_set_sha256]
            return
        with pytest.raises(SuiteFailedError) as e:
            await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())
        assert e.value.failures == [f'{copy / "tests" / "playbook.jsonl"}:1 "audit": expected pass, got the opposite']

    async def test_more_than_ten_gates_are_replayed_in_chunks_and_every_failure_counts(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path
    ) -> None:
        copy = Telos.copy(tmp_path)
        text = (copy / "gates" / "playbook-owner.sparql").read_text()
        for i in range(12):
            (copy / "gates" / f"extra{i:02}.sparql").write_text(text.replace("TELOS-PLAYBOOK-OWNER", f"EXTRA-{i}"))
        failing = sorted([f"EXTRA-{i}" for i in range(12)] + ["TELOS-PLAYBOOK-OWNER"])
        (copy / "tests" / "playbook.jsonl").write_text(Telos.line("n", "fail", failing=failing))
        await Telos.graph(alice)
        pinned = await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=pinned.gate_set_sha256))
        assert len(listed.gates) == 15

    async def test_suites_need_a_graph_to_replay_on(self, alice: DefaultGraph, frozen: EmbeddedGraphDb) -> None:
        with pytest.raises(
            ValueError, match=r"^the folder has test suites: pass replay_on, the graph they are dry-run against$"
        ):
            await RulePinner.pin(alice, RuleFolder.load(Telos.FIXTURES))
        assert (frozen.gate_sets, frozen.query_sets) == ({}, {})

    async def test_a_gates_only_folder_without_suites_registers_no_query_set(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path
    ) -> None:
        shutil.copytree(Telos.FIXTURES / "gates", tmp_path / "gates")
        pinned = await RulePinner.pin(alice, RuleFolder.load(tmp_path))
        assert (pinned.query_set_sha256, dict(pinned.views), frozen.query_sets) == ("", {}, {})
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=pinned.gate_set_sha256))
        assert [g.gate_id for g in listed.gates] == ["TELOS-ORDER-UNIQUE", "TELOS-PLAYBOOK-OWNER", "TELOS-TITLE-LENGTH"]


@pytest.mark.validation
class TestStages:
    OWNER = "gates/playbook-owner.sparql"

    @classmethod
    def tagged(cls, tmp_path: Path, stages: str) -> Path:
        """A copy of the fixture folder whose owner gate carries ``# @stages <stages>``."""
        copy = Telos.copy(tmp_path)
        path = copy / cls.OWNER
        path.write_text(path.read_text().replace("# @code", f"# @stages {stages}\n# @code"))
        shutil.rmtree(copy / "tests")
        (copy / "tests").mkdir()
        return copy

    def test_load_keeps_the_stages_of_the_gate_file(self, tmp_path: Path) -> None:
        folder = RuleFolder.load(self.tagged(tmp_path, "audit edit"))
        assert {g.id: g.to_gate().stages[:] for g in folder.gates} == {
            "TELOS-ORDER-UNIQUE": [],
            "TELOS-PLAYBOOK-OWNER": [graph_enums_pb2.STAGE_EDIT, graph_enums_pb2.STAGE_AUDIT],
            "TELOS-TITLE-LENGTH": [],
        }

    async def test_pin_registers_the_stages_and_the_set_id_follows_them(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path
    ) -> None:
        base = tmp_path / "plain"
        base.mkdir()
        plain_folder = Telos.copy(base)
        shutil.rmtree(plain_folder / "tests")
        plain = await RulePinner.pin(alice, RuleFolder.load(plain_folder))
        tagged = tmp_path / "tagged"
        tagged.mkdir()
        folder = RuleFolder.load(self.tagged(tagged, "audit"))
        pinned = await RulePinner.pin(alice, folder)
        assert pinned.gate_set_sha256 != plain.gate_set_sha256
        assert pinned.gate_set_sha256 == GraphDigests.gate_set([
            EmbeddedGates.describe(g.to_gate()) for g in folder.gates
        ])
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=pinned.gate_set_sha256))
        assert {g.gate_id: g.stages[:] for g in listed.gates} == {
            "TELOS-ORDER-UNIQUE": [],
            "TELOS-PLAYBOOK-OWNER": [graph_enums_pb2.STAGE_AUDIT],
            "TELOS-TITLE-LENGTH": [],
        }

    async def test_a_gate_limited_to_audit_does_not_refuse_a_patch_but_fails_an_audit(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path
    ) -> None:
        pinned = await RulePinner.pin(alice, RuleFolder.load(self.tagged(tmp_path, "audit")))
        await alice.create_graph(Wire.create("bound", pinned.gate_set_sha256))
        await alice.apply_patch(Wire.patch(Telos.PREFIX + "tl:x a tl:Playbook .", "bound"))
        audit = await alice.validate(graph_dto_pb2.ValidateRequest(ref=Wire.ref("bound"), whole_graph=True))
        assert [(v.gate_id, v.status) for v in audit.report.verdicts if v.status == graph_enums_pb2.FAIL] == [
            ("TELOS-PLAYBOOK-OWNER", graph_enums_pb2.FAIL)
        ]

    async def test_a_gate_limited_to_edit_refuses_the_patch(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path
    ) -> None:
        pinned = await RulePinner.pin(alice, RuleFolder.load(self.tagged(tmp_path, "edit")))
        await alice.create_graph(Wire.create("bound", pinned.gate_set_sha256))
        with pytest.raises(GateViolationError):
            await alice.apply_patch(Wire.patch(Telos.PREFIX + "tl:x a tl:Playbook .", "bound"))

    @pytest.mark.parametrize(
        ("stages", "failing"),
        [("", []), ("# @stages edit audit\n", ["TELOS-NO-DRAFT"])],
        ids=["no-stage", "edit"],
    )
    async def test_a_patch_case_runs_a_global_gate_only_when_it_lists_the_edit_stage(
        self, alice: DefaultGraph, frozen: EmbeddedGraphDb, tmp_path: Path, stages: str, failing: list[str]
    ) -> None:
        copy = self.tagged(tmp_path, "edit")
        for gate in ("playbook-order-unique", "playbook-owner", "playbook-title-length"):
            (copy / "gates" / f"{gate}.sparql").unlink()
        (copy / "gates" / "no-draft.sparql").write_text(
            "# @id TELOS-NO-DRAFT\n# @version 1\n# @kind gate\n# @class global\n"
            f"{stages}# @code DRAFT\n# @message No draft.\nPREFIX tl: <{Telos.TL}>\n"
            "SELECT ?d WHERE { GRAPH {{data}} { ?d a tl:Draft } }\n"
        )
        case = {"name": "n", "add": Telos.PREFIX + "tl:z a tl:Draft .", "expect": "fail" if failing else "pass"}
        (copy / "tests" / "s.jsonl").write_text(json.dumps({**case, "failing": failing}) + "\n")
        await Telos.graph(alice, ttl=Telos.DATA)
        await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())

    @pytest.mark.parametrize(
        ("stages", "case", "passes"),
        [
            ("edit", {"add": "tl:z a tl:Playbook .", "expect": "fail", "failing": ["TELOS-PLAYBOOK-OWNER"]}, True),
            ("audit", {"add": "tl:z a tl:Playbook .", "expect": "pass", "failing": []}, True),
            ("audit", {"audit": True, "expect": "fail", "failing": ["TELOS-PLAYBOOK-OWNER"]}, True),
            ("edit", {"audit": True, "expect": "pass", "failing": []}, True),
            ("audit", {"add": "tl:z a tl:Playbook .", "expect": "fail"}, False),
        ],
    )
    async def test_a_suite_replays_each_case_at_the_stage_of_its_kind(
        self,
        alice: DefaultGraph,
        frozen: EmbeddedGraphDb,
        tmp_path: Path,
        stages: str,
        case: dict[str, object],
        passes: bool,
    ) -> None:
        copy = self.tagged(tmp_path, stages)
        for gate in ("playbook-order-unique", "playbook-title-length"):
            (copy / "gates" / f"{gate}.sparql").unlink()
        if "add" in case:
            case = {**case, "add": Telos.PREFIX + str(case["add"])}
        (copy / "tests" / "s.jsonl").write_text(json.dumps({"name": "n", **case}) + "\n")
        await Telos.graph(alice, ttl=Telos.DATA)
        if passes:
            await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())
        else:
            with pytest.raises(SuiteFailedError):
                await RulePinner.pin(alice, RuleFolder.load(copy), replay_on=Wire.ref())


@pytest.mark.validation
class TestSuiteFormat:
    @pytest.mark.parametrize(
        ("line", "problem", "detail"),
        [
            ("not json", Problem.SUITE_SYNTAX, "not valid JSON: Expecting value"),
            ("[1]", Problem.SUITE_SYNTAX, "a case is a JSON object"),
            (
                '{"name": "n", "expect": "pass", "audit": true, "extra": 1}',
                Problem.SUITE_SYNTAX,
                "unknown key 'extra'; keys are add, audit, expect, failing, name, remove",
            ),
            ('{"expect": "pass", "audit": true}', Problem.SUITE_SYNTAX, "name is required (a non-empty string)"),
            ('{"name": "n", "audit": true}', Problem.SUITE_SYNTAX, "expect is required: 'pass' or 'fail'"),
            (
                '{"name": "n", "expect": "maybe", "audit": true}',
                Problem.SUITE_SYNTAX,
                "expect is required: 'pass' or 'fail'",
            ),
            (
                '{"name": "n", "expect": "pass"}',
                Problem.SUITE_SYNTAX,
                "give a patch (add and/or remove, Turtle text) or audit: true, not both and not neither",
            ),
            (
                '{"name": "n", "expect": "pass", "audit": true, "add": ""}',
                Problem.SUITE_SYNTAX,
                "give a patch (add and/or remove, Turtle text) or audit: true, not both and not neither",
            ),
            ('{"name": "n", "expect": "pass", "audit": "yes"}', Problem.SUITE_SYNTAX, "audit is true or false"),
            (
                '{"name": "n", "expect": "pass", "audit": true, "failing": "G"}',
                Problem.SUITE_SYNTAX,
                "failing is a list of gate ids",
            ),
            ('{"name": "n", "expect": "pass", "add": 3}', Problem.SUITE_SYNTAX, "add is Turtle text"),
        ],
    )
    def test_one_error_per_mistake_on_its_line(self, tmp_path: Path, line: str, problem: Problem, detail: str) -> None:
        (tmp_path / "tests").mkdir()
        (tmp_path / "tests" / "s.jsonl").write_text('{"name": "ok", "audit": true, "expect": "pass"}\n' + line + "\n")
        e = Telos.refused(lambda: RuleFolder.load(tmp_path))
        assert (e.problem, e.path, e.line, e.detail) == (problem, tmp_path / "tests" / "s.jsonl", 2, detail)
        assert str(e) == f"{tmp_path / 'tests' / 's.jsonl'}:2: {problem.value}: {detail}"

    def test_a_patch_that_is_not_turtle_is_a_bad_patch(self, tmp_path: Path) -> None:
        (tmp_path / "tests").mkdir()
        (tmp_path / "tests" / "s.jsonl").write_text('{"name": "n", "expect": "pass", "add": "this is not turtle"}\n')
        e = Telos.refused(lambda: RuleFolder.load(tmp_path))
        assert (e.problem, e.line) == (Problem.SUITE_BAD_PATCH, 1)
        assert e.detail.startswith("add is not valid Turtle: Parser error at line 1")


@pytest.mark.contract
class TestViews:
    @pytest.fixture
    async def pinned(self, alice: DefaultGraph, frozen: EmbeddedGraphDb) -> PinnedRules:
        await Telos.graph(alice, ttl=Telos.DATA)
        await Telos.graph(alice, "scratch")
        return await RulePinner.pin(alice, RuleFolder.load(Telos.FIXTURES), replay_on=Wire.ref("scratch"))

    async def test_playbook_list_groups_by_section(self, alice: DefaultGraph, pinned: PinnedRules) -> None:
        view = await pinned.render(alice, "playbook-list", Telos.dataset())
        text = "# Playbooks\n\n## Ops\n- Onboarding (Alice)\n- Escalation (unassigned)\n\n## Sales\n- Pricing (Alice)\n"
        assert (view.text, view.row_count, view.truncated, view.view_id, view.version) == (
            text,
            3,
            False,
            "playbook-list",
            "1",
        )
        assert view.text_sha256 == hashlib.sha256(text.encode()).hexdigest()

    async def test_detail_view_indents_three_levels_and_leaves_the_other_root_out(
        self, alice: DefaultGraph, pinned: PinnedRules
    ) -> None:
        params = {"root": graph_messages_pb2.Term(iri=Telos.TL + "c1")}
        view = await pinned.render(alice, "concept-detail", Telos.dataset(), params)
        assert view.text == (
            f"Detail of {Telos.TL}c1\n\n"
            "- Delegation root concept\n"
            "  - Choose a delegate \n"
            "    - List candidates \n"
            "    - Check availability \n"
            "  - Brief the delegate \n"
        )
        assert view.row_count == 5

    async def test_same_data_same_bytes_twice_without_any_llm_client(
        self, alice: DefaultGraph, pinned: PinnedRules, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for name in ("openai", "anthropic", "litellm"):
            monkeypatch.setitem(sys.modules, name, None)
        params = {"root": graph_messages_pb2.Term(iri=Telos.TL + "c1")}
        first = await pinned.render(alice, "concept-detail", Telos.dataset(), params)
        second = await pinned.render(alice, "concept-detail", Telos.dataset(), params)
        assert (first.text.encode(), first.text_sha256) == (second.text.encode(), second.text_sha256)

    async def test_an_empty_graph_renders_the_header_only(self, alice: DefaultGraph, pinned: PinnedRules) -> None:
        view = await pinned.render(alice, "playbook-list", Telos.dataset("scratch"))
        assert (view.text, view.row_count, view.truncated) == ("# Playbooks\n", 0, False)

    async def test_row_limit_stops_with_the_truncation_marker(self, alice: DefaultGraph, pinned: PinnedRules) -> None:
        view = await pinned.render(alice, "playbook-list", Telos.dataset(), limit=2)
        assert (view.row_count, view.truncated) == (2, True)
        assert view.text == (
            "# Playbooks\n\n## Ops\n- Onboarding (Alice)\n- Escalation (unassigned)\n"
            "\n[tronqué : limite de 2 lignes atteinte]\n"
        )

    async def test_a_required_parameter_left_out_is_refused_by_the_query(
        self, alice: DefaultGraph, pinned: PinnedRules
    ) -> None:
        with pytest.raises(QueryRefusedError) as e:
            await pinned.render(alice, "concept-detail", Telos.dataset())
        assert (e.value.reason_name, e.value.message) == (
            "QUERY_PARAMETER_INVALID",
            "concept-detail needs the parameter root",
        )

    async def test_a_view_parameter_naming_a_blank_node_is_refused(
        self, alice: DefaultGraph, pinned: PinnedRules
    ) -> None:
        params = {"root": graph_messages_pb2.Term(blank_node="b")}
        with pytest.raises(QueryRefusedError) as e:
            await pinned.render(alice, "concept-detail", Telos.dataset(), params)
        assert (e.value.reason_name, e.value.message, e.value.hints) == (
            "QUERY_PARAMETER_INVALID",
            "concept-detail: root takes an IRI",
            [],
        )


@pytest.mark.performance
class TestRenderCost:
    def test_a_thousand_rows_render_under_fifty_milliseconds(self) -> None:
        view = RuleFolder.load(Telos.FIXTURES).views[0]
        rows = [{"depth": str(i % 3), "title": f"Step {i}", "summary": "s"} for i in range(1000)]
        best = float("inf")
        for _ in range(5):
            started = time.perf_counter()
            rendered = ViewRenderer.render(view, [dict(r) for r in rows], {"root": "r"})
            best = min(best, time.perf_counter() - started)
        assert rendered.row_count == 1000
        assert best < 0.050


@pytest.mark.validation
class TestTemplateErrors:
    VARS: ClassVar[tuple[str, ...]] = ("section", "title", "depth")

    @pytest.mark.parametrize(
        ("text", "problem", "line", "detail"),
        [
            ("{{#rows}}{{title}}", Problem.TEMPLATE_SYNTAX, 1, "{{#rows}} is never closed"),
            ("{{/rows}}", Problem.TEMPLATE_SYNTAX, 1, "{{/rows}} closes nothing"),
            ("{{#rows}}\n{{/group}}", Problem.TEMPLATE_SYNTAX, 2, "{{/group}} but rows is open"),
            (
                "{{#rows}}{{#rows}}{{/rows}}{{/rows}}",
                Problem.TEMPLATE_SYNTAX,
                1,
                "rows and groups cannot be nested in {{#rows}}",
            ),
            ("{{#group}}{{/group}}", Problem.TEMPLATE_SYNTAX, 1, "a group is written {{#group by=column}}"),
            (
                "{{#group by=nope}}{{/group}}",
                Problem.TEMPLATE_UNKNOWN_VARIABLE,
                1,
                "group by nope: not a column of the query (section, title, depth)",
            ),
            (
                "{{#group by=section}}{{#group by=section}}{{/group}}{{/group}}",
                Problem.TEMPLATE_SYNTAX,
                1,
                "already grouped by section",
            ),
            (
                "{{#if title}}x{{/if}}",
                Problem.TEMPLATE_SYNTAX,
                1,
                "{{#if title}} is not supported: no conditions, compute it in the query",
            ),
            (
                "{{^rows}}x{{/rows}}",
                Problem.TEMPLATE_SYNTAX,
                1,
                "{{^rows}} is not supported: no conditions, no computation; compute it in the query",
            ),
            (
                "{{title | upper}}",
                Problem.TEMPLATE_SYNTAX,
                1,
                "{{title | upper}} is not supported: no conditions, no computation; compute it in the query",
            ),
            (
                "a\n{{{title}}}",
                Problem.TEMPLATE_SYNTAX,
                2,
                "unbalanced or unsupported braces; a tag is {{name}}, {{#rows}}, {{#group by=col}}",
            ),
            (
                "a }} b",
                Problem.TEMPLATE_SYNTAX,
                1,
                "unbalanced or unsupported braces; a tag is {{name}}, {{#rows}}, {{#group by=col}}",
            ),
            (
                "{{#rows}}{{nope}}{{/rows}}",
                Problem.TEMPLATE_UNKNOWN_VARIABLE,
                1,
                "unknown variable 'nope'; the query provides: section, title, depth, p",
            ),
            (
                "{{title}}",
                Problem.TEMPLATE_UNKNOWN_VARIABLE,
                1,
                "column title is only available inside {{#rows}} (or as the column of a group)",
            ),
            (
                "{{#group by=section}}{{title}}{{/group}}",
                Problem.TEMPLATE_UNKNOWN_VARIABLE,
                1,
                "column title is only available inside {{#rows}} (or as the column of a group)",
            ),
            ("{{indent}}", Problem.TEMPLATE_SYNTAX, 1, "{{indent}} is for rows: use it inside {{#rows}}"),
        ],
    )
    def test_one_error_per_mistake(self, text: str, problem: Problem, line: int, detail: str) -> None:
        e = Telos.refused(lambda: ViewTemplate.parse(Path("t.template.md"), text, self.VARS, ("p",)))
        assert (e.problem, e.line, e.detail) == (problem, line, detail)

    def test_indent_needs_a_depth_column(self) -> None:
        e = Telos.refused(lambda: ViewTemplate.parse(Path("t"), "{{#rows}}{{indent}}{{/rows}}", ("title",), ()))
        assert (e.problem, e.detail) == (
            Problem.TEMPLATE_UNKNOWN_VARIABLE,
            "{{indent}} needs a depth column in the query",
        )

    def test_a_non_integer_depth_fails_the_render_naming_the_row(self) -> None:
        view = RuleFolder.load(Telos.FIXTURES).views[0]
        rows = [{"depth": "0", "title": "a", "summary": ""}, {"depth": "x", "title": "b", "summary": ""}]
        with pytest.raises(
            ViewRenderError, match=r"^view concept-detail row 2: depth 'x' is not a non-negative integer$"
        ):
            ViewRenderer.render(view, rows, {})

    def test_standalone_block_tags_leave_no_blank_line(self) -> None:
        template = ViewTemplate.parse(Path("t"), "{{#rows}}\n- {{title}}\n{{/rows}}\n", ("title",), ())
        view = ViewFile(RuleFolder.load(Telos.FIXTURES).views[0].spec, template, "")
        assert ViewRenderer.render(view, [{"title": "a"}, {"title": "b"}], {}).text == "- a\n- b\n"


@pytest.mark.unit
class TestSuitePatches:
    def test_a_suite_case_patch_is_the_turtle_it_adds(self) -> None:
        case = RuleFolder.load(Telos.FIXTURES).cases[0]
        added = Harness.triples(
            json.loads((Telos.FIXTURES / "tests" / "playbook.jsonl").read_text().splitlines()[0])["add"]
        )
        assert list(case.patch) == [graph_messages_pb2.PatchOperation(add=GraphTerms.triple_from_ox(t)) for t in added]
