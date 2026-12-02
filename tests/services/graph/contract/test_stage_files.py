"""A ``# @stages`` tag in a ``.sparql`` gate file: the engine, the gRPC path and the shard follow the stages it lists.

The gates are LOCAL: a bound GLOBAL gate still runs at the audit stage only on the shard (see ``test_gate_verdicts``).
"""

import json
from pathlib import Path

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import GateViolationError, GraphStrategy
from digitalkin.services.graph.rules import RuleFolder, RulePinner, SuiteFailedError

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class StageFiles:
    """A rules folder of one LOCAL gate file ``NO-BAD`` that fails on any ``ex:bad`` triple."""

    GATE = f"""# @id NO-BAD
# @version 1
# @kind gate
# @class local
# @code NO_BAD
@@STAGES@@# @message No bad triple.
SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ $focus <{EX}bad> ?o }} }}
"""
    BAD = f"<{EX}a> <{EX}bad> <{EX}x> ."

    @classmethod
    def folder(cls, tmp_path: Path, stages: str, suite: list[dict[str, object]] | None = None) -> RuleFolder:
        """Write the gate (``stages`` is the ``@stages`` value, empty for no tag) and an optional suite, then load."""
        (tmp_path / "gates").mkdir()
        (tmp_path / "gates" / "no-bad.sparql").write_text(
            cls.GATE.replace("@@STAGES@@", f"# @stages {stages}\n" if stages else "")
        )
        if suite:
            (tmp_path / "tests").mkdir()
            (tmp_path / "tests" / "s.jsonl").write_text("".join(json.dumps(c) + "\n" for c in suite))
        return RuleFolder.load(tmp_path)

    @classmethod
    async def bound(cls, alice: GraphStrategy, folder: RuleFolder) -> None:
        """Pin the folder and create graph ``g`` bound to its gate set."""
        pinned = await RulePinner.pin(alice, folder)
        await alice.create_graph(Req.create(gate_set_sha256=pinned.gate_set_sha256))

    @staticmethod
    async def audit(alice: GraphStrategy) -> tuple[str, list[tuple[str, int]]]:
        """The verdict name and the ``(gate, status)`` pairs of a whole-graph audit of ``g``."""
        result = await alice.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref("g"), whole_graph=True))
        return (
            graph_enums_pb2.ValidationVerdict.Name(result.verdict),
            [(v.gate_id, v.status) for v in result.report.verdicts],
        )


@pytest.mark.parity
class TestStageFiles:
    async def test_a_gate_limited_to_audit_lets_a_violating_patch_through_and_reports_in_an_audit(
        self, harness: Harness, tmp_path: Path
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await StageFiles.bound(alice, StageFiles.folder(tmp_path, "audit"))
        written = await alice.apply_patch(Req.patch("g", ("a", "bad", "x")))
        assert list(written.gate_report.verdicts) == []
        assert await StageFiles.audit(alice) == ("AUDIT_FAIL", [("NO-BAD", graph_enums_pb2.FAIL)])

    async def test_a_gate_limited_to_edit_refuses_the_patch_and_is_silent_in_an_audit(
        self, harness: Harness, tmp_path: Path
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await StageFiles.bound(alice, StageFiles.folder(tmp_path, "edit"))
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(Req.patch("g", ("a", "bad", "x")))
        assert [(v.gate_id, v.status) for v in refused.value.gate_report.verdicts] == [("NO-BAD", graph_enums_pb2.FAIL)]
        await alice.apply_patch(Req.patch("g", ("a", "ok", "x")))
        assert await StageFiles.audit(alice) == ("AUDIT_PASS", [])

    async def test_a_gate_without_the_tag_runs_at_every_stage(self, harness: Harness, tmp_path: Path) -> None:
        alice = await harness.caller("alice", "org-a")
        await StageFiles.bound(alice, StageFiles.folder(tmp_path, ""))
        with pytest.raises(GateViolationError):
            await alice.apply_patch(Req.patch("g", ("a", "bad", "x")))

    @pytest.mark.parametrize(
        ("stages", "case", "ok"),
        [
            ("edit", {"add": StageFiles.BAD, "expect": "fail", "failing": ["NO-BAD"]}, True),
            ("audit", {"add": StageFiles.BAD, "expect": "pass", "failing": []}, True),
            ("audit", {"audit": True, "expect": "fail", "failing": ["NO-BAD"]}, True),
            ("edit", {"audit": True, "expect": "pass", "failing": []}, True),
            ("audit", {"add": StageFiles.BAD, "expect": "fail"}, False),
        ],
        ids=[
            "edit-by-patch",
            "audit-skipped-by-patch",
            "audit-by-audit",
            "edit-skipped-by-audit",
            "audit-not-testable-by-patch",
        ],
    )
    async def test_a_suite_case_runs_the_stage_of_its_kind(
        self,
        harness: Harness,
        tmp_path: Path,
        stages: str,
        case: dict[str, object],
        ok: bool,
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        if case.get("audit"):
            await alice.apply_patch(Req.patch("g", ("a", "bad", "x")))
        folder = StageFiles.folder(tmp_path, stages, [{"name": "n", **case}])
        if ok:
            await RulePinner.pin(alice, folder, replay_on=Build.ref("g"))
            return
        with pytest.raises(SuiteFailedError):
            await RulePinner.pin(alice, folder, replay_on=Build.ref("g"))
