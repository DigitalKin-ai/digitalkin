"""Gate verdicts the engine and the shard must agree on: query shapes, bound GLOBAL gates, the cause of a GATE_ERROR."""

import itertools
import time
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Backend, Harness

from digitalkin.services.graph import GateViolationError, GraphStrategy

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]

Verdicts = list[tuple[str, int, int]]


class Shapes:
    """Gate queries the back could not evaluate: ``COUNT(*)``, ``SELECT *``, a sub-query projecting ``?focus``."""

    BAD = f"<{EX}bad>"
    COUNT_STAR = (
        (
            f"SELECT ?focus WHERE {{ {{ SELECT ?focus (COUNT(*) AS ?n) WHERE {{ GRAPH {{{{data}}}} {{ ?focus {BAD} ?o }} }}"
            " GROUP BY ?focus } FILTER(?n > 0) }"
        ),
        graph_enums_pb2.LOCAL,
    )
    COUNT_STAR_GLOBAL = (
        f"SELECT (COUNT(*) AS ?n) WHERE {{ GRAPH {{{{data}}}} {{ ?s {BAD} ?o }} }} HAVING (COUNT(*) > 0)",
        graph_enums_pb2.GLOBAL,
    )
    SELECT_STAR = (f"SELECT * WHERE {{ GRAPH {{{{data}}}} {{ ?focus {BAD} ?o }} }}", graph_enums_pb2.LOCAL)
    SUBQUERY_FOCUS = (
        f"SELECT ?focus WHERE {{ {{ SELECT ?focus ?o WHERE {{ GRAPH {{{{data}}}} {{ ?focus {BAD} ?o }} }} }} }}",
        graph_enums_pb2.LOCAL,
    )

    @staticmethod
    def gate(sparql: str, **kw: Any) -> graph_messages_pb2.GateDefinition:
        return graph_messages_pb2.GateDefinition(gate_id="G", sparql=sparql, pass_when=graph_enums_pb2.EMPTY, **kw)

    @staticmethod
    def verdicts(report: graph_messages_pb2.GateReport) -> Verdicts:
        return [(v.gate_id, v.status, v.row_count) for v in report.verdicts]

    @classmethod
    async def write(
        cls, alice: GraphStrategy, gate: graph_messages_pb2.GateDefinition, path: str, triple: tuple[str, str, str]
    ) -> tuple[str, Verdicts]:
        """Write ``triple`` under ``gate``, called with the write or registered and bound to the graph.

        Args:
            alice: The caller.
            gate: The gate.
            path: ``call`` or ``registered``.
            triple: The triple added.

        Returns:
            ``committed`` or ``refused`` and the verdicts of the receipt.
        """
        if path == "registered":
            sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
            await alice.create_graph(Req.create(gate_set_sha256=sha))
            call_gates = []
        else:
            await alice.create_graph(Req.create())
            call_gates = [gate]
        try:
            written = await alice.apply_patch(Req.patch("g", triple, call_gates=call_gates))
        except GateViolationError as refused:
            return "refused", cls.verdicts(refused.gate_report)
        return "committed", cls.verdicts(written.gate_report)


@pytest.mark.parity
class TestGateQueryShapes:
    """The same verdict on the engine, over gRPC and on the shard, for a passing and a failing write."""

    @pytest.mark.parametrize(
        ("shape", "path"),
        [
            *itertools.product(["COUNT_STAR", "SELECT_STAR", "SUBQUERY_FOCUS"], ["call", "registered"]),
            ("COUNT_STAR_GLOBAL", "call"),
        ],
    )
    @pytest.mark.parametrize(
        ("triple", "outcome", "verdict"),
        [
            (("a", "ok", "x"), "committed", (graph_enums_pb2.PASS, 0)),
            (("a", "bad", "x"), "refused", (graph_enums_pb2.FAIL, 1)),
        ],
        ids=["passing", "failing"],
    )
    async def test_the_verdict_is_the_same_on_every_backend(
        self,
        shape: str,
        path: str,
        triple: tuple[str, str, str],
        outcome: str,
        verdict: tuple[int, int],
        harness: Harness,
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        sparql, scope = getattr(Shapes, shape)
        gate = Shapes.gate(sparql, scope_class=scope)
        assert await Shapes.write(alice, gate, path, triple) == (outcome, [("G", *verdict)])
        content = await Build.content(alice)
        assert content == ([[f"{EX}a", f"{EX}ok", f"{EX}x"]] if outcome == "committed" else [])


@pytest.mark.parity
class TestBoundGlobalGate:
    """A GLOBAL gate of a bound set runs at the stages it lists (``GateStage``)."""

    GLOBAL = f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}"
    BUG = (
        "BUG(back): a bound GLOBAL gate with STAGE_EDIT is ignored on writes; GateStage says a gate applies to the "
        "stages it lists (decided 2026-12-09)"
    )
    UNSTAGED = (
        "BUG(back): a bound GLOBAL gate listing no stage runs on every write since be9bac1f; it reads the whole graph, "
        "so it runs in the audit only (decided 2026-12-11)"
    )

    @classmethod
    async def bound(cls, alice: GraphStrategy, stages: list[int]) -> None:
        """Alice's graph ``g``, bound to a set of the one GLOBAL gate ``G`` running at ``stages``."""
        gate = Shapes.gate(cls.GLOBAL, stages=stages, scope_class=graph_enums_pb2.GLOBAL)
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
        await alice.create_graph(Req.create(gate_set_sha256=sha))

    @Backend.diverging(BUG)
    async def test_a_gate_listing_the_edit_stage_refuses_a_violating_patch(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.bound(alice, [graph_enums_pb2.STAGE_EDIT])
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(Req.patch("g", ("a", "bad", "x")))
        assert (refused.value.reason_name, Shapes.verdicts(refused.value.gate_report)) == (
            "GATE_VIOLATION",
            [("G", graph_enums_pb2.FAIL, 1)],
        )
        assert await Build.content(alice) == []

    @Backend.diverging(BUG)
    async def test_a_gate_listing_the_edit_stage_reports_its_pass_on_a_clean_patch(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.bound(alice, [graph_enums_pb2.STAGE_EDIT])
        written = await alice.apply_patch(Req.patch("g", ("a", "ok", "x")))
        assert Shapes.verdicts(written.gate_report) == [("G", graph_enums_pb2.PASS, 0)]

    @classmethod
    async def audited_only(cls, alice: GraphStrategy) -> None:
        """A violating patch commits with no verdict of ``G``; the audit fails on it."""
        written = await alice.apply_patch(Req.patch("g", ("a", "bad", "x")))
        assert Shapes.verdicts(written.gate_report) == []
        audit = await alice.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref("g"), whole_graph=True))
        assert (
            graph_enums_pb2.ValidationVerdict.Name(audit.verdict),
            Shapes.verdicts(audit.report),
        ) == ("AUDIT_FAIL", [("G", graph_enums_pb2.FAIL, 1)])

    async def test_a_gate_listing_the_audit_stage_reports_only_in_an_audit(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.bound(alice, [graph_enums_pb2.STAGE_AUDIT])
        await self.audited_only(alice)

    @Backend.diverging(UNSTAGED)
    async def test_a_gate_listing_no_stage_reports_only_in_an_audit(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.bound(alice, [])
        await self.audited_only(alice)

    @Backend.diverging(UNSTAGED)
    async def test_list_gates_names_a_gate_listing_no_stage_at_the_audit_only(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        gate = Shapes.gate(self.GLOBAL, scope_class=graph_enums_pb2.GLOBAL)
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
        listed = {
            graph_enums_pb2.GateStage.Name(stage): [
                g.gate_id
                for g in (
                    await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=sha, stage=stage))
                ).gates
            ]
            for stage in (graph_enums_pb2.STAGE_EDIT, graph_enums_pb2.STAGE_IMPORT, graph_enums_pb2.STAGE_AUDIT)
        }
        assert listed == {"STAGE_EDIT": [], "STAGE_IMPORT": [], "STAGE_AUDIT": ["G"]}


@pytest.mark.parity
class TestFocusedInvariant:
    """An invariant over the whole graph written from ``$focus`` refuses the write that breaks it (bound, no stage)."""

    DATA = "GRAPH {{data}}"
    GATES: ClassVar[dict[str, str]] = {
        "unique": f"SELECT ?focus WHERE {{ {DATA} {{ ?focus <{EX}email> ?e . ?other <{EX}email> ?e "
        "FILTER(?other != ?focus) } }",
        "one-root": f"SELECT ?focus WHERE {{ {DATA} {{ ?focus <{EX}kind> ?c . ?other <{EX}kind> ?c "
        f"FILTER(?c = <{EX}root> && ?other != ?focus) }} }}",
        "at-most-two": f"SELECT ?focus WHERE {{ {DATA} {{ ?focus <{EX}kind> <{EX}seat> }} {{ SELECT (COUNT(?s) AS ?n) "
        f"WHERE {{ {DATA} {{ ?s <{EX}kind> <{EX}seat> }} }} }} FILTER(?n > 2) }}",
    }

    @pytest.mark.parametrize(
        ("gate", "first", "breaking", "clean"),
        [
            ("unique", [("a", "email", "x")], ("b", "email", "x"), ("b", "email", "y")),
            ("one-root", [("a", "kind", "root")], ("b", "kind", "root"), ("b", "kind", "leaf")),
            ("at-most-two", [("a", "kind", "seat"), ("b", "kind", "seat")], ("c", "kind", "seat"), ("c", "kind", "x")),
        ],
    )
    async def test_the_breaking_write_is_refused_and_the_clean_one_committed(
        self,
        gate: str,
        first: list[tuple[str, str, str]],
        breaking: tuple[str, str, str],
        clean: tuple[str, str, str],
        harness: Harness,
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        registered = await alice.register_gates(
            graph_dto_pb2.RegisterGatesRequest(gates=[Shapes.gate(self.GATES[gate])])
        )
        assert [g.scope_class for g in registered.gates] == [graph_enums_pb2.LOCAL]
        await alice.create_graph(Req.create(gate_set_sha256=registered.gate_set_sha256))
        await alice.apply_patch(Req.patch("g", *first))
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(Req.patch("g", breaking))
        assert Shapes.verdicts(refused.value.gate_report) == [("G", graph_enums_pb2.FAIL, 1)]
        written = await alice.apply_patch(Req.patch("g", clean))
        assert Shapes.verdicts(written.gate_report) == [("G", graph_enums_pb2.PASS, 0)]


@pytest.mark.parity
class TestOverBudgetCause:
    """An over-budget gate says so in its verdict: ``<gate_id>: over its budget of <n> ms (fail closed)``."""

    CLOSURE = f"SELECT ?s ?o WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}next>+ ?o }} }}"

    async def test_the_verdict_carries_the_budget(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        chain = Req.patch("g", *((f"n{i}", "next", f"n{i + 1}") for i in range(150)))
        await alice.apply_patch(chain)
        if not harness.live:
            ticks = itertools.count()
            harness.db.clock = lambda: float(next(ticks))
        gate = Shapes.gate(self.CLOSURE, budget_ms=1)
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(Req.patch("g", ("a", "ok", "x"), call_gates=[gate]))
        harness.db.clock = time.perf_counter
        (verdict,) = refused.value.gate_report.verdicts
        assert (verdict.gate_id, verdict.status, verdict.over_budget, list(verdict.hints)) == (
            "G",
            graph_enums_pb2.GATE_ERROR,
            True,
            ["G: over its budget of 1 ms (fail closed)"],
        )
        assert len(await Build.content(alice)) == 150
