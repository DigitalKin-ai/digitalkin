"""A LOCAL gate projects ``?focus``: refused at registration and as a call gate, on the engine, over gRPC and live."""

from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Backend, Harness

from digitalkin.services.graph import DefinitionInvalidError, GateViolationError, GraphStrategy

pytestmark = [
    pytest.mark.service_knowledge_graph,
    pytest.mark.comp_services,
    pytest.mark.parity,
    pytest.mark.timeout(60),
]

BAD = f"<{EX}bad>"
NEXT = f"<{EX}next>"
DATA = "GRAPH {{data}}"


class Shapes:
    """Gates that do not project ``?focus`` (refused as LOCAL) and gates that do, or need not (accepted)."""

    NOT_PROJECTED: ClassVar[dict[str, str]] = {
        "where_only": f"SELECT ?o WHERE {{ {DATA} {{ ?focus {BAD} ?o }} }}",
        "star_with_focus_in_filter_only": f"SELECT * WHERE {{ {DATA} {{ ?s {BAD} ?o }} FILTER(?s = $focus) }}",
        "outer_select_drops_what_the_subquery_projects": (
            f"SELECT ?o WHERE {{ {{ SELECT ?focus ?o WHERE {{ {DATA} {{ ?focus {BAD} ?o }} }} }} }}"
        ),
        "dollar_form": f"SELECT ?o WHERE {{ {DATA} {{ $focus {BAD} ?o }} }}",
    }
    PROJECTED: ClassVar[dict[str, str]] = {
        "projected": f"SELECT ?focus WHERE {{ {DATA} {{ ?focus {BAD} ?o }} }}",
        "star_with_focus_in_a_pattern": f"SELECT * WHERE {{ {DATA} {{ ?focus {BAD} ?o }} }}",
        "outer_projects_what_the_subquery_drops": (
            f"SELECT ?focus WHERE {{ {{ SELECT ?o WHERE {{ {DATA} {{ ?focus {BAD} ?o }} }} }} {DATA} {{ ?focus {BAD} ?o }} }}"
        ),
        "projected_with_other_variables": f"SELECT ?o ?focus WHERE {{ {DATA} {{ ?focus {BAD} ?o }} }}",
    }
    ASK = f"ASK {{ {DATA} {{ ?focus {BAD} ?o }} }}"
    GLOBAL = f"SELECT ?s WHERE {{ {DATA} {{ ?s {BAD} ?o }} }}"
    PATH = f"SELECT ?o WHERE {{ {DATA} {{ $focus {NEXT}+ ?o }} }}"
    BUG = (
        "BUG(back): a LOCAL gate that does not project ?focus is accepted; agreed 2026-12-10: "
        'GATE_DEFINITION_INVALID "<gate_id>: a LOCAL gate projects ?focus"'
    )

    @staticmethod
    def gate(sparql: str, pass_when: int = graph_enums_pb2.EMPTY, scope: int = 0) -> graph_messages_pb2.GateDefinition:
        return graph_messages_pb2.GateDefinition(gate_id="G", sparql=sparql, pass_when=pass_when, scope_class=scope)  # type: ignore[arg-type]

    @staticmethod
    def refusal(error: DefinitionInvalidError) -> tuple[str, str]:
        return error.reason_name, error.message


class TestRefusedGate:
    """The gate is refused with ``GATE_DEFINITION_INVALID`` and ``<gate_id>: a LOCAL gate projects ?focus``."""

    EXPECTED = ("GATE_DEFINITION_INVALID", "G: a LOCAL gate projects ?focus")

    @Backend.diverging(Shapes.BUG)
    @pytest.mark.parametrize("scope", [graph_enums_pb2.LOCAL, 0], ids=["declared-local", "unspecified"])
    @pytest.mark.parametrize("shape", Shapes.NOT_PROJECTED)
    async def test_registration_refuses_it(self, shape: str, scope: int, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        gate = Shapes.gate(Shapes.NOT_PROJECTED[shape], scope=scope)
        with pytest.raises(DefinitionInvalidError) as refused:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert Shapes.refusal(refused.value) == self.EXPECTED

    @Backend.diverging(Shapes.BUG)
    @pytest.mark.parametrize("shape", Shapes.NOT_PROJECTED)
    async def test_a_call_gate_of_a_patch_is_refused_and_nothing_is_written(self, shape: str, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        gate = Shapes.gate(Shapes.NOT_PROJECTED[shape], scope=graph_enums_pb2.LOCAL)
        with pytest.raises((DefinitionInvalidError, GateViolationError)) as refused:
            await alice.apply_patch(Req.patch("g", ("a", "bad", "x"), call_gates=[gate]))
        assert isinstance(refused.value, DefinitionInvalidError)
        assert Shapes.refusal(refused.value) == self.EXPECTED
        assert await Build.content(alice) == []

    @Backend.diverging(Shapes.BUG)
    async def test_a_call_gate_of_a_validation_is_refused(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        gate = Shapes.gate(Shapes.NOT_PROJECTED["where_only"], scope=graph_enums_pb2.LOCAL)
        request = graph_dto_pb2.ValidateRequest(ref=Build.ref("g"), whole_graph=True, call_gates=[gate])
        with pytest.raises((DefinitionInvalidError, GateViolationError)) as refused:
            await alice.validate(request)
        assert isinstance(refused.value, DefinitionInvalidError)
        assert Shapes.refusal(refused.value) == self.EXPECTED

    @Backend.diverging(Shapes.BUG)
    async def test_the_other_gates_of_the_set_are_not_registered(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        gates = [Req.gate("OK-GATE"), Shapes.gate(Shapes.NOT_PROJECTED["where_only"], scope=graph_enums_pb2.LOCAL)]
        with pytest.raises(DefinitionInvalidError) as refused:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=gates))
        assert Shapes.refusal(refused.value) == self.EXPECTED


class TestAcceptedGate:
    """A gate that projects ``?focus``, an ASK, a GLOBAL or a PATH gate is accepted and judges as before."""

    @staticmethod
    async def verdict(
        alice: GraphStrategy, gate: graph_messages_pb2.GateDefinition, path: str, triple: Any
    ) -> list[Any]:
        if path == "registered":
            sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
            await alice.create_graph(Req.create(gate_set_sha256=sha))
            call_gates = []
        else:
            await alice.create_graph(Req.create())
            call_gates = [gate]
        try:
            report = (await alice.apply_patch(Req.patch("g", triple, call_gates=call_gates))).gate_report
        except GateViolationError as refused:
            report = refused.gate_report
        return [(v.gate_id, v.status, v.row_count) for v in report.verdicts]

    @pytest.mark.parametrize("path", ["registered", "call"])
    @pytest.mark.parametrize(
        ("triple", "expected"),
        [
            (("a", "ok", "x"), [("G", graph_enums_pb2.PASS, 0)]),
            (("a", "bad", "x"), [("G", graph_enums_pb2.FAIL, 1)]),
        ],
        ids=["passing", "failing"],
    )
    @pytest.mark.parametrize("scope", [graph_enums_pb2.LOCAL, 0], ids=["declared-local", "unspecified"])
    @pytest.mark.parametrize("shape", Shapes.PROJECTED)
    async def test_a_select_projecting_the_focus(
        self, shape: str, scope: int, triple: Any, expected: list[Any], path: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        gate = Shapes.gate(Shapes.PROJECTED[shape], scope=scope)
        assert await self.verdict(alice, gate, path, triple) == expected

    @pytest.mark.parametrize("path", ["registered", "call"])
    @pytest.mark.parametrize(
        ("triple", "expected"),
        [
            (("a", "ok", "x"), [("G", graph_enums_pb2.PASS, 0)]),
            (("a", "bad", "x"), [("G", graph_enums_pb2.FAIL, 1)]),
        ],
        ids=["passing", "failing"],
    )
    @pytest.mark.parametrize("scope", [graph_enums_pb2.LOCAL, 0], ids=["declared-local", "unspecified"])
    async def test_a_local_ask_has_no_projection(
        self, scope: int, triple: Any, expected: list[Any], path: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        gate = Shapes.gate(Shapes.ASK, graph_enums_pb2.ASK_FALSE, scope)
        assert await self.verdict(alice, gate, path, triple) == expected

    @pytest.mark.parametrize(
        ("triple", "expected"),
        [
            (("a", "ok", "x"), [("G", graph_enums_pb2.PASS, 0)]),
            (("a", "bad", "x"), [("G", graph_enums_pb2.FAIL, 1)]),
        ],
        ids=["passing", "failing"],
    )
    async def test_a_global_gate_needs_no_focus(self, triple: Any, expected: list[Any], harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        gate = Shapes.gate(Shapes.GLOBAL, scope=graph_enums_pb2.GLOBAL)
        registered = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert [(g.gate_id, g.scope_class) for g in registered.gates] == [("G", graph_enums_pb2.GLOBAL)]
        assert await self.verdict(alice, gate, "call", triple) == expected

    async def test_a_path_gate_that_does_not_project_the_focus_is_registered(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        gate = Shapes.gate(Shapes.PATH, scope=graph_enums_pb2.PATH)
        registered = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert [(g.gate_id, g.scope_class) for g in registered.gates] == [("G", graph_enums_pb2.PATH)]
