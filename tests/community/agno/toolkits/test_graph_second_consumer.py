"""A module reading and writing ``context.graph`` without the toolkit shares one organization graph with ``GraphTools``.

Each consumer sees the other's writes, and a bad write is refused the same way (DEV-1060, T-N3-1 without billing).
"""

from collections.abc import Iterator
from typing import ClassVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2

from digitalkin.community.agno.toolkits.graph import EntityIn, GraphTools, TripleIn
from digitalkin.services.graph import GateViolationError, VersionConflictError
from digitalkin.services.graph.client import IRI, KnowledgeGraph, Literal, Patch
from tests.community.agno.toolkits.graph_support import Look, Out, Refusals, Setup

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_community, pytest.mark.timeout(60)]


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


class Board:
    """The second consumer: what a module does with ``context.graph`` (a ``KnowledgeGraph``), no toolkit involved."""

    KG: ClassVar[str] = "kin://kg/"

    def __init__(self, user: str) -> None:
        """Open the organization graph ``plan`` as an admin.

        Args:
            user: User name.
        """
        self.kg = KnowledgeGraph(Setup.graph(user, role=common_enums_pb2.ORG_ADMIN))
        self.plan = self.kg.organization("plan")

    async def add_step(self, name: str, version: int, note: str = "notes") -> int:
        """Add a typed step with a note.

        Args:
            name: Step name.
            version: Expected head.
            note: The note predicate (``notes`` is not declared).

        Returns:
            The new head.
        """
        step = IRI(self.KG + name)
        patch = Patch().add(step, IRI("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"), IRI(self.KG + "Step"))
        written = await self.plan.patch(patch.add(step, IRI(self.KG + note), Literal("x")), expected_version=version)
        return written.graph.version

    async def has_step(self, name: str) -> bool:
        """Whether a step exists.

        Args:
            name: Step name.

        Returns:
            The ASK answer.
        """
        return await self.kg.ask(f"ASK {{ <{self.KG}{name}> a <{self.KG}Step> }}", over=[self.plan])


@pytest.fixture
async def kit() -> GraphTools:
    kit = await Setup.strict(Setup.graph("alice", role=common_enums_pb2.ORG_ADMIN))
    Out.ok(await kit.edit("plan", "organization", add_entities=[EntityIn(uri="by_kit", rdf_type="Step")]))
    return kit


@pytest.mark.contract
class TestSharedOrganizationGraph:
    async def test_each_consumer_reads_the_other_s_writes(self, kit: GraphTools) -> None:
        board = Board("bob")
        assert (await board.has_step("by_kit"), await board.has_step("by_board")) == (True, False)
        assert await board.add_step("by_board", 1, note="note") == 2
        assert await Look.head(kit, "plan", "organization") == (2, 3)
        found = Out.ok(
            await kit.search(["plan"], "organization", sparql="SELECT ?s WHERE { ?s a kg:Step } ORDER BY ?s")
        )
        assert found["rows"] == [{"s": "by_board"}, {"s": "by_kit"}]
        assert await Look.ntriples(kit, "plan", "organization") == sorted([
            Look.nt("by_board", "a", "Step"),
            Look.nt("by_board", "note", '"x"'),
            Look.nt("by_kit", "a", "Step"),
        ])

    async def test_a_bad_write_is_refused_the_same_way(self, kit: GraphTools) -> None:
        board = Board("bob")
        with pytest.raises(GateViolationError) as refused:
            await board.add_step("by_board", 1)
        failed = [(v.gate_id, list(v.hints)) for v in refused.value.gate_report.verdicts if v.row_count]
        typo = EntityIn(uri="by_board", rdf_type="Step", properties=[TripleIn(predicate="notes", object="x")])
        kit_refusal = Out.refused(await kit.edit("plan", "organization", add_entities=[typo], expected_version=1))
        hint = "<kin://kg/notes> is not a declared property. Did you mean <kin://kg/note>?"
        assert failed == [("CLOSED-VOCAB", [hint])]
        assert [(g["gate"], g["hints"]) for g in kit_refusal["gates"]] == failed
        assert (refused.value.reason_name, kit_refusal["reason"]) == ("GATE_VIOLATION", "GATE_VIOLATION")
        assert await Look.head(kit, "plan", "organization") == (1, 1)

    async def test_a_stale_version_is_refused_the_same_way(self, kit: GraphTools) -> None:
        board = Board("bob")
        assert await board.add_step("by_board", 1, note="note") == 2
        with pytest.raises(VersionConflictError) as conflict:
            await board.add_step("again", 1, note="note")
        step = EntityIn(uri="by_kit_2", rdf_type="Step")
        kit_refusal = Out.refused(await kit.edit("plan", "organization", add_entities=[step], expected_version=1))
        assert (conflict.value.reason_name, conflict.value.expected_version, conflict.value.actual_version) == (
            "VERSION_CONFLICT",
            1,
            2,
        )
        assert kit_refusal == Refusals.service(
            "version_conflict",
            "VERSION_CONFLICT",
            "expected version 1, head is 2",
            versions={"expected": 1, "actual": 2},
            patch=[{"action": "set_expected_version", "value": 2, "then": "describe or validate, then retry"}],
        )
        assert await Look.head(kit, "plan", "organization") == (2, 3)
