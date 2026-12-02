"""DEV-1060 (T-N3-1 without billing): a module reading and writing ``context.graph`` without the toolkit shares one
organization graph with ``GraphTools``: each sees the other's writes, and a bad write is refused the same way."""

from collections.abc import Iterator

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2

from digitalkin.community.agno.toolkits.graph import EntityIn, GraphTools, TripleIn
from digitalkin.services.graph import DefaultGraph, GateViolationError, VersionConflictError
from digitalkin.services.graph.client import IRI, KnowledgeGraph, Literal, Patch
from tests.community.agno.toolkits.graph_support import Out, Setup

pytestmark = pytest.mark.unit


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


class Board:
    """The second consumer: what a module does with ``context.graph`` (a ``KnowledgeGraph``), no toolkit involved."""

    KG = "kin://kg/"

    def __init__(self, user: str) -> None:
        self.kg = KnowledgeGraph(Members.admin(user))
        self.plan = self.kg.organization("plan")

    async def add_step(self, name: str, version: int, note: str = "notes") -> int:
        step = IRI(self.KG + name)
        patch = Patch().add(step, IRI("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"), IRI(self.KG + "Step"))
        written = await self.plan.patch(patch.add(step, IRI(self.KG + note), Literal("x")), expected_version=version)
        return written.graph.version

    async def has_step(self, name: str) -> bool:
        return await self.kg.ask(f"ASK {{ <{self.KG}{name}> a <{self.KG}Step> }}", over=[self.plan])


class Members:
    @staticmethod
    def admin(user: str) -> DefaultGraph:
        return DefaultGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id=f"users:{user}",
            organization_id="organizations:acme-00000000",
            org_role=common_enums_pb2.ORG_ADMIN,
            db=Setup.db,
        )

    @staticmethod
    async def toolkit() -> GraphTools:
        return await Setup.strict(Members.admin("alice"))

    @staticmethod
    async def version(kit: GraphTools) -> int:
        return Out.ok(await kit.describe(graph_id="plan", scope="organization"))["graph"]["version"]


class TestSharedOrganizationGraph:
    async def test_each_consumer_reads_the_other_s_writes(self) -> None:
        kit, board = await Members.toolkit(), Board("bob")
        Out.ok(await kit.edit("plan", "organization", add_entities=[EntityIn(uri="by_kit", rdf_type="Step")]))
        assert await board.has_step("by_kit")
        version = await board.add_step("by_board", await Members.version(kit), note="note")
        assert await Members.version(kit) == version
        found = Out.ok(await kit.search(["plan"], "organization", sparql="SELECT ?s WHERE { ?s a kg:Step }"))
        assert {row["s"] for row in found["rows"]} == {"by_kit", "by_board"}

    async def test_a_bad_write_is_refused_the_same_way(self) -> None:
        kit, board = await Members.toolkit(), Board("bob")
        Out.ok(await kit.edit("plan", "organization", add_entities=[EntityIn(uri="by_kit", rdf_type="Step")]))
        head = await Members.version(kit)
        with pytest.raises(GateViolationError) as refused:
            await board.add_step("by_board", head)
        (vocab,) = [v for v in refused.value.gate_report.verdicts if v.gate_id == "CLOSED-VOCAB"]
        typo = EntityIn(uri="by_board", rdf_type="Step", properties=[TripleIn(predicate="notes", object="x")])
        kit_refusal = Out.refused(await kit.edit("plan", "organization", add_entities=[typo], expected_version=head))
        (kit_vocab,) = [g for g in kit_refusal["gates"] if g["gate"] == "CLOSED-VOCAB"]
        assert kit_vocab["hints"] == list(vocab.hints)

    async def test_a_stale_version_is_refused_the_same_way(self) -> None:
        kit, board = await Members.toolkit(), Board("bob")
        Out.ok(await kit.edit("plan", "organization", add_entities=[EntityIn(uri="by_kit", rdf_type="Step")]))
        head = await Members.version(kit)
        await board.add_step("by_board", head, note="note")
        with pytest.raises(VersionConflictError) as conflict:
            await board.add_step("again", head, note="note")
        step = EntityIn(uri="by_kit_2", rdf_type="Step")
        kit_refusal = Out.refused(await kit.edit("plan", "organization", add_entities=[step], expected_version=head))
        assert kit_refusal["reason"] == conflict.value.reason_name
