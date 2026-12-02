"""``drop_graph`` over a real ``KnowledgeGraph(DefaultGraph)``: compare-and-set, refusals, ownership, roles, scopes."""

from collections.abc import Iterator
from typing import ClassVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2

from digitalkin.community.agno.toolkits.graph import GraphTools, RolePolicy
from digitalkin.services.graph.client import GraphRef, KnowledgeGraph, Scope
from tests.community.agno.toolkits.graph_support import Look, Out, Recorder, Refusals, Roles, Setup, Telos

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_community, pytest.mark.timeout(60)]

ADMIN = common_enums_pb2.ORG_ADMIN
MEMBER = common_enums_pb2.ORG_MEMBER


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


@pytest.fixture
async def seeded() -> GraphTools:
    kit = await Setup.strict(Setup.graph())
    Out.ok(await kit.edit("main", add_entities=Telos.steps(), expected_version=0))
    return kit


class Hint:
    """The hints ``drop_graph`` adds to a service refusal."""

    NOT_FOUND: ClassVar[str] = "no such graph in this scope: call describe without graph_id to list your graphs"
    PURGING: ClassVar[str] = "the graph is already dropped and being purged: nothing is left to delete"
    CONFLICT: ClassVar[str] = "the graph changed since you read it: call describe, check it, then retry its version"
    RESPONSIBLE: ClassVar[str] = (
        "only the graph's responsible or an organization admin can delete an organization graph"
    )
    ROLE: ClassVar[str] = "your role may not delete this graph: ask an organization admin to do it"


@pytest.mark.contract
class TestDrop:
    async def test_a_drop_answers_the_receipt_and_the_graph_is_gone(self, seeded: GraphTools) -> None:
        assert Out.of(await seeded.drop_graph("main", expected_version=1)) == {
            "output": {"graph": "main", "scope": "user", "dropped_version": 2, "purge_pending": True},
            "metadata": {
                "success": True,
                "tool": "drop",
                "summary": {"operation": "drop", "graph": "main", "scope": "user", "version": 2},
            },
        }
        assert Out.ok(await seeded.describe())["graphs"] == []
        assert Out.ok(await seeded.describe(graph_id="main", budget_tokens=50))["graph"]["exists"] is False
        refusal = Out.refused(await seeded.search(["main"], sparql="SELECT ?s WHERE { ?s ?p ?o }"))
        assert (refusal["family"], refusal["reason"]) == ("not_found", "GRAPH_NOT_FOUND")

    async def test_a_stale_version_drops_nothing_and_gives_the_head(self, seeded: GraphTools) -> None:
        raw = await seeded.drop_graph("main", expected_version=5)
        assert Out.refused(raw) == Refusals.service(
            "version_conflict",
            "VERSION_CONFLICT",
            "expected version 5, head is 1",
            hints=[Hint.CONFLICT],
            versions={"expected": 5, "actual": 1},
            patch=[{"action": "set_expected_version", "value": 1, "then": "describe or validate, then retry"}],
        )
        assert Out.summary(raw) == {"operation": "drop", "graph": "main", "scope": "user", "version": 1}
        assert await Look.head(seeded) == (1, 3)

    async def test_an_unknown_graph_is_not_found(self, seeded: GraphTools) -> None:
        assert Out.refused(await seeded.drop_graph("nope", expected_version=1)) == Refusals.service(
            "not_found", "GRAPH_NOT_FOUND", "graph 'nope' not found", hints=[Hint.NOT_FOUND]
        )

    async def test_a_second_drop_is_refused_as_already_purging(self, seeded: GraphTools) -> None:
        Out.ok(await seeded.drop_graph("main", expected_version=1))
        assert Out.refused(await seeded.drop_graph("main", expected_version=2)) == Refusals.service(
            "not_found", "GRAPH_PURGING", "graph 'main' is being purged", hints=[Hint.PURGING]
        )

    async def test_a_drop_sends_one_drop_request_with_a_key_and_the_version(self) -> None:
        recorder = Setup.graph(engine=Recorder)
        kit = GraphTools(recorder)
        Out.ok(await kit.import_graph("g", content="<kin://kg/a> <kin://kg/b> <kin://kg/c> .", format="ntriples"))
        recorder.requests.clear()
        Out.ok(await kit.drop_graph("g", expected_version=1))
        (sent,) = recorder.requests
        assert isinstance(sent, graph_dto_pb2.DropGraphRequest)
        assert (sent.ref.graph_id, sent.expected_version, len(sent.idempotency_key) >= 16) == ("g", 1, True)


@pytest.mark.security
class TestOwnership:
    @staticmethod
    async def organization_graph() -> GraphTools:
        """An organization graph ``main`` written by the admin ``root`` (its responsible), at version 1.

        Returns:
            The admin's toolkit.
        """
        admin = Roles.kit(ADMIN, "root", RolePolicy())
        Out.ok(await admin.edit("main", scope="organization", add_entities=Telos.steps()))
        return admin

    async def test_a_member_who_is_not_responsible_drops_nothing(self) -> None:
        admin = await self.organization_graph()
        member = GraphTools(Setup.graph("bob", role=MEMBER), Roles.context({"org_role": MEMBER}))
        assert Out.refused(
            await member.drop_graph("main", scope="organization", expected_version=1)
        ) == Refusals.service(
            "permission",
            "NOT_RESPONSIBLE",
            "ARCHIVE is reserved to the graph's responsible and the admins",
            hints=[Hint.RESPONSIBLE],
        )
        assert await Look.head(admin, scope="organization") == (1, 3)

    async def test_the_responsible_member_drops_it(self) -> None:
        admin = await self.organization_graph()
        await (
            KnowledgeGraph(Setup.graph("root", role=ADMIN))
            .handle(GraphRef(scope=Scope.ORGANIZATIONS, graph_id="main"))
            .acl.set_responsible("users:bob")
        )
        member = GraphTools(Setup.graph("bob", role=MEMBER), Roles.context({"org_role": MEMBER}))
        out = Out.ok(await member.drop_graph("main", scope="organization", expected_version=1))
        assert out == {"graph": "main", "scope": "organization", "dropped_version": 2, "purge_pending": True}
        assert Out.ok(await admin.describe(scope="organization"))["graphs"] == []

    async def test_an_admin_drops_a_graph_another_user_is_responsible_for(self) -> None:
        await self.organization_graph()
        other = Roles.kit(ADMIN, "carol", RolePolicy())
        out = Out.ok(await other.drop_graph("main", scope="organization", expected_version=1))
        assert (out["scope"], out["dropped_version"]) == ("organization", 2)

    async def test_the_role_policy_refuses_a_member_before_any_request(self) -> None:
        admin = await self.organization_graph()
        recorder = Setup.graph("bob", role=MEMBER, engine=Recorder)
        raw = await Roles.kit(MEMBER, "bob", graph=recorder).drop_graph(
            "main", scope="organization", expected_version=1
        )
        assert Out.refused(raw) == Refusals.service(
            "permission", "ROLE_DENIED", "member may not write organization:main", hints=[Hint.ROLE]
        )
        assert recorder.requests == []
        assert await Look.head(admin, scope="organization") == (1, 3)


@pytest.mark.contract
class TestScopes:
    TURTLE: ClassVar[str] = "@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b .\n"

    async def test_a_mission_drop_takes_only_the_graph_of_the_mission(self) -> None:
        kit = GraphTools(Setup.graph(), Setup.context(), per_mission_graphs=True)
        Out.ok(await kit.import_graph("case", scope="mission", content=self.TURTLE))
        Out.ok(await kit.import_graph("case", content=self.TURTLE))
        raw = await kit.drop_graph("case", scope="mission", expected_version=1)
        assert Out.ok(raw) == {"graph": "case", "scope": "mission", "dropped_version": 2, "purge_pending": True}
        assert Out.summary(raw)["stored_as"].endswith("-case")
        assert [g["graph_id"] for g in Out.ok(await kit.describe())["graphs"]] == ["case"]
        assert await Look.head(kit, "case") == (1, 1)

    async def test_without_per_mission_graphs_mission_drops_the_user_graph(self) -> None:
        kit = GraphTools(Setup.graph(), Setup.context())
        Out.ok(await kit.import_graph("case", content=self.TURTLE))
        out = Out.ok(await kit.drop_graph("case", scope="mission", expected_version=1))
        assert (out["scope"], out["dropped_version"]) == ("user", 2)
        assert Out.ok(await kit.describe())["graphs"] == []

    async def test_a_user_graph_of_another_user_is_not_found(self) -> None:
        Out.ok(await GraphTools(Setup.graph("bob")).import_graph("case", content=self.TURTLE))
        refusal = Out.refused(await GraphTools(Setup.graph("alice")).drop_graph("case", expected_version=1))
        assert (refusal["reason"], refusal["hints"]) == ("GRAPH_NOT_FOUND", [Hint.NOT_FOUND])
        assert await Look.head(GraphTools(Setup.graph("bob")), "case") == (1, 1)
