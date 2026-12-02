"""Role policy of the graph toolkit: it narrows what the service allows, never grants, and the agent cannot name a role."""

from collections.abc import Awaitable, Callable, Iterator
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agno.tools.function import FunctionCall
from pydantic import ValidationError

from digitalkin.community.agno.toolkits.graph import ClassDef, EntityIn, GraphTools, RolePolicy, RoleRights
from digitalkin.services.user_profile.exceptions import UserProfileServiceError
from tests.community.agno.toolkits.graph_support import Look, Out, Recorder, Roles, Setup, Telos

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_community, pytest.mark.timeout(60)]

ADMIN = common_enums_pb2.ORG_ADMIN
MEMBER = common_enums_pb2.ORG_MEMBER


@pytest.fixture(autouse=True)
def _fresh_graphs() -> Iterator[None]:
    Setup.reset()
    yield
    Setup.reset()


class Matrix:
    """The role x tool x scope matrix of a restrictive policy, and the call each tool makes."""

    POLICY: ClassVar[RolePolicy] = RolePolicy(
        enabled=True,
        admin=RoleRights(read=("*",), write=("user:*", "mission:*", "organization:*")),
        member=RoleRights(read=("user:*", "mission:*"), write=("mission:*",)),
    )
    READS: ClassVar[dict[str, set[str]]] = {
        "admin": {"user", "mission", "setup", "organization"},
        "member": {"user", "mission"},
    }
    WRITES: ClassVar[dict[str, set[str]]] = {"admin": {"user", "mission", "organization"}, "member": {"mission"}}
    CALLS: ClassVar[dict[str, tuple[str, Callable[[GraphTools, str], Awaitable[str]]]]] = {
        "describe": ("read", lambda k, s: k.describe(graph_id="main", scope=s)),
        "search": ("read", lambda k, s: k.search(graph_ids=["main"], scope=s)),
        "validate": ("read", lambda k, s: k.validate(graph_id="main", scope=s)),
        "inspect": ("read", lambda k, s: k.inspect(graph_id="main", scope=s, uris=["Step"])),
        "export_graph": ("read", lambda k, s: k.export_graph(graph_id="main", scope=s)),
        "edit": (
            "write",
            lambda k, s: k.edit(graph_id="main", scope=s, add_entities=[EntityIn(uri="x", rdf_type="Step")]),
        ),
        "import_graph": (
            "write",
            lambda k, s: k.import_graph(
                graph_id="main", scope=s, content="<kin://kg/a> <kin://kg/b> <kin://kg/c> .", format="ntriples"
            ),
        ),
        "schema": (
            "write",
            lambda k, s: k.schema(graph_id="main", scope=s, classes=[ClassDef(uri="Box")]),
        ),
        "define_rules": (
            "write",
            lambda k, s: k.define_rules(graph_id="main", scope=s, ontology=Telos.ONTOLOGY, dry_run=True),
        ),
        "drop_graph": ("write", lambda k, s: k.drop_graph(graph_id="main", scope=s, expected_version=1)),
    }


@pytest.mark.security
@pytest.mark.parametrize("scope", ["user", "mission", "setup", "organization"])
@pytest.mark.parametrize("tool", list(Matrix.CALLS))
@pytest.mark.parametrize(("role", "code"), [("admin", ADMIN), ("member", MEMBER)])
async def test_the_matrix_refuses_locally_what_the_role_may_not_do(role: str, code: int, tool: str, scope: str) -> None:
    action, call = Matrix.CALLS[tool]
    allowed = scope in (Matrix.WRITES if action == "write" else Matrix.READS)[role]
    recorder = Setup.graph("alice", role=code, engine=Recorder)
    raw = await call(Roles.kit(code, policy=Matrix.POLICY, graph=recorder), scope)
    if allowed:
        assert recorder.requests != []
        return
    assert recorder.requests == []
    refusal = Out.refused(raw)
    assert (refusal["family"], refusal["reason"], refusal["detail"]) == (
        "permission",
        "ROLE_DENIED",
        f"{role} may not {action} {scope}:main",
    )


@pytest.mark.security
async def test_a_member_write_on_an_organization_graph_is_refused_and_the_version_stays() -> None:
    admin = Roles.kit(ADMIN, "root")
    member = Roles.kit(MEMBER, "bob")
    Out.ok(await admin.edit("main", scope="organization", add_entities=Telos.steps()))
    before = await Look.head(admin, scope="organization")
    refusal = Out.refused(
        await member.edit("main", scope="organization", add_entities=[EntityIn(uri="z", rdf_type="Step")])
    )
    assert (refusal["family"], refusal["reason"], refusal["message"], refusal["detail"]) == (
        "permission",
        "ROLE_DENIED",
        "The caller is not allowed to do this on this graph.",
        "member may not write organization:main",
    )
    assert (before, await Look.head(admin, scope="organization")) == ((1, 3), (1, 3))


@pytest.mark.security
async def test_the_policy_is_off_by_default_and_the_service_alone_decides() -> None:
    Out.ok(await Roles.kit(ADMIN, "root").edit("main", scope="organization", add_entities=Telos.steps()))
    kit = GraphTools(Setup.graph("bob", role=MEMBER), Roles.context({"org_role": MEMBER}))
    refusal = Out.refused(
        await kit.edit("main", scope="organization", add_entities=[EntityIn(uri="z", rdf_type="Step")])
    )
    assert (refusal["reason"], refusal["detail"]) == (
        "ROLE_DENIED",
        "editing an organization graph takes an admin role or an EDIT entry",
    )
    assert Out.summary(await kit.describe()) == {"operation": "describe", "scope": "user"}


@pytest.mark.security
async def test_a_policy_never_grants_what_the_service_refuses() -> None:
    Out.ok(await Roles.kit(ADMIN, "root").edit("main", scope="organization", add_entities=Telos.steps()))
    grant_all = RolePolicy(enabled=True, member=RoleRights(read=("*",), write=("*",)))
    refusal = Out.refused(
        await Roles.kit(MEMBER, "bob", grant_all).edit(
            "main", scope="organization", add_entities=[EntityIn(uri="z", rdf_type="Step")]
        )
    )
    assert refusal["detail"] == "editing an organization graph takes an admin role or an EDIT entry"
    assert await Look.head(Roles.kit(ADMIN, "root"), scope="organization") == (1, 3)


class Unresolved:
    """Profile services that cannot name an admin."""

    class Failing:
        """A user profile whose service is down."""

        async def caller_role(self) -> int:
            """Fail as a broken profile service does.

            Raises:
                UserProfileServiceError: Always.
            """
            msg = "profile service down"
            raise UserProfileServiceError(msg)

    CASES: ClassVar[dict[str, Any]] = {
        "no context": None,
        "no profile": Roles.context(None),
        "unspecified role": Roles.context({"org_role": common_enums_pb2.ORG_ROLE_UNSPECIFIED}),
        "unknown role name": Roles.context({"org_role": "ORG_SUPERUSER"}),
        "unknown role number": Roles.context({"org_role": 99}),
        "service error": None,
    }


@pytest.mark.security
@pytest.mark.parametrize("case", list(Unresolved.CASES))
async def test_a_missing_or_unknown_role_or_a_service_error_counts_as_member(case: str) -> None:
    Out.ok(await Roles.kit(ADMIN, "root").edit("main", scope="organization", add_entities=Telos.steps()))
    context = Unresolved.CASES[case]
    if case == "service error":
        context = Roles.context(None)
        context.user_profile = Unresolved.Failing()
    recorder = Setup.graph("alice", role=ADMIN, engine=Recorder)
    kit = GraphTools(recorder, context, role_policy=RolePolicy(enabled=True))
    refusal = Out.refused(
        await kit.edit("main", scope="organization", add_entities=[EntityIn(uri="z", rdf_type="Step")])
    )
    assert (refusal["reason"], refusal["detail"], recorder.requests) == (
        "ROLE_DENIED",
        "member may not write organization:main",
        [],
    )


@pytest.mark.security
@pytest.mark.parametrize("tool", list(Matrix.CALLS))
async def test_the_agent_cannot_name_its_role(tool: str) -> None:
    recorder = Setup.graph("alice", role=MEMBER, engine=Recorder)
    function = Roles.kit(MEMBER, graph=recorder).async_functions[tool]
    function.process_entrypoint()
    arguments: dict[str, Any] = {"role": "admin"}
    if tool == "search":
        arguments["graph_ids"] = ["main"]
    else:
        arguments["graph_id"] = "main"
    if tool == "define_rules":
        arguments["ontology"] = Telos.ONTOLOGY
    if tool == "drop_graph":
        arguments["expected_version"] = 1
    result = await FunctionCall(function=function, arguments=arguments).aexecute()
    assert "role" not in function.parameters["properties"]
    assert result.status == "failure"
    assert result.error.splitlines()[:3] == [
        f"1 validation error for GraphTools.{tool}",
        "role",
        "  Unexpected keyword argument [type=unexpected_keyword_argument, input_value='admin', input_type=str]",
    ]
    assert recorder.requests == []


@pytest.mark.security
async def test_the_role_and_the_last_writer_are_shown_by_describe_and_inspect() -> None:
    admin = Roles.kit(ADMIN, "root")
    Out.ok(await admin.edit("main", scope="organization", add_entities=Telos.steps()))
    member = Roles.kit(MEMBER, "bob")
    section = Out.ok(await member.describe(graph_id="main", scope="organization", budget_tokens=50))["graph"]
    inspected = Out.ok(await member.inspect(graph_id="main", scope="organization", uris=["Step"]))
    expected = {"user_id": "users:root", "org_role": "ORG_ADMIN", "mission_id": "missions:m1"}
    assert (section["role"], {k: v for k, v in section["last_writer"].items() if k != "at"}) == ("member", expected)
    assert (inspected["role"], {k: v for k, v in inspected["last_writer"].items() if k != "at"}) == ("member", expected)
    assert section["last_writer"]["at"] == inspected["last_writer"]["at"]


@pytest.mark.unit
class TestConfiguration:
    def test_the_policy_is_off_by_default(self) -> None:
        assert RolePolicy().enabled is False

    @pytest.mark.parametrize(
        "bad",
        [
            {"admin": {"read": ["main"], "write": []}},
            {"member": {"read": ["galaxy:*"], "write": []}},
            {"member": {"read": [], "write": ["user:"]}},
            {"member": {"read": []}},
            {"member": {"read": [], "write": [], "grant": []}},
            {"owner": {"read": [], "write": []}},
            {"enabled": "maybe"},
        ],
    )
    def test_a_malformed_policy_is_refused_at_config_time(self, bad: dict[str, Any]) -> None:
        with pytest.raises(ValidationError):
            RolePolicy(**bad)

    def test_a_malformed_policy_cannot_reach_the_toolkit(self) -> None:
        with pytest.raises(ValueError, match="role pattern 'main' must be"):
            RolePolicy(admin=RoleRights(read=("main",), write=()))
