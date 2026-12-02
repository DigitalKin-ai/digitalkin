"""DefaultGraph rights: the GraphScope matrix, GraphAction per RPC, refusal reasons and the ACL RPCs."""

import logging
from collections.abc import Awaitable, Callable
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.common.v1.common_enums_pb2 import INTERNAL, ORG_ADMIN, ORG_MEMBER, PRIVATE, PUBLIC
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.graph.v1.graph_enums_pb2 import (
    ARCHIVE,
    EDIT,
    GRANT,
    ORGANIZATIONS,
    SET_CURRENT_VERSION,
    SET_RULES,
    SETUP_VERSIONS,
    USERS,
    VIEW,
    VIEW_CURRENT,
)
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    DefaultGraph,
    EmbeddedGraphDb,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    IdempotencyKeyReusedError,
    VersionConflictError,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Matrix:
    """The action sets of the GraphScope matrix and the readers of who holds what."""

    FULL: ClassVar[list[int]] = sorted([VIEW, VIEW_CURRENT, EDIT, SET_CURRENT_VERSION, ARCHIVE, GRANT, SET_RULES])
    READ: ClassVar[list[int]] = sorted([VIEW, VIEW_CURRENT])
    ALL: ClassVar[str] = "SELECT ?s ?p ?o WHERE { ?s ?p ?o } ORDER BY ?s ?p ?o"

    @staticmethod
    async def held(g: DefaultGraph, graph_id: str = "g", scope: int = USERS) -> list[int]:
        """The caller's actions on a graph it can name, sorted."""
        return sorted((await Build.get(g, graph_id, scope)).graph.caller_actions)

    @staticmethod
    async def listed(g: DefaultGraph, **kw: Any) -> list[tuple[str, str, list[int]]]:
        """The graph map as ``(graph_id, responsible, sorted caller actions)``, sorted."""
        page = await g.list_graphs(graph_dto_pb2.ListGraphsRequest(**kw))
        return sorted((i.ref.graph_id, i.responsible_user_id, sorted(i.caller_actions)) for i in page.graphs)

    @staticmethod
    async def acl(g: DefaultGraph, graph_id: str = "g", scope: int = USERS) -> graph_messages_pb2.GraphAcl:
        """``GetGraphAcl``."""
        return await g.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=Build.ref(graph_id, scope)))

    @staticmethod
    async def history(
        g: DefaultGraph, graph_id: str = "g", scope: int = USERS, **kw: Any
    ) -> list[tuple[str, Any, int]]:
        """``ListAclHistory`` as ``(change, value, acl_version)``, newest first."""
        page = await g.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=Build.ref(graph_id, scope), **kw))
        out = []
        for event in page.events:
            kind = event.WhichOneof("change")
            if kind == "entry":
                value: Any = (event.entry.WhichOneof("subject"), event.entry.action, event.entry.state)
            elif kind == "responsible_change":
                value = (event.responsible_change.previous_user_id, event.responsible_change.responsible_user_id)
            else:
                value = event.visibility_change
            out.append((kind, value, event.acl_version))
        return out

    @staticmethod
    def entries(acl: graph_messages_pb2.GraphAcl) -> list[tuple[str, Any, int]]:
        """The active entries as ``(subject kind, subject, action)``."""
        return [
            (e.WhichOneof("subject"), e.user_id or e.org_id or e.role, e.action)
            for e in sorted(acl.entries, key=lambda e: (e.action, e.user_id, e.org_id, e.role))
        ]


@pytest.mark.security
class TestPersonalGraphRights:
    """USERS: the owner is (user, organization) and holds every action; PRIVATE: nobody else."""

    async def test_owner_holds_every_action(self, alice) -> None:
        info = Build.valid(await Build.create(alice))
        assert sorted(info.caller_actions) == Matrix.FULL
        assert (info.responsible_user_id, info.context_id, info.organization_id) == (
            "users:alice",
            "users:alice",
            "organizations:acme-00000000",
        )

    async def test_private_graph_is_invisible_to_a_colleague(self, alice, bob) -> None:
        mine = await Build.create(alice)
        await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b")))
        assert await Matrix.listed(bob) == []
        fs = await Build.frames(
            bob.query(graph_dto_pb2.QueryRequest(sparql=Matrix.ALL, readable=graph_dto_pb2.GraphFilter(scopes=[USERS])))
        )
        assert (Build.rows(fs), list(fs[0].header.graphs_read)) == ([], [])
        theirs = await Build.create(bob)  # "g" names bob's own graph, never alice's
        assert (theirs.graph_uid != mine.graph_uid, theirs.responsible_user_id) == (True, "users:bob")
        assert (await Build.get(bob)).graph.triple_count == 0

    async def test_the_owner_is_the_user_in_one_organization(self, db, alice) -> None:
        elsewhere = make(db, "alice", "other")
        mine = await Build.create(alice)
        with pytest.raises(GraphNotFoundError) as e:
            await Build.get(elsewhere)
        assert (e.value.reason_name, e.value.ref) == ("GRAPH_NOT_FOUND", Build.ref())
        there = await Build.create(elsewhere)  # the same graph_id is free in the other organization
        assert there.graph_uid != mine.graph_uid
        assert (there.context_id, there.organization_id) == ("users:alice", "organizations:other-00000000")
        assert await Matrix.listed(alice) == [("g", "users:alice", Matrix.FULL)]
        assert await Matrix.listed(elsewhere) == [("g", "users:alice", Matrix.FULL)]
        assert (await Build.get(alice)).graph.graph_uid == mine.graph_uid

    async def test_internal_opens_the_organization_to_view_only(self, alice, bob, admin, mallory) -> None:
        info = await Build.create(alice, visibility=INTERNAL)
        assert info.visibility == INTERNAL
        (entry,) = (await Build.get(alice, include_acl=True)).acl.entries
        assert (entry.org_id, entry.action, entry.granted_by, entry.origin, entry.state) == (
            "organizations:acme-00000000",
            VIEW,
            "users:alice",
            graph_enums_pb2.MANUAL,
            graph_enums_pb2.ENTRY_ACTIVE,
        )
        assert (bool(entry.entry_id), entry.HasField("granted_at")) == (True, True)
        assert (await Matrix.acl(alice)).entries[0].entry_id == entry.entry_id
        assert await Matrix.listed(bob) == [("g", "users:alice", Matrix.READ)]
        assert await Matrix.listed(admin) == [("g", "users:alice", Matrix.READ)]  # an admin gains nothing more
        assert await Matrix.listed(mallory) == []

    async def test_a_colleagues_names_never_reach_the_graph(self, alice, bob) -> None:
        await Build.create(alice, visibility=INTERNAL)
        calls = (
            Build.get(bob),
            bob.apply_patch(Build.patch("g", USERS, ("a", "p", "b"))),
            bob.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1)),
            bob.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=Build.ref())),
        )
        for call in calls:
            with pytest.raises(GraphNotFoundError) as e:
                await call
            assert e.value.reason_name == "GRAPH_NOT_FOUND"
        graph = (await Build.get(alice)).graph
        assert (graph.version, graph.triple_count, graph.status) == (1, 0, graph_enums_pb2.ACTIVE)

    async def test_unspecified_visibility_is_private_without_entries(self, alice) -> None:
        info = await Build.create(alice)
        acl = await Matrix.acl(alice)
        assert (info.visibility, acl.visibility, list(acl.entries), acl.acl_version) == (PRIVATE, PRIVATE, [], 1)

    async def test_the_responsible_of_a_personal_graph_never_changes(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_responsible(
                graph_dto_pb2.SetGraphResponsibleRequest(
                    ref=Build.ref(), responsible_user_id="users:bob", expected_acl_version=1
                )
            )
        assert e.value.reason_name == "ACTION_DENIED"  # the reason is not fixed by the spec (see the report)
        acl = await Matrix.acl(alice)
        assert (acl.responsible_user_id, acl.acl_version, list(acl.responsible_history)) == ("users:alice", 1, [])


@pytest.mark.validation
class TestPersonalGraphVisibilityRules:
    """A personal graph is never PUBLIC: the request validation refuses it at creation and at every change."""

    async def test_public_is_refused_at_creation(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        with pytest.raises(GraphInvalidRequestError) as e:
            await Build.create(alice, visibility=PUBLIC)
        assert (
            str(e.value) == "invalid CreateGraphRequest: create_graph.users_not_public: a USERS graph cannot be PUBLIC"
        )
        assert Build.logged(caplog, "GRAPH-EMBEDDED-PREPARE") == [
            "[VALIDATE GRAPH-EMBEDDED-PREPARE] CreateGraphRequest refused by the proto rules"
        ]
        assert await Matrix.listed(alice) == []

    async def test_public_is_refused_when_a_write_creates_the_graph(self, alice) -> None:
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.apply_patch(Build.patch("g", USERS, ("a", "p", "b"), create_if_missing=True, visibility=PUBLIC))
        assert str(e.value) == "invalid ApplyPatchRequest: apply_patch.users_not_public: a USERS graph cannot be PUBLIC"
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            visibility=PUBLIC,
        )
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.import_graph(header, [f"<{EX}a> <{EX}p> <{EX}b> .".encode()])
        assert str(e.value) == "invalid ImportHeader: import_header.users_not_public: a USERS graph cannot be PUBLIC"
        assert await Matrix.listed(alice) == []

    async def test_public_is_refused_on_a_visibility_change(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.set_graph_acl(Build.acl("g", USERS, visibility=PUBLIC))
        assert str(e.value) == (
            "invalid SetGraphAclRequest: set_graph_acl_request.users_not_public: a USERS graph cannot be PUBLIC"
        )
        acl = await Matrix.acl(alice)
        assert (acl.visibility, acl.acl_version) == (PRIVATE, 1)


@pytest.mark.contract
class TestPersonalGraphAcl:
    """SetGraphAcl on a USERS graph: the default organization entry, narrowing, revocation, CAS and replay."""

    async def test_switching_to_internal_creates_the_organization_entry(self, alice, bob) -> None:
        await Build.create(alice)
        acl = Build.valid(await alice.set_graph_acl(Build.acl("g", USERS, visibility=INTERNAL)))
        assert (acl.visibility, acl.acl_version, acl.updated_by, acl.responsible_user_id) == (
            INTERNAL,
            2,
            "users:alice",
            "users:alice",
        )
        assert Matrix.entries(acl) == [("org_id", "organizations:acme-00000000", VIEW)]
        assert (acl.entries[0].granted_by, acl.entries[0].origin) == ("users:alice", graph_enums_pb2.MANUAL)
        assert await Matrix.history(alice) == [
            ("entry", ("org_id", VIEW, graph_enums_pb2.ENTRY_ACTIVE), 2),
            ("visibility_change", INTERNAL, 2),
        ]
        assert await Matrix.listed(bob) == [("g", "users:alice", Matrix.READ)]

    async def test_switching_back_to_private_revokes_and_keeps_the_entry(self, alice, bob) -> None:
        await Build.create(alice)
        granted = (await alice.set_graph_acl(Build.acl("g", USERS, visibility=INTERNAL))).entries[0]
        back = await alice.set_graph_acl(Build.acl("g", USERS, visibility=PRIVATE, expected=2))
        assert (back.visibility, list(back.entries), back.acl_version, back.revoked_total) == (PRIVATE, [], 3, 1)
        (revoked,) = back.revoked_entries
        assert (revoked.entry_id, revoked.org_id, revoked.action, revoked.state, revoked.revoked_by) == (
            granted.entry_id,
            "organizations:acme-00000000",
            VIEW,
            graph_enums_pb2.ENTRY_REVOKED,
            "users:alice",
        )
        assert revoked.HasField("revoked_at")
        assert await Matrix.history(alice) == [
            ("entry", ("org_id", VIEW, graph_enums_pb2.ENTRY_REVOKED), 3),
            ("visibility_change", PRIVATE, 3),
            ("entry", ("org_id", VIEW, graph_enums_pb2.ENTRY_ACTIVE), 2),
            ("visibility_change", INTERNAL, 2),
        ]
        assert await Matrix.listed(bob) == []

    @pytest.mark.parametrize(
        ("role", "member_sees", "admin_sees"),
        [(ORG_ADMIN, False, True), (ORG_MEMBER, True, False)],
        ids=["admins-only", "members-only"],
    )
    async def test_a_role_entry_narrows_the_organization_and_matches_exactly(
        self, alice, bob, admin, role, member_sees, admin_sees
    ) -> None:
        await Build.create(alice, visibility=INTERNAL)
        acl = await alice.set_graph_acl(Build.acl("g", USERS, (Build.entry(VIEW, role=role),)))
        assert Matrix.entries(acl) == [("role", role, VIEW)]
        assert [(e.org_id, e.state) for e in acl.revoked_entries] == [
            ("organizations:acme-00000000", graph_enums_pb2.ENTRY_REVOKED)
        ]
        seen = [("g", "users:alice", Matrix.READ)]
        assert await Matrix.listed(bob) == (seen if member_sees else [])
        assert await Matrix.listed(admin) == (seen if admin_sees else [])

    async def test_the_server_stamps_every_output_field_of_an_entry(self, alice) -> None:
        await Build.create(alice, visibility=INTERNAL)
        forged = graph_messages_pb2.AclEntry(
            role=ORG_ADMIN,
            action=VIEW,
            entry_id="forged",
            granted_by="users:mallory",
            state=graph_enums_pb2.ENTRY_REVOKED,
            revoked_by="users:mallory",
            origin=graph_enums_pb2.DEPARTURE_RULE,
            origin_id="delegations:x",
        )
        acl = await alice.set_graph_acl(Build.acl("g", USERS, (forged,)))
        (entry,) = acl.entries
        assert (entry.role, entry.action, entry.granted_by, entry.state, entry.origin) == (
            ORG_ADMIN,
            VIEW,
            "users:alice",
            graph_enums_pb2.ENTRY_ACTIVE,
            graph_enums_pb2.MANUAL,
        )
        assert entry.entry_id not in {"", "forged"}
        assert (entry.HasField("revoked_by"), entry.HasField("origin_id"), entry.HasField("granted_at")) == (
            False,
            False,
            True,
        )

    @pytest.mark.parametrize(
        "bad",
        [
            Build.entry(EDIT, org_id="organizations:acme-00000000"),
            Build.entry(GRANT, org_id="organizations:acme-00000000"),
            Build.entry(VIEW, user_id="users:bob"),
            Build.entry(VIEW, org_id="organizations:other-00000000"),
            Build.entry(ARCHIVE, role=ORG_MEMBER),
            Build.entry(SET_CURRENT_VERSION, role=ORG_MEMBER),
            Build.entry(SET_RULES, role=ORG_MEMBER),
            Build.entry(VIEW_CURRENT, role=ORG_MEMBER),
        ],
        ids=["edit", "grant", "person", "foreign-org", "archive", "set-current", "set-rules", "view-current"],
    )
    async def test_entries_beyond_view_of_the_organization_are_refused(self, alice, bad) -> None:
        await Build.create(alice, visibility=INTERNAL)
        before = await Matrix.acl(alice)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(Build.acl("g", USERS, (bad,)))
        assert e.value.reason_name == "ACL_SUBJECT_REJECTED"
        assert await Matrix.acl(alice) == before

    async def test_a_private_graph_takes_no_entry(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(Build.acl("g", USERS, (Build.entry(VIEW, role=ORG_MEMBER),)))
        assert e.value.reason_name == "ACL_SUBJECT_REJECTED"  # the reason is not fixed by the spec (see the report)
        acl = await Matrix.acl(alice)
        assert (acl.visibility, list(acl.entries), acl.acl_version) == (PRIVATE, [], 1)

    async def test_turning_internal_with_entries_keeps_only_those_entries(self, alice, bob, admin) -> None:
        await Build.create(alice)
        acl = await alice.set_graph_acl(
            Build.acl("g", USERS, (Build.entry(VIEW, role=ORG_ADMIN),), visibility=INTERNAL)
        )
        assert (acl.visibility, Matrix.entries(acl)) == (INTERNAL, [("role", ORG_ADMIN, VIEW)])
        assert await Matrix.listed(bob) == []
        assert await Matrix.listed(admin) == [("g", "users:alice", Matrix.READ)]

    async def test_a_stale_acl_version_conflicts_and_changes_nothing(self, alice) -> None:
        await Build.create(alice)
        with pytest.raises(VersionConflictError) as e:
            await alice.set_graph_acl(Build.acl("g", USERS, visibility=INTERNAL, expected=4))
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 4, 1)
        acl = await Matrix.acl(alice)
        assert (acl.visibility, acl.acl_version, await Matrix.history(alice)) == (PRIVATE, 1, [])


@pytest.mark.idempotency
class TestAclReplay:
    """A retried ACL change returns its stored result instead of failing on the moved acl_version."""

    async def test_a_replayed_key_returns_the_stored_acl(self, alice) -> None:
        await Build.create(alice)
        request = Build.acl("g", USERS, visibility=INTERNAL, key="k" * 16)
        first = await alice.set_graph_acl(request)
        await alice.set_graph_acl(Build.acl("g", USERS, visibility=PRIVATE, expected=2))
        assert await alice.set_graph_acl(request) == first
        acl = await Matrix.acl(alice)
        assert (acl.visibility, acl.acl_version, acl.revoked_total) == (PRIVATE, 3, 1)

    async def test_a_key_reused_for_another_change_is_refused(self, alice) -> None:
        await Build.create(alice)
        await alice.set_graph_acl(Build.acl("g", USERS, visibility=INTERNAL, key="k" * 128))
        with pytest.raises(IdempotencyKeyReusedError) as e:
            await alice.set_graph_acl(
                Build.acl("g", USERS, (Build.entry(VIEW, role=ORG_ADMIN),), visibility=INTERNAL, key="k" * 128)
            )
        assert e.value.reason_name == "IDEMPOTENCY_KEY_REUSED"
        assert Matrix.entries(await Matrix.acl(alice)) == [("org_id", "organizations:acme-00000000", VIEW)]

    async def test_a_replayed_responsible_change_returns_the_stored_acl(self, alice, admin) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        request = graph_dto_pb2.SetGraphResponsibleRequest(
            ref=Build.ref("shared", ORGANIZATIONS),
            responsible_user_id="users:bob",
            expected_acl_version=1,
            idempotency_key="r" * 16,
        )
        first = await admin.set_graph_responsible(request)
        await admin.set_graph_acl(Build.acl("shared", ORGANIZATIONS, (Build.entry(EDIT, role=ORG_MEMBER),), expected=2))
        assert await admin.set_graph_responsible(request) == first
        acl = await Matrix.acl(alice, "shared", ORGANIZATIONS)
        assert (acl.acl_version, acl.responsible_user_id, acl.responsible_changes_total) == (3, "users:bob", 1)

    async def test_a_replay_is_checked_against_the_current_rights(self, alice, bob) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        request = graph_dto_pb2.SetGraphResponsibleRequest(
            ref=Build.ref("shared", ORGANIZATIONS),
            responsible_user_id="users:bob",
            expected_acl_version=1,
            idempotency_key="r" * 16,
        )
        await alice.set_graph_responsible(request)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_responsible(request)
        assert e.value.reason_name == "NOT_RESPONSIBLE"
        assert (await Matrix.acl(bob, "shared", ORGANIZATIONS)).acl_version == 2


@pytest.mark.security
class TestOrganizationGraphRights:
    """ORGANIZATIONS: the responsible and the admins hold every action, members VIEW, entries VIEW or EDIT."""

    def _calls(self, g: DefaultGraph) -> dict[str, Callable[[], Awaitable[Any]]]:
        ref = Build.ref("shared", ORGANIZATIONS)
        return {
            "apply_patch": lambda: g.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "b"))),
            "apply_batch": lambda: g.apply_batch(
                graph_dto_pb2.ApplyBatchRequest(
                    items=[
                        graph_dto_pb2.BatchItem(ref=Build.ref("mine"), patch=Build.add(("a", "p", "b"))),
                        graph_dto_pb2.BatchItem(ref=ref, patch=Build.add(("a", "p", "b"))),
                    ]
                )
            ),
            "import_graph": lambda: g.import_graph(
                graph_dto_pb2.ImportHeader(ref=ref, mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.N_TRIPLES),
                [f"<{EX}a> <{EX}p> <{EX}b> .".encode()],
            ),
            "snapshot": lambda: g.snapshot(graph_dto_pb2.SnapshotRequest(ref=ref)),
            "validate": lambda: g.validate(graph_dto_pb2.ValidateRequest(ref=ref, patch=Build.add(("a", "p", "b")))),
            "restore_version": lambda: g.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=ref, target_version=1, expected_version=1)
            ),
            "drop_graph": lambda: g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=ref, expected_version=1)),
            "set_graph_rules": lambda: g.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=ref, clear_gate_set=True, expected_version=1)
            ),
            "set_graph_acl": lambda: g.set_graph_acl(Build.acl("shared", ORGANIZATIONS)),
            "set_graph_responsible": lambda: g.set_graph_responsible(
                graph_dto_pb2.SetGraphResponsibleRequest(
                    ref=ref, responsible_user_id="users:bob", expected_acl_version=1
                )
            ),
        }

    async def test_the_matrix_of_the_responsible_the_admins_and_the_members(self, db, alice, bob, admin) -> None:
        info = await Build.create(alice, "shared", ORGANIZATIONS)
        assert (info.visibility, info.responsible_user_id, info.context_id) == (
            INTERNAL,
            "users:alice",
            "organizations:acme-00000000",
        )
        scheduled = make(db, "cron", role=common_enums_pb2.ORG_ROLE_UNSPECIFIED)  # a scheduled run counts as a member
        assert await Matrix.held(alice, "shared", ORGANIZATIONS) == Matrix.FULL
        assert await Matrix.held(admin, "shared", ORGANIZATIONS) == Matrix.FULL
        assert await Matrix.held(bob, "shared", ORGANIZATIONS) == Matrix.READ
        assert await Matrix.held(scheduled, "shared", ORGANIZATIONS) == Matrix.READ

    @pytest.mark.parametrize(
        ("rpc", "reason", "action"),
        [
            ("apply_patch", "ROLE_DENIED", "EDIT"),
            ("apply_batch", "ROLE_DENIED", "EDIT"),
            ("import_graph", "ROLE_DENIED", "EDIT"),
            ("snapshot", "ROLE_DENIED", "EDIT"),
            ("validate", "ROLE_DENIED", "EDIT"),
            ("restore_version", "NOT_RESPONSIBLE", "SET_CURRENT_VERSION"),
            ("drop_graph", "NOT_RESPONSIBLE", "ARCHIVE"),
            ("set_graph_rules", "NOT_RESPONSIBLE", "SET_RULES"),
            ("set_graph_acl", "NOT_RESPONSIBLE", "GRANT"),
            ("set_graph_responsible", "NOT_RESPONSIBLE", "GRANT"),
        ],
    )
    async def test_a_member_is_refused_every_action_beyond_view(self, alice, bob, caplog, rpc, reason, action) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Build.create(alice, "shared", ORGANIZATIONS)
        await Build.create(bob, "mine")
        with pytest.raises(GraphPermissionError) as e:
            await self._calls(bob)[rpc]()
        assert e.value.reason_name == reason
        assert e.value.batch_item_index == (1 if rpc == "apply_batch" else None)
        assert Build.logged(caplog, "GRAPH-ACL-MATRIX") == [
            f"[VALIDATE GRAPH-ACL-MATRIX] {action} refused on graph shared"
        ]
        details = await Build.get(alice, "shared", ORGANIZATIONS, include_acl=True)
        assert (details.graph.version, details.graph.triple_count, details.graph.status) == (
            1,
            0,
            graph_enums_pb2.ACTIVE,
        )
        assert (details.acl.acl_version, details.acl.responsible_user_id, list(details.acl.entries)) == (
            1,
            "users:alice",
            [],
        )
        assert (await Build.get(bob, "mine")).graph.version == 1

    async def test_a_member_reads_the_head_and_the_history(self, alice, bob) -> None:
        await alice.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "b"), create_if_missing=True))
        await alice.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "c")))
        ref = Build.ref("shared", ORGANIZATIONS)
        versions = await bob.list_versions(graph_dto_pb2.ListVersionsRequest(ref=ref))
        assert [v.version for v in versions.versions] == [2, 1]
        diff = await Build.frames(
            bob.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=ref, from_version=1, to_version=2))
        )
        assert [t.object.iri for t in diff[1].page.added] == [EX + "c"]
        old = await Build.frames(
            bob.query(
                graph_dto_pb2.QueryRequest(sparql=Matrix.ALL, graphs=Build.named("shared", scope=ORGANIZATIONS, at=1))
            )
        )
        assert Build.rows(old) == [[EX + "a", EX + "p", EX + "b"]]
        exported = await Build.frames(
            bob.export_graph(graph_dto_pb2.ExportRequest(ref=ref, format=graph_enums_pb2.N_TRIPLES, version=1))
        )
        assert exported[-1].trailer.triple_count == 1
        assert (await Matrix.acl(bob, "shared", ORGANIZATIONS)).acl_version == 1
        assert await Matrix.history(bob, "shared", ORGANIZATIONS) == []
        audit = await bob.validate(graph_dto_pb2.ValidateRequest(ref=ref, whole_graph=True))
        assert audit.verdict == graph_enums_pb2.AUDIT_PASS

    async def test_an_admin_holds_every_action(self, alice, admin) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        written = await admin.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "b"), expected_version=1))
        assert (written.graph.version, written.version.author_user_id, written.version.author_role) == (
            2,
            "users:root",
            ORG_ADMIN,
        )
        acl = await admin.set_graph_acl(Build.acl("shared", ORGANIZATIONS, (Build.entry(EDIT, user_id="users:bob"),)))
        assert (Matrix.entries(acl), acl.entries[0].granted_by) == ([("user_id", "users:bob", EDIT)], "users:root")
        restored = await admin.restore_version(
            graph_dto_pb2.RestoreVersionRequest(
                ref=Build.ref("shared", ORGANIZATIONS), target_version=1, expected_version=2
            )
        )
        assert (restored.graph.version, restored.graph.triple_count) == (3, 0)
        dropped = await admin.drop_graph(
            graph_dto_pb2.DropGraphRequest(ref=Build.ref("shared", ORGANIZATIONS), expected_version=3)
        )
        assert dropped.dropped_version == 4

    async def test_another_organization_sees_nothing(self, alice, mallory) -> None:
        await alice.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "b"), create_if_missing=True))
        ref = Build.ref("shared", ORGANIZATIONS)
        calls = (
            Build.get(mallory, "shared", ORGANIZATIONS),
            mallory.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "c"))),
            mallory.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref)),
            mallory.drop_graph(graph_dto_pb2.DropGraphRequest(ref=ref, expected_version=1)),
            Build.frames(
                mallory.query(
                    graph_dto_pb2.QueryRequest(sparql=Matrix.ALL, graphs=Build.named("shared", scope=ORGANIZATIONS))
                )
            ),
        )
        for call in calls:
            with pytest.raises(GraphNotFoundError) as e:
                await call
            assert e.value.reason_name == "GRAPH_NOT_FOUND"
        assert await Matrix.listed(mallory) == []
        assert (await Build.get(alice, "shared", ORGANIZATIONS)).graph.version == 1

    async def test_an_edit_entry_grants_edit_and_nothing_more(self, alice, bob) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        await alice.set_graph_acl(Build.acl("shared", ORGANIZATIONS, (Build.entry(EDIT, user_id="users:bob"),)))
        assert await Matrix.held(bob, "shared", ORGANIZATIONS) == sorted([VIEW, VIEW_CURRENT, EDIT])
        written = await bob.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "b"), expected_version=1))
        assert (written.graph.version, written.version.author_user_id) == (2, "users:bob")
        snap = await bob.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref("shared", ORGANIZATIONS)))
        assert snap.version.version == 2
        calls = self._calls(bob)
        for rpc in ("restore_version", "drop_graph", "set_graph_rules", "set_graph_acl", "set_graph_responsible"):
            with pytest.raises(GraphPermissionError) as e:
                await calls[rpc]()
            assert (rpc, e.value.reason_name) == (rpc, "NOT_RESPONSIBLE")

    @pytest.mark.parametrize(
        "bad",
        [
            Build.entry(GRANT, user_id="users:bob"),
            Build.entry(ARCHIVE, user_id="users:bob"),
            Build.entry(SET_RULES, user_id="users:bob"),
            Build.entry(SET_CURRENT_VERSION, role=ORG_MEMBER),
            Build.entry(VIEW_CURRENT, role=ORG_MEMBER),
            Build.entry(VIEW, org_id="organizations:other-00000000"),
            Build.entry(EDIT, org_id="organizations:acme-00000000"),
        ],
        ids=["grant", "archive", "set-rules", "set-current", "view-current", "foreign-org", "own-org"],
    )
    async def test_entries_beyond_view_or_edit_of_a_role_or_person_are_refused(self, alice, bad) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(Build.acl("shared", ORGANIZATIONS, (bad,)))
        assert e.value.reason_name == "ACL_SUBJECT_REJECTED"
        acl = await Matrix.acl(alice, "shared", ORGANIZATIONS)
        assert (list(acl.entries), acl.acl_version) == ([], 1)

    async def test_a_role_entry_grants_edit_to_members_and_scheduled_runs(self, db, alice, bob) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        await alice.set_graph_acl(Build.acl("shared", ORGANIZATIONS, (Build.entry(EDIT, role=ORG_MEMBER),)))
        assert (await bob.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "b")))).graph.version == 2
        scheduled = make(db, "cron", role=common_enums_pb2.ORG_ROLE_UNSPECIFIED)
        assert (await scheduled.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "c")))).graph.version == 3

    async def test_an_organization_graph_has_no_visibility_to_choose(self, alice) -> None:
        with pytest.raises(GraphInvalidRequestError) as e:
            await Build.create(alice, "shared", ORGANIZATIONS, visibility=PRIVATE)
        assert str(e.value) == (
            "invalid CreateGraphRequest: create_graph.visibility_users_only: visibility can only be chosen for a USERS graph"
        )
        await Build.create(alice, "shared", ORGANIZATIONS)
        with pytest.raises(GraphInvalidRequestError) as e:
            await alice.set_graph_acl(Build.acl("shared", ORGANIZATIONS, visibility=PRIVATE))
        assert str(e.value) == (
            "invalid SetGraphAclRequest: set_graph_acl_request.visibility_users_only: "
            "visibility can only be chosen for a USERS graph"
        )
        assert (await Matrix.acl(alice, "shared", ORGANIZATIONS)).visibility == INTERNAL


@pytest.mark.lifecycle
class TestOrganizationAclChanges:
    """Revocations keep their row, responsible changes are recorded, rights follow at call time."""

    async def test_a_revocation_keeps_the_row_and_takes_effect_at_once(self, alice, bob) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        granted = await alice.set_graph_acl(
            Build.acl("shared", ORGANIZATIONS, (Build.entry(EDIT, user_id="users:bob"),))
        )
        acl = await alice.set_graph_acl(Build.acl("shared", ORGANIZATIONS, (), expected=2))
        assert (list(acl.entries), acl.acl_version, acl.revoked_total) == ([], 3, 1)
        (revoked,) = acl.revoked_entries
        assert (revoked.entry_id, revoked.user_id, revoked.action) == (granted.entries[0].entry_id, "users:bob", EDIT)
        assert (revoked.state, revoked.revoked_by, revoked.granted_by) == (
            graph_enums_pb2.ENTRY_REVOKED,
            "users:alice",
            "users:alice",
        )
        assert (revoked.HasField("revoked_at"), revoked.HasField("granted_at")) == (True, True)
        with pytest.raises(GraphPermissionError) as e:
            await bob.apply_patch(Build.patch("shared", ORGANIZATIONS, ("a", "p", "b")))
        assert e.value.reason_name == "ROLE_DENIED"
        assert await Matrix.history(alice, "shared", ORGANIZATIONS) == [
            ("entry", ("user_id", EDIT, graph_enums_pb2.ENTRY_REVOKED), 3),
            ("entry", ("user_id", EDIT, graph_enums_pb2.ENTRY_ACTIVE), 2),
        ]

    async def test_the_responsible_moves_with_every_right(self, alice, bob) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        acl = Build.valid(
            await alice.set_graph_responsible(
                graph_dto_pb2.SetGraphResponsibleRequest(
                    ref=Build.ref("shared", ORGANIZATIONS), responsible_user_id="users:bob", expected_acl_version=1
                )
            )
        )
        assert (acl.responsible_user_id, acl.acl_version, acl.responsible_changes_total) == ("users:bob", 2, 1)
        (change,) = acl.responsible_history
        assert (change.previous_user_id, change.responsible_user_id, change.reason, change.changed_by) == (
            "users:alice",
            "users:bob",
            graph_enums_pb2.REASSIGNED,
            "users:alice",
        )
        assert change.HasField("changed_at")
        assert await Matrix.held(bob, "shared", ORGANIZATIONS) == Matrix.FULL
        assert await Matrix.held(alice, "shared", ORGANIZATIONS) == Matrix.READ
        with pytest.raises(GraphPermissionError) as e:
            await alice.drop_graph(
                graph_dto_pb2.DropGraphRequest(ref=Build.ref("shared", ORGANIZATIONS), expected_version=1)
            )
        assert e.value.reason_name == "NOT_RESPONSIBLE"
        assert await Matrix.history(bob, "shared", ORGANIZATIONS) == [
            ("responsible_change", ("users:alice", "users:bob"), 2)
        ]
        assert (await Build.get(bob, "shared", ORGANIZATIONS)).graph.responsible_user_id == "users:bob"

    async def test_a_stale_acl_version_refuses_the_responsible_change(self, alice) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        with pytest.raises(VersionConflictError) as e:
            await alice.set_graph_responsible(
                graph_dto_pb2.SetGraphResponsibleRequest(
                    ref=Build.ref("shared", ORGANIZATIONS), responsible_user_id="users:bob", expected_acl_version=2
                )
            )
        assert (e.value.reason_name, e.value.expected_version, e.value.actual_version) == ("VERSION_CONFLICT", 2, 1)
        acl = await Matrix.acl(alice, "shared", ORGANIZATIONS)
        assert (acl.responsible_user_id, acl.acl_version) == ("users:alice", 1)

    async def test_the_history_pages_newest_first(self, alice) -> None:
        await Build.create(alice, "shared", ORGANIZATIONS)
        for version, entries in enumerate(
            [(Build.entry(EDIT, role=ORG_MEMBER),), (), (Build.entry(VIEW, user_id="users:bob"),)], start=1
        ):
            await alice.set_graph_acl(Build.acl("shared", ORGANIZATIONS, entries, expected=version))
        ref = Build.ref("shared", ORGANIZATIONS)
        first = await alice.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=ref, pagination={"limit": 2}))
        last = await alice.list_acl_history(
            graph_dto_pb2.ListAclHistoryRequest(ref=ref, pagination={"limit": 2, "offset": 2})
        )
        assert await Matrix.history(alice, "shared", ORGANIZATIONS, pagination={"limit": 2}) == [
            ("entry", ("user_id", VIEW, graph_enums_pb2.ENTRY_ACTIVE), 4),
            ("entry", ("role", EDIT, graph_enums_pb2.ENTRY_REVOKED), 3),
        ]
        assert [(e.acl_version, e.entry.role, e.entry.state) for e in last.events] == [
            (2, ORG_MEMBER, graph_enums_pb2.ENTRY_ACTIVE)
        ]
        assert (first.pagination.total_count, first.pagination.total_pages, first.pagination.per_page) == (3, 2, 2)
        assert all(e.changed_by == "users:alice" and e.HasField("occurred_at") for e in [*first.events, *last.events])


@pytest.mark.security
class TestSetupGraphRights:
    """SETUP_VERSIONS: owner and admins write the current version, members VIEW, other orgs VIEW_CURRENT if shared."""

    def _ref(self, **target: str) -> graph_messages_pb2.GraphRef:
        target = target or {"setup_version_id": "setup_versions:sv-0000000001"}
        return graph_messages_pb2.GraphRef(scope=SETUP_VERSIONS, graph_id="kb", **target)

    async def _kb(self, alice: DefaultGraph) -> None:
        await alice.apply_patch(Build.patch("kb", SETUP_VERSIONS, ("a", "p", "b"), create_if_missing=True))

    async def test_the_owner_and_the_admins_write_members_read(self, alice, bob, admin) -> None:
        info = await Build.create(alice, "kb", SETUP_VERSIONS)
        assert (info.context_id, info.responsible_user_id) == ("setup_versions:sv-0000000001", "users:alice")
        assert (await admin.apply_patch(Build.patch("kb", SETUP_VERSIONS, ("a", "p", "b")))).graph.version == 2
        assert await Matrix.held(alice, "kb", SETUP_VERSIONS) == Matrix.FULL
        assert await Matrix.held(admin, "kb", SETUP_VERSIONS) == Matrix.FULL
        assert await Matrix.held(bob, "kb", SETUP_VERSIONS) == Matrix.READ
        refused = (
            bob.apply_patch(Build.patch("kb", SETUP_VERSIONS, ("a", "p", "c"))),
            Build.create(bob, "kb2", SETUP_VERSIONS),
            bob.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("kb", SETUP_VERSIONS), expected_version=2)),
        )
        for call in refused:
            with pytest.raises(GraphPermissionError) as e:
                await call
            assert e.value.reason_name == "SETUP_VERSION_READ_ONLY"
        assert await Build.content(alice, "kb", SETUP_VERSIONS) == [[EX + "a", EX + "p", EX + "b"]]

    async def test_a_setup_graph_takes_no_acl_entry(self, alice) -> None:
        await Build.create(alice, "kb", SETUP_VERSIONS)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(Build.acl("kb", SETUP_VERSIONS, (Build.entry(VIEW, role=ORG_MEMBER),)))
        assert e.value.reason_name == "ACL_SUBJECT_REJECTED"
        with pytest.raises(GraphInvalidRequestError) as invalid:
            await alice.set_graph_acl(Build.acl("kb", SETUP_VERSIONS, visibility=INTERNAL))
        assert str(invalid.value) == (
            "invalid SetGraphAclRequest: set_graph_acl_request.visibility_users_only: "
            "visibility can only be chosen for a USERS graph"
        )
        acl = await Matrix.acl(alice, "kb", SETUP_VERSIONS)
        assert (list(acl.entries), acl.acl_version) == ([], 1)

    async def test_a_private_setup_is_invisible_to_another_organization(self, alice, mallory) -> None:
        await self._kb(alice)
        with pytest.raises(GraphNotFoundError) as e:
            await mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref()))
        assert e.value.reason_name == "GRAPH_NOT_FOUND"
        listing = graph_dto_pb2.ListGraphsRequest(
            scopes=[SETUP_VERSIONS], setup_version_id="setup_versions:sv-0000000001"
        )
        assert (await mallory.list_graphs(listing)).pagination.total_count == 0

    async def test_a_public_setup_gives_another_organization_the_head_only(self, db, alice, mallory) -> None:
        await self._kb(alice)
        db.setups["setups:s1"].public = True
        seen = (await mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref()))).graph
        assert (list(seen.caller_actions), seen.visibility, seen.version) == ([VIEW_CURRENT], PUBLIC, 1)
        head = await Build.frames(
            mallory.query(
                graph_dto_pb2.QueryRequest(
                    sparql=Matrix.ALL,
                    graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=self._ref())]),
                )
            )
        )
        assert Build.rows(head) == [[EX + "a", EX + "p", EX + "b"]]
        exported = await Build.frames(
            mallory.export_graph(graph_dto_pb2.ExportRequest(ref=self._ref(), format=graph_enums_pb2.N_TRIPLES))
        )
        assert exported[-1].trailer.triple_count == 1
        denied = (
            mallory.list_versions(graph_dto_pb2.ListVersionsRequest(ref=self._ref())),
            mallory.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=self._ref())),
            mallory.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=self._ref())),
            mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref(), include_acl=True)),
            Build.frames(
                mallory.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=self._ref(), from_version=0, to_version=1))
            ),
            Build.frames(
                mallory.export_graph(
                    graph_dto_pb2.ExportRequest(ref=self._ref(), format=graph_enums_pb2.N_TRIPLES, version=1)
                )
            ),
        )
        for call in denied:
            with pytest.raises(GraphPermissionError) as e:
                await call
            assert e.value.reason_name == "ACTION_DENIED"
        with pytest.raises(GraphNotFoundError) as missing:  # at_version needs VIEW, else GRAPH_NOT_FOUND
            await Build.frames(
                mallory.query(
                    graph_dto_pb2.QueryRequest(
                        sparql=Matrix.ALL,
                        graphs=graph_dto_pb2.DatasetGraphs(
                            graphs=[graph_messages_pb2.DatasetGraph(ref=self._ref(), at_version=1)]
                        ),
                    )
                )
            )
        assert missing.value.reason_name == "GRAPH_NOT_FOUND"
        with pytest.raises(GraphPermissionError) as e:
            await mallory.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(ref=self._ref(setup_id="setups:s1"), patch=Build.add(("a", "p", "c")))
            )
        assert e.value.reason_name == "SETUP_VERSION_READ_ONLY"
        assert (await Build.get(alice, "kb", SETUP_VERSIONS)).graph.version == 1

    async def test_a_setup_shared_with_an_organization_gives_it_view_current(self, db, alice, mallory) -> None:
        await self._kb(alice)
        other = make(db, "eve", "third")
        db.setups["setups:s1"].shared_with.add("organizations:evil-00000000")
        seen = (await mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref()))).graph
        assert (list(seen.caller_actions), seen.version) == ([VIEW_CURRENT], 1)
        with pytest.raises(GraphNotFoundError) as e:
            await other.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref()))
        assert e.value.reason_name == "GRAPH_NOT_FOUND"

    async def test_the_owner_outside_the_setup_organization_holds_nothing(self, db, alice) -> None:
        await self._kb(alice)
        away = make(db, "alice", "other")
        with pytest.raises(GraphNotFoundError) as e:
            await away.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref(setup_id="setups:s1")))
        assert e.value.reason_name == "GRAPH_NOT_FOUND"

    async def test_a_past_version_is_read_only_and_a_new_version_starts_empty(self, db, alice) -> None:
        await self._kb(alice)
        v2 = DefaultGraph(
            "missions:m2",
            "setups:s1",
            "setup_versions:sv-0000000002",
            user_id="users:alice",
            organization_id="organizations:acme-00000000",
            db=db,
        )
        with pytest.raises(GraphNotFoundError) as e:
            await Build.get(v2, "kb", SETUP_VERSIONS)
        assert e.value.reason_name == "GRAPH_NOT_FOUND"
        old = (await v2.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref()))).graph
        assert (old.version, sorted(old.caller_actions)) == (1, Matrix.READ)
        for ref in (self._ref(), self._ref(setup_version_id="setup_versions:sv-0000000001")):
            with pytest.raises(GraphPermissionError) as e:
                await v2.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=ref, patch=Build.add(("a", "p", "c"))))
            assert e.value.reason_name == "SETUP_VERSION_READ_ONLY"
        with pytest.raises(GraphPermissionError) as e:
            await v2.create_graph(
                graph_dto_pb2.CreateGraphRequest(
                    ref=graph_messages_pb2.GraphRef(
                        scope=SETUP_VERSIONS, graph_id="kb2", setup_version_id="setup_versions:sv-0000000001"
                    ),
                    schema_mode=graph_enums_pb2.OPEN,
                )
            )
        assert e.value.reason_name == "SETUP_VERSION_READ_ONLY"
        fresh = await Build.create(v2, "kb", SETUP_VERSIONS)
        assert (fresh.context_id, fresh.version) == ("setup_versions:sv-0000000002", 1)
        assert (
            await v2.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._ref(setup_id="setups:s1")))
        ).graph.graph_uid == (fresh.graph_uid)

    async def test_setup_target_lists_another_organizations_graphs_once_shared(self, db, alice, mallory) -> None:
        await self._kb(alice)
        await Build.create(alice, "mine")
        listing = graph_dto_pb2.ListGraphsRequest(
            scopes=[SETUP_VERSIONS], setup_version_id="setup_versions:sv-0000000001"
        )
        assert (await mallory.list_graphs(listing)).pagination.total_count == 0
        db.setups["setups:s1"].public = True
        page = await mallory.list_graphs(listing)
        assert [(g.ref.graph_id, list(g.caller_actions)) for g in page.graphs] == [("kb", [VIEW_CURRENT])]
        assert await Matrix.listed(mallory) == []  # never without the setup target
