"""DefaultGraph roles and ACL: per-action rights, visibility, escalation, revocation, history."""

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build, make

from digitalkin.services.graph import (
    DefaultGraph,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    VersionConflictError,
)

USERS = graph_enums_pb2.USERS
ORGS = graph_enums_pb2.ORGANIZATIONS
SETUPS = graph_enums_pb2.SETUP_VERSIONS
VIEW, EDIT, GRANT, ARCHIVE = (graph_enums_pb2.VIEW, graph_enums_pb2.EDIT, graph_enums_pb2.GRANT, graph_enums_pb2.ARCHIVE)


async def create(g, graph_id="g", scope=USERS, **kw):
    kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
    return (await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref(graph_id, scope), **kw))).graph


async def get(g, graph_id="g", scope=USERS, **kw):
    return await g.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref(graph_id, scope), **kw))


def acl_req(graph_id, scope, entries=(), visibility=0, expected=1, key=""):
    return graph_dto_pb2.SetGraphAclRequest(
        ref=Build.ref(graph_id, scope),
        entries=list(entries),
        visibility=visibility,
        expected_acl_version=expected,
        idempotency_key=key,
    )


def entry(action=VIEW, **subject):
    return graph_messages_pb2.AclEntry(action=action, **subject)


def reason(excinfo) -> str:
    return excinfo.value.reason_name


class TestPersonalGraphs:
    async def test_owner_holds_every_action_others_none(self, alice, bob) -> None:
        info = await create(alice)
        assert set(info.caller_actions) == {VIEW, EDIT, GRANT, ARCHIVE, graph_enums_pb2.SET_CURRENT_VERSION, graph_enums_pb2.SET_RULES}
        with pytest.raises(GraphNotFoundError):  # PRIVATE: invisible, not "forbidden"
            await get(bob)

    async def test_scope_users_is_user_and_org(self, db) -> None:
        a1 = make(db, "alice", "acme")
        a2 = make(db, "alice", "other")
        await create(a1)
        with pytest.raises(GraphNotFoundError):
            await get(a2)  # same user, another organization: another scope
        await create(a2)  # same graph_id is free there

    async def test_internal_opens_whole_org_view_only(self, alice, bob, mallory) -> None:
        info = await create(alice, visibility=common_enums_pb2.INTERNAL)
        assert info.visibility == common_enums_pb2.INTERNAL
        acl = (await get(alice, include_acl=True)).acl
        assert [e.org_id for e in acl.entries] == ["organizations:acme-00000000"]
        assert acl.entries[0].granted_by == "users:alice"
        assert acl.entries[0].origin == graph_enums_pb2.MANUAL
        assert acl.entries[0].state == graph_enums_pb2.ENTRY_ACTIVE
        # a colleague reaches it through the graph map, with VIEW only
        seen = (await bob.list_graphs(graph_dto_pb2.ListGraphsRequest())).graphs
        assert [(g.responsible_user_id, list(g.caller_actions)) for g in seen] == [("users:alice", [VIEW])]
        assert (await mallory.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0

    async def test_names_never_reach_another_users_graph(self, alice, bob) -> None:
        await create(alice, visibility=common_enums_pb2.INTERNAL)
        for call in (
            get(bob),
            bob.apply_patch(Build.patch("g", USERS, ("a", "p", "b"))),
            bob.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1)),
        ):
            with pytest.raises(GraphNotFoundError):
                await call

    @pytest.mark.parametrize("visibility", [common_enums_pb2.PUBLIC])
    async def test_never_public(self, alice, visibility) -> None:
        with pytest.raises(GraphInvalidRequestError):  # the request validation, as the server's interceptor
            await create(alice, visibility=visibility)
        await create(alice)
        with pytest.raises(GraphInvalidRequestError):
            await alice.set_graph_acl(acl_req("g", USERS, visibility=visibility))

    async def test_unspecified_visibility_is_private(self, alice) -> None:
        assert (await create(alice)).visibility == common_enums_pb2.PRIVATE

    async def test_switching_to_internal_creates_default_entry_and_back_revokes(self, alice, bob) -> None:
        await create(alice)
        acl = await alice.set_graph_acl(acl_req("g", USERS, visibility=common_enums_pb2.INTERNAL))
        assert acl.visibility == common_enums_pb2.INTERNAL
        assert [(e.org_id, e.action) for e in acl.entries] == [("organizations:acme-00000000", VIEW)]
        assert acl.acl_version == 2
        assert (await bob.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 1
        back = await alice.set_graph_acl(acl_req("g", USERS, visibility=common_enums_pb2.PRIVATE, expected=2))
        assert not back.entries
        assert back.revoked_total == 1
        assert back.revoked_entries[0].state == graph_enums_pb2.ENTRY_REVOKED
        assert (await bob.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0

    async def test_role_entry_matches_exactly(self, alice, bob, admin) -> None:
        await create(alice, visibility=common_enums_pb2.INTERNAL)
        await alice.set_graph_acl(acl_req("g", USERS, [entry(role=common_enums_pb2.ORG_ADMIN)], expected=1))
        assert (await bob.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 0
        assert (await admin.list_graphs(graph_dto_pb2.ListGraphsRequest())).pagination.total_count == 1

    @pytest.mark.parametrize(
        "bad",
        [
            entry(EDIT, org_id="organizations:acme-00000000"),
            entry(GRANT, org_id="organizations:acme-00000000"),
            entry(VIEW, user_id="users:bob"),
            entry(VIEW, org_id="organizations:other-00000000"),
            entry(graph_enums_pb2.ARCHIVE, role=common_enums_pb2.ORG_MEMBER),
            entry(graph_enums_pb2.SET_CURRENT_VERSION, role=common_enums_pb2.ORG_MEMBER),
            entry(graph_enums_pb2.SET_RULES, role=common_enums_pb2.ORG_MEMBER),
            entry(graph_enums_pb2.VIEW_CURRENT, role=common_enums_pb2.ORG_MEMBER),
        ],
    )
    async def test_escalation_and_foreign_subjects_refused(self, alice, bad) -> None:
        await create(alice, visibility=common_enums_pb2.INTERNAL)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(acl_req("g", USERS, [bad]))
        assert reason(e) == "ACL_SUBJECT_REJECTED"

    async def test_private_graph_takes_no_entries(self, alice) -> None:
        await create(alice)
        with pytest.raises(GraphPermissionError):
            await alice.set_graph_acl(acl_req("g", USERS, [entry(role=common_enums_pb2.ORG_MEMBER)]))

    async def test_responsible_change_refused_for_users(self, alice) -> None:
        await create(alice)
        with pytest.raises(GraphPermissionError):
            await alice.set_graph_responsible(
                graph_dto_pb2.SetGraphResponsibleRequest(ref=Build.ref(), responsible_user_id="users:bob", expected_acl_version=1)
            )


class TestOrganizationGraphs:
    async def test_matrix_member_responsible_admin(self, alice, bob, admin) -> None:
        info = await create(alice, "shared", ORGS)
        assert info.visibility == common_enums_pb2.INTERNAL
        assert info.responsible_user_id == "users:alice"
        assert set((await get(admin, "shared", ORGS)).graph.caller_actions) >= {VIEW, EDIT, GRANT, ARCHIVE}
        assert list((await get(bob, "shared", ORGS)).graph.caller_actions) == [VIEW]
        with pytest.raises(GraphPermissionError) as e:
            await bob.apply_patch(Build.patch("shared", ORGS, ("a", "p", "b")))
        assert reason(e) == "ACTION_DENIED"
        with pytest.raises(GraphPermissionError) as e:
            await bob.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("shared", ORGS), expected_version=1))
        assert reason(e) == "ROLE_DENIED"
        with pytest.raises(GraphPermissionError) as e:
            await bob.set_graph_acl(acl_req("shared", ORGS))
        assert reason(e) == "ROLE_DENIED"
        await admin.apply_patch(Build.patch("shared", ORGS, ("a", "p", "b")))  # admins hold every action

    async def test_other_org_sees_nothing(self, alice, mallory) -> None:
        await create(alice, "shared", ORGS)
        with pytest.raises(GraphNotFoundError):
            await get(mallory, "shared", ORGS)

    async def test_entry_grants_edit_but_never_grant(self, alice, bob) -> None:
        await create(alice, "shared", ORGS)
        await alice.set_graph_acl(acl_req("shared", ORGS, [entry(EDIT, user_id="users:bob")]))
        r = await bob.apply_patch(Build.patch("shared", ORGS, ("a", "p", "b")))
        assert r.graph.version == 2
        assert set((await get(bob, "shared", ORGS)).graph.caller_actions) == {VIEW, EDIT}
        with pytest.raises(GraphPermissionError):
            await bob.set_graph_acl(acl_req("shared", ORGS, expected=2))
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(acl_req("shared", ORGS, [entry(GRANT, user_id="users:bob")], expected=2))
        assert reason(e) == "ACL_SUBJECT_REJECTED"
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(acl_req("shared", ORGS, [entry(VIEW, org_id="organizations:other-00000000")], expected=2))
        assert reason(e) == "ACL_SUBJECT_REJECTED"

    async def test_role_entry_and_visibility_fixed(self, alice, bob) -> None:
        await create(alice, "shared", ORGS)
        await alice.set_graph_acl(acl_req("shared", ORGS, [entry(EDIT, role=common_enums_pb2.ORG_MEMBER)]))
        assert (await bob.apply_patch(Build.patch("shared", ORGS, ("a", "p", "b")))).graph.version == 2
        with pytest.raises(GraphInvalidRequestError):  # only a USERS graph chooses its visibility
            await alice.set_graph_acl(acl_req("shared", ORGS, visibility=common_enums_pb2.PRIVATE, expected=2))

    async def test_revocation_keeps_the_row_and_history(self, alice, bob) -> None:
        await create(alice, "shared", ORGS)
        await alice.set_graph_acl(acl_req("shared", ORGS, [entry(EDIT, user_id="users:bob")], expected=1))
        acl = await alice.set_graph_acl(acl_req("shared", ORGS, [], expected=2))
        assert not acl.entries
        revoked = acl.revoked_entries[0]
        assert (revoked.state, revoked.revoked_by, revoked.granted_by) == (graph_enums_pb2.ENTRY_REVOKED, "users:alice", "users:alice")
        assert revoked.HasField("revoked_at")
        assert revoked.entry_id
        with pytest.raises(GraphPermissionError):
            await bob.apply_patch(Build.patch("shared", ORGS, ("a", "p", "b")))
        events = (await alice.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=Build.ref("shared", ORGS)))).events
        kinds = [(e.WhichOneof("change"), e.entry.state) for e in events]
        assert kinds == [("entry", graph_enums_pb2.ENTRY_REVOKED), ("entry", graph_enums_pb2.ENTRY_ACTIVE)]
        assert [e.acl_version for e in events] == [3, 2]

    async def test_acl_compare_and_set_and_replay(self, alice) -> None:
        await create(alice, "shared", ORGS)
        with pytest.raises(VersionConflictError) as e:
            await alice.set_graph_acl(acl_req("shared", ORGS, expected=4))
        assert (e.value.expected_version, e.value.actual_version) == (4, 1)
        first = await alice.set_graph_acl(acl_req("shared", ORGS, [entry(EDIT, role=common_enums_pb2.ORG_MEMBER)], key="k" * 20))
        again = await alice.set_graph_acl(acl_req("shared", ORGS, [entry(EDIT, role=common_enums_pb2.ORG_MEMBER)], key="k" * 20))
        assert again.acl_version == first.acl_version == 2

    async def test_responsible_reassignment(self, alice, bob) -> None:
        await create(alice, "shared", ORGS)
        acl = await alice.set_graph_responsible(
            graph_dto_pb2.SetGraphResponsibleRequest(ref=Build.ref("shared", ORGS), responsible_user_id="users:bob", expected_acl_version=1)
        )
        assert acl.responsible_user_id == "users:bob"
        change = acl.responsible_history[0]
        assert (change.previous_user_id, change.reason, change.changed_by) == ("users:alice", graph_enums_pb2.REASSIGNED, "users:alice")
        assert set((await get(bob, "shared", ORGS)).graph.caller_actions) >= {GRANT, ARCHIVE}
        assert list((await get(alice, "shared", ORGS)).graph.caller_actions) == [VIEW]  # no longer responsible
        events = (await bob.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=Build.ref("shared", ORGS)))).events
        assert events[0].WhichOneof("change") == "responsible_change"

    async def test_history_pagination(self, alice) -> None:
        await create(alice, "shared", ORGS)
        for i in range(3):
            await alice.set_graph_acl(acl_req("shared", ORGS, [entry(EDIT, role=common_enums_pb2.ORG_MEMBER)] if i % 2 == 0 else [], expected=i + 1))
        req = graph_dto_pb2.ListAclHistoryRequest(ref=Build.ref("shared", ORGS))
        req.pagination.limit = 2
        page = await alice.list_acl_history(req)
        assert len(page.events) == 2
        assert page.pagination.total_count == 3


class TestSetupGraphs:
    def _vref(self, version: str = "setup_versions:sv-0000000001") -> graph_messages_pb2.GraphRef:
        return graph_messages_pb2.GraphRef(scope=SETUPS, graph_id="kb", setup_version_id=version)

    async def test_owner_and_admin_write_member_reads(self, alice, bob, admin) -> None:
        await create(alice, "kb", SETUPS)
        await admin.apply_patch(Build.patch("kb", SETUPS, ("a", "p", "b")))
        assert list((await get(bob, "kb", SETUPS)).graph.caller_actions) == [VIEW]
        with pytest.raises(GraphPermissionError) as e:
            await bob.apply_patch(Build.patch("kb", SETUPS, ("a", "p", "c")))
        assert reason(e) == "SETUP_VERSION_READ_ONLY"
        with pytest.raises(GraphPermissionError) as e:
            await bob.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("kb2", SETUPS), schema_mode=graph_enums_pb2.OPEN))
        assert reason(e) == "SETUP_VERSION_READ_ONLY"

    async def test_no_acl_entries(self, alice) -> None:
        await create(alice, "kb", SETUPS)
        with pytest.raises(GraphPermissionError) as e:
            await alice.set_graph_acl(acl_req("kb", SETUPS, [entry(VIEW, role=common_enums_pb2.ORG_MEMBER)]))
        assert reason(e) == "ACL_SUBJECT_REJECTED"

    async def test_other_org_view_current_on_public_setup_only(self, db, alice, mallory) -> None:
        await create(alice, "kb", SETUPS)
        await alice.apply_patch(Build.patch("kb", SETUPS, ("a", "p", "b")))
        with pytest.raises(GraphNotFoundError):
            await mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._vref()))
        db.setups["setups:s1"].public = True
        seen = await mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._vref()))
        assert list(seen.graph.caller_actions) == [graph_enums_pb2.VIEW_CURRENT]
        assert seen.graph.visibility == common_enums_pb2.PUBLIC
        # VIEW_CURRENT: the head only. No history, no ACL, no at_version.
        for call in (
            mallory.list_versions(graph_dto_pb2.ListVersionsRequest(ref=self._vref())),
            mallory.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=self._vref())),
            mallory.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=self._vref())),
        ):
            with pytest.raises(GraphPermissionError) as e:
                await call
            assert reason(e) == "ACTION_DENIED"
        with pytest.raises(GraphPermissionError):
            async for _ in mallory.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=self._vref(), from_version=0, to_version=1)):
                pass
        with pytest.raises(GraphPermissionError):
            await mallory.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=self._vref(), patch=Build.add(("a", "p", "c"))))
        head = [
            f
            async for f in mallory.query(
                graph_dto_pb2.QueryRequest(
                    sparql="SELECT * WHERE { ?s ?p ?o }",
                    graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=self._vref())]),
                )
            )
        ]
        assert head[1].solutions.rows
        with pytest.raises(GraphNotFoundError):
            async for _ in mallory.query(
                graph_dto_pb2.QueryRequest(
                    sparql="SELECT * WHERE { ?s ?p ?o }",
                    graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=self._vref(), at_version=1)]),
                )
            ):
                pass

    async def test_shared_with_organization(self, db, alice, mallory) -> None:
        await create(alice, "kb", SETUPS)
        db.setups["setups:s1"].shared_with.add("organizations:evil-00000000")
        assert (await mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._vref()))).graph.version == 1

    async def test_past_version_is_read_only_and_new_version_starts_empty(self, db, alice) -> None:
        await create(alice, "kb", SETUPS)
        v2 = DefaultGraph(
            "missions:m2", "setups:s1", "setup_versions:sv-0000000002",
            user_id="users:alice", organization_id="organizations:acme-00000000", db=db,
        )
        with pytest.raises(GraphNotFoundError):  # a new version starts with no graph
            await get(v2, "kb", SETUPS)
        old = await v2.get_graph(graph_dto_pb2.GetGraphRequest(ref=self._vref()))  # the past version still reads
        assert old.graph.version == 1
        with pytest.raises(GraphPermissionError) as e:
            await v2.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=self._vref(), patch=Build.add(("a", "p", "b"))))
        assert reason(e) == "SETUP_VERSION_READ_ONLY"
        await create(v2, "kb", SETUPS)  # current version: free

    async def test_setup_id_targets_current_version(self, alice) -> None:
        await create(alice, "kb", SETUPS)
        ref = graph_messages_pb2.GraphRef(scope=SETUPS, graph_id="kb", setup_id="setups:s1")
        assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))).graph.version == 1

    async def test_setup_target_in_list_graphs(self, db, alice, mallory) -> None:
        await create(alice, "kb", SETUPS)
        req = graph_dto_pb2.ListGraphsRequest(scopes=[SETUPS], setup_version_id="setup_versions:sv-0000000001")
        assert (await mallory.list_graphs(req)).pagination.total_count == 0
        db.setups["setups:s1"].public = True
        assert (await mallory.list_graphs(req)).pagination.total_count == 1
