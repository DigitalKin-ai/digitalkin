"""``GraphHandle`` and ``KnowledgeGraph``: every graph operation, on DefaultGraph and on GrpcGraph."""

import hashlib

import pytest
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from tests.services.graph.client.conftest import EX, Iri
from tests.services.graph.contract.builders import TTL

from digitalkin.services.graph import (
    GateViolationError,
    GraphAlreadyExistsError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    GraphServiceError,
    IdempotencyKeyReusedError,
    OntologyError,
    VersionConflictError,
    VersionNotRestorableError,
)
from digitalkin.services.graph.client import (
    IRI,
    AclEntry,
    GateDefinition,
    GatePassRule,
    GateSeverity,
    GateStage,
    GateStatus,
    GraphAction,
    GraphStatus,
    ImportMode,
    KnowledgeGraph,
    Literal,
    OrgRole,
    Patch,
    Provenance,
    RdfFormat,
    SchemaMode,
    Scope,
    ValidationVerdict,
    VersionKind,
    Visibility,
)

a, p, q = Iri.of("a"), Iri.of("p"), Iri.of("q")
XSD_INT = "http://www.w3.org/2001/XMLSchema#integer"


async def rows(kg: KnowledgeGraph, sparql: str, *graphs) -> list[dict]:
    async with kg.query(sparql, over=list(graphs)) as stream:
        return [row async for row in stream]


@pytest.fixture
async def g(kg: KnowledgeGraph):
    """Alice's personal graph ``g`` at version 1 holding ``a p 1``."""
    handle = kg.personal("g")
    await handle.patch(Patch().add(a, p, 1), create=SchemaMode.OPEN)
    return handle


class TestAddressing:
    def test_the_three_scopes(self, kg: KnowledgeGraph) -> None:
        assert kg.personal("x").ref.scope == Scope.USERS
        assert kg.organization("x").ref.scope == Scope.ORGANIZATIONS
        assert kg.setup("x").ref.scope == Scope.SETUP_VERSIONS

    def test_setup_target(self, kg: KnowledgeGraph) -> None:
        assert kg.setup("x", setup_id="setups:other").ref.setup_id == "setups:other"
        assert kg.setup("x", version_id="setup_versions:v-0000000000001").ref.setup_version_id
        with pytest.raises(GraphInvalidRequestError, match="not both"):
            kg.setup("x", setup_id="setups:a", version_id="setup_versions:b")

    def test_port_is_the_strategy(self, kg: KnowledgeGraph) -> None:
        assert kg.personal("x").port is kg.port

    async def test_an_invalid_name_is_refused_before_the_call(self, kg: KnowledgeGraph, kind: str) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await kg.personal("").create()
        with pytest.raises(GraphInvalidRequestError):
            await kg.personal("a/b").create()


class TestCreateGetDrop:
    async def test_create_defaults(self, kg: KnowledgeGraph) -> None:
        info = await kg.personal("g").create()
        assert info.version == 1
        assert info.status == GraphStatus.ACTIVE
        assert info.visibility == Visibility.PRIVATE
        assert info.schema_mode == SchemaMode.OPEN
        assert info.ref == kg.personal("g").ref
        assert info.graph_uid
        assert info.created_at is not None
        assert info.created_at.tzinfo is not None

    async def test_create_with_visibility(self, kg: KnowledgeGraph) -> None:
        info = await kg.personal("shared").create(visibility=Visibility.INTERNAL)
        assert info.visibility == Visibility.INTERNAL
        assert (await kg.organization("org").create()).ref.scope == Scope.ORGANIZATIONS

    async def test_create_twice_is_refused(self, kg: KnowledgeGraph) -> None:
        await kg.personal("g").create()
        with pytest.raises(GraphAlreadyExistsError):
            await kg.personal("g").create()

    async def test_create_replays_with_the_same_key(self, kg: KnowledgeGraph) -> None:
        first = await kg.personal("g").create(idempotency_key="key-0000000000001")
        again = await kg.personal("g").create(idempotency_key="key-0000000000001")
        assert again.graph_uid == first.graph_uid

    async def test_get_with_every_part(self, g) -> None:
        details = await g.get(stats=True, acl=True, report=True, limits=True)
        assert details is not None
        assert details.graph.version == 1
        assert details.graph.triple_count == 1
        assert details.graph.stats is not None
        assert details.graph.stats.top_predicates[0].iri == p.value
        assert details.acl is not None
        assert details.acl.responsible_user_id == "users:alice"
        assert details.limits is not None
        assert details.limits.max_dataset_graphs > 0
        assert GraphAction.EDIT in details.graph.caller_actions

    async def test_get_without_parts_leaves_them_out(self, g) -> None:
        details = await g.get()
        assert details is not None
        assert (details.acl, details.limits, details.graph.stats) == (None, None, None)

    async def test_get_of_an_absent_graph_is_none(self, kg: KnowledgeGraph) -> None:
        assert await kg.personal("nope").get() is None

    async def test_another_users_personal_graph_is_not_found(self, g, kg_bob: KnowledgeGraph) -> None:
        assert await kg_bob.personal("g").get() is None

    async def test_drop(self, g) -> None:
        dropped = await g.drop(expected_version=1)
        assert (dropped.dropped_version, dropped.purge_pending) == (2, True)
        assert dropped.ref == g.ref

    async def test_drop_then_get_raises_purging(self, g) -> None:
        await g.drop(expected_version=1)
        with pytest.raises(GraphNotFoundError, match="GRAPH_PURGING"):
            await g.get()

    async def test_drop_checks_the_version(self, g) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await g.drop(expected_version=7)
        assert (caught.value.expected_version, caught.value.actual_version) == (7, 1)


class TestPatch:
    async def test_create_on_first_write(self, kg: KnowledgeGraph) -> None:
        result = await kg.personal("n").patch(Patch().add(a, p, "x"), create=SchemaMode.OPEN)
        assert (result.created, result.version, result.triples_added) == (True, 1, 1)
        assert result.graph.ref.graph_id == "n"
        assert result.next_version >= 1

    async def test_second_write_with_compare_and_set(self, g) -> None:
        result = await g.patch(Patch().add(a, q, 2), expected_version=1)
        assert (result.version, result.created, result.unchanged) == (2, False, False)
        assert result.version_info is not None
        assert result.version_info.kind == VersionKind.PATCH
        assert result.gate_report is not None
        assert result.gate_report.passed

    async def test_stale_version_is_a_conflict(self, g) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await g.patch(Patch().add(a, q, 2), expected_version=9)
        assert caught.value.actual_version == 1

    async def test_writing_what_is_there_changes_nothing(self, g) -> None:
        result = await g.patch(Patch().add(a, p, 1))
        assert (result.unchanged, result.version, result.triples_added) == (True, 1, 0)

    async def test_missing_graph_without_create(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError):
            await kg.personal("nope").patch(Patch().add(a, p, 1))

    async def test_dry_run_writes_nothing(self, g) -> None:
        result = await g.patch(Patch().add(a, q, 2), dry_run=True)
        assert result.dry_run
        assert (await g.get()).graph.version == 1  # type: ignore[union-attr]

    async def test_python_values_arrive_typed(self, kg: KnowledgeGraph, g) -> None:
        await g.patch(Patch().add(a, q, 2.5).add(a, q, True).add(a, q, "txt").add(a, q, Literal("chat", lang="fr")))
        got = await rows(kg, f"SELECT ?o WHERE {{ <{a}> <{q}> ?o }}", g)
        found = {(r["o"].datatype, r["o"].language, r["o"].lexical) for r in got}  # type: ignore[union-attr]
        assert found == {
            ("http://www.w3.org/2001/XMLSchema#double", "", "2.5"),
            ("http://www.w3.org/2001/XMLSchema#boolean", "", "true"),
            ("", "", "txt"),
            ("", "fr", "chat"),
        }

    async def test_remove_and_remove_matching_and_replace(self, kg: KnowledgeGraph, g) -> None:
        await g.patch(Patch().add_many([(a, q, i) for i in range(4)]))
        await g.patch(Patch().remove(a, q, 0).remove_matching(subject=a, predicate=q, object=1))
        got = await rows(kg, f"SELECT ?o WHERE {{ <{a}> <{q}> ?o }} ORDER BY ?o", g)
        assert [r["o"].value for r in got] == [2, 3]  # type: ignore[union-attr]
        await g.patch(Patch().replace(a, q, "only"))
        got = await rows(kg, f"SELECT ?o WHERE {{ <{a}> <{q}> ?o }}", g)
        assert [r["o"].value for r in got] == ["only"]  # type: ignore[union-attr]

    async def test_sparql_update(self, kg: KnowledgeGraph, g) -> None:
        await g.patch(Patch.sparql(f"INSERT DATA {{ <{a}> <{q}> 9 }}"))
        assert await kg.ask(f"ASK {{ <{a}> <{q}> 9 }}", over=[g])

    async def test_provenance_is_stored_with_the_version(self, g) -> None:
        await g.patch(Patch().add(a, q, 3), provenance=Provenance(model="m-1", reasoning_ref="r-1"))
        newest = [v async for v in g.versions.list()][0]
        assert newest.provenance == Provenance(model="m-1", reasoning_ref="r-1")

    async def test_call_gate_blocks_the_write(self, g) -> None:
        gate = GateDefinition(
            gate_id="NO-BAD",
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}",
            pass_when=GatePassRule.EMPTY,
            severity=GateSeverity.BLOCKING,
            stages=(GateStage.STAGE_EDIT,),
        )
        with pytest.raises(GateViolationError) as caught:
            await g.patch(Patch().add(a, Iri.of("bad"), 1), call_gates=[gate])
        assert caught.value.gate_report is not None
        assert (await g.get()).graph.version == 1  # type: ignore[union-attr]


class TestIdempotency:
    async def test_same_key_replays(self, g) -> None:
        first = await g.patch(Patch().add(a, q, 5), idempotency_key="key-0000000000001")
        again = await g.patch(Patch().add(a, q, 5), idempotency_key="key-0000000000001")
        assert (first.idempotent_replay, again.idempotent_replay) == (False, True)
        assert again.version == first.version == 2

    async def test_same_key_with_another_patch_is_refused(self, g) -> None:
        await g.patch(Patch().add(a, q, 5), idempotency_key="key-0000000000001")
        with pytest.raises(IdempotencyKeyReusedError):
            await g.patch(Patch().add(a, q, 6), idempotency_key="key-0000000000001")

    async def test_a_key_is_generated_per_call(self, g) -> None:
        one = await g.patch(Patch().add(a, q, 5))
        two = await g.patch(Patch().add(a, q, 6))
        assert (one.idempotent_replay, two.idempotent_replay) == (False, False)
        keys = [v.idempotency_key async for v in g.versions.list()]
        assert len({k for k in keys[:2] if k}) == 2

    async def test_a_caller_key_is_what_the_version_records(self, g) -> None:
        await g.patch(Patch().add(a, q, 5), idempotency_key="mine-000000000000000")
        assert [v async for v in g.versions.list()][0].idempotency_key == "mine-000000000000000"


class TestValidate:
    async def test_a_patch_would_pass(self, g) -> None:
        result = await g.validate(Patch().add(a, q, 2))
        assert result.ok
        assert result.verdict == ValidationVerdict.WOULD_PASS
        assert (result.graph_version, result.next_version) == (1, 2)
        assert (await g.get()).graph.version == 1  # type: ignore[union-attr]

    async def test_a_failing_verdict_is_a_result(self, g) -> None:
        gate = GateDefinition(
            gate_id="NO-BAD",
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}",
            pass_when=GatePassRule.EMPTY,
            severity=GateSeverity.BLOCKING,
            stages=(GateStage.STAGE_EDIT,),
        )
        result = await g.validate(Patch().add(a, Iri.of("bad"), 1), call_gates=[gate])
        assert not result.ok
        assert result.verdict == ValidationVerdict.WOULD_FAIL
        assert result.report is not None
        assert [v.gate_id for v in result.report.failed] == ["NO-BAD"]
        assert result.report.failed[0].status == GateStatus.FAIL

    async def test_no_patch_audits_the_whole_graph(self, g) -> None:
        result = await g.validate()
        assert result.verdict == ValidationVerdict.AUDIT_PASS
        assert result.ok


class TestLoad:
    async def test_bytes(self, kg: KnowledgeGraph) -> None:
        h = kg.personal("doc")
        result = await h.load(TTL, format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert (result.created, result.triples_added) == (True, 3)
        assert await kg.ask(f"ASK {{ <{a}> <{p}> ?o }}", over=[h])

    async def test_iterable_of_chunks(self, kg: KnowledgeGraph) -> None:
        h = kg.personal("doc")
        head, tail = TTL[:25], TTL[25:]
        result = await h.load(iter([head, tail]), format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert result.triples_added == 3

    async def test_async_iterable_of_chunks(self, kg: KnowledgeGraph) -> None:
        async def chunks():
            yield TTL[:25]
            yield TTL[25:]

        result = await kg.personal("doc").load(chunks(), format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert result.triples_added == 3

    async def test_merge_adds_and_replace_swaps(self, kg: KnowledgeGraph, g) -> None:
        merged = await g.load(TTL, format=RdfFormat.TURTLE)
        assert merged.graph.triple_count == 4
        replaced = await g.load(TTL, format=RdfFormat.TURTLE, mode=ImportMode.REPLACE)
        assert replaced.graph.triple_count == 3
        assert replaced.version_info is not None
        assert replaced.version_info.kind == VersionKind.IMPORT_REPLACE

    async def test_dry_run(self, g) -> None:
        result = await g.load(TTL, format=RdfFormat.TURTLE, dry_run=True)
        assert result.dry_run
        assert (await g.get()).graph.triple_count == 1  # type: ignore[union-attr]

    async def test_compare_and_set(self, g) -> None:
        with pytest.raises(VersionConflictError):
            await g.load(TTL, format=RdfFormat.TURTLE, expected_version=4)

    async def test_a_broken_document_is_refused(self, g) -> None:
        with pytest.raises(GraphServiceError, match="RDF_PARSE"):
            await g.load(b"this is not turtle", format=RdfFormat.TURTLE)

    async def test_replay_with_the_same_key(self, g) -> None:
        first = await g.load(TTL, format=RdfFormat.TURTLE, idempotency_key="key-0000000000001")
        again = await g.load(TTL, format=RdfFormat.TURTLE, idempotency_key="key-0000000000001")
        assert (first.idempotent_replay, again.idempotent_replay) == (False, True)


class TestExport:
    async def test_document_header_and_trailer(self, g) -> None:
        async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
            assert chunks.header is not None
            assert chunks.header.graph.ref == g.ref
            assert chunks.header.version == 1
            data = b"".join([c async for c in chunks])
        assert f"<{a}> <{p}> ".encode() in data
        assert chunks.trailer is not None
        assert chunks.trailer.total_bytes == len(data)
        assert chunks.trailer.triple_count == 1
        assert chunks.trailer.sha256 == hashlib.sha256(data).hexdigest()

    async def test_past_version(self, g) -> None:
        await g.patch(Patch().add(a, q, 2))
        async with g.export(format=RdfFormat.N_TRIPLES, version=1) as chunks:
            data = b"".join([c async for c in chunks])
        assert chunks.trailer is not None
        assert chunks.trailer.triple_count == 1
        assert f"<{q}>".encode() not in data

    async def test_export_then_load_round_trips(self, kg: KnowledgeGraph, g) -> None:
        await g.patch(Patch().add(a, q, "x"))
        async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
            data = b"".join([c async for c in chunks])
        copy = kg.personal("copy")
        await copy.load(data, format=RdfFormat.N_TRIPLES, create=SchemaMode.OPEN)
        assert (await copy.get()).graph.triple_count == 2  # type: ignore[union-attr]

    def test_a_filesystem_export_names_its_destination(self, kg: KnowledgeGraph, g, monkeypatch) -> None:
        sent = []
        monkeypatch.setattr(kg.port, "export_graph", lambda request: sent.append(request))
        g.export(format=RdfFormat.TURTLE, to_filesystem=True, file_name="dump.ttl")._open_call()  # noqa: SLF001
        assert (sent[0].destination, sent[0].file_name) == (graph_enums_pb2.FILESYSTEM, "dump.ttl")
        g.export(format=RdfFormat.TURTLE)._open_call()  # noqa: SLF001
        assert (sent[1].destination, sent[1].HasField("file_name")) == (graph_enums_pb2.STREAM, False)

    async def test_absent_graph_raises_on_entry(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError):
            async with kg.personal("nope").export(format=RdfFormat.TURTLE):
                pass


class TestVersions:
    @pytest.fixture
    async def five(self, g):
        for i in range(2, 6):
            await g.patch(Patch().add(a, q, i), expected_version=i - 1)
        return g

    async def test_list_pages_are_followed(self, five, monkeypatch) -> None:
        port = five.port
        original = port.list_versions
        calls = []

        async def spy(request):
            calls.append((request.pagination.offset, request.pagination.limit))
            return await original(request)

        monkeypatch.setattr(port, "list_versions", spy)
        versions = [v async for v in five.versions.list(page_size=2)]
        assert [v.version for v in versions] == [5, 4, 3, 2, 1]
        assert calls == [(0, 2), (2, 2), (4, 2)]

    async def test_list_entries(self, five) -> None:
        versions = [v async for v in five.versions.list()]
        assert (versions[-1].kind, versions[0].kind) == (VersionKind.CREATE, VersionKind.PATCH)
        assert versions[0].triples_added == 1
        assert versions[0].committed_at is not None
        assert versions[0].author_user_id == "users:alice"

    async def test_snapshots_only(self, five) -> None:
        snap = await five.versions.snapshot(label="before")
        assert snap.version.snapshot
        assert snap.version.label == "before"
        assert snap.snapshot_id
        only = [v async for v in five.versions.list(snapshots_only=True)]
        assert [v.version for v in only] == [snap.version.version]

    async def test_oldest_restorable(self, five) -> None:
        assert await five.versions.oldest_restorable() == 1

    async def test_diff(self, five) -> None:
        async with five.versions.diff(from_version=2, to_version=4) as changes:
            assert changes.header is not None
            assert (changes.header.from_version, changes.header.to_version) == (2, 4)
            got = [c async for c in changes]
        assert {(c.kind.name, c.triple.object.value) for c in got} == {("ADDED", 3), ("ADDED", 4)}  # type: ignore[union-attr]
        assert changes.trailer is not None
        assert (changes.trailer.added_count, changes.trailer.removed_count) == (2, 0)

    async def test_diff_from_the_empty_graph(self, five) -> None:
        async with five.versions.diff(to_version=1) as changes:
            got = [c async for c in changes]
        assert [c.kind.name for c in got] == ["ADDED"]

    async def test_diff_shows_removals(self, g) -> None:
        await g.patch(Patch().remove(a, p, 1))
        async with g.versions.diff(from_version=1, to_version=2) as changes:
            got = [c async for c in changes]
        assert [c.kind.name for c in got] == ["REMOVED"]

    async def test_restore(self, kg: KnowledgeGraph, five) -> None:
        result = await five.versions.restore(2, expected_version=5)
        assert result.version == 6
        assert result.version_info is not None
        assert result.version_info.kind == VersionKind.RESTORE
        assert result.graph.triple_count == 2
        assert not await kg.ask(f"ASK {{ <{a}> <{q}> 5 }}", over=[five])

    async def test_restore_checks_the_version(self, five) -> None:
        with pytest.raises(VersionConflictError):
            await five.versions.restore(2, expected_version=1)

    async def test_restore_of_an_unknown_version(self, five) -> None:
        with pytest.raises(VersionNotRestorableError):
            await five.versions.restore(99, expected_version=5)

    async def test_restore_dry_run(self, five) -> None:
        result = await five.versions.restore(2, expected_version=5, dry_run=True)
        assert result.dry_run
        assert (await five.get()).graph.version == 5  # type: ignore[union-attr]

    async def test_diff_closes_its_call_on_break(self, five, monkeypatch) -> None:
        closed = []
        original = five.port.diff_versions

        def spy(request):
            async def gen():
                try:
                    async for frame in original(request):
                        yield frame
                finally:
                    closed.append(True)

            return gen()

        monkeypatch.setattr(five.port, "diff_versions", spy)
        async with five.versions.diff(to_version=5) as changes:
            async for _ in changes:
                break
        assert closed == [True]


class TestAcl:
    @pytest.fixture
    async def org(self, kg: KnowledgeGraph):
        """An organization graph of alice, who is its responsible user."""
        handle = kg.organization("shared")
        await handle.patch(Patch().add(a, p, 1), create=SchemaMode.OPEN)
        return handle

    async def test_get(self, org) -> None:
        acl = await org.acl.get()
        assert acl.ref == org.ref
        assert acl.responsible_user_id == "users:alice"
        assert acl.acl_version >= 1

    async def test_personal_graph_is_private(self, g) -> None:
        assert (await g.acl.get()).visibility == Visibility.PRIVATE

    async def test_grant_a_role(self, org, kg_bob: KnowledgeGraph) -> None:
        acl = await org.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
        assert [(e.role, e.action) for e in acl.entries] == [(OrgRole.ORG_MEMBER, GraphAction.VIEW)]
        assert acl.entries[0].entry_id
        assert acl.entries[0].granted_by == "users:alice"
        assert acl.entries[0].granted_at is not None
        assert (await kg_bob.organization("shared").get()) is not None

    async def test_set_with_a_stale_version(self, org) -> None:
        with pytest.raises(VersionConflictError):
            await org.acl.set([], expected_acl_version=99)

    async def test_a_person_can_be_granted_on_an_organization_graph(self, org, kg_bob: KnowledgeGraph) -> None:
        acl = await org.acl.set([AclEntry(user_id="users:bob", action=GraphAction.EDIT)])
        assert acl.entries[0].user_id == "users:bob"

    async def test_a_person_cannot_be_granted_on_a_personal_graph(self, g) -> None:
        with pytest.raises(GraphPermissionError, match="ACL_SUBJECT_REJECTED"):
            await g.acl.set([AclEntry(user_id="users:bob", action=GraphAction.VIEW)], visibility=Visibility.INTERNAL)

    async def test_set_responsible(self, org) -> None:
        acl = await org.acl.set_responsible("users:bob")
        assert acl.responsible_user_id == "users:bob"
        assert acl.responsible_changes_total == 1
        assert acl.responsible_history[0].previous_user_id == "users:alice"

    async def test_only_an_organization_graph_changes_its_responsible_user(self, g) -> None:
        with pytest.raises(GraphPermissionError):
            await g.acl.set_responsible("users:bob")

    async def test_history_pages_are_followed(self, org, monkeypatch) -> None:
        for i in range(3):
            await org.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)] if i % 2 == 0 else [])
        calls = []
        original = org.port.list_acl_history

        async def spy(request):
            calls.append((request.pagination.offset, request.pagination.limit))
            return await original(request)

        monkeypatch.setattr(org.port, "list_acl_history", spy)
        events = [e async for e in org.acl.history(page_size=1)]
        assert len(events) >= 3
        assert [c[0] for c in calls[:3]] == [0, 1, 2]
        assert len(calls) >= len(events)
        assert all(e.occurred_at is not None for e in events)
        assert any(e.entry is not None for e in events)

    def test_an_entry_has_exactly_one_subject(self) -> None:
        with pytest.raises(ValueError, match="exactly one"):
            AclEntry(action=GraphAction.VIEW)
        with pytest.raises(ValueError, match="exactly one"):
            AclEntry(user_id="users:a", org_id="organizations:b", action=GraphAction.VIEW)


class TestRules:
    @pytest.fixture
    async def gate_set(self, kg: KnowledgeGraph) -> str:
        gate = GateDefinition(
            gate_id="NO-BAD",
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o }} }}",
            pass_when=GatePassRule.EMPTY,
            severity=GateSeverity.BLOCKING,
            stages=(GateStage.STAGE_EDIT,),
        )
        registered = await kg.gates.register([gate])
        assert registered.gate_set_sha256
        return registered.gate_set_sha256

    async def test_bind_a_gate_set_then_clear_it(self, g, gate_set) -> None:
        bound = await g.rules.set(expected_version=1, gate_set_sha256=gate_set)
        assert bound.version == 2
        assert bound.version_info is not None
        assert bound.version_info.kind == VersionKind.RULES
        assert bound.graph.gate_set_sha256 == gate_set
        with pytest.raises(GateViolationError):
            await g.patch(Patch().add(a, Iri.of("bad"), 1))
        cleared = await g.rules.clear_gate_set(expected_version=2)
        assert cleared.graph.gate_set_sha256 is None
        await g.patch(Patch().add(a, Iri.of("bad"), 1))

    async def test_dry_run(self, g, gate_set) -> None:
        result = await g.rules.set(expected_version=1, gate_set_sha256=gate_set, dry_run=True)
        assert result.dry_run
        assert (await g.get()).graph.gate_set_sha256 is None  # type: ignore[union-attr]

    async def test_an_ontology_does_not_fit_an_open_graph(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(OntologyError, match="SCHEMA_MODE_MISMATCH"):
            await g.rules.set(expected_version=1, ontology_sha256="0" * 64)

    async def test_stale_version(self, g, gate_set) -> None:
        with pytest.raises(VersionConflictError):
            await g.rules.set(expected_version=9, gate_set_sha256=gate_set)


class TestBatch:
    @pytest.fixture
    async def pair(self, kg: KnowledgeGraph, g):
        other = kg.personal("h")
        await other.create()
        return g, other

    async def test_all_or_nothing_success(self, kg: KnowledgeGraph, pair) -> None:
        g, h = pair
        result = await kg.batch(
            g.bind(Patch().add(a, q, 1), expected_version=1), h.bind(Patch().add(a, q, 2), expected_version=1)
        )
        assert [r.version for r in result.results] == [2, 2]
        assert [r.graph.ref.graph_id for r in result.results] == ["g", "h"]
        assert result.commit_id
        assert result.results[0].graph.triple_count == 2

    async def test_a_conflict_writes_nothing(self, kg: KnowledgeGraph, pair) -> None:
        g, h = pair
        with pytest.raises(VersionConflictError) as caught:
            await kg.batch(
                g.bind(Patch().add(a, q, 1), expected_version=1), h.bind(Patch().add(a, q, 2), expected_version=7)
            )
        assert caught.value.batch_item_index == 1
        assert (await g.get()).graph.version == 1  # type: ignore[union-attr]

    async def test_the_same_graph_twice(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await kg.batch(
                g.bind(Patch().add(a, q, 1), expected_version=1), g.bind(Patch().add(a, q, 2), expected_version=1)
            )

    async def test_one_write_is_not_a_batch(self, kg: KnowledgeGraph, g) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await kg.batch(g.bind(Patch().add(a, q, 1), expected_version=1))

    async def test_dry_run_and_replay(self, kg: KnowledgeGraph, pair) -> None:
        g, h = pair
        writes = (g.bind(Patch().add(a, q, 1), expected_version=1), h.bind(Patch().add(a, q, 2), expected_version=1))
        assert (await kg.batch(*writes, dry_run=True)).results[0].dry_run
        first = await kg.batch(*writes, idempotency_key="batch-00000000000001")
        again = await kg.batch(*writes, idempotency_key="batch-00000000000001")
        assert (first.idempotent_replay, again.idempotent_replay) == (False, True)


class TestGraphMap:
    @pytest.fixture
    async def many(self, kg: KnowledgeGraph):
        for name in ("n1", "n2", "n3", "w1", "w2"):
            await kg.personal(name).create()
        await kg.organization("shared").create()

    async def test_lists_everything_readable(self, kg: KnowledgeGraph, many) -> None:
        names = sorted([i.ref.graph_id async for i in kg.graphs()])
        assert names == ["n1", "n2", "n3", "shared", "w1", "w2"]

    async def test_filters(self, kg: KnowledgeGraph, many) -> None:
        assert sorted([i.ref.graph_id async for i in kg.graphs(prefix="w")]) == ["w1", "w2"]
        assert [i.ref.graph_id async for i in kg.graphs(scopes=[Scope.ORGANIZATIONS])] == ["shared"]
        private = [i.ref.graph_id async for i in kg.graphs(visibilities=[Visibility.PRIVATE])]
        assert sorted(private) == ["n1", "n2", "n3", "w1", "w2"]

    async def test_pages_are_followed(self, kg: KnowledgeGraph, many, monkeypatch) -> None:
        calls = []
        original = kg.port.list_graphs

        async def spy(request):
            calls.append((request.pagination.offset, request.pagination.limit))
            return await original(request)

        monkeypatch.setattr(kg.port, "list_graphs", spy)
        names = [i.ref.graph_id async for i in kg.graphs(page_size=4)]
        assert len(names) == len(set(names)) == 6
        assert calls == [(0, 4), (4, 4)]

    async def test_stats(self, kg: KnowledgeGraph, g) -> None:
        plain = [i async for i in kg.graphs()]
        assert plain[0].stats is None
        with_stats = [i async for i in kg.graphs(stats=True)]
        assert with_stats[0].stats is not None

    async def test_a_page_carries_the_total(self, kg: KnowledgeGraph, many) -> None:
        page = await kg.graph_page(limit=4)
        assert (len(page.graphs), page.total) == (4, 6)
        rest = await kg.graph_page(offset=4, limit=4)
        assert (len(rest.graphs), rest.total) == (2, 6)

    def test_a_ready_made_ref_gives_a_handle(self, kg: KnowledgeGraph) -> None:
        handle = kg.handle(kg.personal("x").ref)
        assert handle.ref == kg.personal("x").ref
        assert handle.port is kg.port

    async def test_empty_map(self, kg: KnowledgeGraph) -> None:
        assert [i async for i in kg.graphs()] == []

    async def test_graphs_open_to_the_caller_appear(self, kg: KnowledgeGraph, kg_bob: KnowledgeGraph) -> None:
        await kg.organization("shared").create()
        await kg.organization("shared").acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
        seen = [i async for i in kg_bob.graphs()]
        assert [(i.ref.graph_id, i.responsible_user_id) for i in seen] == [("shared", "users:alice")]


class TestVersionBounds:
    async def test_a_version_beyond_2_53_is_refused_before_sending(self, g) -> None:
        with pytest.raises(GraphInvalidRequestError, match="2\\*\\*53"):
            await g.patch(Patch().add(a, p, 2), expected_version=2**53 + 1)
        with pytest.raises(GraphInvalidRequestError, match="2\\*\\*53"):
            g.at(2**53 + 1)
        assert (await g.get()).graph.version == 1
