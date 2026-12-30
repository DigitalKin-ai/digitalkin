"""``GraphHandle`` and ``KnowledgeGraph``: every graph operation, on DefaultGraph and on GrpcGraph.

The engine behind each caller is a ``RecordingGraph``: what a method sent is read from it, never from a mock.
"""

import re
import uuid
from typing import Any

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.client.conftest import ClientHarness, Ex, Logs, RecordingGraph

from digitalkin.services.graph import (
    GateViolationError,
    GraphAlreadyExistsError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    GraphUnsupportedError,
    IdempotencyKeyReusedError,
    OntologyError,
    RdfDocumentError,
    VersionConflictError,
)
from digitalkin.services.graph.client import (
    AclEntry,
    AclEntryOrigin,
    AclEntryState,
    DropResult,
    FileRef,
    GateDefinition,
    GatePassRule,
    GateSeverity,
    GateStage,
    GateStatus,
    GraphAction,
    GraphHandle,
    GraphLimits,
    GraphRef,
    GraphStatus,
    ImportMode,
    KnowledgeGraph,
    Literal,
    OrgRole,
    Patch,
    Provenance,
    RdfFormat,
    ResponsibleChangeReason,
    SchemaMode,
    Scope,
    ValidationVerdict,
    VersionKind,
    Visibility,
)
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.models import TermCount

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class T:
    """Terms and helpers shared by the tests of this file."""

    a = Ex.iri("a")
    b = Ex.iri("b")
    p = Ex.iri("p")
    q = Ex.iri("q")
    bad = Ex.iri("bad")
    ALL_ACTIONS = (
        GraphAction.VIEW,
        GraphAction.VIEW_CURRENT,
        GraphAction.EDIT,
        GraphAction.SET_CURRENT_VERSION,
        GraphAction.ARCHIVE,
        GraphAction.GRANT,
        GraphAction.SET_RULES,
    )

    @staticmethod
    async def objects(kg: KnowledgeGraph, handle: GraphHandle, predicate: Any) -> list[Any]:
        """Return the objects of ``a <predicate>``, ordered.

        Args:
            kg: The client.
            handle: The graph.
            predicate: The predicate.

        Returns:
            The object terms.
        """
        sparql = f"SELECT ?o WHERE {{ <{T.a}> <{predicate}> ?o }} ORDER BY ?o"
        async with kg.query(sparql, over=[handle]) as rows:
            return [row["o"] async for row in rows]

    @staticmethod
    def no_bad_gate() -> GateDefinition:
        """A blocking edit gate refusing any ``?s ex:bad ?o``.

        Returns:
            The gate.
        """
        return GateDefinition(
            gate_id="NO-BAD",
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{T.bad}> ?o }} }}",
            pass_when=GatePassRule.EMPTY,
            severity=GateSeverity.BLOCKING,
            stages=(GateStage.STAGE_EDIT,),
        )

    @staticmethod
    def keyless(request: Any) -> Any:
        """Return a copy of a request without its idempotency key.

        Args:
            request: The recorded request.

        Returns:
            The copy.
        """
        copy = type(request)()
        copy.CopyFrom(request)
        if "idempotency_key" in copy.DESCRIPTOR.fields_by_name:
            copy.ClearField("idempotency_key")
        return copy

    @staticmethod
    def is_uuid4(key: str) -> bool:
        """Whether a key is the canonical text of a UUIDv4.

        Args:
            key: The key.

        Returns:
            The answer.
        """
        return str(uuid.UUID(key)) == key and uuid.UUID(key).version == 4


@pytest.fixture
async def g(kg: KnowledgeGraph) -> GraphHandle:
    """Alice's personal graph ``g`` at version 1 holding ``a p 1``."""
    handle = kg.personal("g")
    await handle.patch(Patch().add(T.a, T.p, 1), create=SchemaMode.OPEN)
    return handle


@pytest.fixture
async def org(kg: KnowledgeGraph) -> GraphHandle:
    """Organization graph ``shared`` of acme at version 1, alice responsible."""
    handle = kg.organization("shared")
    await handle.patch(Patch().add(T.a, T.p, 1), create=SchemaMode.OPEN)
    return handle


@pytest.mark.contract
class TestAddressing:
    def test_the_three_scopes(self, kg: KnowledgeGraph) -> None:
        assert kg.personal("x").ref == GraphRef(scope=Scope.USERS, graph_id="x")
        assert kg.organization("x").ref == GraphRef(scope=Scope.ORGANIZATIONS, graph_id="x")
        assert kg.setup("x").ref == GraphRef(scope=Scope.SETUP_VERSIONS, graph_id="x")

    def test_setup_targets(self, kg: KnowledgeGraph) -> None:
        assert kg.setup("x", setup_id="setups:other").ref == GraphRef(
            scope=Scope.SETUP_VERSIONS, graph_id="x", setup_id="setups:other"
        )
        assert kg.setup("x", version_id="setup_versions:v-0000000000001").ref == GraphRef(
            scope=Scope.SETUP_VERSIONS, graph_id="x", setup_version_id="setup_versions:v-0000000000001"
        )

    def test_both_setup_targets_are_refused(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            kg.setup("x", setup_id="setups:a", version_id="setup_versions:b")
        assert str(caught.value) == "give setup_id or version_id, not both"

    def test_a_handle_carries_the_port_and_names_its_graph(self, kg: KnowledgeGraph) -> None:
        handle = kg.organization("x")
        assert handle.port is kg.port
        assert repr(handle) == "GraphHandle(ORGANIZATIONS:x)"

    def test_a_ready_made_ref_gives_a_handle(self, kg: KnowledgeGraph) -> None:
        ref = GraphRef(scope=Scope.SETUP_VERSIONS, graph_id="x", setup_id="setups:other")
        handle = kg.handle(ref)
        assert (handle.ref, handle.port) == (ref, kg.port)

    async def test_a_handle_exists_before_its_graph(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        kg.personal("later")
        assert engine.requests == []
        assert [i async for i in kg.graphs()] == []


@pytest.mark.contract
class TestGraphIdRules:
    @pytest.mark.parametrize(
        ("graph_id", "rule"),
        [
            ("", "ref.graph_id: value is required"),
            ("a/b", "ref.graph_id: does not match regex pattern `^[^\\x00-\\x1F/]+$`"),
            ("a\tb", "ref.graph_id: does not match regex pattern `^[^\\x00-\\x1F/]+$`"),
            ("x" * 256, "ref.graph_id: must be at most 255 characters"),
        ],
    )
    async def test_an_invalid_name_is_refused(self, kg: KnowledgeGraph, graph_id: str, rule: str) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.personal(graph_id).create()
        assert str(caught.value) == f"invalid CreateGraphRequest: {rule}"
        assert [i async for i in kg.graphs()] == []

    async def test_a_refusal_never_reaches_the_server_and_the_local_engine_logs_it(
        self, kind: str, kg: KnowledgeGraph, engine: RecordingGraph, caplog: pytest.LogCaptureFixture
    ) -> None:
        with Logs.capture(caplog), pytest.raises(GraphInvalidRequestError):
            await kg.personal("a/b").create()
        local = kind == "default"
        assert Logs.validated(caplog, "GRAPH-EMBEDDED-PREPARE") == (
            ["[VALIDATE GRAPH-EMBEDDED-PREPARE] CreateGraphRequest refused by the proto rules"] if local else []
        )
        assert len(engine.sent("create_graph")) == int(local)

    @pytest.mark.parametrize("graph_id", ["x" * 255, "été-日本-ü", "a.b c"])
    async def test_a_valid_name_is_kept_exactly(self, kg: KnowledgeGraph, graph_id: str) -> None:
        info = await kg.personal(graph_id).create()
        assert info.ref == GraphRef(scope=Scope.USERS, graph_id=graph_id)
        assert [i.ref.graph_id async for i in kg.graphs()] == [graph_id]


@pytest.mark.lifecycle
class TestCreate:
    async def test_create_defaults(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        info = await kg.personal("g").create()
        assert info.model_dump(exclude={"graph_uid", "graph_iri", "created_at", "updated_at"}) == {
            "ref": {"scope": Scope.USERS, "graph_id": "g", "setup_id": None, "setup_version_id": None},
            "status": GraphStatus.ACTIVE,
            "version": 1,
            "triple_count": 0,
            "stored_bytes": 0,
            "visibility": Visibility.PRIVATE,
            "schema_mode": SchemaMode.OPEN,
            "ontology_sha256": None,
            "gate_set_sha256": None,
            "context_id": "users:alice",
            "responsible_user_id": "users:alice",
            "organization_id": "organizations:acme-00000000",
            "created_by": "users:alice",
            "updated_by": "users:alice",
            "caller_actions": T.ALL_ACTIONS,
            "stats": None,
        }
        assert info.graph_uid.startswith("graph:")
        assert info.graph_iri == "urn:dk:graph:" + info.graph_uid.removeprefix("graph:")
        assert info.created_at is not None
        assert info.created_at.utcoffset() is not None
        assert info.updated_at is not None
        assert info.created_at <= info.updated_at
        [request] = engine.sent("create_graph")
        assert T.keyless(request) == graph_dto_pb2.CreateGraphRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            schema_mode=graph_enums_pb2.OPEN,
        )

    async def test_a_personal_graph_can_be_internal(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        info = await kg.personal("shared").create(visibility=Visibility.INTERNAL)
        assert info.visibility == Visibility.INTERNAL
        assert engine.sent("create_graph")[0].visibility == common_enums_pb2.INTERNAL

    async def test_an_organization_graph_is_internal(self, kg: KnowledgeGraph) -> None:
        info = await kg.organization("org").create()
        assert (info.ref, info.visibility, info.context_id) == (
            GraphRef(scope=Scope.ORGANIZATIONS, graph_id="org"),
            Visibility.INTERNAL,
            "organizations:acme-00000000",
        )

    @pytest.mark.parametrize(
        ("scope", "visibility", "rule"),
        [
            ("organization", Visibility.PRIVATE, "create_graph.visibility_users_only"),
            ("personal", Visibility.PUBLIC, "create_graph.users_not_public"),
        ],
    )
    async def test_a_visibility_the_scope_forbids_is_refused(
        self, kg: KnowledgeGraph, scope: str, visibility: Visibility, rule: str
    ) -> None:
        handle = kg.organization("g") if scope == "organization" else kg.personal("g")
        with pytest.raises(GraphInvalidRequestError, match=f"^invalid CreateGraphRequest: {rule}: "):
            await handle.create(visibility=visibility)
        assert [i async for i in kg.graphs()] == []

    async def test_a_strict_graph_needs_an_ontology(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.personal("g").create(mode=SchemaMode.STRICT)
        assert str(caught.value) == (
            "invalid CreateGraphRequest: create_graph.strict_needs_ontology: a STRICT graph needs ontology_sha256"
        )

    async def test_create_twice_is_refused(self, kg: KnowledgeGraph) -> None:
        first = await kg.personal("g").create()
        with pytest.raises(GraphAlreadyExistsError) as caught:
            await kg.personal("g").create()
        assert caught.value.reason == graph_enums_pb2.GRAPH_ALREADY_EXISTS
        assert [i.graph_uid async for i in kg.graphs()] == [first.graph_uid]

    async def test_the_same_name_in_two_scopes_is_two_graphs(self, kg: KnowledgeGraph) -> None:
        mine = await kg.personal("g").create()
        shared = await kg.organization("g").create()
        assert mine.graph_uid != shared.graph_uid
        assert sorted([(i.ref.scope, i.ref.graph_id) async for i in kg.graphs()]) == [
            (Scope.USERS, "g"),
            (Scope.ORGANIZATIONS, "g"),
        ]


@pytest.mark.contract
class TestGet:
    async def test_every_part(self, g: GraphHandle, engine: RecordingGraph) -> None:
        details = await g.get(stats=True, acl=True, report=True, limits=True)
        assert details is not None
        assert (details.graph.version, details.graph.triple_count, details.graph.caller_actions) == (
            1,
            1,
            T.ALL_ACTIONS,
        )
        assert details.graph.stats is not None
        assert (details.graph.stats.top_classes, details.graph.stats.top_predicates) == (
            (),
            (TermCount(iri=T.p.value, count=1),),
        )
        assert details.acl is not None
        assert (
            details.acl.ref,
            details.acl.visibility,
            details.acl.entries,
            details.acl.acl_version,
            details.acl.responsible_user_id,
            details.acl.responsible_history,
            details.acl.revoked_entries,
        ) == (g.ref, Visibility.PRIVATE, (), 1, "users:alice", (), ())
        assert details.last_gate_report is not None
        assert (details.last_gate_report.passed, details.last_gate_report.verdicts) == (True, ())
        limits = engine.limits
        assert details.limits == GraphLimits(
            max_triples_per_graph=limits.max_triples_per_graph,
            max_triples_per_organization=limits.max_triples_per_organization,
            max_graphs_per_scope=limits.max_graphs_per_scope,
            max_operations_per_patch=limits.max_operations_per_patch,
            max_request_bytes=limits.max_request_bytes,
            max_query_timeout_ms=limits.max_query_timeout_ms,
            max_query_rows=limits.max_query_rows,
            max_query_bytes=limits.max_query_bytes,
            max_import_bytes=limits.max_import_bytes,
            chunk_bytes=limits.chunk_bytes,
            versions_retained=limits.versions_retained,
            max_at_version_triples=limits.max_at_version_triples,
            max_dataset_graphs=limits.max_dataset_graphs,
            max_dataset_triples=limits.max_dataset_triples,
        )
        assert details.ontology is None
        assert T.keyless(engine.sent("get_graph")[-1]) == graph_dto_pb2.GetGraphRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            include_gate_report=True,
            include_limits=True,
            include_acl=True,
            include_stats=True,
        )

    async def test_configured_limits_come_back_field_by_field(self, harness: ClientHarness) -> None:
        kg = await harness.client(
            "carol",
            limits=graph_messages_pb2.GraphLimits(max_dataset_graphs=7, chunk_bytes=65_536, versions_retained=3),
        )
        await kg.personal("g").create()
        details = await kg.personal("g").get(limits=True)
        assert details is not None
        assert details.limits is not None
        assert (details.limits.max_dataset_graphs, details.limits.chunk_bytes, details.limits.versions_retained) == (
            7,
            65_536,
            3,
        )

    async def test_without_parts_they_stay_out(self, g: GraphHandle) -> None:
        details = await g.get()
        assert details is not None
        assert (details.acl, details.limits, details.last_gate_report, details.ontology, details.graph.stats) == (
            None,
            None,
            None,
            None,
            None,
        )

    async def test_an_absent_graph_is_none(self, kg: KnowledgeGraph) -> None:
        assert await kg.personal("nope").get() is None

    @pytest.mark.security
    async def test_another_users_personal_graph_is_none(self, g: GraphHandle, kg_bob: KnowledgeGraph) -> None:
        assert await kg_bob.personal("g").get() is None
        assert (await kg_bob.personal("g").create()).responsible_user_id == "users:bob"

    @pytest.mark.security
    async def test_another_organizations_graph_is_none(self, org: GraphHandle, kg_mallory: KnowledgeGraph) -> None:
        assert await kg_mallory.organization("shared").get() is None

    async def test_a_purging_graph_raises_instead_of_none(self, g: GraphHandle) -> None:
        await g.drop(expected_version=1)
        with pytest.raises(GraphNotFoundError) as caught:
            await g.get()
        assert caught.value.reason == graph_enums_pb2.GRAPH_PURGING


@pytest.mark.lifecycle
class TestDrop:
    async def test_drop(self, g: GraphHandle, engine: RecordingGraph) -> None:
        dropped = await g.drop(expected_version=1, idempotency_key="drop-key-00000001")
        assert dropped == DropResult(ref=g.ref, dropped_version=2, purge_pending=True)
        assert engine.sent("drop_graph")[-1] == graph_dto_pb2.DropGraphRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            expected_version=1,
            idempotency_key="drop-key-00000001",
        )

    async def test_a_dropped_graph_leaves_the_map(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await kg.personal("kept").create()
        await g.drop(expected_version=1)
        assert [i.ref.graph_id async for i in kg.graphs()] == ["kept"]

    async def test_drop_checks_the_version(self, g: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await g.drop(expected_version=7)
        assert (caught.value.reason, caught.value.expected_version, caught.value.actual_version) == (
            graph_enums_pb2.VERSION_CONFLICT,
            7,
            1,
        )
        details = await g.get()
        assert details is not None
        assert details.graph.status == GraphStatus.ACTIVE

    async def test_version_zero_is_refused(self, g: GraphHandle) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await g.drop(expected_version=0)
        assert str(caught.value) == "invalid DropGraphRequest: expected_version: must be greater than or equal to 1"

    async def test_an_absent_graph(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError) as caught:
            await kg.personal("nope").drop(expected_version=1)
        assert caught.value.reason == graph_enums_pb2.GRAPH_NOT_FOUND


@pytest.mark.contract
class TestPatch:
    async def test_create_on_first_write(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        result = await kg.personal("n").patch(Patch().add(T.a, T.p, "x"), create=SchemaMode.OPEN)
        assert (
            result.created,
            result.version,
            result.next_version,
            result.triples_added,
            result.triples_removed,
            result.unchanged,
            result.dry_run,
            result.idempotent_replay,
        ) == (True, 1, 1, 1, 0, False, False, False)
        assert (result.graph.ref, result.graph.triple_count, result.graph.schema_mode) == (
            GraphRef(scope=Scope.USERS, graph_id="n"),
            1,
            SchemaMode.OPEN,
        )
        [request] = engine.sent("apply_patch")
        assert T.keyless(request) == graph_dto_pb2.ApplyPatchRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="n"),
            patch=graph_messages_pb2.PatchBody(
                operations=[
                    graph_messages_pb2.PatchOperation(
                        add=graph_messages_pb2.Triple(
                            subject=graph_messages_pb2.Term(iri=T.a.value),
                            predicate=graph_messages_pb2.Term(iri=T.p.value),
                            object=graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="x")),
                        )
                    )
                ]
            ),
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            provenance=graph_messages_pb2.WriteProvenance(),
        )

    async def test_every_option_reaches_the_engine(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        gate = T.no_bad_gate()
        await kg.personal("n").patch(
            Patch().add(T.a, T.p, 1),
            expected_version=0,
            create=SchemaMode.OPEN,
            visibility=Visibility.INTERNAL,
            dry_run=True,
            idempotency_key="patch-key-0000001",
            call_gates=[gate],
            provenance=Provenance(model="m-1", reasoning_ref="r-1"),
        )
        [request] = engine.sent("apply_patch")
        assert (
            request.expected_version,
            request.HasField("expected_version"),
            request.create_if_missing,
            request.schema_mode,
            request.visibility,
            request.dry_run,
            request.idempotency_key,
            request.provenance,
        ) == (
            0,
            True,
            True,
            graph_enums_pb2.OPEN,
            common_enums_pb2.INTERNAL,
            True,
            "patch-key-0000001",
            graph_messages_pb2.WriteProvenance(model="m-1", reasoning_ref="r-1"),
        )
        assert [(c.gate_id, c.pass_when, list(c.stages), c.severity) for c in request.call_gates] == [
            ("NO-BAD", graph_enums_pb2.EMPTY, [graph_enums_pb2.STAGE_EDIT], graph_enums_pb2.BLOCKING)
        ]

    async def test_second_write_with_compare_and_set(self, g: GraphHandle) -> None:
        result = await g.patch(Patch().add(T.a, T.q, 2), expected_version=1)
        assert (result.version, result.next_version, result.created, result.unchanged, result.triples_added) == (
            2,
            2,
            False,
            False,
            1,
        )
        assert result.version_info is not None
        assert (
            result.version_info.version,
            result.version_info.kind,
            result.version_info.author_user_id,
            result.version_info.author_role,
            result.version_info.triple_count_after,
        ) == (2, VersionKind.PATCH, "users:alice", OrgRole.ORG_MEMBER, 2)
        assert result.gate_report is not None
        assert (result.gate_report.passed, result.gate_report.failed) == (True, ())

    async def test_a_stale_version_is_a_conflict(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await g.patch(Patch().add(T.a, T.q, 2), expected_version=9)
        assert (caught.value.reason, caught.value.expected_version, caught.value.actual_version) == (
            graph_enums_pb2.VERSION_CONFLICT,
            9,
            1,
        )
        assert await T.objects(kg, g, T.q) == []

    async def test_version_zero_requires_the_graph_to_be_absent(self, g: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await g.patch(Patch().add(T.a, T.q, 2), expected_version=0)
        assert (caught.value.reason, caught.value.expected_version, caught.value.actual_version) == (
            graph_enums_pb2.VERSION_CONFLICT,
            0,
            1,
        )

    async def test_writing_what_is_there_changes_nothing(self, g: GraphHandle) -> None:
        result = await g.patch(Patch().add(T.a, T.p, 1))
        assert (result.unchanged, result.version, result.triples_added, result.operations_skipped) == (True, 1, 0, 1)
        assert [v.version async for v in g.versions.list()] == [1]

    async def test_an_absent_graph_without_create(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError) as caught:
            await kg.personal("nope").patch(Patch().add(T.a, T.p, 1))
        assert caught.value.reason == graph_enums_pb2.GRAPH_NOT_FOUND
        assert [i async for i in kg.graphs()] == []

    async def test_dry_run_writes_nothing(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        result = await g.patch(Patch().add(T.a, T.q, 2), dry_run=True)
        assert (result.dry_run, result.next_version, result.triples_added) == (True, 2, 1)
        assert await T.objects(kg, g, T.q) == []
        assert [v.version async for v in g.versions.list()] == [1]

    async def test_python_values_arrive_typed(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await g.patch(
            Patch().add_many([
                (T.a, T.q, 2.5),
                (T.a, T.q, True),
                (T.a, T.q, "txt"),
                (T.a, T.q, Literal("chat", lang="fr")),
            ])
        )
        found = {(o.datatype, o.language, o.lexical) for o in await T.objects(kg, g, T.q)}
        assert found == {
            (Ex.XSD + "double", "", "2.5"),
            (Ex.XSD + "boolean", "", "true"),
            ("", "", "txt"),
            ("", "fr", "chat"),
        }

    async def test_operations_apply_in_order(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await g.patch(
            Patch().add(T.a, T.q, "gone").remove(T.a, T.q, "gone").remove(T.a, T.q, "back").add(T.a, T.q, "back")
        )
        assert await T.objects(kg, g, T.q) == [Literal("back")]

    async def test_remove_remove_matching_and_replace(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await g.patch(Patch().add_many([(T.a, T.q, i) for i in range(4)]).add(T.b, T.q, 1))
        await g.patch(Patch().remove(T.a, T.q, 0).remove_matching(subject=T.a, predicate=T.q, object=1))
        assert await T.objects(kg, g, T.q) == [Literal(2), Literal(3)]
        result = await g.patch(Patch().replace(T.a, T.q, "only"))
        assert (result.triples_added, result.triples_removed) == (1, 2)
        assert await T.objects(kg, g, T.q) == [Literal("only")]
        async with kg.query(f"SELECT ?o WHERE {{ <{T.b}> <{T.q}> ?o }}", over=[g]) as rows:
            assert [r async for r in rows] == [{"o": Literal(1)}]

    async def test_sparql_update(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        result = await g.patch(Patch.sparql(f"INSERT DATA {{ <{T.a}> <{T.q}> 9 }}"))
        assert (result.version, result.triples_added) == (2, 1)
        assert await T.objects(kg, g, T.q) == [Literal(9)]

    async def test_provenance_is_stored_with_the_version(self, g: GraphHandle) -> None:
        await g.patch(Patch().add(T.a, T.q, 3), provenance=Provenance(model="m-1", reasoning_ref="r-1"))
        newest, *_ = [v async for v in g.versions.list()]
        assert (newest.version, newest.provenance) == (2, Provenance(model="m-1", reasoning_ref="r-1"))

    async def test_a_call_gate_blocks_the_write(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(GateViolationError) as caught:
            await g.patch(Patch().add(T.a, T.q, 2).add(T.a, T.bad, 1), call_gates=[T.no_bad_gate()])
        assert caught.value.reason == graph_enums_pb2.GATE_VIOLATION
        report = caught.value.gate_report
        assert report is not None
        assert report.passed is False
        assert [(v.gate_id, v.status) for v in report.verdicts if v.gate_id == "NO-BAD"] == [
            ("NO-BAD", graph_enums_pb2.FAIL)
        ]
        assert await T.objects(kg, g, T.q) == []

    async def test_a_new_personal_graph_takes_the_visibility_asked(self, kg: KnowledgeGraph) -> None:
        result = await kg.personal("n").patch(
            Patch().add(T.a, T.p, 1), create=SchemaMode.OPEN, visibility=Visibility.INTERNAL
        )
        assert result.graph.visibility == Visibility.INTERNAL


@pytest.mark.idempotency
class TestIdempotency:
    async def test_the_same_key_replays(self, g: GraphHandle) -> None:
        first = await g.patch(Patch().add(T.a, T.q, 5), idempotency_key="key-0000000000001")
        again = await g.patch(Patch().add(T.a, T.q, 5), idempotency_key="key-0000000000001")
        assert (first.idempotent_replay, again.idempotent_replay) == (False, True)
        assert (first.version, again.version) == (2, 2)
        assert [v.version async for v in g.versions.list()] == [2, 1]

    async def test_the_same_key_with_another_patch_is_refused(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await g.patch(Patch().add(T.a, T.q, 5), idempotency_key="key-0000000000001")
        with pytest.raises(IdempotencyKeyReusedError) as caught:
            await g.patch(Patch().add(T.a, T.q, 6), idempotency_key="key-0000000000001")
        assert caught.value.reason == graph_enums_pb2.IDEMPOTENCY_KEY_REUSED
        assert await T.objects(kg, g, T.q) == [Literal(5)]

    async def test_two_identical_writes_are_two_writes_under_two_keys(
        self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph
    ) -> None:
        one = await g.patch(Patch().remove(T.a, T.p, 1))
        two = await g.patch(Patch().add(T.a, T.p, 1))
        three = await g.patch(Patch().remove(T.a, T.p, 1))
        assert [(r.version, r.idempotent_replay) for r in (one, two, three)] == [(2, False), (3, False), (4, False)]
        keys = [r.idempotency_key for r in engine.sent("apply_patch")[1:]]
        assert len(set(keys)) == 3
        assert all(T.is_uuid4(k) for k in keys)
        assert [v.idempotency_key async for v in g.versions.list()][:3] == keys[::-1]

    async def test_a_caller_key_is_what_the_version_records(self, g: GraphHandle) -> None:
        await g.patch(Patch().add(T.a, T.q, 5), idempotency_key="mine-é-000000000000")
        newest, *_ = [v.idempotency_key async for v in g.versions.list()]
        assert newest == "mine-é-000000000000"

    @pytest.mark.parametrize("key", ["k" * 16, "k" * 128])
    async def test_key_length_bounds_are_accepted(self, g: GraphHandle, key: str) -> None:
        assert (await g.patch(Patch().add(T.a, T.q, 5), idempotency_key=key)).version == 2

    @pytest.mark.parametrize(
        ("key", "rule"),
        [
            ("k" * 15, "must be at least 16 characters"),
            ("k" * 129, "must be at most 128 characters"),
        ],
    )
    async def test_key_length_beyond_the_bounds_is_refused(self, g: GraphHandle, key: str, rule: str) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await g.patch(Patch().add(T.a, T.q, 5), idempotency_key=key)
        assert str(caught.value) == f"invalid ApplyPatchRequest: idempotency_key: {rule}"
        assert [v.version async for v in g.versions.list()] == [1]

    async def test_every_write_mints_a_fresh_uuid4_per_call(
        self, kg: KnowledgeGraph, org: GraphHandle, engine: RecordingGraph
    ) -> None:
        other = kg.organization("other")
        await other.create()
        for value in (1, 2):
            await org.versions.snapshot()
            await org.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
            await kg.batch(org.bind(Patch().add(T.a, T.q, value)), other.bind(Patch().add(T.a, T.q, value)))
        await org.versions.restore(1, expected_version=3)
        await other.drop(expected_version=3)
        await org.acl.set_responsible("users:bob")
        for rpc in ("snapshot", "set_graph_acl", "apply_batch"):
            keys = [r.idempotency_key for r in engine.sent(rpc)]
            assert len(keys) == len(set(keys)) == 2, rpc
            assert all(T.is_uuid4(k) for k in keys), rpc
        for rpc in ("create_graph", "set_graph_responsible", "restore_version", "drop_graph"):
            [request] = engine.sent(rpc)
            assert T.is_uuid4(request.idempotency_key), rpc


@pytest.mark.contract
class TestValidate:
    async def test_a_patch_that_would_pass(self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph) -> None:
        patch = Patch().add(T.a, T.q, 2)
        result = await g.validate(patch)
        assert (
            result.ok,
            result.verdict,
            result.graph_version,
            result.next_version,
            result.operation_problems,
        ) == (True, ValidationVerdict.WOULD_PASS, 1, 2, ())
        assert await T.objects(kg, g, T.q) == []
        [request] = engine.sent("validate")
        assert (request.WhichOneof("subject"), request.patch) == ("patch", GraphCodec.patch_to_proto(patch))

    async def test_a_failing_verdict_is_a_result(self, g: GraphHandle, engine: RecordingGraph) -> None:
        result = await g.validate(
            Patch().add(T.a, T.q, 1).add(T.a, T.bad, 1), call_gates=[T.no_bad_gate()], gate_ids=["NO-BAD"]
        )
        assert (result.ok, result.verdict) == (False, ValidationVerdict.WOULD_FAIL)
        assert result.report is not None
        assert [(v.gate_id, v.status, v.severity) for v in result.report.failed] == [
            ("NO-BAD", GateStatus.FAIL, GateSeverity.BLOCKING)
        ]
        assert list(engine.sent("validate")[0].gate_ids) == ["NO-BAD"]

    async def test_no_patch_audits_the_whole_graph(self, g: GraphHandle, engine: RecordingGraph) -> None:
        result = await g.validate()
        assert (result.ok, result.verdict, result.graph_version) == (True, ValidationVerdict.AUDIT_PASS, 1)
        [request] = engine.sent("validate")
        assert (request.WhichOneof("subject"), request.whole_graph) == ("whole_graph", True)

    async def test_an_audit_that_fails(self, g: GraphHandle) -> None:
        await g.patch(Patch().add(T.a, T.bad, 1))
        audit = T.no_bad_gate().model_copy(update={"stages": (GateStage.STAGE_AUDIT,)})
        result = await g.validate(call_gates=[audit])
        assert (result.ok, result.verdict) == (False, ValidationVerdict.AUDIT_FAIL)


@pytest.mark.contract
class TestLoad:
    async def test_bytes(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        h = kg.personal("doc")
        result = await h.load(Ex.TTL, format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert (result.created, result.version, result.triples_added, result.graph.triple_count) == (True, 1, 3, 3)
        assert await T.objects(kg, h, T.p) == [Literal("1"), Literal("2")]
        [header] = engine.sent("import_graph")
        assert T.keyless(header) == graph_dto_pb2.ImportHeader(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="doc"),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.TURTLE,
            compression=graph_enums_pb2.UNCOMPRESSED,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            declared_bytes=len(Ex.TTL),
            provenance=graph_messages_pb2.WriteProvenance(),
        )

    async def test_an_iterable_of_chunks_cut_inside_a_term(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        h = kg.personal("doc")
        cut = Ex.TTL.index(b"ex:a") + 2
        result = await h.load(iter([Ex.TTL[:cut], b"", Ex.TTL[cut:]]), format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert (result.triples_added, result.graph.triple_count) == (3, 3)
        assert engine.sent("import_graph")[0].HasField("declared_bytes") is False

    async def test_an_async_iterable_of_chunks(self, kg: KnowledgeGraph) -> None:
        class Chunks:
            def __init__(self) -> None:
                self.parts = [Ex.TTL[:25], Ex.TTL[25:]]

            def __aiter__(self) -> "Chunks":
                return self

            async def __anext__(self) -> bytes:
                if not self.parts:
                    raise StopAsyncIteration
                return self.parts.pop(0)

        h = kg.personal("doc")
        result = await h.load(Chunks(), format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert (result.triples_added, result.graph.triple_count) == (3, 3)
        assert await T.objects(kg, h, T.p) == [Literal("1"), Literal("2")]

    async def test_merge_adds_and_replace_swaps(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        merged = await g.load(Ex.TTL, format=RdfFormat.TURTLE)
        assert (merged.version, merged.triples_added, merged.graph.triple_count) == (2, 3, 4)
        assert merged.version_info is not None
        assert merged.version_info.kind == VersionKind.IMPORT_MERGE
        replaced = await g.load(Ex.TTL, format=RdfFormat.TURTLE, mode=ImportMode.REPLACE)
        assert (replaced.version, replaced.triples_removed, replaced.graph.triple_count) == (3, 1, 3)
        assert replaced.version_info is not None
        assert replaced.version_info.kind == VersionKind.IMPORT_REPLACE
        assert await T.objects(kg, g, T.p) == [Literal("1"), Literal("2")]

    async def test_dry_run(self, g: GraphHandle) -> None:
        result = await g.load(Ex.TTL, format=RdfFormat.TURTLE, dry_run=True)
        assert (result.dry_run, result.triples_added) == (True, 3)
        details = await g.get()
        assert details is not None
        assert (details.graph.version, details.graph.triple_count) == (1, 1)

    async def test_compare_and_set(self, g: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await g.load(Ex.TTL, format=RdfFormat.TURTLE, expected_version=4)
        assert (caught.value.reason, caught.value.expected_version, caught.value.actual_version) == (
            graph_enums_pb2.VERSION_CONFLICT,
            4,
            1,
        )

    async def test_a_broken_document_is_refused(self, g: GraphHandle) -> None:
        with pytest.raises(RdfDocumentError) as caught:
            await g.load(b"this is not turtle", format=RdfFormat.TURTLE)
        assert caught.value.reason == graph_enums_pb2.RDF_PARSE
        details = await g.get()
        assert details is not None
        assert details.graph.version == 1

    async def test_an_empty_document_is_refused(self, g: GraphHandle) -> None:
        with pytest.raises(RdfDocumentError) as caught:
            await g.load(b"", format=RdfFormat.TURTLE)
        assert caught.value.reason == graph_enums_pb2.EMPTY_IMPORT

    async def test_a_replay_with_the_same_key(self, g: GraphHandle) -> None:
        first = await g.load(Ex.TTL, format=RdfFormat.TURTLE, idempotency_key="key-0000000000001")
        again = await g.load(Ex.TTL, format=RdfFormat.TURTLE, idempotency_key="key-0000000000001")
        assert [(r.idempotent_replay, r.version) for r in (first, again)] == [(False, 2), (True, 2)]

    async def test_a_filesystem_source_is_sent_by_reference(self, g: GraphHandle, engine: RecordingGraph) -> None:
        with pytest.raises(GraphUnsupportedError):
            await g.load(FileRef(file_id="files:abc"), format=RdfFormat.TURTLE)
        [header] = engine.sent("import_graph")
        assert (header.file_id, header.HasField("declared_bytes")) == ("files:abc", False)


@pytest.mark.contract
class TestExport:
    async def test_document_header_and_trailer(self, g: GraphHandle) -> None:
        async with g.export(format=RdfFormat.N_TRIPLES) as chunks:
            assert chunks.header is not None
            assert (chunks.header.graph.ref, chunks.header.format, chunks.header.version) == (
                g.ref,
                RdfFormat.N_TRIPLES,
                1,
            )
            assert chunks.trailer is None
            data = b"".join([c async for c in chunks])
        assert data == f'<{T.a}> <{T.p}> "1"^^<{Ex.XSD}integer> .\n'.encode()
        assert chunks.trailer is not None
        assert (
            chunks.trailer.total_chunks,
            chunks.trailer.total_bytes,
            chunks.trailer.sha256,
            chunks.trailer.triple_count,
            chunks.trailer.file_id,
        ) == (1, len(data), Ex.digest(data), 1, None)

    async def test_a_past_version(self, g: GraphHandle, engine: RecordingGraph) -> None:
        await g.patch(Patch().add(T.a, T.q, 2))
        async with g.export(format=RdfFormat.N_TRIPLES, version=1) as chunks:
            data = b"".join([c async for c in chunks])
        assert data == f'<{T.a}> <{T.p}> "1"^^<{Ex.XSD}integer> .\n'.encode()
        assert chunks.header is not None
        assert chunks.header.version == 1
        [request] = engine.sent("export_graph")
        assert T.keyless(request) == graph_dto_pb2.ExportRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            format=graph_enums_pb2.N_TRIPLES,
            compression=graph_enums_pb2.UNCOMPRESSED,
            version=1,
            destination=graph_enums_pb2.STREAM,
        )

    async def test_export_then_load_round_trips(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        await g.patch(Patch().add(T.a, T.q, "é 日本").add(T.a, T.q, Literal("x", lang="en")))
        async with g.export(format=RdfFormat.TURTLE) as chunks:
            data = b"".join([c async for c in chunks])
        copy = kg.personal("copy")
        await copy.load(data, format=RdfFormat.TURTLE, create=SchemaMode.OPEN)
        assert await T.objects(kg, copy, T.q) == await T.objects(kg, g, T.q)
        assert await T.objects(kg, copy, T.p) == [Literal(1)]

    async def test_a_filesystem_export_names_its_destination(self, g: GraphHandle, engine: RecordingGraph) -> None:
        with pytest.raises(GraphUnsupportedError):
            async with g.export(format=RdfFormat.TURTLE, to_filesystem=True, file_name="dump.ttl"):
                pytest.fail("the block must not run")
        [request] = engine.sent("export_graph")
        assert (request.destination, request.file_name) == (graph_enums_pb2.FILESYSTEM, "dump.ttl")

    async def test_an_absent_graph_raises_on_entry(self, kg: KnowledgeGraph) -> None:
        with pytest.raises(GraphNotFoundError) as caught:
            async with kg.personal("nope").export(format=RdfFormat.TURTLE):
                pytest.fail("the block must not run")
        assert caught.value.reason == graph_enums_pb2.GRAPH_NOT_FOUND

    async def test_version_zero_is_refused(self, g: GraphHandle) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            async with g.export(format=RdfFormat.TURTLE, version=0):
                pytest.fail("the block must not run")
        assert str(caught.value) == "invalid ExportRequest: version: must be greater than or equal to 1"


@pytest.mark.contract
class TestVersions:
    @pytest.fixture
    async def five(self, g: GraphHandle) -> GraphHandle:
        for i in range(2, 6):
            await g.patch(Patch().add(T.a, T.q, i), expected_version=i - 1)
        return g

    async def test_list_follows_pages(self, five: GraphHandle, engine: RecordingGraph) -> None:
        versions = [v async for v in five.versions.list(page_size=2)]
        assert [(v.version, v.kind) for v in versions] == [
            (5, VersionKind.PATCH),
            (4, VersionKind.PATCH),
            (3, VersionKind.PATCH),
            (2, VersionKind.PATCH),
            (1, VersionKind.CREATE),
        ]
        assert [(r.pagination.offset, r.pagination.limit) for r in engine.sent("list_versions")] == [
            (0, 2),
            (2, 2),
            (4, 2),
        ]

    async def test_list_entries(self, five: GraphHandle) -> None:
        newest, *_ = [v async for v in five.versions.list()]
        assert (
            newest.version,
            newest.kind,
            newest.triples_added,
            newest.triples_removed,
            newest.triple_count_after,
            newest.author_user_id,
            newest.author_role,
            newest.mission_id,
            newest.setup_version_id,
            newest.snapshot,
            newest.receipt,
        ) == (
            5,
            VersionKind.PATCH,
            1,
            0,
            5,
            "users:alice",
            OrgRole.ORG_MEMBER,
            "missions:m1",
            "setup_versions:sv-0000000001",
            False,
            None,
        )
        assert newest.committed_at is not None
        assert newest.committed_at.utcoffset() is not None

    async def test_receipts_with_the_default_page_size(
        self, five: GraphHandle, engine: RecordingGraph, caplog: pytest.LogCaptureFixture
    ) -> None:
        with Logs.capture(caplog):
            versions = [v async for v in five.versions.list(receipts=True)]
        assert [v.version for v in versions] == [5, 4, 3, 2, 1]
        assert [(r.pagination.offset, r.pagination.limit) for r in engine.sent("list_versions")] == [(0, 10)]
        assert Logs.validated(caplog, "GRAPH-RECEIPTS-PAGE") == [
            "[VALIDATE GRAPH-RECEIPTS-PAGE] page_size 50 lowered to 10 with receipts"
        ]

    async def test_receipts_with_a_page_of_ten(self, five: GraphHandle, engine: RecordingGraph) -> None:
        versions = [v async for v in five.versions.list(receipts=True, page_size=10)]
        assert [(v.version, v.receipt is not None and v.receipt.passed) for v in versions] == [
            (5, True),
            (4, True),
            (3, True),
            (2, True),
            (1, True),
        ]
        assert engine.sent("list_versions")[0].include_receipts is True

    async def test_snapshots_only(self, five: GraphHandle, engine: RecordingGraph) -> None:
        snap = await five.versions.snapshot(label="before é")
        assert (snap.version.version, snap.version.snapshot, snap.version.label, snap.file_id) == (
            5,
            True,
            "before é",
            None,
        )
        assert re.fullmatch(r"snapshot:[0-9a-f]{32}", snap.snapshot_id) is not None
        only = [v async for v in five.versions.list(snapshots_only=True)]
        assert [(v.version, v.label) for v in only] == [(5, "before é")]
        assert engine.sent("list_versions")[-1].snapshots_only is True

    async def test_oldest_restorable(self, five: GraphHandle, engine: RecordingGraph) -> None:
        assert await five.versions.oldest_restorable() == 1
        [request] = engine.sent("list_versions")
        assert (request.pagination.offset, request.pagination.limit) == (0, 1)

    async def test_diff(self, five: GraphHandle, engine: RecordingGraph) -> None:
        async with five.versions.diff(from_version=2, to_version=4) as changes:
            assert changes.header is not None
            assert (changes.header.graph.ref, changes.header.from_version, changes.header.to_version) == (
                five.ref,
                2,
                4,
            )
            got = [(c.kind.name, c.triple.subject, c.triple.predicate, c.triple.object) async for c in changes]
        assert sorted(got, key=str) == [("ADDED", T.a, T.q, Literal(3)), ("ADDED", T.a, T.q, Literal(4))]
        assert changes.trailer is not None
        assert (changes.trailer.added_count, changes.trailer.removed_count, changes.trailer.versions_merged) == (
            2,
            0,
            2,
        )
        assert T.keyless(engine.sent("diff_versions")[0]) == graph_dto_pb2.DiffVersionsRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"), from_version=2, to_version=4
        )

    async def test_diff_from_the_empty_graph(self, five: GraphHandle, engine: RecordingGraph) -> None:
        async with five.versions.diff(to_version=1) as changes:
            got = [c async for c in changes]
        assert [(c.kind.name, c.triple.object) for c in got] == [("ADDED", Literal(1))]
        request = engine.sent("diff_versions")[0]
        assert (request.HasField("from_version"), request.from_version) == (True, 0)

    async def test_diff_shows_removals(self, g: GraphHandle) -> None:
        await g.patch(Patch().remove(T.a, T.p, 1).add(T.a, T.p, 2))
        async with g.versions.diff(from_version=1, to_version=2) as changes:
            got = sorted([(c.kind.name, c.triple.object) async for c in changes], key=str)
        assert got == [("ADDED", Literal(2)), ("REMOVED", Literal(1))]
        assert changes.trailer is not None
        assert (changes.trailer.added_count, changes.trailer.removed_count) == (1, 1)

    async def test_diff_to_a_version_not_reached_yet(self, five: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            async with five.versions.diff(to_version=99):
                pytest.fail("the block must not run")
        assert caught.value.reason == graph_enums_pb2.VERSION_CONFLICT

    async def test_diff_needs_from_below_to(self, five: GraphHandle) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            async with five.versions.diff(from_version=3, to_version=3):
                pytest.fail("the block must not run")
        assert str(caught.value) == (
            "invalid DiffVersionsRequest: diff_versions.order: from_version must be lower than to_version"
        )

    async def test_restore(self, kg: KnowledgeGraph, five: GraphHandle, engine: RecordingGraph) -> None:
        result = await five.versions.restore(2, expected_version=5, provenance=Provenance(model="m"))
        assert (result.version, result.graph.triple_count, result.triples_removed, result.dry_run) == (6, 2, 3, False)
        assert result.version_info is not None
        assert (result.version_info.kind, result.version_info.provenance) == (
            VersionKind.RESTORE,
            Provenance(model="m"),
        )
        assert await T.objects(kg, five, T.q) == [Literal(2)]
        assert T.keyless(engine.sent("restore_version")[0]) == graph_dto_pb2.RestoreVersionRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            target_version=2,
            expected_version=5,
            provenance=graph_messages_pb2.WriteProvenance(model="m"),
        )

    async def test_restore_checks_the_version(self, five: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await five.versions.restore(2, expected_version=1)
        assert (caught.value.reason, caught.value.expected_version, caught.value.actual_version) == (
            graph_enums_pb2.VERSION_CONFLICT,
            1,
            5,
        )

    async def test_restore_of_a_version_not_reached_yet(self, five: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await five.versions.restore(99, expected_version=5)
        assert caught.value.reason == graph_enums_pb2.VERSION_CONFLICT
        assert [v.version async for v in five.versions.list()] == [5, 4, 3, 2, 1]

    async def test_restore_dry_run(self, kg: KnowledgeGraph, five: GraphHandle) -> None:
        result = await five.versions.restore(2, expected_version=5, dry_run=True)
        assert (result.dry_run, result.next_version) == (True, 6)
        assert await T.objects(kg, five, T.q) == [Literal(2), Literal(3), Literal(4), Literal(5)]


@pytest.mark.security
class TestAcl:
    async def test_get(self, org: GraphHandle) -> None:
        acl = await org.acl.get()
        assert (
            acl.ref,
            acl.visibility,
            acl.entries,
            acl.acl_version,
            acl.updated_by,
            acl.responsible_user_id,
            acl.revoked_total,
            acl.responsible_changes_total,
        ) == (org.ref, Visibility.INTERNAL, (), 1, "users:alice", "users:alice", 0, 0)

    async def test_a_personal_graph_is_private(self, g: GraphHandle) -> None:
        assert (await g.acl.get()).visibility == Visibility.PRIVATE

    async def test_grant_a_role(self, org: GraphHandle, kg_bob: KnowledgeGraph) -> None:
        assert await kg_bob.organization("shared").get() is not None
        acl = await org.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.EDIT)])
        [entry] = acl.entries
        assert (
            entry.role,
            entry.user_id,
            entry.org_id,
            entry.action,
            entry.granted_by,
            entry.state,
            entry.origin,
            acl.acl_version,
        ) == (
            OrgRole.ORG_MEMBER,
            None,
            None,
            GraphAction.EDIT,
            "users:alice",
            AclEntryState.ENTRY_ACTIVE,
            AclEntryOrigin.MANUAL,
            2,
        )
        assert uuid.UUID(entry.entry_id).version == 4
        assert entry.granted_at is not None
        written = await kg_bob.organization("shared").patch(Patch().add(T.b, T.p, 2))
        assert written.version == 2

    async def test_set_without_a_version_reads_the_current_one_first(
        self, org: GraphHandle, engine: RecordingGraph
    ) -> None:
        await org.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
        await org.acl.set([])
        assert [name for name, _ in engine.requests if name in {"get_graph_acl", "set_graph_acl"}] == [
            "get_graph_acl",
            "set_graph_acl",
            "get_graph_acl",
            "set_graph_acl",
        ]
        assert [r.expected_acl_version for r in engine.sent("set_graph_acl")] == [1, 2]

    async def test_a_revoked_entry_is_kept(self, org: GraphHandle) -> None:
        granted = await org.acl.set([AclEntry(user_id="users:bob", action=GraphAction.VIEW)])
        revoked = await org.acl.set([], expected_acl_version=granted.acl_version)
        assert (revoked.entries, revoked.revoked_total, revoked.acl_version) == ((), 1, 3)
        [entry] = revoked.revoked_entries
        assert (entry.user_id, entry.entry_id, entry.state, entry.revoked_by) == (
            "users:bob",
            granted.entries[0].entry_id,
            AclEntryState.ENTRY_REVOKED,
            "users:alice",
        )

    async def test_a_stale_acl_version(self, org: GraphHandle) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await org.acl.set([], expected_acl_version=99)
        assert (caught.value.reason, caught.value.expected_version, caught.value.actual_version) == (
            graph_enums_pb2.VERSION_CONFLICT,
            99,
            1,
        )
        assert (await org.acl.get()).acl_version == 1

    async def test_a_person_can_be_granted_on_an_organization_graph(self, org: GraphHandle) -> None:
        acl = await org.acl.set([AclEntry(user_id="users:bob", action=GraphAction.EDIT)])
        assert [(e.user_id, e.action) for e in acl.entries] == [("users:bob", GraphAction.EDIT)]

    async def test_a_person_cannot_be_granted_on_a_personal_graph(self, g: GraphHandle) -> None:
        with pytest.raises(GraphPermissionError) as caught:
            await g.acl.set([AclEntry(user_id="users:bob", action=GraphAction.VIEW)], visibility=Visibility.INTERNAL)
        assert caught.value.reason == graph_enums_pb2.ACL_SUBJECT_REJECTED
        assert (await g.acl.get()).entries == ()

    async def test_set_responsible(self, org: GraphHandle, engine: RecordingGraph) -> None:
        acl = await org.acl.set_responsible("users:bob")
        assert (acl.responsible_user_id, acl.responsible_changes_total, acl.acl_version) == ("users:bob", 1, 2)
        [change] = acl.responsible_history
        assert (change.previous_user_id, change.responsible_user_id, change.reason, change.changed_by) == (
            "users:alice",
            "users:bob",
            ResponsibleChangeReason.REASSIGNED,
            "users:alice",
        )
        assert engine.sent("set_graph_responsible")[0].expected_acl_version == 1

    async def test_only_an_organization_graph_changes_its_responsible_user(self, g: GraphHandle) -> None:
        with pytest.raises(GraphPermissionError):
            await g.acl.set_responsible("users:bob")
        assert (await g.acl.get()).responsible_user_id == "users:alice"

    async def test_history_follows_pages_newest_first(self, org: GraphHandle, engine: RecordingGraph) -> None:
        await org.acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
        await org.acl.set([])
        await org.acl.set_responsible("users:bob")
        events = [e async for e in org.acl.history(page_size=2)]
        assert [
            (
                e.acl_version,
                e.changed_by,
                e.entry and (e.entry.role, e.entry.action, e.entry.state),
                e.responsible_change and e.responsible_change.responsible_user_id,
                e.visibility_change,
            )
            for e in events
        ] == [
            (4, "users:alice", None, "users:bob", None),
            (3, "users:alice", (OrgRole.ORG_MEMBER, GraphAction.VIEW, AclEntryState.ENTRY_REVOKED), None, None),
            (2, "users:alice", (OrgRole.ORG_MEMBER, GraphAction.VIEW, AclEntryState.ENTRY_ACTIVE), None, None),
        ]
        assert all(e.occurred_at is not None for e in events)
        assert [(r.pagination.offset, r.pagination.limit) for r in engine.sent("list_acl_history")] == [(0, 2), (2, 2)]

    @pytest.mark.parametrize("subjects", [{}, {"user_id": "users:a", "org_id": "organizations:b"}])
    def test_an_entry_has_exactly_one_subject(self, subjects: dict[str, str], caplog: pytest.LogCaptureFixture) -> None:
        msg = "an ACL entry needs exactly one of user_id, org_id or role"
        with Logs.capture(caplog), pytest.raises(GraphInvalidRequestError, match=msg):
            AclEntry(action=GraphAction.VIEW, **subjects)
        assert Logs.validated(caplog, "GRAPH-MODEL-INVALID-REQUEST") == [
            f"[VALIDATE GRAPH-MODEL-INVALID-REQUEST] AclEntry refused: {msg}"
        ]


@pytest.mark.contract
class TestRules:
    @pytest.fixture
    async def gate_set(self, kg: KnowledgeGraph) -> str:
        registered = await kg.gates.register([T.no_bad_gate()])
        assert registered.gate_set_sha256 is not None
        return registered.gate_set_sha256

    async def test_bind_a_gate_set_then_clear_it(self, kg: KnowledgeGraph, g: GraphHandle, gate_set: str) -> None:
        bound = await g.rules.set(expected_version=1, gate_set_sha256=gate_set)
        assert bound.version_info is not None
        assert (bound.version, bound.version_info.kind, bound.graph.gate_set_sha256) == (2, VersionKind.RULES, gate_set)
        with pytest.raises(GateViolationError):
            await g.patch(Patch().add(T.a, T.bad, 1))
        cleared = await g.rules.clear_gate_set(expected_version=2)
        assert (cleared.version, cleared.graph.gate_set_sha256) == (3, None)
        assert (await g.patch(Patch().add(T.a, T.bad, 1))).version == 4

    async def test_clear_sends_the_clear_flag(self, g: GraphHandle, engine: RecordingGraph) -> None:
        await g.rules.clear_gate_set(expected_version=1, idempotency_key="rules-key-0000001")
        [request] = engine.sent("set_graph_rules")
        assert request == graph_dto_pb2.SetGraphRulesRequest(
            ref=graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g"),
            expected_version=1,
            idempotency_key="rules-key-0000001",
            clear_gate_set=True,
            provenance=graph_messages_pb2.WriteProvenance(),
        )

    async def test_dry_run(self, g: GraphHandle, gate_set: str) -> None:
        result = await g.rules.set(expected_version=1, gate_set_sha256=gate_set, dry_run=True)
        assert (result.dry_run, result.next_version) == (True, 2)
        details = await g.get()
        assert details is not None
        assert (details.graph.version, details.graph.gate_set_sha256) == (1, None)

    async def test_an_ontology_does_not_fit_an_open_graph(self, g: GraphHandle) -> None:
        with pytest.raises(OntologyError) as caught:
            await g.rules.set(expected_version=1, ontology_sha256="0" * 64)
        assert caught.value.reason == graph_enums_pb2.SCHEMA_MODE_MISMATCH

    async def test_a_stale_version(self, g: GraphHandle, gate_set: str) -> None:
        with pytest.raises(VersionConflictError) as caught:
            await g.rules.set(expected_version=9, gate_set_sha256=gate_set)
        assert (caught.value.expected_version, caught.value.actual_version) == (9, 1)


@pytest.mark.contract
class TestBatch:
    @pytest.fixture
    async def pair(self, kg: KnowledgeGraph, g: GraphHandle) -> tuple[GraphHandle, GraphHandle]:
        other = kg.personal("h")
        await other.create()
        return g, other

    async def test_results_follow_the_call_order(
        self, kg: KnowledgeGraph, pair: tuple[GraphHandle, GraphHandle], engine: RecordingGraph
    ) -> None:
        g, h = pair
        result = await kg.batch(
            h.bind(Patch().add(T.a, T.q, 2), expected_version=1),
            g.bind(Patch().add(T.a, T.q, 1), expected_version=1),
            provenance=Provenance(model="m"),
        )
        assert [(r.graph.ref.graph_id, r.version, r.graph.triple_count) for r in result.results] == [
            ("h", 2, 1),
            ("g", 2, 2),
        ]
        assert result.commit_id is not None
        assert {r.version_info.commit_id for r in result.results if r.version_info is not None} == {result.commit_id}
        assert await T.objects(kg, h, T.q) == [Literal(2)]
        [request] = engine.sent("apply_batch")
        assert [(i.ref.graph_id, i.expected_version) for i in request.items] == [("h", 1), ("g", 1)]
        assert request.provenance == graph_messages_pb2.WriteProvenance(model="m")

    async def test_a_conflict_writes_nothing(self, kg: KnowledgeGraph, pair: tuple[GraphHandle, GraphHandle]) -> None:
        g, h = pair
        with pytest.raises(VersionConflictError) as caught:
            await kg.batch(
                g.bind(Patch().add(T.a, T.q, 1), expected_version=1),
                h.bind(Patch().add(T.a, T.q, 2), expected_version=7),
            )
        assert (caught.value.batch_item_index, caught.value.expected_version, caught.value.actual_version) == (1, 7, 1)
        assert (await T.objects(kg, g, T.q), await T.objects(kg, h, T.q)) == ([], [])

    async def test_the_same_graph_twice(self, kg: KnowledgeGraph, g: GraphHandle) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.batch(g.bind(Patch().add(T.a, T.q, 1)), g.bind(Patch().add(T.a, T.q, 2)))
        assert str(caught.value) == (
            "invalid ApplyBatchRequest: apply_batch.distinct_graphs: a graph may appear only once in a batch"
        )

    @pytest.mark.parametrize(("count", "rule"), [(1, "at least 2"), (17, "no more than 16")])
    async def test_two_to_sixteen_writes(self, kg: KnowledgeGraph, count: int, rule: str) -> None:
        writes = [kg.personal(f"g{i}").bind(Patch().add(T.a, T.q, i)) for i in range(count)]
        with pytest.raises(GraphInvalidRequestError) as caught:
            await kg.batch(*writes)
        assert str(caught.value) == f"invalid ApplyBatchRequest: items: must contain {rule} item(s)"

    async def test_sixteen_writes_commit_together(self, kg: KnowledgeGraph) -> None:
        handles = [kg.personal(f"g{i:02}") for i in range(16)]
        for handle in handles:
            await handle.create()
        result = await kg.batch(*(h.bind(Patch().add(T.a, T.q, i), expected_version=1) for i, h in enumerate(handles)))
        assert [(r.graph.ref.graph_id, r.version) for r in result.results] == [(f"g{i:02}", 2) for i in range(16)]

    async def test_a_dry_run_commits_nothing(self, kg: KnowledgeGraph, pair: tuple[GraphHandle, GraphHandle]) -> None:
        g, h = pair
        result = await kg.batch(
            g.bind(Patch().add(T.a, T.q, 1), expected_version=1),
            h.bind(Patch().add(T.a, T.q, 2), expected_version=1),
            dry_run=True,
        )
        assert (result.commit_id, [r.dry_run for r in result.results]) == (None, [True, True])
        assert (await T.objects(kg, g, T.q), await T.objects(kg, h, T.q)) == ([], [])

    @pytest.mark.idempotency
    async def test_a_replay(self, kg: KnowledgeGraph, pair: tuple[GraphHandle, GraphHandle]) -> None:
        g, h = pair
        writes = (
            g.bind(Patch().add(T.a, T.q, 1), expected_version=1),
            h.bind(Patch().add(T.a, T.q, 2), expected_version=1),
        )
        first = await kg.batch(*writes, idempotency_key="batch-00000000000001")
        again = await kg.batch(*writes, idempotency_key="batch-00000000000001")
        assert (first.idempotent_replay, again.idempotent_replay, again.commit_id) == (False, True, first.commit_id)
        assert [v.version async for v in g.versions.list()] == [2, 1]


@pytest.mark.contract
class TestGraphMap:
    @pytest.fixture
    async def many(self, kg: KnowledgeGraph) -> None:
        for name in ("n1", "n2", "n3", "w1", "w2"):
            await kg.personal(name).create()
        await kg.organization("shared").create()

    async def test_lists_everything_readable(self, kg: KnowledgeGraph, many: None) -> None:
        assert sorted([i.ref.graph_id async for i in kg.graphs()]) == ["n1", "n2", "n3", "shared", "w1", "w2"]

    async def test_most_recently_updated_first(self, kg: KnowledgeGraph, many: None) -> None:
        await kg.personal("n2").patch(Patch().add(T.a, T.p, 1))
        newest, *_ = [i.ref.graph_id async for i in kg.graphs()]
        assert newest == "n2"

    async def test_filters(self, kg: KnowledgeGraph, many: None, engine: RecordingGraph) -> None:
        assert sorted([i.ref.graph_id async for i in kg.graphs(prefix="w")]) == ["w1", "w2"]
        assert [i.ref.graph_id async for i in kg.graphs(scopes=[Scope.ORGANIZATIONS])] == ["shared"]
        private = [i.ref.graph_id async for i in kg.graphs(visibilities=[Visibility.PRIVATE])]
        assert sorted(private) == ["n1", "n2", "n3", "w1", "w2"]
        assert [i.ref.graph_id async for i in kg.graphs(responsible_user_ids=["users:bob"])] == []
        requests = engine.sent("list_graphs")
        assert (requests[0].graph_id_prefix, list(requests[1].scopes), list(requests[2].visibilities)) == (
            "w",
            [graph_enums_pb2.ORGANIZATIONS],
            [common_enums_pb2.PRIVATE],
        )
        assert list(requests[3].responsible_user_ids) == ["users:bob"]

    async def test_pages_are_followed(self, kg: KnowledgeGraph, many: None, engine: RecordingGraph) -> None:
        names = [i.ref.graph_id async for i in kg.graphs(page_size=4)]
        assert sorted(names) == ["n1", "n2", "n3", "shared", "w1", "w2"]
        assert [(r.pagination.offset, r.pagination.limit) for r in engine.sent("list_graphs")] == [(0, 4), (4, 4)]

    async def test_a_page_carries_the_total(self, kg: KnowledgeGraph, many: None) -> None:
        page = await kg.graph_page(limit=4)
        rest = await kg.graph_page(offset=4, limit=4)
        assert (len(page.graphs), page.total, len(rest.graphs), rest.total) == (4, 6, 2, 6)
        assert {i.ref.graph_id for i in page.graphs + rest.graphs} == {"n1", "n2", "n3", "shared", "w1", "w2"}

    async def test_stats(self, kg: KnowledgeGraph, g: GraphHandle, engine: RecordingGraph) -> None:
        assert [i.stats async for i in kg.graphs()] == [None]
        [info] = [i async for i in kg.graphs(stats=True)]
        assert info.stats is not None
        assert info.stats.top_predicates == (TermCount(iri=T.p.value, count=1),)
        assert [r.include_stats for r in engine.sent("list_graphs")] == [False, True]

    @pytest.mark.parametrize(
        ("page_size", "stats", "rule"),
        [
            (0, False, "pagination.limit: must be greater than or equal to 1 and less than or equal to 100"),
            (101, False, "pagination.limit: must be greater than or equal to 1 and less than or equal to 100"),
            (
                51,
                True,
                "list_graphs_request.stats_page_size: with include_stats, pagination.limit must be set and at most 50",
            ),
        ],
    )
    async def test_a_page_size_out_of_bounds_is_refused(
        self, kg: KnowledgeGraph, page_size: int, stats: bool, rule: str
    ) -> None:
        with pytest.raises(GraphInvalidRequestError) as caught:
            [i async for i in kg.graphs(page_size=page_size, stats=stats)]
        assert str(caught.value) == f"invalid ListGraphsRequest: {rule}"

    async def test_the_largest_pages_are_accepted(self, kg: KnowledgeGraph, many: None) -> None:
        everything = ["n1", "n2", "n3", "shared", "w1", "w2"]
        assert sorted([i.ref.graph_id async for i in kg.graphs(page_size=100)]) == everything
        assert sorted([i.ref.graph_id async for i in kg.graphs(page_size=50, stats=True)]) == everything

    async def test_an_empty_map(self, kg: KnowledgeGraph, engine: RecordingGraph) -> None:
        assert [i async for i in kg.graphs()] == []
        assert [(r.pagination.offset, r.pagination.limit) for r in engine.sent("list_graphs")] == [(0, 50)]

    @pytest.mark.security
    async def test_graphs_opened_to_the_caller_appear(
        self, kg: KnowledgeGraph, kg_bob: KnowledgeGraph, kg_mallory: KnowledgeGraph
    ) -> None:
        await kg.personal("private").create()
        await kg.organization("shared").create()
        await kg.organization("shared").acl.set([AclEntry(role=OrgRole.ORG_MEMBER, action=GraphAction.VIEW)])
        seen = [i async for i in kg_bob.graphs()]
        assert [(i.ref.graph_id, i.responsible_user_id, i.caller_actions) for i in seen] == [
            ("shared", "users:alice", (GraphAction.VIEW, GraphAction.VIEW_CURRENT))
        ]
        assert [i async for i in kg_mallory.graphs()] == []


@pytest.mark.edge_case
class TestVersionBounds:
    @pytest.fixture
    async def solo(self) -> KnowledgeGraph:
        return KnowledgeGraph(RecordingGraph("missions:m1", "setups:s1", "setup_versions:sv-0000000001"))

    @pytest.mark.parametrize("version", [-1, 2**53, 2**53 + 1])
    async def test_a_version_out_of_bounds_is_refused_before_sending(self, solo: KnowledgeGraph, version: int) -> None:
        g = solo.personal("g")
        refusals = (
            lambda: g.at(version),
            lambda: g.bind(Patch().add(T.a, T.p, 1), expected_version=version),
            lambda: g.versions.diff(to_version=version),
        )
        for call in refusals:
            with pytest.raises(GraphInvalidRequestError, match=r"outside 0\.\.2\*\*53"):
                call()
        for write in (
            g.patch(Patch().add(T.a, T.p, 2), expected_version=version),
            g.drop(expected_version=version),
            g.versions.restore(1, expected_version=version),
            g.versions.restore(version, expected_version=1),
            g.rules.set(expected_version=version),
            g.acl.set([], expected_acl_version=version),
            g.load(b"", format=RdfFormat.TURTLE, expected_version=version),
        ):
            with pytest.raises(GraphInvalidRequestError, match=r"outside 0\.\.2\*\*53"):
                await write
        assert solo.port.requests == []  # type: ignore[attr-defined]

    @pytest.mark.parametrize("version", [0, 2**53 - 1])
    def test_the_bounds_themselves_are_accepted(self, solo: KnowledgeGraph, version: int) -> None:
        g = solo.personal("g")
        assert g.at(version).version == version
        assert g.bind(Patch(), expected_version=version).expected_version == version
