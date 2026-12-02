"""Each of the 26 RPCs on every backend, asserting what the proto comments promise for its answer.

``TestAnswersPassTheProtoRules`` also runs every answer through ``protovalidate``: a field the proto constrains
(prefix, pattern, required) is part of the contract a peer validates against.
"""

import re
from typing import Any, ClassVar

import protovalidate
import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2, graph_service_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from google.protobuf.message import Message
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import GraphNotFoundError, GraphStrategy

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(60)]


class Rpc:
    """Seeds and readers of the RPC tests."""

    EVERY_ACTION = frozenset(
        graph_enums_pb2.GraphAction.Value(n)
        for n in ("VIEW", "VIEW_CURRENT", "EDIT", "SET_CURRENT_VERSION", "ARCHIVE", "GRANT", "SET_RULES")
    )

    @staticmethod
    async def seeded(g: GraphStrategy) -> None:
        """Graph ``g`` at v3 (``a p 1``, ``a p 2``, objects are IRIs) and graph ``h`` at v1, empty."""
        await Req.history(g, "g")
        await g.create_graph(Req.create("h"))

    @staticmethod
    def queries() -> graph_dto_pb2.RegisterQueriesRequest:
        query = graph_messages_pb2.NamedQuery(
            query_id="by-subject",
            sparql="SELECT ?s ?o WHERE { ?s ?p ?o }",
            parameters=[graph_messages_pb2.QueryParameter(name="s", kind=graph_enums_pb2.PARAMETER_IRI, required=True)],
        )
        return graph_dto_pb2.RegisterQueriesRequest(queries=[query])

    @staticmethod
    def rows(frames: list[Any]) -> set[tuple[str, ...]]:
        """The SELECT rows of a stream, each as its rendered values."""
        return {
            tuple(v.iri or v.literal.lexical for v in row.values)
            for f in frames
            if f.WhichOneof("frame") == "solutions"
            for row in f.solutions.rows
        }

    @staticmethod
    def triples(document: bytes, fmt: ox.RdfFormat) -> set[str]:
        return {str(q.triple) for q in ox.parse(document, format=fmt)}

    @staticmethod
    def entry(action: int = graph_enums_pb2.VIEW) -> graph_messages_pb2.AclEntry:
        return graph_messages_pb2.AclEntry(role=common_enums_pb2.ORG_MEMBER, action=action)

    @staticmethod
    def iri(name: str) -> str:
        return EX + name


@pytest.mark.parity
class TestGraphLifecycle:
    """CreateGraph, GetGraph, ListGraphs, DropGraph."""

    async def test_create_graph(self, harness: Harness, alice: GraphStrategy) -> None:
        result = await alice.create_graph(Req.create(visibility=common_enums_pb2.INTERNAL))
        info = result.graph
        assert info.graph_iri == "urn:dk:graph:" + info.graph_uid.removeprefix("graph:")
        assert (info.ref, info.status, info.version, info.triple_count) == (
            Build.ref("g"),
            graph_enums_pb2.ACTIVE,
            1,
            0,
        )
        assert (info.visibility, info.schema_mode) == (common_enums_pb2.INTERNAL, graph_enums_pb2.OPEN)
        alice_id = harness.user("alice")
        assert (info.context_id, info.responsible_user_id, info.created_by) == (alice_id, alice_id, alice_id)
        assert info.organization_id == harness.org("acme")
        assert set(info.caller_actions) == Rpc.EVERY_ACTION
        assert (info.HasField("ontology_sha256"), info.HasField("gate_set_sha256")) == (False, False)
        assert result.idempotent_replay is False

    async def test_get_graph(self, harness: Harness, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        bare = await alice.get_graph(Req.get())
        assert (bare.graph.version, bare.graph.triple_count) == (3, 2)
        assert [bare.HasField(f) for f in ("limits", "acl", "last_gate_report")] == [False, False, False]
        details = await alice.get_graph(Req.get(include_limits=True, include_acl=True))
        assert details.graph == bare.graph
        assert (details.HasField("limits"), details.HasField("last_gate_report")) == (True, False)
        assert 0 < details.limits.max_dataset_graphs <= 100
        assert 0 < details.limits.max_request_bytes <= 3_670_016
        assert (details.acl.ref, details.acl.responsible_user_id) == (Build.ref("g"), harness.user("alice"))
        assert (details.acl.visibility, details.acl.acl_version, list(details.acl.entries)) == (
            common_enums_pb2.PRIVATE,
            1,
            [],
        )

    async def test_list_graphs(self, alice: GraphStrategy, bob: GraphStrategy, mallory: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        await bob.create_graph(Req.create("g"))
        await mallory.create_graph(Req.create("g"))
        page = await alice.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        assert sorted((g.ref.graph_id, g.version) for g in page.graphs) == [("g", 3), ("h", 1)]
        assert [set(g.caller_actions) for g in page.graphs] == [Rpc.EVERY_ACTION] * 2
        assert page.pagination.total_count == 2

    async def test_drop_graph(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        dropped = await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("h"), expected_version=1))
        assert (dropped.ref, dropped.dropped_version) == (Build.ref("h"), 2)
        with pytest.raises(GraphNotFoundError):
            await alice.get_graph(Req.get("h"))
        page = await alice.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        assert [g.ref.graph_id for g in page.graphs] == ["g"]


@pytest.mark.parity
class TestWrites:
    """ApplyPatch, ApplyBatch, Validate, Import."""

    async def test_apply_patch(self, harness: Harness, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        result = await alice.apply_patch(Req.patch("g", ("a", "p", "1"), ("b", "p", "3"), expected_version=3))
        assert (result.graph.version, result.graph.triple_count, result.next_version) == (4, 3, 4)
        assert (result.triples_added, result.triples_removed, result.operations_skipped) == (1, 0, 1)
        assert (result.unchanged, result.dry_run, result.created, result.idempotent_replay) == (False,) * 4
        v = result.version
        assert (v.version, v.kind, v.triples_added, v.triples_removed, v.triple_count_after) == (
            4,
            graph_enums_pb2.PATCH,
            1,
            0,
            3,
        )
        assert (v.author_user_id, v.author_role) == (harness.user("alice"), common_enums_pb2.ORG_MEMBER)
        assert re.fullmatch(r"[0-9a-f]{64}", v.content_sha256)

    async def test_apply_batch(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        result = await alice.apply_batch(Req.batch(("h", ("x", "p", "2"), 1), ("g", ("x", "p", "1"), 3)))
        assert [(r.graph.ref.graph_id, r.graph.version, r.triples_added) for r in result.results] == [
            ("h", 2, 1),
            ("g", 4, 1),
        ]
        assert result.commit_id
        assert [r.version.commit_id for r in result.results] == [result.commit_id] * 2
        assert result.idempotent_replay is False

    async def test_validate(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        request = graph_dto_pb2.ValidateRequest(
            ref=Build.ref("g"), patch=Build.add(("b", "ok", "y"), ("c", "bad", "y")), call_gates=[Req.gate()]
        )
        verdict = await alice.validate(request)
        assert (verdict.verdict, verdict.graph_version, verdict.next_version) == (graph_enums_pb2.WOULD_FAIL, 3, 4)
        assert verdict.report.passed is False
        failed = [(v.gate_id, v.status, v.row_count) for v in verdict.report.verdicts if v.gate_id == "NO-BAD"]
        assert failed == [("NO-BAD", graph_enums_pb2.FAIL, 1)]
        passing = await alice.validate(
            graph_dto_pb2.ValidateRequest(
                ref=Build.ref("g"), patch=Build.add(("b", "ok", "y")), call_gates=[Req.gate()]
            )
        )
        assert (passing.verdict, passing.report.passed) == (graph_enums_pb2.WOULD_PASS, True)
        assert (await alice.get_graph(Req.get())).graph.version == 3

    async def test_import_graph(self, alice: GraphStrategy, harness: Harness) -> None:
        harness.diverges("BUG(back): the shard's Import answers created=False for the graph it created")
        result = await alice.import_graph(Req.header(), [Req.TTL[:20], Req.TTL[20:]])
        assert (result.created, result.triples_added, result.graph.triple_count) == (True, 3, 3)


@pytest.mark.parity
class TestReads:
    """Query, RegisterQueries, GetQuerySet, RunNamedQuery, DiffVersions, Export."""

    async def test_query(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        frames = await Req.frames(alice.query(Req.select("g")))
        kinds = [f.WhichOneof("frame") for f in frames]
        assert (kinds[0], kinds[-1], set(kinds[1:-1])) == ("header", "trailer", {"solutions"})
        header, trailer = frames[0].header, frames[-1].trailer
        assert (header.form, list(header.variables)) == (graph_enums_pb2.SELECT, ["s", "o"])
        assert [(r.ref, r.version, r.past_version) for r in header.graphs_read] == [(Build.ref("g"), 3, False)]
        assert Rpc.rows(frames) == {(Rpc.iri("a"), Rpc.iri("1")), (Rpc.iri("a"), Rpc.iri("2"))}
        assert (trailer.row_count, trailer.truncated, trailer.truncated_by) == (2, False, graph_enums_pb2.NOT_TRUNCATED)
        assert trailer.HasField("next_page_token") is False

    async def test_register_queries(self, alice: GraphStrategy) -> None:
        qs = await alice.register_queries(Rpc.queries())
        assert [(q.query_id, q.form) for q in qs.queries] == [("by-subject", graph_enums_pb2.SELECT)]
        assert re.fullmatch(r"[0-9a-f]{64}", qs.query_set_sha256)
        again = await alice.register_queries(Rpc.queries())
        assert again.query_set_sha256 == qs.query_set_sha256

    async def test_get_query_set(self, alice: GraphStrategy) -> None:
        sha = (await alice.register_queries(Rpc.queries())).query_set_sha256
        got = await alice.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=sha))
        assert got.query_set_sha256 == sha
        assert [(q.query_id, q.sparql, q.form, [p.name for p in q.parameters]) for q in got.queries] == [
            ("by-subject", "SELECT ?s ?o WHERE { ?s ?p ?o }", graph_enums_pb2.SELECT, ["s"])
        ]

    async def test_run_named_query(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        await alice.apply_patch(Req.patch("g", ("b", "p", "3"), expected_version=3))
        sha = (await alice.register_queries(Rpc.queries())).query_set_sha256
        request = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id="by-subject",
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
            parameters=[graph_messages_pb2.Binding(name="s", value=Build.term("b"))],
        )
        frames = await Req.frames(alice.run_named_query(request))
        assert (frames[0].WhichOneof("frame"), frames[-1].WhichOneof("frame")) == ("header", "trailer")
        assert Rpc.rows(frames) == {(Rpc.iri("b"), Rpc.iri("3"))}
        assert frames[-1].trailer.row_count == 1

    async def test_diff_versions(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        await alice.apply_patch(Req.remove("g", ("a", "p", "1"), expected_version=3))
        request = graph_dto_pb2.DiffVersionsRequest(ref=Build.ref("g"), from_version=2, to_version=4)
        frames = await Req.frames(alice.diff_versions(request))
        kinds = [f.WhichOneof("frame") for f in frames]
        assert (kinds[0], set(kinds[1:-1]), kinds[-1]) == ("header", {"page"}, "trailer")
        header, trailer = frames[0].header, frames[-1].trailer
        assert (header.from_version, header.to_version, header.graph.version) == (2, 4, 4)
        added = [t for f in frames[1:-1] for t in f.page.added]
        removed = [t for f in frames[1:-1] for t in f.page.removed]
        assert (added, removed) == ([Build.triple("a", "p", "2")], [Build.triple("a", "p", "1")])
        assert (trailer.added_count, trailer.removed_count, trailer.versions_merged) == (1, 1, 2)

    async def test_export_graph(self, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create())
        await alice.import_graph(Req.header(create_if_missing=False, expected_version=1), [Req.TTL])
        frames = await Req.frames(
            alice.export_graph(graph_dto_pb2.ExportRequest(ref=Build.ref("g"), format=graph_enums_pb2.N_TRIPLES))
        )
        header, trailer = frames[0].header, frames[-1].trailer
        assert (header.format, header.version, header.graph.ref) == (graph_enums_pb2.N_TRIPLES, 2, Build.ref("g"))
        chunks = [f.chunk for f in frames[1:-1]]
        assert [c.seq for c in chunks] == list(range(len(chunks)))
        document = b"".join(c.data for c in chunks)
        assert Rpc.triples(document, ox.RdfFormat.N_TRIPLES) == Rpc.triples(Req.TTL, ox.RdfFormat.TURTLE)
        assert (trailer.triple_count, trailer.total_chunks, trailer.total_bytes) == (3, len(chunks), len(document))
        assert trailer.sha256 == Req.digest(document)


@pytest.mark.parity
class TestHistory:
    """Snapshot, ListVersions, RestoreVersion."""

    async def test_snapshot(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        snap = await alice.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref("g"), label="v3"))
        assert (snap.version.version, snap.version.snapshot, snap.version.label) == (3, True, "v3")
        assert snap.snapshot_id
        page = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref("g"), snapshots_only=True))
        assert [(v.version, v.label) for v in page.versions] == [(3, "v3")]

    async def test_list_versions(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        page = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref("g")))
        assert [(v.version, v.kind) for v in page.versions] == [
            (3, graph_enums_pb2.PATCH),
            (2, graph_enums_pb2.PATCH),
            (1, graph_enums_pb2.CREATE),
        ]
        assert [v.triple_count_after for v in page.versions] == [2, 1, 0]
        assert page.oldest_restorable_version == 1
        tail = await alice.list_versions(
            graph_dto_pb2.ListVersionsRequest(
                ref=Build.ref("g"), pagination=pagination_pb2.PaginationRequest(limit=1, offset=1)
            )
        )
        assert ([v.version for v in tail.versions], tail.pagination.total_count) == ([2], 3)

    async def test_restore_version(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        result = await alice.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref("g"), target_version=2, expected_version=3)
        )
        assert (result.version.kind, result.graph.version, result.graph.triple_count) == (graph_enums_pb2.RESTORE, 4, 1)
        assert (result.triples_added, result.triples_removed) == (0, 1)
        frames = await Req.frames(alice.query(Req.select("g")))
        assert Rpc.rows(frames) == {(Rpc.iri("a"), Rpc.iri("1"))}


@pytest.mark.parity
class TestRegistries:
    """PinOntology, GetOntology, RegisterGates, ListGates, SetGraphRules."""

    async def test_pin_ontology(self, harness: Harness, alice: GraphStrategy) -> None:
        sha = Req.sha(Req.ONTOLOGY)
        pinned = await alice.pin_ontology(Req.pin(Req.ONTOLOGY))
        assert (pinned.ontology.sha256, pinned.ontology.organization_id) == (sha, harness.org("acme"))
        assert pinned.already_pinned is False
        assert (await alice.pin_ontology(Req.pin(Req.ONTOLOGY))).already_pinned is True

    async def test_get_ontology(self, alice: GraphStrategy) -> None:
        sha = Req.sha(Req.ONTOLOGY)
        await alice.pin_ontology(Req.pin(Req.ONTOLOGY))
        bare = await alice.get_ontology(graph_dto_pb2.GetOntologyRequest(sha256=sha))
        assert (bare.ontology.sha256, bare.content) == (sha, b"")
        document = await alice.get_ontology(
            graph_dto_pb2.GetOntologyRequest(sha256=sha, include_content=True, format=graph_enums_pb2.N_TRIPLES)
        )
        parsed = Rpc.triples(document.content, ox.RdfFormat.N_TRIPLES)
        assert Rpc.triples(Req.ONTOLOGY, ox.RdfFormat.N_TRIPLES) <= parsed

    async def test_register_gates(self, alice: GraphStrategy) -> None:
        gates = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))
        assert re.fullmatch(r"[0-9a-f]{64}", gates.gate_set_sha256)
        assert [(g.gate_id, g.builtin, len(g.sparql_sha256)) for g in gates.gates] == [("NO-BAD", False, 64)]
        assert gates.gates[0].scope_class != graph_enums_pb2.GATE_SCOPE_CLASS_UNSPECIFIED
        again = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))
        assert again.gate_set_sha256 == gates.gate_set_sha256

    async def test_list_gates(self, alice: GraphStrategy) -> None:
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))).gate_set_sha256
        listed = await alice.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=sha))
        assert ([g.gate_id for g in listed.gates], listed.gate_set_sha256) == (["NO-BAD"], sha)

    async def test_set_graph_rules(self, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        sha = (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))).gate_set_sha256
        result = await alice.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref("g"), gate_set_sha256=sha, expected_version=3)
        )
        assert (result.version.kind, result.graph.version, result.graph.gate_set_sha256) == (
            graph_enums_pb2.RULES,
            4,
            sha,
        )
        assert (result.graph.triple_count, result.triples_added, result.triples_removed) == (2, 0, 0)


@pytest.mark.parity
class TestAccessControl:
    """GetGraphAcl, SetGraphAcl, SetGraphResponsible, ListAclHistory."""

    async def test_get_graph_acl(self, harness: Harness, alice: GraphStrategy) -> None:
        await Rpc.seeded(alice)
        acl = await alice.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=Build.ref("g")))
        assert (acl.ref, acl.responsible_user_id, acl.acl_version) == (Build.ref("g"), harness.user("alice"), 1)
        assert (acl.visibility, list(acl.entries), acl.revoked_total, acl.responsible_changes_total) == (
            common_enums_pb2.PRIVATE,
            [],
            0,
            0,
        )

    async def test_set_graph_acl(self, harness: Harness, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create("shared"))
        ref = Build.ref("shared")
        acl = await alice.set_graph_acl(
            graph_dto_pb2.SetGraphAclRequest(
                ref=ref, visibility=common_enums_pb2.INTERNAL, entries=[Rpc.entry()], expected_acl_version=1
            )
        )
        assert (acl.acl_version, acl.visibility) == (2, common_enums_pb2.INTERNAL)
        alice_id = harness.user("alice")
        assert [(e.role, e.action, e.state, e.origin, e.granted_by) for e in acl.entries] == [
            (
                common_enums_pb2.ORG_MEMBER,
                graph_enums_pb2.VIEW,
                graph_enums_pb2.ENTRY_ACTIVE,
                graph_enums_pb2.MANUAL,
                alice_id,
            )
        ]
        assert acl.entries[0].entry_id
        assert acl == await alice.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref))

    async def test_set_graph_responsible(self, harness: Harness, alice: GraphStrategy, bob: GraphStrategy) -> None:
        harness.skip_live("the shard checks with Clerk that the new responsible user is a member; forged users are not")
        ref = Build.ref("org", graph_enums_pb2.ORGANIZATIONS)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, schema_mode=graph_enums_pb2.OPEN))
        acl = await alice.set_graph_responsible(
            graph_dto_pb2.SetGraphResponsibleRequest(
                ref=ref, responsible_user_id=harness.user("bob"), expected_acl_version=1
            )
        )
        assert (acl.responsible_user_id, acl.acl_version, acl.responsible_changes_total) == (harness.user("bob"), 2, 1)
        change = acl.responsible_history[0]
        assert (change.previous_user_id, change.responsible_user_id, change.reason, change.changed_by) == (
            harness.user("alice"),
            harness.user("bob"),
            graph_enums_pb2.REASSIGNED,
            harness.user("alice"),
        )

    async def test_list_acl_history(self, harness: Harness, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create("shared"))
        ref = Build.ref("shared")
        await alice.set_graph_acl(
            graph_dto_pb2.SetGraphAclRequest(
                ref=ref, visibility=common_enums_pb2.INTERNAL, entries=[Rpc.entry()], expected_acl_version=1
            )
        )
        await alice.set_graph_acl(graph_dto_pb2.SetGraphAclRequest(ref=ref, expected_acl_version=2))
        page = await alice.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=ref))
        events = [(e.acl_version, e.WhichOneof("change")) for e in page.events]
        assert events[0] == (3, "entry")
        assert (page.events[0].entry.state, page.events[0].entry.revoked_by) == (
            graph_enums_pb2.ENTRY_REVOKED,
            harness.user("alice"),
        )
        assert set(events[1:]) == {(2, "entry"), (2, "visibility_change")}
        assert page.events[-1].WhichOneof("change") in {"entry", "visibility_change"}
        assert [e.changed_by for e in page.events] == [harness.user("alice")] * len(events)


class Answers:
    """One call per RPC, returning every message the backend answered (unary result or stream frames)."""

    @staticmethod
    async def call(rpc: str, g: GraphStrategy, h: Harness) -> list[Message]:
        """Seed what ``rpc`` needs, call it and return its answers.

        Args:
            rpc: The snake_case RPC name.
            g: Alice.
            h: The harness.

        Returns:
            The answers.
        """
        if rpc == "create_graph":
            return [await g.create_graph(Req.create())]
        if rpc in {"pin_ontology", "get_ontology"}:
            pinned = await g.pin_ontology(Req.pin(Req.ONTOLOGY))
            if rpc == "pin_ontology":
                return [pinned]
            return [
                await g.get_ontology(
                    graph_dto_pb2.GetOntologyRequest(sha256=Req.sha(Req.ONTOLOGY), include_content=True)
                )
            ]
        if rpc in {"register_gates", "list_gates"}:
            gates = await g.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))
            if rpc == "register_gates":
                return [gates]
            return [await g.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=gates.gate_set_sha256))]
        if rpc in {"register_queries", "get_query_set", "run_named_query"}:
            qs = await g.register_queries(Rpc.queries())
            if rpc == "register_queries":
                return [qs]
            if rpc == "get_query_set":
                return [await g.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=qs.query_set_sha256))]
            await Rpc.seeded(g)
            request = graph_dto_pb2.RunNamedQueryRequest(
                query_set_sha256=qs.query_set_sha256,
                query_id="by-subject",
                graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
                parameters=[graph_messages_pb2.Binding(name="s", value=Build.term("a"))],
            )
            return await Req.frames(g.run_named_query(request))
        if rpc == "import_graph":
            return [await g.import_graph(Req.header("i"), [Req.TTL])]
        await Rpc.seeded(g)
        ref = Build.ref("g")
        if rpc == "set_graph_responsible":
            h.skip_live("the shard checks with Clerk that the new responsible user is a member; forged users are not")
            org = Build.ref("org", graph_enums_pb2.ORGANIZATIONS)
            await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=org, schema_mode=graph_enums_pb2.OPEN))
            request = graph_dto_pb2.SetGraphResponsibleRequest(
                ref=org, responsible_user_id=h.user("bob"), expected_acl_version=1
            )
            return [await g.set_graph_responsible(request)]
        if rpc in {"set_graph_acl", "list_acl_history"}:
            acl = await g.set_graph_acl(
                graph_dto_pb2.SetGraphAclRequest(
                    ref=ref, visibility=common_enums_pb2.INTERNAL, entries=[Rpc.entry()], expected_acl_version=1
                )
            )
            if rpc == "set_graph_acl":
                return [acl]
            return [await g.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=ref))]
        if rpc == "set_graph_rules":
            sha = (await g.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))).gate_set_sha256
            return [
                await g.set_graph_rules(
                    graph_dto_pb2.SetGraphRulesRequest(ref=ref, gate_set_sha256=sha, expected_version=3)
                )
            ]
        calls: dict[str, Any] = {
            "get_graph": lambda: g.get_graph(Req.get(include_limits=True, include_acl=True, include_gate_report=True)),
            "list_graphs": lambda: g.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS])),
            "drop_graph": lambda: g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("h"), expected_version=1)),
            "apply_patch": lambda: g.apply_patch(Req.patch("g", ("b", "p", "3"), expected_version=3)),
            "apply_batch": lambda: g.apply_batch(Req.batch(("h", ("x", "p", "2"), 1), ("g", ("x", "p", "1"), 3))),
            "validate": lambda: g.validate(
                graph_dto_pb2.ValidateRequest(ref=ref, patch=Build.add(("b", "bad", "y")), call_gates=[Req.gate()])
            ),
            "snapshot": lambda: g.snapshot(graph_dto_pb2.SnapshotRequest(ref=ref, label="v3")),
            "list_versions": lambda: g.list_versions(graph_dto_pb2.ListVersionsRequest(ref=ref)),
            "restore_version": lambda: g.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=ref, target_version=1, expected_version=3)
            ),
            "get_graph_acl": lambda: g.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref)),
            "query": lambda: Req.frames(g.query(Req.select("g"))),
            "diff_versions": lambda: Req.frames(
                g.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=ref, from_version=0, to_version=3))
            ),
            "export_graph": lambda: Req.frames(
                g.export_graph(graph_dto_pb2.ExportRequest(ref=ref, format=graph_enums_pb2.N_TRIPLES))
            ),
        }
        answer = await calls[rpc]()
        return answer if isinstance(answer, list) else [answer]

    @staticmethod
    def violations(answers: list[Message]) -> list[str]:
        """Every ``buf.validate`` violation of the answers, as ``Type.field.path: rule_id``."""
        return [
            f"{type(m).__name__}.{'.'.join(e.field_name for e in v.proto.field.elements)}: {v.proto.rule_id}"
            for m in answers
            for v in protovalidate.collect_violations(m)
        ]

    @staticmethod
    def names() -> list[str]:
        service = graph_service_pb2.DESCRIPTOR.services_by_name["GraphService"]
        snake = ("".join(f"_{c.lower()}" if c.isupper() else c for c in m.name).lstrip("_") for m in service.methods)
        return sorted("export_graph" if n == "export" else "import_graph" if n == "import" else n for n in snake)


@pytest.mark.contract
class TestAnswersPassTheProtoRules:
    """Every answer of every RPC passes the ``buf.validate`` rules of its message, as a peer validating it would."""

    GATE_SET = (
        (
            "BUG(back): the shard leaves GateReport.gate_set_sha256 empty on a graph without bound gates; the proto "
            "requires the sha256 of the effective gate set"
        ),
        ("gate_set_sha256: required",),
    )
    BACK_BUGS: ClassVar[dict[str, tuple[str, tuple[str, ...]]]] = dict.fromkeys(
        ("apply_batch", "apply_patch", "get_graph", "import_graph", "restore_version", "snapshot", "validate"), GATE_SET
    )

    @pytest.mark.parametrize("rpc", Answers.names())
    async def test_answer(self, rpc: str, harness: Harness, alice: GraphStrategy) -> None:
        violations = Answers.violations(await Answers.call(rpc, alice, harness))
        bug, explained = self.BACK_BUGS.get(rpc, ("", ())) if harness.live else ("", ())
        assert [v for v in violations if not v.endswith(explained)] == []
        if bug:
            harness.diverges(bug)
        assert violations == []


@pytest.mark.contract
class TestCoverageOfTheService:
    def test_every_rpc_has_a_test(self) -> None:
        classes = (TestGraphLifecycle, TestWrites, TestReads, TestHistory, TestRegistries, TestAccessControl)
        tested = sorted(n.removeprefix("test_") for c in classes for n in vars(c) if n.startswith("test_"))
        assert tested == Answers.names()
        assert len(tested) == 26
