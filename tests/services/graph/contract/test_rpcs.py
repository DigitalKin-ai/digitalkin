"""Each of the 26 RPCs on DefaultGraph and on GrpcGraph, with the same expectations."""

import gzip

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2, graph_service_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import ONTOLOGY, TTL, Req

pytestmark = pytest.mark.contract


@pytest.fixture
async def seeded(alice):
    """Graph ``g`` with three versions, ``h`` with one, a pinned ontology."""
    await Req.history(alice, "g")
    await alice.create_graph(Req.create("h"))
    return alice


class TestEveryRpc:  # ruff: ignore[too-many-public-methods]
    async def test_create_graph(self, alice) -> None:
        result = await alice.create_graph(Req.create(visibility=common_enums_pb2.INTERNAL))
        assert result.graph.version == 1
        assert result.graph.responsible_user_id == "users:alice"

    async def test_get_graph(self, seeded) -> None:
        details = await seeded.get_graph(Req.get(include_limits=True, include_acl=True))
        assert details.graph.version == 3
        assert details.limits.max_dataset_graphs == 100

    async def test_list_graphs(self, seeded) -> None:
        page = await seeded.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        assert sorted(g.ref.graph_id for g in page.graphs) == ["g", "h"]

    async def test_drop_graph(self, seeded) -> None:
        dropped = await seeded.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("h"), expected_version=1))
        assert (dropped.dropped_version, dropped.purge_pending) == (2, True)

    async def test_apply_patch(self, seeded) -> None:
        result = await seeded.apply_patch(Req.patch("g", ("b", "p", "3"), expected_version=3))
        assert (result.graph.version, result.triples_added) == (4, 1)

    async def test_apply_batch(self, seeded) -> None:
        result = await seeded.apply_batch(Req.batch(("g", ("x", "p", "1"), 3), ("h", ("x", "p", "2"), 1)))
        assert [r.graph.version for r in result.results] == [4, 2]
        assert result.commit_id

    async def test_validate(self, seeded) -> None:
        verdict = await seeded.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref("g"), patch=Build.add(("b", "bad", "y")), call_gates=[Req.gate()])
        )
        assert verdict.verdict == graph_enums_pb2.WOULD_FAIL

    async def test_query(self, seeded) -> None:
        frames = await Req.frames(seeded.query(Req.select("g")))
        assert next(f.WhichOneof("frame") for f in frames) == "header"
        assert frames[-1].WhichOneof("frame") == "trailer"
        assert sum(len(f.solutions.rows) for f in frames if f.WhichOneof("frame") == "solutions") == 2

    async def test_register_queries(self, seeded) -> None:
        qs = await seeded.register_queries(self._queries())
        assert qs.queries[0].form == graph_enums_pb2.SELECT
        assert len(qs.query_set_sha256) == 64

    async def test_get_query_set(self, seeded) -> None:
        sha = (await seeded.register_queries(self._queries())).query_set_sha256
        got = await seeded.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=sha))
        assert [q.query_id for q in got.queries] == ["by-subject"]

    async def test_run_named_query(self, seeded) -> None:
        sha = (await seeded.register_queries(self._queries())).query_set_sha256
        request = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id="by-subject",
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
            parameters=[graph_messages_pb2.Binding(name="s", value=Build.term("a"))],
        )
        frames = await Req.frames(seeded.run_named_query(request))
        assert frames[0].WhichOneof("frame") == "header"
        assert sum(len(f.solutions.rows) for f in frames if f.WhichOneof("frame") == "solutions") == 2

    async def test_diff_versions(self, seeded) -> None:
        request = graph_dto_pb2.DiffVersionsRequest(ref=Build.ref("g"), from_version=1, to_version=3)
        frames = await Req.frames(seeded.diff_versions(request))
        assert [f.WhichOneof("frame") for f in frames] == ["header", "page", "trailer"]
        assert frames[-1].trailer.added_count == 2

    async def test_import_graph(self, alice) -> None:
        result = await alice.import_graph(Req.header(), [TTL[:20], TTL[20:]])
        assert (result.created, result.triples_added) == (True, 3)

    async def test_export_graph(self, alice) -> None:
        await alice.import_graph(Req.header(), [TTL])
        frames = await Req.frames(
            alice.export_graph(graph_dto_pb2.ExportRequest(ref=Build.ref("g"), format=graph_enums_pb2.N_TRIPLES))
        )
        assert frames[0].WhichOneof("frame") == "header"
        assert frames[-1].trailer.triple_count == 3
        document = b"".join(f.chunk.data for f in frames if f.WhichOneof("frame") == "chunk")
        assert frames[-1].trailer.sha256 == Req.digest(document)

    async def test_snapshot(self, seeded) -> None:
        snap = await seeded.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref("g"), label="v3"))
        assert snap.version.snapshot
        assert snap.snapshot_id

    async def test_list_versions(self, seeded) -> None:
        page = await seeded.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref("g")))
        assert [v.version for v in page.versions] == [3, 2, 1]

    async def test_restore_version(self, seeded) -> None:
        result = await seeded.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref("g"), target_version=1, expected_version=3)
        )
        assert (result.version.kind, result.graph.version) == (graph_enums_pb2.RESTORE, 4)

    async def test_pin_ontology(self, alice) -> None:
        pinned = await alice.pin_ontology(Req.pin())
        assert (pinned.ontology.sha256, pinned.already_pinned) == (Req.sha(), False)

    async def test_get_ontology(self, alice) -> None:
        await alice.pin_ontology(Req.pin())
        document = await alice.get_ontology(graph_dto_pb2.GetOntologyRequest(sha256=Req.sha()))
        assert document.ontology.sha256 == Req.sha()

    async def test_register_gates(self, alice) -> None:
        gates = await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))
        assert len(gates.gate_set_sha256) == 64

    async def test_list_gates(self, seeded) -> None:
        sha = (await seeded.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))).gate_set_sha256
        listed = await seeded.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=sha))
        assert [g.gate_id for g in listed.gates] == ["NO-BAD"]

    async def test_set_graph_rules(self, seeded) -> None:
        sha = (await seeded.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate()]))).gate_set_sha256
        result = await seeded.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref("g"), gate_set_sha256=sha, expected_version=3)
        )
        assert result.version.kind == graph_enums_pb2.RULES

    async def test_get_graph_acl(self, seeded) -> None:
        acl = await seeded.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=Build.ref("g")))
        assert acl.responsible_user_id == "users:alice"

    async def test_set_graph_acl(self, alice) -> None:
        await alice.create_graph(Req.create("shared", visibility=common_enums_pb2.INTERNAL))
        ref = Build.ref("shared")
        current = await alice.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref))
        entry = graph_messages_pb2.AclEntry(
            role=common_enums_pb2.ORG_MEMBER, action=graph_enums_pb2.VIEW, state=graph_enums_pb2.ENTRY_ACTIVE
        )
        acl = await alice.set_graph_acl(
            graph_dto_pb2.SetGraphAclRequest(
                ref=ref, visibility=common_enums_pb2.INTERNAL, entries=[entry], expected_acl_version=current.acl_version
            )
        )
        assert acl.acl_version == current.acl_version + 1
        assert [e.action for e in acl.entries if e.state == graph_enums_pb2.ENTRY_ACTIVE] == [graph_enums_pb2.VIEW]

    async def test_set_graph_responsible(self, alice) -> None:
        ref = Build.ref("org", graph_enums_pb2.ORGANIZATIONS)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, schema_mode=graph_enums_pb2.OPEN))
        current = await alice.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref))
        acl = await alice.set_graph_responsible(
            graph_dto_pb2.SetGraphResponsibleRequest(
                ref=ref, responsible_user_id="users:bob", expected_acl_version=current.acl_version
            )
        )
        assert acl.responsible_user_id == "users:bob"

    async def test_list_acl_history(self, alice) -> None:
        await alice.create_graph(Req.create("shared", visibility=common_enums_pb2.INTERNAL))
        ref = Build.ref("shared")
        entry = graph_messages_pb2.AclEntry(
            role=common_enums_pb2.ORG_MEMBER, action=graph_enums_pb2.VIEW, state=graph_enums_pb2.ENTRY_ACTIVE
        )
        current = await alice.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref))
        await alice.set_graph_acl(
            graph_dto_pb2.SetGraphAclRequest(
                ref=ref, visibility=common_enums_pb2.INTERNAL, entries=[entry], expected_acl_version=current.acl_version
            )
        )
        page = await alice.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=ref))
        assert len(page.events) >= 1

    @staticmethod
    def _queries() -> graph_dto_pb2.RegisterQueriesRequest:
        query = graph_messages_pb2.NamedQuery(
            query_id="by-subject",
            sparql="SELECT ?s ?o WHERE { ?s ?p ?o }",
            parameters=[graph_messages_pb2.QueryParameter(name="s", kind=graph_enums_pb2.PARAMETER_IRI, required=True)],
        )
        return graph_dto_pb2.RegisterQueriesRequest(queries=[query])


class TestCoverageOfTheService:
    def test_every_rpc_has_a_test(self) -> None:
        service = graph_service_pb2.DESCRIPTOR.services_by_name["GraphService"]
        snake = {
            "".join(f"_{c.lower()}" if c.isupper() else c for c in m.name).lstrip("_") for m in service.methods
        }
        snake = {"export_graph" if n == "export" else "import_graph" if n == "import" else n for n in snake}
        tested = {n.removeprefix("test_") for n in vars(TestEveryRpc) if n.startswith("test_")}
        assert snake == tested
        assert len(snake) == 26
