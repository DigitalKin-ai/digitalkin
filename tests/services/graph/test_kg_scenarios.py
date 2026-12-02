"""Knowledge-graph scenarios over every GraphService route, on DefaultGraph and on a live shard.

An OPEN graph walks the lifecycle, writes, batches, validation, queries, named queries, history, import / export,
custom gates and sharing. A STRICT graph with an acyclic ``dependsOn`` walks the ontology, every built-in gate and its
refusal, and the rules change. With ``DK_GRAPH_LIVE_TARGET=host:port`` each scenario also runs against the graph service:
the two backends must answer alike. ``TestDivergences`` holds one known divergence per test, a strict xfail on the
backend that diverges.
"""

import hashlib
import uuid
from collections.abc import AsyncIterator, Generator, Iterator
from contextlib import AsyncExitStack, contextmanager

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from tests.services.graph.conftest import EX, make
from tests.services.graph.live import LiveGraph

from digitalkin.services.graph import (
    EmbeddedGraphDb,
    GraphInvalidRequestError,
    GraphPermissionError,
    GraphServiceError,
    GraphStrategy,
)
from digitalkin.services.graph.canonical import GraphCanonicalizer

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(60)]


class World:
    """The callers of one run: alice, bob (members) and root (admin) of one organization, mallory of another."""

    def __init__(
        self,
        request: pytest.FixtureRequest,
        callers: dict[str, GraphStrategy],
        users: dict[str, str],
        orgs: dict[str, str],
    ) -> None:
        self.request = request
        self.backend: str = request.param
        self.alice, self.bob, self.root, self.mallory = (callers[n] for n in ("alice", "bob", "root", "mallory"))
        self.users = users
        self.orgs = orgs

    def diverges(self, backend: str, reason: str) -> None:
        """Expect the scenario to fail on ``backend``, strictly: once fixed it fails until the call goes."""
        if self.backend == backend:
            self.request.applymarker(pytest.mark.xfail(strict=True, reason=reason))


@pytest.fixture(params=["default", pytest.param("live", marks=[pytest.mark.grpc, LiveGraph.skip()])])
async def world(request: pytest.FixtureRequest) -> AsyncIterator[World]:
    roles = {
        "alice": common_enums_pb2.ORG_MEMBER,
        "bob": common_enums_pb2.ORG_MEMBER,
        "root": common_enums_pb2.ORG_ADMIN,
        "mallory": common_enums_pb2.ORG_MEMBER,
    }
    orgs = {"alice": "acme", "bob": "acme", "root": "acme", "mallory": "evil"}
    if request.param == "default":
        db = EmbeddedGraphDb()
        yield World(
            request,
            {n: make(db, n, orgs[n], roles[n]) for n in roles},
            {n: f"users:{n}" for n in roles},
            {n: f"organizations:{orgs[n]}-00000000" for n in roles},
        )
        return
    run = uuid.uuid4().hex[:12]
    async with AsyncExitStack() as stack:
        callers = {n: await stack.enter_async_context(LiveGraph.caller(n, orgs[n], roles[n], run=run)) for n in roles}
        yield World(
            request,
            callers,
            {n: f"users:{n}_{run}" for n in roles},
            {n: f"organizations:{orgs[n]}_{run}" for n in roles},
        )


class Kg:
    """Terms, requests and readers of the scenarios."""

    TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
    LABEL = "http://www.w3.org/2000/01/rdf-schema#label"
    OWL = "http://www.w3.org/2002/07/owl#"
    PLAN = (
        ("t1", TYPE, "Task"),
        ("t1", "title", '"Design"'),
        ("t2", TYPE, "Task"),
        ("t2", "dependsOn", "t1"),
        ("t3", TYPE, "Task"),
        ("t3", "dependsOn", "t2"),
        ("p1", TYPE, "Person"),
        ("t1", "assignee", "p1"),
    )

    @staticmethod
    def term(value: str | int) -> graph_messages_pb2.Term:
        if isinstance(value, int):
            return graph_messages_pb2.Term(
                literal=graph_messages_pb2.Literal(
                    lexical=str(value), datatype="http://www.w3.org/2001/XMLSchema#integer"
                )
            )
        if value.startswith('"'):
            return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=value.strip('"')))
        return graph_messages_pb2.Term(iri=value if ":" in value else EX + value)

    @classmethod
    def triple(cls, s: str, p: str, o: str | int) -> graph_messages_pb2.Triple:
        return graph_messages_pb2.Triple(subject=cls.term(s), predicate=cls.term(p), object=cls.term(o))

    @classmethod
    def add(cls, *triples: tuple) -> graph_messages_pb2.PatchBody:
        return graph_messages_pb2.PatchBody(
            operations=[graph_messages_pb2.PatchOperation(add=cls.triple(*t)) for t in triples]
        )

    @classmethod
    def remove(cls, *triples: tuple) -> graph_messages_pb2.PatchBody:
        return graph_messages_pb2.PatchBody(
            operations=[graph_messages_pb2.PatchOperation(remove=cls.triple(*t)) for t in triples]
        )

    @staticmethod
    def ref(graph_id: str, scope: graph_enums_pb2.GraphScope = graph_enums_pb2.USERS) -> graph_messages_pb2.GraphRef:
        return graph_messages_pb2.GraphRef(scope=scope, graph_id=graph_id)

    @classmethod
    def dataset(cls, *graph_ids: str) -> graph_dto_pb2.DatasetGraphs:
        return graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=cls.ref(i)) for i in graph_ids])

    @classmethod
    async def create(
        cls, g: GraphStrategy, graph_id: str, scope: graph_enums_pb2.GraphScope = graph_enums_pb2.USERS, **kw
    ) -> graph_messages_pb2.GraphInfo:
        kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
        return (await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=cls.ref(graph_id, scope), **kw))).graph

    @classmethod
    async def info(
        cls, g: GraphStrategy, graph_id: str, scope: graph_enums_pb2.GraphScope = graph_enums_pb2.USERS
    ) -> graph_messages_pb2.GraphInfo:
        return (await g.get_graph(graph_dto_pb2.GetGraphRequest(ref=cls.ref(graph_id, scope)))).graph

    @classmethod
    async def write(
        cls,
        g: GraphStrategy,
        graph_id: str,
        *triples: tuple,
        scope: graph_enums_pb2.GraphScope = graph_enums_pb2.USERS,
        **kw,
    ) -> graph_messages_pb2.WriteResult:
        return await g.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=cls.ref(graph_id, scope), patch=cls.add(*triples), **kw)
        )

    @classmethod
    async def cas(
        cls, g: GraphStrategy, graph_id: str, body: graph_messages_pb2.PatchBody
    ) -> graph_messages_pb2.WriteResult:
        """Apply a patch at the current version: a STRICT graph takes no write without ``expected_version``."""
        version = (await cls.info(g, graph_id)).version
        return await g.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=cls.ref(graph_id), patch=body, expected_version=version)
        )

    @staticmethod
    def rows(frames: list) -> list[list[str]]:
        return [
            [t.iri or t.literal.lexical for t in r.values]
            for f in frames
            if f.WhichOneof("frame") == "solutions"
            for r in f.solutions.rows
        ]

    @classmethod
    async def select(cls, g: GraphStrategy, sparql: str, *graph_ids: str, **kw) -> list[list[str]]:
        req = graph_dto_pb2.QueryRequest(graphs=cls.dataset(*graph_ids), sparql=sparql, **kw)
        return cls.rows([f async for f in g.query(req)])

    @staticmethod
    def failing(report: graph_messages_pb2.GateReport) -> set[str]:
        return {v.gate_id for v in report.verdicts if v.status == graph_enums_pb2.FAIL}

    @staticmethod
    @contextmanager
    def refused(reason: str) -> Generator[pytest.ExceptionInfo, None, None]:
        with pytest.raises(GraphServiceError) as info:
            yield info
        assert info.value.reason_name == reason, f"{info.value.reason_name}: {info.value}"

    @classmethod
    def ontology(cls, *, acyclic: bool = True, extra: tuple[str, ...] = ()) -> bytes:
        rdfs, xsd = "http://www.w3.org/2000/01/rdf-schema#", "http://www.w3.org/2001/XMLSchema#"
        lines = [
            (f"{EX}Task", cls.TYPE, f"{cls.OWL}Class"),
            (f"{EX}Person", cls.TYPE, f"{cls.OWL}Class"),
            (f"{EX}assignee", cls.TYPE, f"{cls.OWL}ObjectProperty"),
            (f"{EX}assignee", cls.TYPE, f"{cls.OWL}FunctionalProperty"),
            (f"{EX}assignee", f"{rdfs}domain", f"{EX}Task"),
            (f"{EX}assignee", f"{rdfs}range", f"{EX}Person"),
            (f"{EX}title", cls.TYPE, f"{cls.OWL}DatatypeProperty"),
            (f"{EX}title", f"{rdfs}domain", f"{EX}Task"),
            (f"{EX}title", f"{rdfs}range", f"{xsd}string"),
        ]
        if acyclic:
            lines += [
                (f"{EX}dependsOn", cls.TYPE, f"{cls.OWL}ObjectProperty"),
                (f"{EX}dependsOn", cls.TYPE, "kin://kg/AcyclicProperty"),
                (f"{EX}dependsOn", f"{rdfs}domain", f"{EX}Task"),
                (f"{EX}dependsOn", f"{rdfs}range", f"{EX}Task"),
            ]
        lines += [(f"{EX}{c}", cls.TYPE, f"{cls.OWL}Class") for c in extra]
        return "".join(f"<{s}> <{p}> <{o}> .\n" for s, p, o in lines).encode()

    @staticmethod
    def sha(doc: bytes) -> str:
        return GraphCanonicalizer.digest({q.triple for q in ox.parse(doc, format=ox.RdfFormat.N_TRIPLES)})

    @classmethod
    async def pin(cls, g: GraphStrategy, doc: bytes) -> str:
        sha = cls.sha(doc)
        result = await g.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc)
        )
        assert result.ontology.sha256 == sha
        return sha

    @classmethod
    async def strict(cls, g: GraphStrategy, graph_id: str = "plan") -> str:
        sha = await cls.pin(g, cls.ontology())
        await cls.create(g, graph_id, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        return sha


@pytest.mark.parity
@pytest.mark.lifecycle
class TestOpenGraph:
    async def test_create_get_list_and_drop(self, world: World) -> None:
        a = world.alice
        info = await Kg.create(a, "notes")
        assert (info.version, info.status, info.schema_mode) == (1, graph_enums_pb2.ACTIVE, graph_enums_pb2.OPEN)
        assert (info.responsible_user_id, info.visibility) == (world.users["alice"], common_enums_pb2.PRIVATE)
        assert info.graph_iri.startswith("urn:dk:graph:")
        with Kg.refused("GRAPH_ALREADY_EXISTS"):
            await Kg.create(a, "notes")
        details = await a.get_graph(
            graph_dto_pb2.GetGraphRequest(
                ref=Kg.ref("notes"), include_limits=True, include_acl=True, include_stats=True
            )
        )
        assert details.graph.graph_uid == info.graph_uid
        assert details.acl.responsible_user_id == world.users["alice"]
        assert details.limits.max_dataset_graphs > 0
        page = await a.list_graphs(
            graph_dto_pb2.ListGraphsRequest(
                scopes=[graph_enums_pb2.USERS], pagination=pagination_pb2.PaginationRequest(limit=50)
            )
        )
        assert [g.ref.graph_id for g in page.graphs] == ["notes"]
        with Kg.refused("GRAPH_NOT_FOUND"):
            await Kg.info(a, "missing")
        with Kg.refused("VERSION_CONFLICT"):
            await a.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Kg.ref("notes"), expected_version=7))
        dropped = await a.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Kg.ref("notes"), expected_version=1))
        assert dropped.ref.graph_id == "notes"
        with Kg.refused("GRAPH_PURGING"):  # dropped, its data not yet purged
            await Kg.info(a, "notes")
        assert not (await a.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))).graphs

    async def test_patch_cas_dry_run_idempotency_and_create_if_missing(self, world: World) -> None:
        a = world.alice
        await Kg.create(a, "notes")
        r = await Kg.write(a, "notes", ("ada", "knows", "bob"), ("ada", "age", 36), expected_version=1)
        assert (r.graph.version, r.graph.triple_count, r.triples_added, r.version.kind) == (
            2,
            2,
            2,
            graph_enums_pb2.PATCH,
        )
        with Kg.refused("VERSION_CONFLICT") as stale:
            await Kg.write(a, "notes", ("ada", "knows", "cy"), expected_version=1)
        assert stale.value.actual_version == 2
        dry = await Kg.write(a, "notes", ("ada", "knows", "cy"), dry_run=True)
        assert (dry.dry_run, dry.triples_added) == (True, 1)
        assert (await Kg.info(a, "notes")).version == 2
        key = str(uuid.uuid4())
        first = await Kg.write(a, "notes", ("ada", "knows", "cy"), idempotency_key=key)
        again = await Kg.write(a, "notes", ("ada", "knows", "cy"), idempotency_key=key)
        assert (again.idempotent_replay, again.version.version, first.version.version) == (True, 3, 3)
        with Kg.refused("IDEMPOTENCY_KEY_REUSED"):
            await Kg.write(a, "notes", ("ada", "knows", "dan"), idempotency_key=key)
        removed = await a.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Kg.ref("notes"), patch=Kg.remove(("ada", "knows", "bob")))
        )
        assert (removed.triples_removed, removed.graph.triple_count, removed.graph.version) == (1, 2, 4)
        same = await a.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Kg.ref("notes"), patch=Kg.remove(("ada", "knows", "bob")))
        )
        assert (same.unchanged, same.graph.version) == (True, 4)
        with Kg.refused("GRAPH_NOT_FOUND"):
            await Kg.write(a, "fresh", ("x", "p", "y"))
        created = await Kg.write(a, "fresh", ("x", "p", "y"), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN)
        assert (created.created, created.graph.triple_count) == (True, 1)
        assert (await Kg.info(a, "fresh")).version == created.graph.version
        with pytest.raises(GraphInvalidRequestError):  # create_if_missing names the schema mode
            await Kg.write(a, "other", ("x", "p", "y"), create_if_missing=True)

    async def test_batch_is_all_or_nothing(self, world: World) -> None:
        a = world.alice
        for name in ("a", "b"):
            await Kg.create(a, name)

        def item(name: str, expected: int, value: str) -> graph_dto_pb2.BatchItem:
            return graph_dto_pb2.BatchItem(ref=Kg.ref(name), expected_version=expected, patch=Kg.add(("x", "p", value)))

        ok = await a.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=[item("a", 1, "1"), item("b", 1, "2")]))
        assert [r.graph.version for r in ok.results] == [2, 2]
        assert ok.commit_id
        assert {r.version.commit_id for r in ok.results} == {ok.commit_id}
        with Kg.refused("VERSION_CONFLICT") as conflict:
            await a.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=[item("a", 2, "3"), item("b", 9, "4")]))
        assert conflict.value.batch_item_index == 1
        assert [(await Kg.info(a, n)).version for n in "ab"] == [2, 2]  # the first item was not applied
        with pytest.raises(GraphInvalidRequestError):  # a graph appears once in a batch
            await a.apply_batch(graph_dto_pb2.ApplyBatchRequest(items=[item("a", 2, "5"), item("a", 2, "6")]))

    async def test_validate_never_writes(self, world: World) -> None:
        a = world.alice
        await Kg.write(a, "notes", ("ada", "age", 36), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN)
        version = (await Kg.info(a, "notes")).version
        adult = graph_messages_pb2.GateDefinition(
            gate_id="ADULT",
            sparql=f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}age> ?v FILTER(?v < 18) }} }}",
            pass_when=graph_enums_pb2.EMPTY,
            scope_class=graph_enums_pb2.LOCAL,
        )
        bad = await a.validate(
            graph_dto_pb2.ValidateRequest(ref=Kg.ref("notes"), patch=Kg.add(("kid", "age", 9)), call_gates=[adult])
        )
        assert (bad.verdict, Kg.failing(bad.report)) == (graph_enums_pb2.WOULD_FAIL, {"ADULT"})
        good = await a.validate(
            graph_dto_pb2.ValidateRequest(ref=Kg.ref("notes"), patch=Kg.add(("bob", "age", 40)), call_gates=[adult])
        )
        assert good.verdict == graph_enums_pb2.WOULD_PASS
        audit = await a.validate(
            graph_dto_pb2.ValidateRequest(ref=Kg.ref("notes"), whole_graph=True, call_gates=[adult])
        )
        assert audit.verdict == graph_enums_pb2.AUDIT_PASS
        assert (await Kg.info(a, "notes")).version == version

    async def test_query_forms_bindings_and_paging(self, world: World) -> None:
        a = world.alice
        await Kg.write(
            a, "people", ("ada", "knows", "bob"), ("bob", "knows", "cy"), ("ada", "age", 36),
            create_if_missing=True, schema_mode=graph_enums_pb2.OPEN,
        )  # fmt: skip
        knows = f"SELECT ?s ?o WHERE {{ ?s <{EX}knows> ?o }} ORDER BY ?s"
        assert await Kg.select(a, knows, "people") == [[EX + "ada", EX + "bob"], [EX + "bob", EX + "cy"]]
        bound = [graph_messages_pb2.Binding(name="s", value=Kg.term("ada"))]
        bound_query = f"SELECT ?s ?o WHERE {{ ?s <{EX}knows> ?o }}"  # a bound variable stays in the projection
        assert await Kg.select(a, bound_query, "people", bindings=bound) == [[EX + "ada", EX + "bob"]]
        ask = [
            f
            async for f in a.query(
                graph_dto_pb2.QueryRequest(graphs=Kg.dataset("people"), sparql=f"ASK {{ ?s <{EX}knows> <{EX}cy> }}")
            )
        ]
        assert [f.boolean for f in ask if f.WhichOneof("frame") == "boolean"] == [True]
        construct = [
            f
            async for f in a.query(
                graph_dto_pb2.QueryRequest(
                    graphs=Kg.dataset("people"),
                    sparql=f"CONSTRUCT {{ ?o <{EX}knownBy> ?s }} WHERE {{ ?s <{EX}knows> ?o }}",
                    construct_format=graph_enums_pb2.N_TRIPLES,
                )
            )
        ]
        doc = b"".join(f.chunk.data for f in construct if f.WhichOneof("frame") == "chunk")
        assert len(list(ox.parse(doc, format=ox.RdfFormat.N_TRIPLES))) == 2
        assert await Kg.select(a, knows, "people", check_only=True) == []  # checked, not run
        first = [
            f async for f in a.query(graph_dto_pb2.QueryRequest(graphs=Kg.dataset("people"), sparql=knows, max_rows=1))
        ]
        trailer = first[-1].trailer
        assert (Kg.rows(first), trailer.truncated) == ([[EX + "ada", EX + "bob"]], True)
        assert trailer.next_page_token
        rest = await Kg.select(a, knows, "people", max_rows=1, page_token=trailer.next_page_token)
        assert rest == [[EX + "bob", EX + "cy"]]
        readable = [
            f
            async for f in a.query(
                graph_dto_pb2.QueryRequest(
                    readable=graph_dto_pb2.GraphFilter(scopes=[graph_enums_pb2.USERS]), sparql=knows
                )
            )
        ]
        assert len(Kg.rows(readable)) == 2

    async def test_query_errors(self, world: World) -> None:
        a = world.alice
        await Kg.write(a, "people", ("ada", "knows", "bob"), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN)
        for sparql, reason in [
            ("SELEC ?s WHERE { ?s ?p ?o }", "QUERY_SYNTAX"),
            ("SELECT ?s WHERE { SERVICE <http://example.org/sparql> { ?s ?p ?o } }", "QUERY_REJECTED"),
            (f"INSERT DATA {{ <{EX}a> <{EX}p> <{EX}b> }}", "QUERY_REJECTED"),
        ]:
            with Kg.refused(reason):
                await Kg.select(a, sparql, "people")
        with Kg.refused("GRAPH_NOT_FOUND"):
            await Kg.select(a, "SELECT * WHERE { ?s ?p ?o }", "missing")

    async def test_named_queries(self, world: World) -> None:
        a = world.alice
        await Kg.write(
            a,
            "people",
            ("ada", "knows", "bob"),
            ("bob", "knows", "cy"),
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )
        query = graph_messages_pb2.NamedQuery(
            query_id="friends-of",
            sparql=f"SELECT ?s ?o WHERE {{ ?s <{EX}knows> ?o }}",
            parameters=[graph_messages_pb2.QueryParameter(name="s", kind=graph_enums_pb2.PARAMETER_IRI, required=True)],
        )
        qs = await a.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))
        assert qs.queries[0].form == graph_enums_pb2.SELECT
        assert (
            await a.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))
        ).query_set_sha256 == qs.query_set_sha256
        got = await a.get_query_set(graph_dto_pb2.GetQuerySetRequest(query_set_sha256=qs.query_set_sha256))
        assert [q.query_id for q in got.queries] == ["friends-of"]

        async def run(query_id: str, *bindings: graph_messages_pb2.Binding) -> list[list[str]]:
            req = graph_dto_pb2.RunNamedQueryRequest(
                query_set_sha256=qs.query_set_sha256,
                query_id=query_id,
                graphs=Kg.dataset("people"),
                parameters=bindings,
            )
            return Kg.rows([f async for f in a.run_named_query(req)])

        assert await run("friends-of", graph_messages_pb2.Binding(name="s", value=Kg.term("bob"))) == [
            [EX + "bob", EX + "cy"]
        ]
        with Kg.refused("NAMED_QUERY_NOT_FOUND"):
            await run("nope", graph_messages_pb2.Binding(name="s", value=Kg.term("bob")))
        with Kg.refused("QUERY_PARAMETER_INVALID"):
            await run("friends-of")  # the required parameter is missing
        with Kg.refused("QUERY_PARAMETER_INVALID"):
            await run("friends-of", graph_messages_pb2.Binding(name="s", value=Kg.term('"bob"')))  # an IRI is expected
        with Kg.refused("QUERY_SYNTAX"):
            await a.register_queries(
                graph_dto_pb2.RegisterQueriesRequest(
                    queries=[graph_messages_pb2.NamedQuery(query_id="bad", sparql="SELEC ?o")]
                )
            )

    async def test_versions_snapshot_diff_and_restore(self, world: World) -> None:
        a = world.alice
        await Kg.create(a, "notes")
        await Kg.write(a, "notes", ("ada", "knows", "bob"))
        snap = await a.snapshot(graph_dto_pb2.SnapshotRequest(ref=Kg.ref("notes"), label="before-cy"))
        assert snap.version.version == 2
        await Kg.write(a, "notes", ("ada", "knows", "cy"))
        await a.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Kg.ref("notes"), patch=Kg.remove(("ada", "knows", "bob")))
        )
        page = await a.list_versions(
            graph_dto_pb2.ListVersionsRequest(
                ref=Kg.ref("notes"), pagination=pagination_pb2.PaginationRequest(limit=50)
            )
        )
        assert sorted(v.version for v in page.versions) == [1, 2, 3, 4]
        snapshots = await a.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Kg.ref("notes"), snapshots_only=True))
        assert [(v.version, v.label) for v in snapshots.versions] == [(2, "before-cy")]
        frames = [
            f
            async for f in a.diff_versions(
                graph_dto_pb2.DiffVersionsRequest(ref=Kg.ref("notes"), from_version=2, to_version=4)
            )
        ]
        pages = [f.page for f in frames if f.WhichOneof("frame") == "page"]
        assert {t.object.iri for p in pages for t in p.added} == {EX + "cy"}
        assert {t.object.iri for p in pages for t in p.removed} == {EX + "bob"}
        assert (frames[-1].trailer.added_count, frames[-1].trailer.removed_count) == (1, 1)
        restored = await a.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Kg.ref("notes"), target_version=2, expected_version=4)
        )
        assert (restored.graph.version, restored.version.kind) == (5, graph_enums_pb2.RESTORE)
        assert await Kg.select(a, f"SELECT ?o WHERE {{ ?s <{EX}knows> ?o }}", "notes") == [[EX + "bob"]]
        with Kg.refused("VERSION_CONFLICT"):
            await a.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=Kg.ref("notes"), target_version=2, expected_version=4)
            )
        with Kg.refused("VERSION_CONFLICT"):  # a version the graph has not reached yet
            await a.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=Kg.ref("notes"), target_version=99, expected_version=5)
            )

    async def test_export_import_roundtrip(self, world: World) -> None:
        a = world.alice
        await Kg.write(
            a, "src", ("ada", "knows", "bob"), ("ada", "age", 36), ("ada", "name", '"Ada"'),
            create_if_missing=True, schema_mode=graph_enums_pb2.OPEN,
        )  # fmt: skip
        frames = [
            f
            async for f in a.export_graph(
                graph_dto_pb2.ExportRequest(ref=Kg.ref("src"), format=graph_enums_pb2.N_TRIPLES)
            )
        ]
        doc = b"".join(f.chunk.data for f in frames if f.WhichOneof("frame") == "chunk")
        assert (frames[-1].trailer.triple_count, frames[-1].trailer.sha256) == (3, hashlib.sha256(doc).hexdigest())

        def header(graph_id: str, **kw) -> graph_dto_pb2.ImportHeader:
            kw.setdefault("mode", graph_enums_pb2.MERGE)
            return graph_dto_pb2.ImportHeader(ref=Kg.ref(graph_id), format=graph_enums_pb2.N_TRIPLES, **kw)

        copied = await a.import_graph(
            header("copy", create_if_missing=True, schema_mode=graph_enums_pb2.OPEN), [doc[:40], doc[40:]]
        )
        assert copied.triples_added == 3
        everything = "SELECT ?s ?p ?o WHERE { ?s ?p ?o } ORDER BY ?s ?p ?o"
        assert await Kg.select(a, everything, "copy") == await Kg.select(a, everything, "src")
        replaced = await a.import_graph(
            header("copy", mode=graph_enums_pb2.REPLACE), [f"<{EX}x> <{EX}p> <{EX}y> .\n".encode()]
        )
        assert (replaced.graph.triple_count, replaced.version.kind) == (1, graph_enums_pb2.IMPORT_REPLACE)
        with Kg.refused("RDF_PARSE"):
            await a.import_graph(header("copy"), [b"<not rdf"])
        with Kg.refused("GRAPH_NOT_FOUND"):
            await a.import_graph(header("missing"), [doc])

    async def test_custom_gates(self, world: World) -> None:
        a = world.alice
        adult = graph_messages_pb2.GateDefinition(
            gate_id="ADULT",
            sparql=f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}age> ?v FILTER(?v < 18) }} }}",
            pass_when=graph_enums_pb2.EMPTY,
            scope_class=graph_enums_pb2.LOCAL,
        )
        gate_set = await a.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[adult]))
        listed = await a.list_gates(graph_dto_pb2.ListGatesRequest(gate_set_sha256=gate_set.gate_set_sha256))
        assert [g.gate_id for g in listed.gates] == ["ADULT"]
        await Kg.create(a, "club", gate_set_sha256=gate_set.gate_set_sha256)
        await Kg.write(a, "club", ("ada", "age", 36))
        with Kg.refused("GATE_VIOLATION") as refusal:
            await Kg.write(a, "club", ("kid", "age", 9))
        assert Kg.failing(refusal.value.gate_report) == {"ADULT"}
        cycle = f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}knows>+ ?focus }} }}"
        no_cycle = graph_messages_pb2.GateDefinition(
            gate_id="NO-CYCLE", sparql=cycle, pass_when=graph_enums_pb2.EMPTY, scope_class=graph_enums_pb2.PATH
        )
        await Kg.write(a, "club", ("ada", "knows", "bob"), call_gates=[no_cycle])
        with Kg.refused("GATE_VIOLATION") as refusal:
            await Kg.write(a, "club", ("bob", "knows", "ada"), call_gates=[no_cycle])
        assert Kg.failing(refusal.value.gate_report) == {"NO-CYCLE"}
        for bad in (
            graph_messages_pb2.GateDefinition(
                gate_id="UNFOCUSED",
                sparql=cycle.replace("?focus", "?n"),
                pass_when=graph_enums_pb2.EMPTY,
                scope_class=graph_enums_pb2.PATH,
            ),
            graph_messages_pb2.GateDefinition(
                gate_id="FORM", sparql=f"ASK {{ ?s <{EX}age> ?v }}", pass_when=graph_enums_pb2.EMPTY
            ),
            graph_messages_pb2.GateDefinition(gate_id="SYNTAX", sparql="SELEC ?x", pass_when=graph_enums_pb2.EMPTY),
        ):
            with Kg.refused("GATE_DEFINITION_INVALID"):
                await a.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[bad]))
        version = (await Kg.info(a, "club")).version
        await a.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Kg.ref("club"), clear_gate_set=True, expected_version=version)
        )
        await Kg.write(a, "club", ("kid", "age", 9))  # the gate set is gone

    async def test_sharing_an_organization_graph(self, world: World) -> None:
        a, b, root, m = world.alice, world.bob, world.root, world.mallory
        orgs = graph_enums_pb2.ORGANIZATIONS
        team = Kg.ref("team", orgs)
        info = await Kg.create(a, "team", orgs)
        assert (info.visibility, info.responsible_user_id) == (common_enums_pb2.INTERNAL, world.users["alice"])
        actions = (await Kg.info(b, "team", orgs)).caller_actions
        assert graph_enums_pb2.VIEW in actions
        assert graph_enums_pb2.EDIT not in actions
        with Kg.refused("GRAPH_NOT_FOUND"):
            await Kg.info(m, "team", orgs)
        for refused in (
            lambda: Kg.write(b, "team", ("x", "p", "y"), scope=orgs),
            lambda: b.drop_graph(graph_dto_pb2.DropGraphRequest(ref=team, expected_version=1)),
            lambda: b.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=team, target_version=1, expected_version=1)
            ),
            lambda: b.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=team, clear_gate_set=True, expected_version=1)
            ),
        ):
            with pytest.raises(GraphPermissionError):
                await refused()
        acl = await a.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=team))
        assert (acl.acl_version, list(acl.entries), acl.responsible_user_id) == (1, [], world.users["alice"])

        def entries(expected: int, *granted: graph_messages_pb2.AclEntry) -> graph_dto_pb2.SetGraphAclRequest:
            return graph_dto_pb2.SetGraphAclRequest(ref=team, entries=granted, expected_acl_version=expected)

        members_edit = graph_messages_pb2.AclEntry(action=graph_enums_pb2.EDIT, role=common_enums_pb2.ORG_MEMBER)
        granted = await a.set_graph_acl(entries(1, members_edit))
        assert (granted.acl_version, [e.role for e in granted.entries]) == (2, [common_enums_pb2.ORG_MEMBER])
        assert graph_enums_pb2.EDIT in (await Kg.info(b, "team", orgs)).caller_actions
        assert (await Kg.write(b, "team", ("x", "p", "y"), scope=orgs)).graph.version == 2
        with Kg.refused("VERSION_CONFLICT"):
            await a.set_graph_acl(entries(1, members_edit))
        with Kg.refused("ACL_SUBJECT_REJECTED"):  # an entry grants VIEW or EDIT, never GRANT
            await a.set_graph_acl(
                entries(2, graph_messages_pb2.AclEntry(action=graph_enums_pb2.GRANT, role=common_enums_pb2.ORG_MEMBER))
            )
        with Kg.refused("ACL_SUBJECT_REJECTED"):  # never to another organization
            await a.set_graph_acl(
                entries(2, graph_messages_pb2.AclEntry(action=graph_enums_pb2.VIEW, org_id=world.orgs["mallory"]))
            )

        def hand_over(to: str) -> graph_dto_pb2.SetGraphResponsibleRequest:
            return graph_dto_pb2.SetGraphResponsibleRequest(
                ref=team, responsible_user_id=world.users[to], expected_acl_version=2
            )

        with pytest.raises(GraphPermissionError):  # an EDIT entry hands nothing over
            await b.set_graph_responsible(hand_over("bob"))
        with Kg.refused("GRAPH_NOT_FOUND"):
            await m.set_graph_responsible(hand_over("mallory"))
        assert (await a.set_graph_responsible(hand_over("alice"))).responsible_user_id == world.users["alice"]
        assert (
            await root.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=team, patch=Kg.add(("x", "p", "z"))))
        ).graph.version == 3
        revoked = await root.set_graph_acl(
            entries((await a.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=team))).acl_version)
        )
        assert not revoked.entries
        with pytest.raises(GraphPermissionError):
            await Kg.write(b, "team", ("x", "p", "w"), scope=orgs)
        history = await b.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=team))  # VIEW reads the history
        assert len(history.events) >= 2
        assert (await b.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=team))).acl_version == revoked.acl_version

    async def test_a_member_is_refused_as_the_matrix_says(self, world: World) -> None:
        a, b = world.alice, world.bob
        orgs = graph_enums_pb2.ORGANIZATIONS
        team = Kg.ref("team", orgs)
        await Kg.create(a, "team", orgs)
        assert list((await Kg.info(b, "team", orgs)).caller_actions) == [
            graph_enums_pb2.VIEW,
            graph_enums_pb2.VIEW_CURRENT,
        ]
        with Kg.refused("ROLE_DENIED"):
            await Kg.write(b, "team", ("x", "p", "y"), scope=orgs)
        for refused in (
            lambda: b.drop_graph(graph_dto_pb2.DropGraphRequest(ref=team, expected_version=1)),
            lambda: b.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=team, target_version=1, expected_version=1)
            ),
            lambda: b.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=team, clear_gate_set=True, expected_version=1)
            ),
            lambda: b.set_graph_acl(graph_dto_pb2.SetGraphAclRequest(ref=team, expected_acl_version=1)),
            lambda: b.set_graph_responsible(
                graph_dto_pb2.SetGraphResponsibleRequest(
                    ref=team, responsible_user_id=world.users["bob"], expected_acl_version=1
                )
            ),
        ):
            with Kg.refused("NOT_RESPONSIBLE"):
                await refused()
        with Kg.refused("ACL_SUBJECT_REJECTED"):  # an organization graph takes ROLE or USER entries
            await a.set_graph_acl(
                graph_dto_pb2.SetGraphAclRequest(
                    ref=team,
                    entries=[graph_messages_pb2.AclEntry(action=graph_enums_pb2.EDIT, org_id=world.orgs["alice"])],
                    expected_acl_version=1,
                )
            )

    async def test_handing_a_graph_to_a_colleague(self, world: World) -> None:
        if world.backend == "live":
            pytest.skip("the shard checks membership with Clerk: the callers of a run are not members")
        a, b = world.alice, world.bob
        orgs = graph_enums_pb2.ORGANIZATIONS
        team = Kg.ref("team", orgs)
        await Kg.create(a, "team", orgs)
        bob_edits = graph_messages_pb2.AclEntry(action=graph_enums_pb2.EDIT, user_id=world.users["bob"])
        await a.set_graph_acl(graph_dto_pb2.SetGraphAclRequest(ref=team, entries=[bob_edits], expected_acl_version=1))
        await Kg.write(b, "team", ("x", "p", "y"), scope=orgs)
        moved = await a.set_graph_responsible(
            graph_dto_pb2.SetGraphResponsibleRequest(
                ref=team, responsible_user_id=world.users["bob"], expected_acl_version=2
            )
        )
        assert moved.responsible_user_id == world.users["bob"]
        with pytest.raises(GraphPermissionError):  # alice is a member again
            await a.set_graph_acl(graph_dto_pb2.SetGraphAclRequest(ref=team, expected_acl_version=moved.acl_version))
        await b.drop_graph(graph_dto_pb2.DropGraphRequest(ref=team, expected_version=2))
        with pytest.raises(GraphServiceError):  # a personal graph's responsible is always its user
            await a.set_graph_responsible(
                graph_dto_pb2.SetGraphResponsibleRequest(
                    ref=Kg.ref((await Kg.create(a, "mine")).ref.graph_id),
                    responsible_user_id=world.users["bob"],
                    expected_acl_version=1,
                )
            )


@pytest.mark.parity
@pytest.mark.contract
class TestAcyclicStrictGraph:
    async def test_pin_and_read_the_ontology(self, world: World) -> None:
        a = world.alice
        doc = Kg.ontology()
        sha = await Kg.pin(a, doc)
        again = await a.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=doc)
        )
        assert again.already_pinned
        got = await a.get_ontology(
            graph_dto_pb2.GetOntologyRequest(sha256=sha, include_content=True, format=graph_enums_pb2.N_TRIPLES)
        )
        assert (got.ontology.sha256, got.ontology.triple_count) == (sha, 13)
        assert Kg.sha(got.content) == sha
        with Kg.refused("ONTOLOGY_MISMATCH"):
            await a.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(
                    expected_sha256="0" * 64, format=graph_enums_pb2.N_TRIPLES, content=doc
                )
            )
        with Kg.refused("RDF_PARSE"):
            await a.pin_ontology(
                graph_dto_pb2.PinOntologyRequest(
                    expected_sha256="0" * 64, format=graph_enums_pb2.N_TRIPLES, content=b"<x"
                )
            )
        with Kg.refused("ONTOLOGY_NOT_PINNED"):
            await Kg.create(a, "plan", schema_mode=graph_enums_pb2.STRICT, ontology_sha256="a" * 64)
        with Kg.refused("ONTOLOGY_NOT_PINNED"):  # an ontology is pinned per organization
            await Kg.create(world.mallory, "plan", schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        with pytest.raises(GraphInvalidRequestError):  # STRICT names its ontology
            await Kg.create(a, "plan", schema_mode=graph_enums_pb2.STRICT)

    async def test_strict_graph_lists_its_gates_and_starts_typed(self, world: World) -> None:
        a = world.alice
        sha = await Kg.strict(a)
        info = await Kg.info(a, "plan")
        assert (info.schema_mode, info.ontology_sha256, info.triple_count) == (graph_enums_pb2.STRICT, sha, 0)
        listed = await a.list_gates(graph_dto_pb2.ListGatesRequest(graph=Kg.ref("plan")))
        assert {
            "CLOSED-VOCAB", "SCHEMA-FROZEN", "NON-EMPTY", "SCHEMA-DOMAIN", "RANGE", "FUNCTIONAL", "IRI-NO-SLASH",
        } <= {g.gate_id for g in listed.gates}  # fmt: skip
        with Kg.refused("GATE_VIOLATION") as refusal:
            await Kg.cas(
                a, "plan", Kg.add(("t1", Kg.LABEL, '"Design"'))
            )  # an untyped first write leaves no typed entity
        assert Kg.failing(refusal.value.gate_report) == {"NON-EMPTY"}
        r = await Kg.cas(a, "plan", Kg.add(*Kg.PLAN))
        assert (r.graph.triple_count, r.gate_report.passed) == (8, True)

    async def test_a_chain_commits_and_a_cycle_is_refused(self, world: World) -> None:
        a = world.alice
        await Kg.strict(a)
        await Kg.cas(a, "plan", Kg.add(*Kg.PLAN))
        version = (await Kg.info(a, "plan")).version
        for closing in (("t1", "dependsOn", "t3"), ("t1", "dependsOn", "t1")):
            with Kg.refused("GATE_VIOLATION") as refusal:
                await Kg.cas(a, "plan", Kg.add(closing))
            assert Kg.failing(refusal.value.gate_report) == {"ACYCLIC:dependsOn"}
        cycle = await a.validate(
            graph_dto_pb2.ValidateRequest(ref=Kg.ref("plan"), patch=Kg.add(("t1", "dependsOn", "t3")))
        )
        assert (cycle.verdict, Kg.failing(cycle.report)) == (graph_enums_pb2.WOULD_FAIL, {"ACYCLIC:dependsOn"})
        audit = await a.validate(graph_dto_pb2.ValidateRequest(ref=Kg.ref("plan"), whole_graph=True))
        assert audit.verdict == graph_enums_pb2.AUDIT_PASS
        assert (await Kg.info(a, "plan")).version == version
        await Kg.cas(
            a, "plan", Kg.add(("t4", Kg.TYPE, "Task"), ("t4", "dependsOn", "t3"), ("t4", "dependsOn", "t1"))
        )  # a DAG, not a cycle
        upstream = await Kg.select(
            a, f"SELECT DISTINCT ?t WHERE {{ <{EX}t4> <{EX}dependsOn>+ ?t }} ORDER BY ?t", "plan"
        )
        assert upstream == [[EX + "t1"], [EX + "t2"], [EX + "t3"]]

    @pytest.mark.parametrize(
        ("patch", "gates"),
        [
            ((("t1", "priority", 1),), {"CLOSED-VOCAB"}),
            ((("p1", "dependsOn", "t1"),), {"SCHEMA-DOMAIN"}),
            ((("t1", "dependsOn", "p1"),), {"RANGE"}),
            ((("t1", "title", 5),), {"RANGE"}),
            ((("p2", Kg.TYPE, "Person"), ("t1", "assignee", "p2")), {"FUNCTIONAL"}),
            ((("Task", Kg.LABEL, '"Tache"'),), {"SCHEMA-FROZEN"}),
            ((("Epic", Kg.TYPE, f"{Kg.OWL}Class"),), {"CLOSED-VOCAB", "SCHEMA-FROZEN"}),
            ((("kin://kg/team/t9", Kg.TYPE, "Task"),), {"IRI-NO-SLASH"}),
        ],
    )
    async def test_each_builtin_gate_refuses_its_violation(self, world: World, patch: tuple, gates: set[str]) -> None:
        a = world.alice
        await Kg.strict(a)
        await Kg.cas(a, "plan", Kg.add(*Kg.PLAN))
        with Kg.refused("GATE_VIOLATION") as refusal:
            await Kg.cas(a, "plan", Kg.add(*patch))
        assert Kg.failing(refusal.value.gate_report) == gates
        assert (await Kg.info(a, "plan")).triple_count == len(Kg.PLAN)

    async def test_emptying_a_strict_graph_is_refused(self, world: World) -> None:
        a = world.alice
        await Kg.strict(a)
        await Kg.cas(a, "plan", Kg.add(*Kg.PLAN))
        with Kg.refused("GATE_VIOLATION") as refusal:
            await Kg.cas(a, "plan", Kg.remove(*Kg.PLAN))
        assert Kg.failing(refusal.value.gate_report) == {"NON-EMPTY"}

    async def test_rules_change(self, world: World) -> None:
        a = world.alice
        await Kg.strict(a)
        await Kg.cas(a, "plan", Kg.add(*Kg.PLAN))
        wider = await Kg.pin(a, Kg.ontology(extra=("Epic",)))
        version = (await Kg.info(a, "plan")).version
        changed = await a.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Kg.ref("plan"), ontology_sha256=wider, expected_version=version)
        )
        assert (changed.graph.ontology_sha256, changed.version.kind) == (wider, graph_enums_pb2.RULES)
        assert changed.graph.triple_count == len(Kg.PLAN)
        await Kg.cas(a, "plan", Kg.add(("e1", Kg.TYPE, "Epic")))
        narrow = await Kg.pin(a, Kg.ontology(acyclic=False))
        version = (await Kg.info(a, "plan")).version
        with Kg.refused("GATE_VIOLATION") as refusal:  # the data uses dependsOn and Epic, the new ontology neither
            await a.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Kg.ref("plan"), ontology_sha256=narrow, expected_version=version)
            )
        assert "CLOSED-VOCAB" in Kg.failing(refusal.value.gate_report)
        assert (await Kg.info(a, "plan")).ontology_sha256 == wider
        with Kg.refused("VERSION_CONFLICT"):
            await a.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(
                    ref=Kg.ref("plan"), ontology_sha256=wider, expected_version=version - 1
                )
            )
        await Kg.create(a, "open")
        with Kg.refused("SCHEMA_MODE_MISMATCH"):
            await a.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Kg.ref("open"), ontology_sha256=wider, expected_version=1)
            )

    async def test_list_gates_names_the_acyclic_gates(self, world: World) -> None:
        a = world.alice
        await Kg.strict(a)
        listed = await a.list_gates(graph_dto_pb2.ListGatesRequest(graph=Kg.ref("plan")))
        assert listed.gates[-1].gate_id == "ACYCLIC:dependsOn"  # after every other gate

    async def test_the_rules_of_an_empty_strict_graph_change(self, world: World) -> None:
        a = world.alice
        await Kg.strict(a)
        wider = await Kg.pin(a, Kg.ontology(extra=("Epic",)))
        changed = await a.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(ref=Kg.ref("plan"), ontology_sha256=wider, expected_version=1)
        )
        assert (changed.graph.ontology_sha256, changed.version.kind) == (wider, graph_enums_pb2.RULES)


@pytest.mark.parity
class TestDivergences:
    """Each test asserts the contract where one backend still answers otherwise (strict xfail there)."""

    async def test_an_unsupported_function_is_refused(self, world: World) -> None:
        world.diverges("live", "the shard passes Oxigraph's 500 through as INTERNAL")
        a = world.alice
        await Kg.write(a, "people", ("ada", "knows", "bob"), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN)
        with Kg.refused("QUERY_FUNCTION_UNSUPPORTED"):
            await Kg.select(a, f"SELECT ?s WHERE {{ ?s ?p ?o FILTER(<{EX}fn>(?o)) }}", "people")

    async def test_an_import_that_creates_the_graph_says_so(self, world: World) -> None:
        world.diverges("live", "the shard's Import answers created=False for the graph it created")
        imported = await world.alice.import_graph(
            graph_dto_pb2.ImportHeader(
                ref=Kg.ref("copy"),
                format=graph_enums_pb2.N_TRIPLES,
                mode=graph_enums_pb2.MERGE,
                create_if_missing=True,
                schema_mode=graph_enums_pb2.OPEN,
            ),
            [f"<{EX}a> <{EX}p> <{EX}b> .\n".encode()],
        )
        assert (imported.created, imported.graph.triple_count) == (True, 1)

    async def test_a_creating_write_is_one_create_version(self, world: World) -> None:
        world.diverges("live", "the shard mints CREATE, then the write as a second PATCH version")
        r = await Kg.write(
            world.alice, "fresh", ("x", "p", "y"), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN
        )
        assert (r.created, r.version.kind, r.graph.version) == (True, graph_enums_pb2.CREATE, 1)
