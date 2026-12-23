"""Security of the local graph engine: the closed dataset, SSRF, page tokens, idempotency scope, import bombs, ReDoS.

Spec: plan §5.6 (closed dataset: no SERVICE, FROM, LOAD, nor GRAPH ?g outside it) and §5.11 (read-only SELECT, ASK,
CONSTRUCT, DESCRIBE; check_only never executes).
"""

import base64
import contextlib
import gzip
import hashlib
import hmac
import http.server
import json
import logging
import operator
import threading
import tracemalloc
from collections.abc import AsyncIterator, Iterator
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    DefaultGraph,
    DefinitionInvalidError,
    EmbeddedGraphDb,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    QueryRefusedError,
    QuotaExceededError,
    RdfDocumentError,
)
from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class ProbeServer:
    """A local HTTP server that records every request: the proof that an engine reached out."""

    def __init__(self) -> None:
        """Serve on a free local port from a daemon thread."""
        hits = self.hits = []  # type: ignore[var-annotated]

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                hits.append(self.path)
                self.send_response(200)
                self.send_header("Content-Type", "application/sparql-results+json")
                self.end_headers()
                self.wfile.write(b'{"head":{"vars":["s"]},"results":{"bindings":[]}}')

            do_POST = do_GET  # ruff: ignore[mixed-case-variable-in-class-scope]

            def log_message(self, *args: Any) -> None:
                pass

        self.server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        """Stop serving."""
        self.server.shutdown()
        self.server.server_close()


class Req:
    """Requests, readers and log lines shared by the tests."""

    USERS: ClassVar[int] = graph_enums_pb2.USERS
    ORGS: ClassVar[int] = graph_enums_pb2.ORGANIZATIONS
    SETUPS: ClassVar[int] = graph_enums_pb2.SETUP_VERSIONS
    ALL: ClassVar[str] = "SELECT ?s ?o WHERE { ?s ?p ?o } ORDER BY ?s ?o"
    CLOSED: ClassVar[str] = "{} is not allowed: the dataset is closed and queries are read-only"

    @staticmethod
    async def frames(g: DefaultGraph, **kw: Any) -> list[Any]:
        """Run a query and collect its frames.

        Args:
            g: The strategy.
            **kw: The ``QueryRequest`` fields.

        Returns:
            The frames.
        """
        return [f async for f in g.query(graph_dto_pb2.QueryRequest(**kw))]

    @staticmethod
    async def seed(
        g: DefaultGraph, graph_id: str = "a", scope: int = USERS, count: int = 3, prefix: str = "s", **kw: Any
    ) -> graph_messages_pb2.WriteResult:
        """Create a graph of ``count`` triples ``<prefix><i> p <i>``.

        Args:
            g: The strategy.
            graph_id: The graph.
            scope: Its scope.
            count: Triples.
            prefix: Subject prefix.
            **kw: More request fields.

        Returns:
            The receipt.
        """
        triples = [(f"{prefix}{i}", "p", i) for i in range(count)]
        return await g.apply_patch(Build.patch(graph_id, scope, *triples, create_if_missing=True, **kw))

    @staticmethod
    def cells(frames: list[Any]) -> list[list[str]]:
        """The rendered cells of every solution row.

        Args:
            frames: The frames of a SELECT.

        Returns:
            One list of IRIs or lexical forms per row.
        """
        return [
            [v.iri or v.literal.lexical for v in r.values]
            for f in frames
            if f.WhichOneof("frame") == "solutions"
            for r in f.solutions.rows
        ]

    @staticmethod
    def lines(caplog: pytest.LogCaptureFixture, ident: str) -> list[str]:
        """The ``[VALIDATE <ident>]`` messages of the ``digitalkin`` logger, in order.

        Args:
            caplog: The capture fixture.
            ident: The validation id.

        Returns:
            The messages.
        """
        return [r.getMessage() for r in caplog.records if r.getMessage().startswith(f"[VALIDATE {ident}]")]


class BrokenRows(DefaultGraph):
    """The real local engine whose result fails after its first row, as a corrupt store would."""

    def __init__(self, db: EmbeddedGraphDb, error: Exception) -> None:
        """Build alice's strategy on ``db``.

        Args:
            db: The shared state.
            error: Raised while the rows are read.
        """
        super().__init__(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id="users:alice",
            organization_id="organizations:acme-00000000",
            org_role=common_enums_pb2.ORG_MEMBER,
            db=db,
        )
        self.error = error

    def _execute(self, store: ox.Store, ds: Any, sparql: str) -> Any:  # type: ignore[override]
        """Start the real query, then fail while its rows are read.

        Args:
            store: The store.
            ds: The dataset.
            sparql: The query.

        Returns:
            Rows that raise ``error`` after the first one.
        """
        result = iter(DefaultGraph._execute(store, ds, sparql))  # type: ignore[call-overload]
        error = self.error

        def rows() -> Iterator[Any]:
            yield next(result)
            raise error

        return rows()


class CorruptStore:
    """A store whose every query fails with a path in the message."""

    def query(self, *args: Any, **kwargs: Any) -> Any:
        """Fail.

        Args:
            *args: Ignored.
            **kwargs: Ignored.

        Raises:
            OSError: Always.
        """
        msg = "/var/lib/oxigraph/secret.db is corrupt"
        raise OSError(msg)


class FailingStore:
    """A store whose every query raises ``error``."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def query(self, *args: Any, **kwargs: Any) -> Any:
        """Fail.

        Args:
            *args: Ignored.
            **kwargs: Ignored.

        Raises:
            Exception: ``error``, always.
        """
        raise self.error


@pytest.fixture
def probe() -> Iterator[ProbeServer]:
    """A recording HTTP server, stopped after the test.

    Yields:
        The running server.
    """
    server = ProbeServer()
    yield server
    server.close()


@pytest.mark.security
class TestClosedDataset:
    @staticmethod
    async def world(db: EmbeddedGraphDb) -> dict[str, str]:
        """Alice's graphs ``a`` and ``b``, an acme organization graph, mallory's own ``a`` in another organization.

        Args:
            db: The state.

        Returns:
            The IRI of each graph, by owner and name.
        """
        alice, admin, mallory = (
            make(db),
            make(db, "root", role=common_enums_pb2.ORG_ADMIN),
            make(db, "mallory", org="evil"),
        )
        iris = {
            "alice/a": (await Req.seed(alice, "a", prefix="a")).graph.graph_iri,
            "alice/b": (await Req.seed(alice, "b", prefix="b")).graph.graph_iri,
            "acme/shared": (await Req.seed(admin, "shared", Req.ORGS, prefix="org")).graph.graph_iri,
            "mallory/a": (await Req.seed(mallory, "a", prefix="secret")).graph.graph_iri,
        }
        assert len(set(iris.values())) == 4
        return iris

    async def test_graph_variable_ranges_over_the_dataset_only(self, db, alice) -> None:
        iris = await self.world(db)
        frames = await Req.frames(
            alice, sparql="SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } }", graphs=Build.named("a")
        )
        assert Req.cells(frames) == [[iris["alice/a"]]]

    @pytest.mark.parametrize("owner", ["alice/b", "acme/shared", "mallory/a"])
    async def test_a_graph_outside_the_dataset_reads_empty_even_by_its_iri(self, db, alice, owner: str) -> None:
        iris = await self.world(db)
        select = await Req.frames(
            alice, sparql=f"SELECT ?s WHERE {{ GRAPH <{iris[owner]}> {{ ?s ?p ?o }} }}", graphs=Build.named("a")
        )
        ask = await Req.frames(alice, sparql=f"ASK {{ GRAPH <{iris[owner]}> {{ ?s ?p ?o }} }}", graphs=Build.named("a"))
        assert (Req.cells(select), [x.boolean for x in ask if x.WhichOneof("frame") == "boolean"]) == ([], [False])

    async def test_the_default_graph_is_the_dataset_only(self, db, alice) -> None:
        await self.world(db)
        rows = await Req.frames(alice, sparql="SELECT ?s WHERE { ?s ?p ?o } ORDER BY ?s", graphs=Build.named("a"))
        assert Req.cells(rows) == [[f"{EX}a{i}"] for i in range(3)]
        ask = await Req.frames(alice, sparql=f"ASK {{ <{EX}secret0> ?p ?o }}", graphs=Build.named("a"))
        described = await Req.frames(alice, sparql=f"DESCRIBE <{EX}secret0>", graphs=Build.named("a"))
        assert [x.boolean for x in ask if x.WhichOneof("frame") == "boolean"] == [False]
        assert described[-1].trailer.row_count == 0

    @pytest.mark.parametrize(
        ("sparql", "keyword"),
        [
            ("SELECT * FROM <urn:x> WHERE { ?s ?p ?o }", "FROM"),
            ("SELECT * FROM NAMED <urn:x> WHERE { GRAPH ?g { ?s ?p ?o } }", "FROM"),
            ("select * from <urn:x> where { ?s ?p ?o }", "FROM"),
            ("SELECT * WHERE { SERVICE <http://x.example/> { ?s ?p ?o } }", "SERVICE"),
            ("SELECT * WHERE { service silent <http://x.example/> { ?s ?p ?o } }", "SERVICE"),
            ("LOAD <http://x.example/>", "LOAD"),
            ("INSERT DATA { <urn:a> <urn:p> 1 }", "INSERT"),
            ("DELETE WHERE { ?s ?p ?o }", "DELETE"),
            ("CLEAR ALL", "CLEAR"),
            ("DROP GRAPH <urn:x>", "DROP"),
            ("CREATE GRAPH <urn:x>", "CREATE"),
            ("COPY DEFAULT TO <urn:x>", "COPY"),
            ("MOVE DEFAULT TO <urn:x>", "MOVE"),
            ("ADD DEFAULT TO <urn:x>", "ADD"),
            ("WITH <urn:x> DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }", "WITH"),
        ],
    )
    async def test_a_query_reaching_outside_or_writing_is_refused_before_it_runs(
        self, db, alice, logs: pytest.LogCaptureFixture, sparql: str, keyword: str
    ) -> None:
        await Req.seed(alice)
        before = len(db.store)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await Req.frames(alice, sparql=sparql, graphs=Build.named("a"))
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.QUERY_REJECTED, Req.CLOSED.format(keyword))
        assert Req.lines(logs, "GRAPH-SPARQL-GUARD") == (
            [f"[VALIDATE GRAPH-SPARQL-GUARD] query refused: {keyword}"] if keyword in {"SERVICE", "LOAD"} else []
        )
        assert len(db.store) == before

    async def test_a_graph_of_another_organization_is_indistinguishable_from_none(self, db) -> None:
        await self.world(db)
        mallory = make(db, "mallory", org="evil")
        refused = []
        for graph_id in ("shared", "ghost"):
            with pytest.raises(GraphNotFoundError) as info:
                await Req.frames(mallory, sparql=Req.ALL, graphs=Build.named(graph_id, scope=Req.ORGS))
            refused.append((info.value.reason, info.value.message, list(info.value.hints)))
        assert refused == [
            (graph_enums_pb2.GRAPH_NOT_FOUND, "graph 'shared' not found", []),
            (graph_enums_pb2.GRAPH_NOT_FOUND, "graph 'ghost' not found", []),
        ]

    async def test_a_readable_filter_selects_only_the_callers_graphs(self, db) -> None:
        iris = await self.world(db)
        mallory = make(db, "mallory", org="evil")
        frames = await Req.frames(
            mallory,
            sparql="SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } }",
            readable=graph_dto_pb2.GraphFilter(scopes=[Req.USERS, Req.ORGS, Req.SETUPS]),
        )
        assert Req.cells(frames) == [[iris["mallory/a"]]]
        assert [g.ref.graph_id for g in frames[0].header.graphs_read] == ["a"]

    async def test_an_update_reads_only_its_target_graph(self, db, alice) -> None:
        await self.world(db)
        update = f"INSERT {{ ?s <{EX}copied> ?o }} WHERE {{ ?s ?p ?o }}"
        result = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=Build.ref("a"), patch=graph_messages_pb2.PatchBody(sparql_update=update)
            )
        )
        assert (result.triples_added, result.graph.triple_count) == (3, 6)
        rows = await Req.frames(
            alice, sparql=f"SELECT ?s WHERE {{ ?s <{EX}copied> ?o }} ORDER BY ?s", graphs=Build.named("a")
        )
        assert Req.cells(rows) == [[f"{EX}a{i}"] for i in range(3)]

    async def test_a_gate_sees_only_the_graph_it_checks(self, db, alice) -> None:
        iris = await self.world(db)
        request = Build.patch("a", Req.USERS, ("n", "p", 9))
        request.call_gates.append(
            graph_messages_pb2.GateDefinition(
                gate_id="WHERE",
                sparql="SELECT DISTINCT ?g WHERE { GRAPH ?g { ?s ?p ?o } }",
                pass_when=graph_enums_pb2.EMPTY,
                severity=graph_enums_pb2.WARNING,
            )
        )
        verdict = (await alice.apply_patch(request)).gate_report.verdicts[0]
        assert (verdict.row_count, [dict(r) for r in verdict.rows]) == (1, [{"g": f"<{iris['alice/a']}>"}])


@pytest.mark.regression
@pytest.mark.security
class TestSsrfComment:
    r"""A SPARQL comment ends at CR as well as LF: ``# x\rSERVICE <url>`` is a SERVICE, and the engine calls it."""

    def test_the_engine_really_reaches_out_after_a_cr(self, probe: ProbeServer) -> None:
        """The premise of the exploit, kept as a canary: pyoxigraph performs the HTTP request."""
        with contextlib.suppress(RuntimeError):
            list(ox.Store().query(f"SELECT * WHERE {{ # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}"))
        assert probe.hits == ["/"]

    @pytest.mark.parametrize(("eol", "normalized"), [("\r", True), ("\r\n", True), ("\n", False)])
    @pytest.mark.parametrize("check_only", [False, True])
    async def test_a_service_after_a_comment_is_refused_and_never_called(
        self, alice, probe: ProbeServer, logs: pytest.LogCaptureFixture, eol: str, normalized: bool, check_only: bool
    ) -> None:
        await Req.seed(alice)
        sparql = f"SELECT * WHERE {{ ?s ?p ?o # x{eol}SERVICE <{probe.url}> {{ ?s ?p ?o }} }}"
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await Req.frames(alice, sparql=sparql, graphs=Build.named("a"), check_only=check_only)
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.QUERY_REJECTED, Req.CLOSED.format("SERVICE"))
        assert Req.lines(logs, "GRAPH-SPARQL-GUARD") == [
            *(
                ["[VALIDATE GRAPH-SPARQL-GUARD] query line terminators normalized before the guard"]
                if normalized
                else []
            ),
            "[VALIDATE GRAPH-SPARQL-GUARD] query refused: SERVICE",
        ]
        assert probe.hits == []

    async def test_keywords_inside_a_comment_are_still_ignored(self, alice) -> None:
        await Req.seed(alice)
        frames = await Req.frames(
            alice, sparql="SELECT ?s WHERE { ?s ?p ?o } # SERVICE <urn:x>\r\nLIMIT 1", graphs=Build.named("a")
        )
        assert frames[-1].trailer.row_count == 1

    @pytest.mark.parametrize("eol", ["\r", "\r\n"])
    async def test_sparql_update_refuses_load(self, db, alice, probe: ProbeServer, eol: str) -> None:
        await Req.seed(alice)
        request = graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref("a"), patch=graph_messages_pb2.PatchBody(sparql_update=f"# x{eol}LOAD <{probe.url}>")
        )
        with pytest.raises(QueryRefusedError) as info:
            await alice.apply_patch(request)
        assert info.value.message == "LOAD is not allowed in a patch update"
        assert (probe.hits, len(db.store)) == ([], 3)

    async def test_a_gate_with_a_hidden_service_is_refused(self, db, alice, probe: ProbeServer) -> None:
        await Req.seed(alice)
        gate = graph_messages_pb2.GateDefinition(
            gate_id="SSRF",
            sparql=f"SELECT ?s WHERE {{ ?s ?p ?o # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        request = Build.patch("a", Req.USERS, ("x", "p", "1"))
        request.call_gates.append(gate)
        refusals = []
        for call in (
            alice.apply_patch(request),
            alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate])),
        ):
            with pytest.raises(DefinitionInvalidError) as info:
                await call
            refusals.append((info.value.reason, info.value.message))
        assert refusals == [(graph_enums_pb2.GATE_DEFINITION_INVALID, "gate SSRF: " + Req.CLOSED.format("SERVICE"))] * 2
        assert (probe.hits, db.gate_sets, len(db.store)) == ([], {}, 3)

    async def test_a_named_query_with_a_hidden_service_is_refused(self, db, alice, probe: ProbeServer) -> None:
        query = graph_messages_pb2.NamedQuery(
            query_id="q", sparql=f"SELECT * WHERE {{ # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}"
        )
        with pytest.raises(QueryRefusedError) as info:
            await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))
        assert info.value.message == Req.CLOSED.format("SERVICE")
        assert (probe.hits, db.query_sets) == ([], {})

    def test_a_stored_gate_is_checked_again_before_it_runs(self, probe: ProbeServer) -> None:
        """Defense in depth: a gate that reached the store unchecked still never reaches the engine."""
        gate = graph_messages_pb2.GateDefinition(
            gate_id="OLD",
            sparql=f"SELECT ?s WHERE {{ # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        report = EmbeddedGates.evaluate([gate], graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", [], None, None)
        assert [(v.status, list(v.hints)) for v in report.verdicts] == [
            (
                graph_enums_pb2.GATE_ERROR,
                ["OLD: SERVICE is not allowed: the dataset is closed and queries are read-only (fail closed)"],
            )
        ]
        assert (report.passed, probe.hits) == (False, [])

    @pytest.mark.parametrize(
        ("sparql", "keyword"),
        [
            ("SELECT * WHERE { # c\rSERVICE <urn:x> { ?s ?p ?o } }", "SERVICE"),
            ("SELECT * WHERE { ?s ?p ?o FILTER(?s < ?o)SERVICE <urn:x>{?s?p?o}FILTER(?s > ?o) }", "SERVICE"),
            ("SELECT * FROM <urn:x> WHERE { ?s ?p ?o }", "FROM"),
        ],
    )
    def test_the_guard_finds_a_keyword_wherever_it_hides(self, sparql: str, keyword: str) -> None:
        with pytest.raises(QueryRefusedError) as info:
            EmbeddedSparql.checked_query(sparql)
        assert info.value.message == Req.CLOSED.format(keyword)

    @pytest.mark.parametrize(
        ("sparql", "checked"),
        [
            ("SELECT * WHERE { ?s ?p ?o } # SERVICE\rLIMIT 1", "SELECT * WHERE { ?s ?p ?o } # SERVICE\nLIMIT 1"),
            ('SELECT * WHERE { ?s ?p "SERVICE FROM LOAD" }', 'SELECT * WHERE { ?s ?p "SERVICE FROM LOAD" }'),
            ("SELECT * WHERE { ?s <urn:x/SERVICE> ?o }", "SELECT * WHERE { ?s <urn:x/SERVICE> ?o }"),
            ("SELECT * WHERE {\r\n?s ?p ?o\r}", "SELECT * WHERE {\n?s ?p ?o\n}"),
        ],
    )
    def test_the_text_that_runs_is_the_text_that_was_guarded(self, sparql: str, checked: str) -> None:
        assert EmbeddedSparql.checked_query(sparql) == checked


@pytest.mark.regression
@pytest.mark.security
class TestPageTokens:
    REFUSED: ClassVar[tuple[int, str]] = (graph_enums_pb2.QUERY_REJECTED, "page_token does not belong to this query")

    @staticmethod
    async def first_page(g: DefaultGraph, graph: str = "a", scope: int = Req.USERS) -> str:
        """The token of the second page of ``ALL`` over one graph, one row per page.

        Args:
            g: The strategy.
            graph: The graph.
            scope: Its scope.

        Returns:
            The token.
        """
        frames = await Req.frames(g, sparql=Req.ALL, graphs=Build.named(graph, scope=scope), max_rows=1)
        token = frames[-1].trailer.next_page_token
        assert token
        return token

    @staticmethod
    def encode(raw: bytes) -> str:
        """Unpadded URL-safe base64.

        Args:
            raw: The bytes.

        Returns:
            The text.
        """
        return base64.urlsafe_b64encode(raw).decode().rstrip("=")

    async def test_a_forged_unsigned_token_is_refused(self, db, alice, mallory, logs: pytest.LogCaptureFixture) -> None:
        await Req.seed(alice, "kb", Req.SETUPS)
        db.setups["setups:s1"].public = True
        uid = next(iter(db.graphs.values())).uid
        body = {"g": [[uid, 1]], "o": 0, "h": hashlib.sha256(Req.ALL.encode()).hexdigest()}
        forged = base64.urlsafe_b64encode(json.dumps(body).encode()).decode()
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await Req.frames(
                mallory, sparql=Req.ALL, graphs=Build.named("kb", scope=Req.SETUPS), max_rows=1, page_token=forged
            )
        assert (info.value.reason, info.value.message) == self.REFUSED
        assert Req.lines(logs, "GRAPH-PAGE-TOKEN-HMAC") == [
            "[VALIDATE GRAPH-PAGE-TOKEN-HMAC] page token refused (not signed for this caller and query)"
        ]

    @pytest.mark.parametrize(
        "mutate",
        [
            lambda t: t[:-2] + ("AA" if t[-2:] != "AA" else "BB"),
            lambda t: "x" + t,
            lambda t: t.split(".")[0],
            lambda _: ".",
            lambda _: "garbage",
            lambda _: "a.b.c",
        ],
        ids=["mac", "prefix", "no-mac", "dot", "garbage", "three-parts"],
    )
    async def test_a_tampered_token_is_refused(self, alice, mutate: Any) -> None:
        await Req.seed(alice)
        token = await self.first_page(alice)
        with pytest.raises(QueryRefusedError) as info:
            await Req.frames(alice, sparql=Req.ALL, graphs=Build.named("a"), max_rows=1, page_token=mutate(token))
        assert (info.value.reason, info.value.message) == self.REFUSED

    async def test_a_token_of_another_user_is_refused(self, alice, bob) -> None:
        await Req.seed(alice, visibility=common_enums_pb2.INTERNAL)
        token = await self.first_page(alice)
        with pytest.raises(QueryRefusedError) as info:
            await Req.frames(bob, sparql=Req.ALL, graphs=Build.named("a"), max_rows=1, page_token=token)
        assert (info.value.reason, info.value.message) == self.REFUSED

    async def test_a_token_of_another_database_is_refused(self, alice) -> None:
        await Req.seed(alice)
        token = await self.first_page(alice)
        stranger = make(EmbeddedGraphDb(), "alice")
        await Req.seed(stranger)
        with pytest.raises(QueryRefusedError) as info:
            await Req.frames(stranger, sparql=Req.ALL, graphs=Build.named("a"), max_rows=1, page_token=token)
        assert (info.value.reason, info.value.message) == self.REFUSED

    async def test_a_token_of_another_dataset_is_refused(self, alice) -> None:
        await Req.seed(alice, "a")
        await Req.seed(alice, "b")
        token = await self.first_page(alice, "a")
        with pytest.raises(QueryRefusedError) as info:
            await Req.frames(alice, sparql=Req.ALL, graphs=Build.named("b"), max_rows=1, page_token=token)
        assert (info.value.reason, info.value.message) == self.REFUSED

    async def test_a_signed_negative_offset_is_a_refusal_not_a_value_error(self, db, alice) -> None:
        await Req.seed(alice)
        uid = next(iter(db.graphs.values())).uid
        request = graph_dto_pb2.QueryRequest(sparql=Req.ALL, graphs=Build.named("a"), max_rows=1)
        payload = json.dumps(
            {
                "u": alice.user_id,
                "o": alice.organization_id,
                "d": GraphDigests.dataset(request),
                "h": GraphDigests.query(Req.ALL, []),
                "g": [[uid, 1]],
                "n": -3,
            },
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
        mac = hmac.new(db.secret, payload, hashlib.sha256).digest()
        with pytest.raises(QueryRefusedError) as info:
            await Req.frames(
                alice,
                sparql=Req.ALL,
                graphs=Build.named("a"),
                max_rows=1,
                page_token=f"{self.encode(payload)}.{self.encode(mac)}",
            )
        assert (info.value.reason, info.value.message) == self.REFUSED

    async def test_a_frozen_past_version_needs_view(self, db, alice, mallory, logs: pytest.LogCaptureFixture) -> None:
        """The audit's exploit: VIEW_CURRENT on a public setup graph must not read a past version through a token."""
        await Req.seed(alice, "kb", Req.SETUPS, count=3)
        db.setups["setups:s1"].public = True
        token = await self.first_page(mallory, "kb", Req.SETUPS)
        await alice.apply_patch(Build.patch("kb", Req.SETUPS, ("late", "p", "1")))
        uid = next(iter(db.graphs.values())).uid
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(GraphNotFoundError) as info:
            await Req.frames(
                mallory, sparql=Req.ALL, graphs=Build.named("kb", scope=Req.SETUPS), max_rows=1, page_token=token
            )
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.GRAPH_NOT_FOUND,
            "a graph of the paged query is gone",
        )
        assert Req.lines(logs, "GRAPH-PAGE-TOKEN-HMAC") == [
            f"[VALIDATE GRAPH-PAGE-TOKEN-HMAC] past version of {uid} refused: no VIEW"
        ]

    async def test_the_owner_still_reads_the_frozen_version(self, alice) -> None:
        await Req.seed(alice, count=4)
        token = await self.first_page(alice)
        await alice.apply_patch(Build.patch("a", Req.USERS, ("late", "p", "1")))
        frames = await Req.frames(alice, sparql=Req.ALL, graphs=Build.named("a"), max_rows=10, page_token=token)
        assert (frames[0].header.graphs_read[0].past_version, frames[-1].trailer.row_count) == (True, 3)
        assert [cells[0] for cells in Req.cells(frames)] == [f"{EX}s{i}" for i in (1, 2, 3)]


@pytest.mark.regression
@pytest.mark.security
class TestIdempotencyScope:
    async def test_the_same_user_in_another_organization_is_not_a_replay(self, db) -> None:
        home, away = make(db, "alice", "acme"), make(db, "alice", "evil")
        request = Build.patch("g", Req.USERS, ("a", "p", "1"), create_if_missing=True, idempotency_key="k" * 20)
        first = await home.apply_patch(request)
        second = await away.apply_patch(request)
        assert (second.idempotent_replay, second.created) == (False, True)
        assert second.graph.graph_uid != first.graph.graph_uid
        assert sorted(r.organization_id for r in db.graphs.values()) == [
            "organizations:acme-00000000",
            "organizations:evil-00000000",
        ]

    async def test_a_caller_who_lost_access_never_gets_the_stored_result(self, db) -> None:
        alice, admin = make(db, "alice"), make(db, "root", role=common_enums_pb2.ORG_ADMIN)
        await alice.apply_patch(Build.patch("shared", Req.ORGS, ("a", "p", "1"), create_if_missing=True))
        request = Build.patch("shared", Req.ORGS, ("b", "p", "2"), idempotency_key="k" * 20)
        assert (await alice.apply_patch(request)).graph.version == 2
        await admin.set_graph_responsible(
            graph_dto_pb2.SetGraphResponsibleRequest(
                ref=Build.ref("shared", Req.ORGS), responsible_user_id="users:bob", expected_acl_version=1
            )
        )
        with pytest.raises(GraphPermissionError) as info:
            await alice.apply_patch(request)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.ROLE_DENIED,
            "editing an organization graph takes an admin role or an EDIT entry",
        )
        assert next(iter(db.graphs.values())).version == 2


@pytest.mark.regression
@pytest.mark.security
class TestImportBombs:
    @staticmethod
    def small(**limits: int) -> DefaultGraph:
        """A strategy on a fresh db with some limits.

        Args:
            **limits: ``GraphLimits`` fields.

        Returns:
            The strategy.
        """
        return make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(**limits))

    @staticmethod
    def header(**kw: Any) -> graph_dto_pb2.ImportHeader:
        """An N-Triples MERGE import of ``g``, created when missing.

        Args:
            **kw: More header fields.

        Returns:
            The header.
        """
        return graph_dto_pb2.ImportHeader(
            ref=Build.ref("g"),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            **kw,
        )

    async def test_a_gzip_bomb_is_stopped_at_the_limit_without_inflating_the_rest(
        self, logs: pytest.LogCaptureFixture
    ) -> None:
        bomb = gzip.compress(f"<{EX}a> <{EX}p> <{EX}b> .\n".encode() + b" " * 50_000_000)
        assert len(bomb) < 100_000
        g = self.small(max_import_bytes=1_000_000)
        tracemalloc.start()
        try:
            with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
                await g.import_graph(self.header(compression=graph_enums_pb2.GZIP), [bomb])
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            "An import holds at most 1000000 bytes",
            [],
        )
        assert Req.lines(logs, "GRAPH-IMPORT-INFLATE-CAP") == [
            "[VALIDATE GRAPH-IMPORT-INFLATE-CAP] gzip import refused past 1000000 inflated bytes"
        ]
        assert peak < 20_000_000
        assert g.db.graphs == {}

    async def test_a_gzip_inflating_to_exactly_the_limit_imports_and_one_byte_less_is_refused(self) -> None:
        doc = "".join(f"<{EX}s{i}> <{EX}p> <{EX}o> .\n" for i in range(100)).encode()
        at_limit = self.small(max_import_bytes=len(doc))
        result = await at_limit.import_graph(self.header(compression=graph_enums_pb2.GZIP), [gzip.compress(doc)])
        assert result.triples_added == 100
        under = self.small(max_import_bytes=len(doc) - 1)
        with pytest.raises(QuotaExceededError) as info:
            await under.import_graph(self.header(compression=graph_enums_pb2.GZIP), [gzip.compress(doc)])
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            f"An import holds at most {len(doc) - 1} bytes",
        )

    async def test_chunks_are_counted_as_they_arrive(self) -> None:
        pulled: list[int] = []

        async def endless() -> AsyncIterator[bytes]:  # ruff: ignore[unused-async]
            while True:
                pulled.append(len(pulled))
                yield b"x" * 100_000

        g = self.small(max_import_bytes=250_000)
        with pytest.raises(QuotaExceededError) as info:
            await g.import_graph(self.header(), endless())
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            "An import holds at most 250000 bytes",
        )
        assert pulled == [0, 1, 2]

    async def test_concatenated_members_and_zero_padding(self) -> None:
        one, two = f"<{EX}a> <{EX}p> <{EX}1> .\n".encode(), f"<{EX}a> <{EX}p> <{EX}2> .\n".encode()
        blob = gzip.compress(one) + gzip.compress(two) + b"\x00\x00\x00\x00"
        result = await self.small().import_graph(self.header(compression=graph_enums_pb2.GZIP), [blob[:30], blob[30:]])
        assert (result.triples_added, result.graph.triple_count) == (2, 2)

    @pytest.mark.parametrize(
        ("damage", "message"),
        [
            (operator.itemgetter(slice(-5)), "bad gzip stream: truncated"),
            (lambda b: b + b"garbage", "bad gzip stream: trailing data"),
            (
                lambda _: b"not gzip at all",
                "bad gzip stream: Error -3 while decompressing data: incorrect header check",
            ),
        ],
        ids=["truncated", "trailing", "not-gzip"],
    )
    async def test_bad_gzip_is_a_parse_refusal(self, damage: Any, message: str) -> None:
        blob = gzip.compress(f"<{EX}a> <{EX}p> <{EX}1> .\n".encode())
        g = self.small()
        with pytest.raises(RdfDocumentError) as info:
            await g.import_graph(self.header(compression=graph_enums_pb2.GZIP), [damage(blob)])
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.RDF_PARSE, message)
        assert g.db.graphs == {}


@pytest.mark.regression
@pytest.mark.security
class TestParameterNames:
    @staticmethod
    def request(name: str, sparql: str) -> graph_dto_pb2.RegisterQueriesRequest:
        """A named query with one IRI parameter.

        Args:
            name: The parameter name.
            sparql: The query.

        Returns:
            The request.
        """
        return graph_dto_pb2.RegisterQueriesRequest(
            queries=[
                graph_messages_pb2.NamedQuery(
                    query_id="q",
                    sparql=sparql,
                    parameters=[graph_messages_pb2.QueryParameter(name=name, kind=graph_enums_pb2.PARAMETER_IRI)],
                )
            ]
        )

    def test_a_name_is_searched_literally_not_as_a_pattern(self, alice) -> None:
        """Past the request validation (called under the lock): ``a.*`` as a pattern would match ``?abc``."""
        with pytest.raises(QueryRefusedError) as info:
            alice._register_queries(self.request("a.*", "SELECT ?abc WHERE { ?abc ?p ?o }"))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_PARAMETER_INVALID,
            "q: the parameter a.* is not a variable its WHERE reads",
        )

    def test_a_catastrophic_pattern_as_a_name_returns_at_once(self, alice) -> None:
        """``(a+)+$`` run as a pattern over ``$aaa…!`` backtracks for minutes; the class timeout bounds the test."""
        sparql = "SELECT ?x WHERE { ?x ?p ?o } # $" + "a" * 40 + "!"
        with pytest.raises(QueryRefusedError) as info:
            alice._register_queries(self.request("(a+)+$", sparql))
        assert info.value.message == "q: the parameter (a+)+$ is not a variable its WHERE reads"

    async def test_the_request_validation_refuses_the_name(self, db, alice) -> None:
        with pytest.raises(
            GraphInvalidRequestError,
            match=r"^invalid RegisterQueriesRequest: queries\.parameters\.name: does not match regex pattern "
            r"`\^\[A-Za-z_\]\[A-Za-z0-9_\]\*\$`$",
        ):
            await alice.register_queries(self.request("a.*", "SELECT ?x WHERE { ?x ?p ?o }"))
        assert db.query_sets == {}


@pytest.mark.regression
@pytest.mark.security
class TestEngineErrors:
    @pytest.mark.parametrize(
        ("error", "reason", "message"),
        [
            (
                OSError("disk /var/lib/secret"),
                graph_enums_pb2.QUERY_REJECTED,
                "the engine failed to evaluate the query",
            ),
            (ValueError("/var/lib/secret"), graph_enums_pb2.QUERY_REJECTED, "the engine failed to evaluate the query"),
            (
                RuntimeError("bad binding"),
                graph_enums_pb2.QUERY_PARAMETER_INVALID,
                "bad binding",
            ),
        ],
    )
    async def test_an_engine_failure_while_reading_rows_is_a_refusal_without_its_detail(
        self, error: Exception, reason: int, message: str
    ) -> None:
        g = BrokenRows(EmbeddedGraphDb(), error)
        await Req.seed(g)
        with pytest.raises(QueryRefusedError) as info:
            await Req.frames(g, sparql=Req.ALL, graphs=Build.named("a"))
        assert (info.value.reason, info.value.message) == (reason, message)
        assert (g.db.running, g.db.places) == (0, {})

    async def test_an_unexpected_failure_is_internal_and_logged(
        self, db, alice, logs: pytest.LogCaptureFixture
    ) -> None:
        def boom() -> None:
            raise ZeroDivisionError

        with pytest.raises(GraphTransportError) as info:
            await alice._offload(boom)
        assert (info.value.code, info.value.retryable, str(info.value)) == (
            "INTERNAL",
            False,
            "INTERNAL: the local graph engine failed",
        )
        assert type(info.value.__cause__) is ZeroDivisionError
        assert [r.getMessage() for r in logs.records if r.levelno == logging.ERROR] == ["[embedded graph] boom failed"]
        assert db.lock.acquire(blocking=False)
        db.lock.release()

    @pytest.mark.parametrize(
        ("error", "hint"),
        [
            (ValueError("bad binding"), "g: bad binding (fail closed)"),
            (RuntimeError("engine said no"), "g: engine said no (fail closed)"),
            (SyntaxError("not a query"), "g: not a query (fail closed)"),
            (GraphServiceError.of(graph_enums_pb2.QUERY_REJECTED, "too costly"), "g: too costly (fail closed)"),
            (ValueError("x" * 2000), "g: " + "x" * 1021 + "…"),
        ],
    )
    def test_a_gate_error_carries_its_cause_and_the_gate_id(
        self, error: Exception, hint: str, logs: pytest.LogCaptureFixture
    ) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="g", sparql="SELECT ?s WHERE { ?s ?p ?o }", pass_when=graph_enums_pb2.EMPTY
        )
        with logs.at_level(logging.INFO, logger="digitalkin"):
            report = EmbeddedGates.evaluate(
                [gate], graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", [], None, None, store=FailingStore(error)
            )
        assert [(v.status, list(v.hints), v.over_budget) for v in report.verdicts] == [
            (graph_enums_pb2.GATE_ERROR, [hint], False)
        ]
        assert [r.getMessage() for r in logs.records if "GRAPH-GATE-ERROR-CAUSE" in r.getMessage()] == [
            f"[VALIDATE GRAPH-GATE-ERROR-CAUSE] {hint}"
        ]

    def test_the_engine_error_text_stays_out_of_the_gate_hints(self) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="g", sparql="SELECT ?s WHERE { ?s ?p ?o }", pass_when=graph_enums_pb2.EMPTY
        )
        report = EmbeddedGates.evaluate(
            [gate], graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", [], None, None, store=CorruptStore()
        )
        assert [(v.status, list(v.hints)) for v in report.verdicts] == [
            (graph_enums_pb2.GATE_ERROR, ["g: gate evaluation failed (fail closed)"])
        ]
        assert report.passed is False

    async def test_the_deadline_reads_the_injected_clock_and_no_frame_leaves_first(
        self, logs: pytest.LogCaptureFixture
    ) -> None:
        ticks = iter(range(0, 10_000, 100))
        g = make(EmbeddedGraphDb(clock=lambda: float(next(ticks))))
        await Req.seed(g)
        yielded: list[Any] = []
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            yielded.extend([
                f async for f in g.query(graph_dto_pb2.QueryRequest(sparql=Req.ALL, graphs=Build.named("a")))
            ])
        assert (info.value.reason, yielded) == (graph_enums_pb2.QUERY_TIMEOUT, [])
        assert Req.lines(logs, "GRAPH-QUERY-DEADLINE") == [
            "[VALIDATE GRAPH-QUERY-DEADLINE] query stopped at its deadline after 0 rows"
        ]


@pytest.mark.regression
class TestUnsupportedIsTyped:
    @pytest.mark.parametrize(
        ("header", "message"),
        [
            (
                {"file_id": "files:x", "mode": graph_enums_pb2.MERGE, "format": graph_enums_pb2.N_TRIPLES},
                "DefaultGraph has no Filesystem: send the document as chunks",
            ),
            (
                {
                    "mode": graph_enums_pb2.MERGE,
                    "format": graph_enums_pb2.N_TRIPLES,
                    "compression": graph_enums_pb2.ZSTD,
                },
                "zstd is not available locally",
            ),
        ],
    )
    async def test_an_import_the_local_engine_cannot_do_is_typed(
        self, alice, logs: pytest.LogCaptureFixture, header: dict[str, Any], message: str
    ) -> None:
        await Req.seed(alice)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(GraphUnsupportedError) as info:
            await alice.import_graph(graph_dto_pb2.ImportHeader(ref=Build.ref("a"), **header), [b""])
        assert (isinstance(info.value, NotImplementedError), str(info.value)) == (True, message)
        assert Req.lines(logs, "GRAPH-UNSUPPORTED-TYPED") == [f"[VALIDATE GRAPH-UNSUPPORTED-TYPED] {message}"]

    @pytest.mark.parametrize(
        ("request_fields", "message"),
        [
            ({"destination": graph_enums_pb2.FILESYSTEM}, "DefaultGraph has no Filesystem: export to STREAM"),
            ({"compression": graph_enums_pb2.ZSTD}, "zstd is not available locally"),
        ],
    )
    async def test_an_export_the_local_engine_cannot_do_is_typed(
        self, alice, request_fields: dict[str, Any], message: str
    ) -> None:
        await Req.seed(alice)
        request = graph_dto_pb2.ExportRequest(ref=Build.ref("a"), format=graph_enums_pb2.N_TRIPLES, **request_fields)
        with pytest.raises(GraphUnsupportedError) as info:
            _ = [f async for f in alice.export_graph(request)]
        assert str(info.value) == message

    async def test_a_snapshot_to_the_filesystem_is_typed(self, alice) -> None:
        await Req.seed(alice)
        with pytest.raises(GraphUnsupportedError) as info:
            await alice.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref("a"), export_to_filesystem=True))
        assert str(info.value) == "DefaultGraph has no Filesystem"
