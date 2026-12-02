"""Security regressions of the local graph engine: SSRF, page tokens, idempotency scope, gzip bombs, ReDoS, deadlines."""

import base64
import contextlib
import gzip
import hashlib
import hmac
import http.server
import json
import operator
import threading
import time
from collections.abc import Iterator
from typing import Any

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

USERS = graph_enums_pb2.USERS
ORGS = graph_enums_pb2.ORGANIZATIONS
SETUPS = graph_enums_pb2.SETUP_VERSIONS
ALL = "SELECT ?s ?o WHERE { ?s ?p ?o } ORDER BY ?s ?o"


class ProbeServer:
    """A local HTTP server that records every request: the proof that an engine reached out."""

    def __init__(self) -> None:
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
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def probe() -> Iterator[ProbeServer]:
    server = ProbeServer()
    yield server
    server.close()


def named(graph_id: str, scope: int = USERS) -> graph_dto_pb2.DatasetGraphs:
    return graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref(graph_id, scope))])


async def frames(g: DefaultGraph, **kw: Any) -> list[Any]:
    return [f async for f in g.query(graph_dto_pb2.QueryRequest(**kw))]


async def seed(g: DefaultGraph, graph_id: str = "a", scope: int = USERS, count: int = 3, **kw: Any) -> None:
    await g.apply_patch(
        Build.patch(graph_id, scope, *[(f"s{i}", "p", i) for i in range(count)], create_if_missing=True, **kw)
    )


@pytest.mark.regression
class TestSsrfComment:
    r"""A SPARQL comment ends at CR as well as LF: ``# x\\rSERVICE <url>`` is a SERVICE, and the engine calls it."""

    def test_the_engine_really_reaches_out_after_a_cr(self, probe: ProbeServer) -> None:
        """The premise of the exploit, kept as a canary: pyoxigraph performs the HTTP request."""
        with contextlib.suppress(RuntimeError):  # the probe's answer is not what the engine wanted: the call happened
            list(ox.Store().query(f"SELECT * WHERE {{ # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}"))
        assert probe.hits

    @pytest.mark.parametrize("eol", ["\r", "\r\n", "\n"])
    async def test_query_refuses_service_after_a_comment(self, alice, probe: ProbeServer, eol: str) -> None:
        await seed(alice)
        sparql = f"SELECT * WHERE {{ ?s ?p ?o # x{eol}SERVICE <{probe.url}> {{ ?s ?p ?o }} }}"
        with pytest.raises(QueryRefusedError) as info:
            await frames(alice, sparql=sparql, graphs=named("a"))
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED
        assert probe.hits == []

    @pytest.mark.parametrize("eol", ["\r", "\r\n"])
    async def test_check_only_never_executes_either(self, alice, probe: ProbeServer, eol: str) -> None:
        await seed(alice)
        with pytest.raises(QueryRefusedError):
            await frames(
                alice,
                sparql=f"ASK {{ # x{eol}SERVICE <{probe.url}> {{ ?s ?p ?o }} }}",
                graphs=named("a"),
                check_only=True,
            )
        assert probe.hits == []

    async def test_keywords_inside_a_comment_are_still_ignored(self, alice) -> None:
        await seed(alice)
        fs = await frames(alice, sparql="SELECT ?s WHERE { ?s ?p ?o } # SERVICE <urn:x>\r\nLIMIT 1", graphs=named("a"))
        assert fs[-1].WhichOneof("frame") == "trailer"

    @pytest.mark.parametrize("eol", ["\r", "\r\n"])
    async def test_sparql_update_refuses_load(self, alice, probe: ProbeServer, eol: str) -> None:
        await seed(alice)
        update = f"# x{eol}LOAD <{probe.url}>"
        request = graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref("a"), patch=graph_messages_pb2.PatchBody(sparql_update=update)
        )
        with pytest.raises(QueryRefusedError):
            await alice.apply_patch(request)
        assert probe.hits == []

    async def test_call_gate_with_a_hidden_service_is_refused(self, alice, probe: ProbeServer) -> None:
        await seed(alice)
        gate = graph_messages_pb2.GateDefinition(
            gate_id="SSRF",
            sparql=f"SELECT ?s WHERE {{ ?s ?p ?o # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        request = Build.patch("a", USERS, ("x", "p", "1"))
        request.call_gates.append(gate)
        with pytest.raises(DefinitionInvalidError):
            await alice.apply_patch(request)
        with pytest.raises(DefinitionInvalidError):
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert probe.hits == []

    async def test_registered_query_with_a_hidden_service_is_refused(self, alice, probe: ProbeServer) -> None:
        query = graph_messages_pb2.NamedQuery(
            query_id="q", sparql=f"SELECT * WHERE {{ # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}"
        )
        with pytest.raises(QueryRefusedError):
            await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))
        assert probe.hits == []

    def test_a_stored_gate_is_checked_again_before_it_runs(self, probe: ProbeServer) -> None:
        """Defense in depth: a gate that reached the store unchecked still never reaches the engine."""
        gate = graph_messages_pb2.GateDefinition(
            gate_id="OLD",
            sparql=f"SELECT ?s WHERE {{ # x\rSERVICE <{probe.url}> {{ ?s ?p ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        report = EmbeddedGates.evaluate([gate], graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", [], None, None)
        assert [v.status for v in report.verdicts] == [graph_enums_pb2.GATE_ERROR]
        assert not report.passed
        assert probe.hits == []

    @pytest.mark.parametrize(
        ("sparql", "refused"),
        [
            ("SELECT * WHERE { ?s ?p ?o } # SERVICE\rLIMIT 1", False),
            ("SELECT * WHERE { # c\rSERVICE <urn:x> { ?s ?p ?o } }", True),
            ("SELECT * WHERE { ?s ?p ?o FILTER(?s < ?o)SERVICE <urn:x>{?s?p?o}FILTER(?s > ?o) }", True),
            ("SELECT * FROM <urn:x> WHERE { ?s ?p ?o }", True),
            ('SELECT * WHERE { ?s ?p "SERVICE FROM LOAD" }', False),
            ("SELECT * WHERE { ?s <urn:x/SERVICE> ?o }", False),
        ],
    )
    def test_guard_table(self, sparql: str, refused: bool) -> None:
        if refused:
            with pytest.raises(QueryRefusedError):
                EmbeddedSparql.checked_query(sparql)
        else:
            assert "\r" not in EmbeddedSparql.checked_query(sparql)

    def test_the_text_that_runs_is_the_text_that_was_guarded(self) -> None:
        assert EmbeddedSparql.checked_query("SELECT * WHERE {\r\n?s ?p ?o\r}") == "SELECT * WHERE {\n?s ?p ?o\n}"


@pytest.mark.regression
class TestPageTokens:
    async def _first_page(self, g: DefaultGraph, graph: str = "a", **kw: Any) -> str:
        fs = await frames(g, sparql=ALL, graphs=named(graph), max_rows=1, **kw)
        token = fs[-1].trailer.next_page_token
        assert token
        return token

    def _forged(self, uid: str, version: int, sparql: str = ALL) -> str:
        """The token the old code accepted: unsigned base64 JSON with sha256(sparql + bindings)."""
        body = {"g": [[uid, version]], "o": 0, "h": hashlib.sha256(sparql.encode()).hexdigest()}
        return base64.urlsafe_b64encode(json.dumps(body).encode()).decode()

    async def test_a_forged_unsigned_token_is_refused(self, db, alice, mallory) -> None:
        await seed(alice, "kb", SETUPS)
        db.setups["setups:s1"].public = True
        uid = next(iter(db.graphs.values())).uid
        ref = Build.ref("kb", SETUPS)
        request = graph_dto_pb2.QueryRequest(
            sparql=ALL,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=ref)]),
            page_token=self._forged(uid, 1),
        )
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in mallory.query(request)]
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED

    @pytest.mark.parametrize(
        "mutate",
        [
            lambda t: t[:-2] + ("AA" if t[-2:] != "AA" else "BB"),
            lambda t: "x" + t,
            lambda t: t.split(".")[0],
            lambda t: ".",
            lambda t: "",
            lambda t: "a.b.c",
        ],
    )
    async def test_a_tampered_token_is_refused(self, alice, mutate) -> None:
        await seed(alice)
        token = await self._first_page(alice)
        with pytest.raises(QueryRefusedError) as info:
            await frames(alice, sparql=ALL, graphs=named("a"), max_rows=1, page_token=mutate(token) or "garbage")
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED

    async def test_a_token_of_another_user_is_refused(self, alice, bob) -> None:
        await seed(alice, visibility=common_enums_pb2.INTERNAL)
        token = await self._first_page(alice)
        with pytest.raises(QueryRefusedError):
            await frames(bob, sparql=ALL, graphs=named("a"), max_rows=1, page_token=token)

    async def test_a_token_of_another_database_is_refused(self, alice) -> None:
        await seed(alice)
        token = await self._first_page(alice)
        stranger = make(EmbeddedGraphDb(), "alice")
        with pytest.raises(QueryRefusedError):
            await frames(stranger, sparql=ALL, graphs=named("a"), max_rows=1, page_token=token)

    async def test_a_token_of_another_dataset_is_refused(self, alice) -> None:
        await seed(alice, "a")
        await seed(alice, "b")
        token = await self._first_page(alice, "a")
        with pytest.raises(QueryRefusedError):
            await frames(alice, sparql=ALL, graphs=named("b"), max_rows=1, page_token=token)

    async def test_a_negative_offset_is_a_refusal_not_a_value_error(self, db, alice) -> None:
        await seed(alice)
        uid = next(iter(db.graphs.values())).uid
        request = graph_dto_pb2.QueryRequest(sparql=ALL, graphs=named("a"), max_rows=1)
        payload = json.dumps(
            {
                "u": alice.user_id,
                "o": alice.organization_id,
                "d": GraphDigests.dataset(request),
                "h": GraphDigests.query(ALL, []),
                "g": [[uid, 1]],
                "n": -3,
            },
            separators=(",", ":"),
            sort_keys=True,
        ).encode()
        mac = hmac.new(db.secret, payload, hashlib.sha256).digest()
        enc = lambda b: base64.urlsafe_b64encode(b).decode().rstrip("=")  # ruff: ignore[lambda-assignment]
        with pytest.raises(QueryRefusedError) as info:
            await frames(alice, sparql=ALL, graphs=named("a"), max_rows=1, page_token=f"{enc(payload)}.{enc(mac)}")
        assert info.value.reason == graph_enums_pb2.QUERY_REJECTED

    async def test_a_frozen_past_version_needs_view(self, db, alice, mallory) -> None:
        """The audit's exploit: VIEW_CURRENT on a public setup graph must not read a past version through a token."""
        await seed(alice, "kb", SETUPS, count=3)
        db.setups["setups:s1"].public = True
        ref = Build.ref("kb", SETUPS)
        dataset = graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=ref)])
        first = [f async for f in mallory.query(graph_dto_pb2.QueryRequest(sparql=ALL, graphs=dataset, max_rows=1))]
        token = first[-1].trailer.next_page_token
        assert token
        await alice.apply_patch(
            Build.patch("kb", SETUPS, ("late", "p", "1"))
        )  # the head moves on: the token is now past
        with pytest.raises(GraphNotFoundError):
            _ = [
                f
                async for f in mallory.query(
                    graph_dto_pb2.QueryRequest(sparql=ALL, graphs=dataset, max_rows=1, page_token=token)
                )
            ]

    async def test_the_owner_still_reads_the_frozen_version(self, alice) -> None:
        await seed(alice, count=4)
        token = await self._first_page(alice)
        await alice.apply_patch(Build.patch("a", USERS, ("late", "p", "1")))
        fs = await frames(alice, sparql=ALL, graphs=named("a"), max_rows=10, page_token=token)
        assert fs[0].header.graphs_read[0].past_version
        assert fs[-1].trailer.row_count == 3


@pytest.mark.regression
class TestIdempotencyScope:
    async def test_the_same_user_in_another_organization_is_not_a_replay(self, db) -> None:
        home = make(db, "alice", "acme")
        away = make(db, "alice", "evil")
        request = Build.patch("g", USERS, ("a", "p", "1"), create_if_missing=True, idempotency_key="k" * 20)
        first = await home.apply_patch(request)
        second = await away.apply_patch(request)
        assert not second.idempotent_replay
        assert second.created
        assert second.graph.graph_uid != first.graph.graph_uid
        assert len(db.graphs) == 2

    async def test_a_caller_who_lost_access_never_gets_the_stored_result(self, db) -> None:
        alice, admin = make(db, "alice"), make(db, "root", role=common_enums_pb2.ORG_ADMIN)
        await alice.apply_patch(Build.patch("shared", ORGS, ("a", "p", "1"), create_if_missing=True))
        request = Build.patch("shared", ORGS, ("b", "p", "2"), idempotency_key="k" * 20)
        assert (await alice.apply_patch(request)).graph.version == 2
        await admin.set_graph_responsible(
            graph_dto_pb2.SetGraphResponsibleRequest(
                ref=Build.ref("shared", ORGS), responsible_user_id="users:bob", expected_acl_version=1
            )
        )
        with pytest.raises(GraphPermissionError):  # alice is a plain member now: EDIT is gone, no replay
            await alice.apply_patch(request)


@pytest.mark.regression
class TestImportBombs:
    @staticmethod
    def small(**limits: int) -> DefaultGraph:
        return make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(**limits))

    @staticmethod
    def header(**kw: Any) -> graph_dto_pb2.ImportHeader:
        return graph_dto_pb2.ImportHeader(
            ref=Build.ref("g"),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            **kw,
        )

    async def test_a_gzip_bomb_is_stopped_at_the_limit(self) -> None:
        bomb = gzip.compress(f"<{EX}a> <{EX}p> <{EX}b> .\n".encode() + b" " * 50_000_000)
        assert len(bomb) < 100_000
        g = self.small(max_import_bytes=1_000_000)
        started = time.perf_counter()
        with pytest.raises(QuotaExceededError) as info:
            await g.import_graph(self.header(compression=graph_enums_pb2.GZIP), [bomb])
        assert info.value.reason == graph_enums_pb2.QUOTA_BYTES
        assert time.perf_counter() - started < 5

    async def test_chunks_are_counted_as_they_arrive(self) -> None:
        pulled = 0

        async def endless():
            nonlocal pulled
            while True:
                pulled += 1
                yield b"x" * 100_000

        g = self.small(max_import_bytes=250_000)
        with pytest.raises(QuotaExceededError):
            await g.import_graph(self.header(), endless())
        assert pulled == 3  # refused on the chunk that crossed the limit, nothing was read after it

    async def test_declared_bytes_over_the_limit_is_refused_before_reading(self) -> None:
        g = self.small(max_import_bytes=1000)
        with pytest.raises(QuotaExceededError):
            await g.import_graph(self.header(declared_bytes=10_000), [b"x"])

    async def test_a_gzip_within_the_limit_imports(self) -> None:
        doc = "".join(f"<{EX}s{i}> <{EX}p> <{EX}o> .\n" for i in range(100)).encode()
        g = self.small(max_import_bytes=len(doc))
        result = await g.import_graph(self.header(compression=graph_enums_pb2.GZIP), [gzip.compress(doc)])
        assert result.triples_added == 100

    async def test_concatenated_members_and_zero_padding(self) -> None:
        one, two = f"<{EX}a> <{EX}p> <{EX}1> .\n".encode(), f"<{EX}a> <{EX}p> <{EX}2> .\n".encode()
        blob = gzip.compress(one) + gzip.compress(two) + b"\x00\x00\x00\x00"
        result = await self.small().import_graph(self.header(compression=graph_enums_pb2.GZIP), [blob[:30], blob[30:]])
        assert result.triples_added == 2

    @pytest.mark.parametrize(
        "damage", [operator.itemgetter(slice(-5)), lambda b: b + b"garbage", lambda b: b"not gzip at all"]
    )
    async def test_bad_gzip_is_a_parse_refusal(self, damage) -> None:
        blob = gzip.compress(f"<{EX}a> <{EX}p> <{EX}1> .\n".encode())
        with pytest.raises(RdfDocumentError) as info:
            await self.small().import_graph(self.header(compression=graph_enums_pb2.GZIP), [damage(blob)])
        assert info.value.reason == graph_enums_pb2.RDF_PARSE


@pytest.mark.regression
class TestRegexOfParameterNames:
    SPARQL = "SELECT ?x WHERE { ?x ?p ?o }"

    async def test_metacharacters_are_not_a_pattern(self, alice) -> None:
        """Called under the lock, past the request validation: the name is searched literally, in linear time."""
        name = "(a+)+$"
        request = graph_dto_pb2.RegisterQueriesRequest(
            queries=[
                graph_messages_pb2.NamedQuery(
                    query_id="q",
                    sparql="SELECT ?x WHERE { ?x ?p ?o }" + "a" * 5000,
                    parameters=[graph_messages_pb2.QueryParameter(name=name, kind=graph_enums_pb2.PARAMETER_IRI)],
                )
            ]
        )
        started = time.perf_counter()
        with pytest.raises(
            QueryRefusedError
        ):  # the trailing text is not SPARQL: refused before the names are looked at
            alice._register_queries(request)
        request.queries[0].sparql = self.SPARQL
        with pytest.raises(GraphServiceError) as info:
            alice._register_queries(request)
        assert info.value.reason == graph_enums_pb2.QUERY_PARAMETER_INVALID
        assert time.perf_counter() - started < 1

    async def test_the_request_validation_refuses_the_name(self, alice) -> None:
        query = graph_messages_pb2.NamedQuery(
            query_id="q",
            sparql=self.SPARQL,
            parameters=[graph_messages_pb2.QueryParameter(name="a.*", kind=graph_enums_pb2.PARAMETER_IRI)],
        )
        with pytest.raises(GraphInvalidRequestError):
            await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))


@pytest.mark.regression
class TestDeadlineAndEngineErrors:
    async def _crowd(self, g: DefaultGraph, count: int = 600) -> None:
        await seed(g, "a", count=count)

    async def test_a_slow_query_gets_query_timeout(self, alice) -> None:
        await self._crowd(alice)
        started = time.perf_counter()
        with pytest.raises(GraphServiceError) as info:
            await frames(
                alice,
                sparql="SELECT * WHERE { ?a ?p ?b . ?c ?p ?d }",
                graphs=named("a"),
                timeout_ms=50,
                max_rows=100_000,
            )
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert time.perf_counter() - started < 3

    async def test_the_server_cap_bounds_the_requested_timeout(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_query_timeout_ms=60))
        await self._crowd(g)
        with pytest.raises(GraphServiceError) as info:
            await frames(
                g,
                sparql="SELECT * WHERE { ?a ?p ?b . ?c ?p ?d }",
                graphs=named("a"),
                timeout_ms=30_000,
                max_rows=100_000,
            )
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT

    async def test_the_deadline_reads_the_injected_clock(self) -> None:
        ticks = iter(range(0, 10_000, 100))  # every read of the clock is 100 s later
        g = make(EmbeddedGraphDb(clock=lambda: float(next(ticks))))
        await seed(g)
        yielded: list[Any] = []
        with pytest.raises(GraphServiceError) as info:
            yielded.extend([f async for f in g.query(graph_dto_pb2.QueryRequest(sparql=ALL, graphs=named("a")))])
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        assert yielded == []  # the work is done before the first frame goes out

    async def test_a_fast_query_is_not_cut(self, alice) -> None:
        await seed(alice)
        fs = await frames(alice, sparql=ALL, graphs=named("a"), timeout_ms=5000)
        assert fs[-1].trailer.row_count == 3

    @pytest.mark.parametrize(
        ("error", "reason"),
        [
            (OSError("disk /var/lib/secret"), graph_enums_pb2.QUERY_REJECTED),
            (RuntimeError("bad"), graph_enums_pb2.QUERY_PARAMETER_INVALID),
        ],
    )
    async def test_engine_errors_while_reading_rows_are_refusals(self, alice, monkeypatch, error, reason) -> None:
        await seed(alice)

        def broken(self: Any, store: Any, ds: Any, sparql: str, subst: Any) -> Any:
            def rows() -> Iterator[Any]:
                raise error
                yield  # pragma: no cover

            return rows()

        monkeypatch.setattr(DefaultGraph, "_execute", broken)
        with pytest.raises(GraphServiceError) as info:
            await frames(alice, sparql=ALL, graphs=named("a"))
        assert info.value.reason == reason
        assert "secret" not in info.value.message

    async def test_an_unexpected_failure_is_a_typed_transport_error(self, alice, monkeypatch) -> None:
        def boom(self: Any, request: Any) -> Any:
            raise ZeroDivisionError

        monkeypatch.setattr(DefaultGraph, "_get_graph", boom)
        with pytest.raises(GraphTransportError) as info:
            await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Build.ref()))
        assert info.value.code == "INTERNAL"

    def test_the_engine_error_text_stays_out_of_the_gate_hints(self, monkeypatch) -> None:
        def boom(*args: Any, **kwargs: Any) -> None:
            msg = "/var/lib/oxigraph/secret.db is corrupt"
            raise OSError(msg)

        monkeypatch.setattr(EmbeddedGates, "_query", classmethod(boom))
        gate = graph_messages_pb2.GateDefinition(
            gate_id="g", sparql="SELECT ?s WHERE { ?s ?p ?o }", pass_when=graph_enums_pb2.EMPTY
        )
        report = EmbeddedGates.evaluate([gate], graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", [], None, None)
        verdict = report.verdicts[0]
        assert verdict.status == graph_enums_pb2.GATE_ERROR
        assert list(verdict.hints) == ["gate evaluation failed"]


@pytest.mark.regression
class TestUnsupportedIsTyped:
    async def test_filesystem_and_zstd_are_graph_unsupported_errors(self, alice) -> None:
        await seed(alice)
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref("a"), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.N_TRIPLES
        )
        with pytest.raises(GraphUnsupportedError):
            await alice.import_graph(
                graph_dto_pb2.ImportHeader(file_id="files:x", ref=header.ref, mode=header.mode, format=header.format),
                [],
            )
        zstd = graph_dto_pb2.ImportHeader(
            ref=Build.ref("a"),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            compression=graph_enums_pb2.ZSTD,
        )
        with pytest.raises(NotImplementedError):  # GraphUnsupportedError is a NotImplementedError too
            await alice.import_graph(zstd, [b""])
        for kw in ({"destination": graph_enums_pb2.FILESYSTEM}, {"compression": graph_enums_pb2.ZSTD}):
            with pytest.raises(GraphUnsupportedError):
                _ = [
                    f
                    async for f in alice.export_graph(
                        graph_dto_pb2.ExportRequest(ref=Build.ref("a"), format=graph_enums_pb2.N_TRIPLES, **kw)
                    )
                ]
        with pytest.raises(GraphUnsupportedError):
            await alice.snapshot(graph_dto_pb2.SnapshotRequest(ref=Build.ref("a"), export_to_filesystem=True))
