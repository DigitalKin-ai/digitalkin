"""The local engine's own machinery: incremental content hash, journal, caches, counters, injected clock, gate batching."""

import asyncio
import dataclasses
import gzip
import random
import time
from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.models.services.services import ServicesMode
from digitalkin.services.graph import (
    DefaultGraph,
    EmbeddedGraphDb,
    GraphInvalidRequestError,
    GraphServiceError,
    QuotaExceededError,
    VersionNotRestorableError,
)
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.testing import DefaultSchema, InstanceGenerator, LoadGraph
from digitalkin.services.graph.testing.shared import SharedFiles
from digitalkin.services.services_config import ServicesConfig

USERS = graph_enums_pb2.USERS
XSD_INTEGER = "http://www.w3.org/2001/XMLSchema#integer"


def lit(value: str, datatype: str = "") -> graph_messages_pb2.Term:
    return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=value, datatype=datatype))


def triple(s: str, p: str, o: graph_messages_pb2.Term | str) -> graph_messages_pb2.Triple:
    subject = graph_messages_pb2.Term(blank_node=s[2:]) if s.startswith("_:") else graph_messages_pb2.Term(iri=EX + s)
    obj = o if isinstance(o, graph_messages_pb2.Term) else graph_messages_pb2.Term(iri=EX + o)
    return graph_messages_pb2.Triple(subject=subject, predicate=graph_messages_pb2.Term(iri=EX + p), object=obj)


def patch(graph_id: str, adds: list[Any], removes: list[Any] = (), **kw: Any) -> graph_dto_pb2.ApplyPatchRequest:  # type: ignore[assignment]
    ops = [graph_messages_pb2.PatchOperation(remove=t) for t in removes] + [
        graph_messages_pb2.PatchOperation(add=t) for t in adds
    ]
    if kw.get("create_if_missing"):
        kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
    return graph_dto_pb2.ApplyPatchRequest(
        ref=Build.ref(graph_id), patch=graph_messages_pb2.PatchBody(operations=ops), **kw
    )


class Stored:
    """The triples the store holds for a graph: the oracle of the digest (the store normalizes numeric lexical forms)."""

    @staticmethod
    def triples(db: EmbeddedGraphDb) -> set[ox.Triple]:
        rec = next(iter(db.graphs.values()))
        return {q.triple for q in db.store.quads_for_pattern(None, None, None, ox.NamedNode(rec.iri))}

    @classmethod
    def digest(cls, db: EmbeddedGraphDb) -> str:
        return GraphCanonicalizer.digest(cls.triples(db))


class TestContentHash:
    async def test_equals_the_canonical_digest_over_a_random_history(self, db, alice) -> None:
        rng = random.Random(11)
        live: list[graph_messages_pb2.Triple] = []
        for step in range(40):
            adds = []
            for _ in range(rng.randint(1, 4)):
                kind = rng.choice(["iri", "iri", "int", "int-alias", "bnode", "lang"])
                s = f"s{rng.randint(0, 6)}"
                if kind == "iri":
                    adds.append(triple(s, "p", f"o{rng.randint(0, 6)}"))
                elif kind == "int":
                    adds.append(triple(s, "n", lit(str(rng.randint(0, 3)), XSD_INTEGER)))
                elif kind == "int-alias":  # "01" and "1" share a canonical line
                    adds.append(triple(s, "n", lit("0" + str(rng.randint(0, 3)), XSD_INTEGER)))
                elif kind == "bnode":
                    adds.append(triple(f"_:b{rng.randint(0, 2)}", "q", s))
                else:
                    adds.append(
                        triple(
                            s,
                            "label",
                            graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="x", language="EN")),
                        )
                    )
            removes = rng.sample(live, k=min(len(live), rng.randint(0, 2))) if step % 3 == 0 else []
            result = await alice.apply_patch(patch("g", adds, removes, create_if_missing=step == 0))
            live = [GraphTerms.triple_from_ox(t) for t in Stored.triples(db)]
            if result.HasField("version"):
                assert result.version.content_sha256 == Stored.digest(db), f"step {step}"
            else:
                assert result.unchanged

    async def test_a_graph_with_blank_nodes_hashes_to_the_canonical_digest(self, db, alice) -> None:
        bnode, plain = triple("_:x", "q", "a"), triple("a", "p", "b")
        first = await alice.apply_patch(patch("g", [plain, bnode], create_if_missing=True))
        assert first.version.content_sha256 == Stored.digest(db)
        done = await alice.apply_patch(patch("g", [], [bnode]))
        assert done.version.content_sha256 == Stored.digest(db)

    async def test_a_big_graph_is_hashed_when_a_caller_asks_not_when_it_is_written(self, db, alice) -> None:
        small = await alice.apply_patch(
            patch("g", [triple(f"s{i}", "p", f"o{i}") for i in range(600)], create_if_missing=True)
        )
        assert small.version.content_sha256  # a small graph carries its hash from the write
        written = await alice.apply_patch(patch("g", [triple(f"t{i}", "p", f"o{i}") for i in range(600)]))
        assert not written.version.HasField("content_sha256")
        request = graph_dto_pb2.ListVersionsRequest(ref=Build.ref())
        head = (await alice.list_versions(request)).versions[0]
        assert head.content_sha256 == Stored.digest(db)
        rec = next(iter(db.graphs.values()))
        assert rec.journal[-1].info.content_sha256 == head.content_sha256  # kept on the version: hashed once
        later = await alice.apply_patch(patch("g", [triple("z", "p", "z")]))
        assert not later.version.HasField("content_sha256")
        assert (await alice.list_versions(request)).versions[0].content_sha256 == Stored.digest(db)
        assert (await alice.list_versions(request)).versions[1].content_sha256 == head.content_sha256

    async def test_an_empty_graph_hashes_the_empty_string(self, alice) -> None:
        created = await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN)
        )
        page = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))
        assert created.graph.version == 1
        assert page.versions[0].content_sha256 == GraphCanonicalizer.digest([])

    async def test_dropping_and_recreating_starts_a_fresh_index(self, alice) -> None:
        await alice.apply_patch(patch("g", [triple("a", "p", "b")], create_if_missing=True))
        await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1))
        fresh = await alice.apply_patch(patch("g", [triple("c", "p", "d")], create_if_missing=True))
        assert fresh.version.content_sha256 == GraphCanonicalizer.digest([
            GraphTerms.triple_to_ox(triple("c", "p", "d"))
        ])


class TestJournal:
    async def _history(self, g: DefaultGraph, versions: int) -> list[set[ox.Triple]]:
        """One triple per version, every third version also removes the previous one; returns the state at each."""
        states: list[set[ox.Triple]] = [set()]
        for i in range(versions):
            adds = [triple(f"s{i}", "p", f"o{i}")]
            removes = [triple(f"s{i - 1}", "p", f"o{i - 1}")] if i and i % 3 == 0 else []
            await g.apply_patch(patch("g", adds, removes, create_if_missing=i == 0))
            state = set(states[-1]) - {GraphTerms.triple_to_ox(t) for t in removes}
            states.append(state | {GraphTerms.triple_to_ox(t) for t in adds})
        return states

    async def _rows_at(self, g: DefaultGraph, version: int) -> set[str]:
        dg = graph_messages_pb2.DatasetGraph(ref=Build.ref(), at_version=version)
        request = graph_dto_pb2.QueryRequest(
            sparql="SELECT ?s WHERE { ?s ?p ?o }", graphs=graph_dto_pb2.DatasetGraphs(graphs=[dg])
        )
        return {
            r.values[0].iri
            async for f in g.query(request)
            if f.WhichOneof("frame") == "solutions"
            for r in f.solutions.rows
        }

    async def test_every_past_version_is_rebuilt_exactly(self, alice) -> None:
        states = await self._history(alice, 12)
        for version in range(1, 13):
            assert await self._rows_at(alice, version) == {t.subject.value for t in states[version]}

    async def test_diff_composes_the_journal(self, alice) -> None:
        states = await self._history(alice, 10)
        for a, b in ((1, 10), (2, 7), (4, 5), (0, 10), (0, 1)):
            frames = [
                f
                async for f in alice.diff_versions(
                    graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=a, to_version=b)
                )
            ]
            added = {t.subject.iri for f in frames if f.WhichOneof("frame") == "page" for t in f.page.added}
            removed = {t.subject.iri for f in frames if f.WhichOneof("frame") == "page" for t in f.page.removed}
            assert added == {t.subject.value for t in states[b] - states[a]}
            assert removed == {t.subject.value for t in states[a] - states[b]}
            assert frames[-1].trailer.added_count == len(added)

    async def test_past_versions_leave_no_copy_of_the_graph_behind(self, db, alice) -> None:
        await self._history(alice, 12)
        rec = next(iter(db.graphs.values()))
        for version in range(1, 12):
            await self._rows_at(alice, version)
        assert len(db.store) == rec.triple_count  # nothing but the head of the graph lives in the store
        assert {f.name for f in dataclasses.fields(db)}.isdisjoint({"states", "stores"})
        assert not any(isinstance(v, ox.Store) for v in vars(db).values() if v is not db.store)

    async def test_a_version_older_than_the_window_is_gone_and_its_delta_dropped(self, db) -> None:
        g = make(
            db, limits=graph_messages_pb2.GraphLimits(versions_retained=3, max_graphs_per_scope=9, max_dataset_graphs=5)
        )
        states = await self._history(g, 10)
        rec = next(iter(db.graphs.values()))
        assert [e.kept for e in rec.journal] == [False] * 7 + [True] * 3
        assert all(not e.added and not e.removed for e in rec.journal[:7])
        page = await g.list_versions(
            graph_dto_pb2.ListVersionsRequest(ref=Build.ref(), pagination=pagination_pb2.PaginationRequest(limit=50))
        )
        assert len(page.versions) == 10  # the history of infos stays, the deltas go
        assert page.oldest_restorable_version == 8
        assert await self._rows_at(g, 8) == {t.subject.value for t in states[8]}
        with pytest.raises(GraphServiceError) as info:
            await self._rows_at(g, 7)
        assert info.value.reason == graph_enums_pb2.VERSION_NOT_RESTORABLE
        frames = [
            f
            async for f in g.diff_versions(
                graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=0, to_version=10)
            )
        ]
        assert frames[-1].trailer.added_count == len(states[10])
        with pytest.raises(VersionNotRestorableError):
            _ = [
                f
                async for f in g.diff_versions(
                    graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=5, to_version=10)
                )
            ]

    async def test_a_rebuild_over_the_triple_cap_is_refused(self, db) -> None:
        g = make(
            db,
            limits=graph_messages_pb2.GraphLimits(
                max_at_version_triples=2, max_graphs_per_scope=9, max_dataset_graphs=5
            ),
        )
        await self._history(g, 5)
        with pytest.raises(GraphServiceError) as info:
            await self._rows_at(g, 2)
        assert info.value.reason == graph_enums_pb2.AT_VERSION_TOO_LARGE

    async def test_restore_goes_back_through_the_journal(self, alice) -> None:
        states = await self._history(alice, 6)
        await alice.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=2, expected_version=6)
        )
        assert await self._rows_at(alice, 7) == {t.subject.value for t in states[2]}


class TestCountersAndCaches:
    async def test_stats_are_computed_once_per_version(self, alice) -> None:
        await alice.apply_patch(patch("g", [triple("a", "p", "b")], create_if_missing=True))
        request = graph_dto_pb2.GetGraphRequest(ref=Build.ref(), include_stats=True)
        first = await alice.get_graph(request)
        again = await alice.get_graph(request)
        assert first.graph.stats.computed_at == again.graph.stats.computed_at
        await alice.apply_patch(patch("g", [triple("c", "q", "d")]))
        later = await alice.get_graph(request)
        assert {t.iri for t in later.graph.stats.top_predicates} == {EX + "p", EX + "q"}

    async def test_the_graph_count_quota_follows_drops(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_graphs_per_scope=2, max_dataset_graphs=5))
        for name in ("a", "b"):
            await g.create_graph(
                graph_dto_pb2.CreateGraphRequest(ref=Build.ref(name), schema_mode=graph_enums_pb2.OPEN)
            )
        with pytest.raises(QuotaExceededError):
            await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("c"), schema_mode=graph_enums_pb2.OPEN))
        await g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("a"), expected_version=1))
        await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("c"), schema_mode=graph_enums_pb2.OPEN))

    async def test_the_organization_triple_quota_follows_writes_and_drops(self, db) -> None:
        g = make(
            db,
            limits=graph_messages_pb2.GraphLimits(
                max_triples_per_organization=3, max_graphs_per_scope=9, max_dataset_graphs=5
            ),
        )
        await g.apply_patch(patch("a", [triple("s1", "p", "o"), triple("s2", "p", "o")], create_if_missing=True))
        with pytest.raises(QuotaExceededError):
            await g.apply_patch(patch("b", [triple("s1", "p", "o"), triple("s2", "p", "o")], create_if_missing=True))
        await g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("a"), expected_version=1))
        await g.apply_patch(patch("b", [triple("s1", "p", "o"), triple("s2", "p", "o")], create_if_missing=True))
        assert db.org_triples[g.organization_id] == 2

    async def test_no_process_wide_state(self) -> None:
        assert "_shared_db" not in vars(DefaultGraph)
        assert not hasattr(DefaultGraph, "reset_shared")
        one, two = DefaultGraph("m", "s", "sv"), DefaultGraph("m", "s", "sv")
        assert one.db is not two.db

    def test_a_config_builds_one_database_for_every_graph_it_serves(self) -> None:
        config = ServicesConfig(mode=ServicesMode.LOCAL)
        a = config.init_strategy("graph", "m1", "setups:s", "setup_versions:v")
        b = config.init_strategy("graph", "m2", "setups:s", "setup_versions:v")
        assert a.db is b.db
        assert (
            ServicesConfig(mode=ServicesMode.LOCAL).init_strategy("graph", "m1", "setups:s", "setup_versions:v").db
            is not a.db
        )

    def test_a_database_given_by_the_module_wins(self) -> None:
        mine = EmbeddedGraphDb()
        config = ServicesConfig(services_config_params={"graph": {"db": mine}}, mode=ServicesMode.LOCAL)
        assert config.init_strategy("graph", "m", "setups:s", "setup_versions:v").db is mine

    def test_remote_mode_gets_no_local_database(self) -> None:
        assert "db" not in ServicesConfig(mode=ServicesMode.REMOTE).get_strategy_config("graph")


class TestInjectedClock:
    GATE = graph_messages_pb2.GateDefinition(
        gate_id="BUDGETED",
        sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <urn:never> ?o } }",
        pass_when=graph_enums_pb2.EMPTY,
        budget_ms=5,
    )

    async def _write(self, g: DefaultGraph) -> Any:
        request = patch("g", [triple("a", "p", "b")], create_if_missing=True)
        request.call_gates.append(self.GATE)
        return await g.apply_patch(request)

    async def test_a_frozen_clock_never_goes_over_budget(self) -> None:
        g = make(EmbeddedGraphDb(clock=lambda: 42.0))
        result = await self._write(g)
        verdict = result.gate_report.verdicts[0]
        assert (verdict.status, verdict.over_budget, verdict.elapsed_ms) == (graph_enums_pb2.PASS, False, 0.0)

    async def test_a_slow_clock_goes_over_budget_on_any_machine(self) -> None:
        ticks = iter(range(10_000))  # one second per read
        g = make(EmbeddedGraphDb(clock=lambda: float(next(ticks))))
        with pytest.raises(GraphServiceError) as info:
            await self._write(g)
        verdict = info.value.gate_report.verdicts[0]
        assert (verdict.status, verdict.over_budget) == (graph_enums_pb2.GATE_ERROR, True)
        assert verdict.elapsed_ms == 1000.0


class TestLocalGatesBatching:
    LOCAL = graph_messages_pb2.GateDefinition(
        gate_id="NEGATIVE",
        sparql="SELECT ?focus WHERE { GRAPH {{data}} { ?focus <urn:p> ?v . FILTER(?v < 0) } }",
        pass_when=graph_enums_pb2.EMPTY,
    )

    @staticmethod
    def content(count: int) -> list[ox.Triple]:
        return [
            ox.Triple(
                ox.NamedNode(f"urn:n:{i}"),
                ox.NamedNode("urn:p"),
                ox.Literal(str(-1 if i % 4 == 0 else 1), datatype=ox.NamedNode(XSD_INTEGER)),
            )
            for i in range(count)
        ]

    def run(self, touched: set[Any]) -> tuple[int, list[str]]:
        report = EmbeddedGates.evaluate(
            [self.LOCAL], graph_enums_pb2.STAGE_EDIT, "g", "urn:dk:graph:g", self.content(300), touched, None
        )
        verdict = report.verdicts[0]
        return verdict.row_count, sorted(r["focus"] for r in verdict.rows)

    @pytest.mark.parametrize("touched_count", [10, 100, 300])
    def test_one_unbound_run_gives_the_rows_of_the_per_node_runs(self, monkeypatch, touched_count: int) -> None:
        touched = {ox.NamedNode(f"urn:n:{i}") for i in range(touched_count)}
        monkeypatch.setattr(EmbeddedGates, "LOCAL_BATCH", 10**9)  # one query per touched node
        per_node = self.run(touched)
        monkeypatch.setattr(EmbeddedGates, "LOCAL_BATCH", 0)  # one query, rows kept for the touched nodes
        batched = self.run(touched)
        violators = {f"<urn:n:{i}>" for i in range(touched_count) if i % 4 == 0}
        assert batched[0] == per_node[0] == len(violators)
        assert set(batched[1]) <= violators  # a sample of at most 20 rows: which ones depends on the walk order
        assert set(per_node[1]) <= violators

    def test_untouched_violations_are_not_reported(self, monkeypatch) -> None:
        monkeypatch.setattr(EmbeddedGates, "LOCAL_BATCH", 0)
        assert self.run({ox.NamedNode("urn:n:1")})[0] == 0


class TestLoadGraphThroughTheGates:
    @pytest.mark.timeout(120)
    async def test_the_repos_10k_node_graph_imports_under_the_default_schema_gates(self) -> None:
        """Budgets kept: it took 27 s and was refused (33 gates over budget) when LOCAL gates ran once per node."""
        rules = DefaultSchema.rules()
        triples = LoadGraph.build(InstanceGenerator(rules).instances(), 10_000, SharedFiles.SEED)
        g = make(EmbeddedGraphDb())
        sha = (await g.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=rules.gates))).gate_set_sha256
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref("load"),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            compression=graph_enums_pb2.GZIP,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            gate_set_sha256=sha,
        )
        data = gzip.compress(LoadGraph.ntriples(triples).encode())
        started = time.perf_counter()
        result = await g.import_graph(header, [data])
        elapsed = time.perf_counter() - started
        assert result.gate_report.passed
        assert all(v.status == graph_enums_pb2.PASS and not v.over_budget for v in result.gate_report.verdicts)
        assert result.triples_added == len(triples)
        assert not result.version.HasField("content_sha256")  # a write of that size does not pay for the hash
        listed = await g.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref("load")))
        assert listed.versions[0].content_sha256 == LoadGraph.digest(triples)
        assert elapsed < 20, f"import with gates took {elapsed:.1f}s"

    async def test_a_gated_patch_does_not_stall_the_event_loop(self) -> None:
        rules = DefaultSchema.rules()
        triples = LoadGraph.build(InstanceGenerator(rules).instances(), 1500, SharedFiles.SEED)
        g = make(EmbeddedGraphDb())
        sha = (await g.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=rules.gates))).gate_set_sha256
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref("load"),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            gate_set_sha256=sha,
        )
        ticks = 0
        stop = False

        async def ticker() -> None:
            nonlocal ticks
            while not stop:
                await asyncio.sleep(0.002)
                ticks += 1

        task = asyncio.create_task(ticker())
        await g.import_graph(header, [LoadGraph.ntriples(triples).encode()])
        stop = True
        await task
        assert ticks >= 5  # the loop kept running while the import was checked in a worker thread


class TestRequestsAreValidatedLikeTheServer:
    async def test_the_callers_request_is_never_modified(self, alice) -> None:
        request = patch("g", [triple("a", "p", "b")], create_if_missing=True)
        before = request.SerializeToString()
        await alice.apply_patch(request)
        assert request.SerializeToString() == before
        assert not request.idempotency_key

    @pytest.mark.parametrize("graph_id", ["a/b", "", "x" * 300])
    async def test_a_graph_id_the_server_refuses_is_refused_here(self, alice, graph_id: str) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await alice.create_graph(
                graph_dto_pb2.CreateGraphRequest(ref=Build.ref(graph_id), schema_mode=graph_enums_pb2.OPEN)
            )

    async def test_create_if_missing_needs_a_schema_mode(self, alice) -> None:
        request = patch("g", [triple("a", "p", "b")])
        request.create_if_missing = True
        with pytest.raises(GraphInvalidRequestError):
            await alice.apply_patch(request)

    async def test_max_rows_zero_is_refused(self, alice) -> None:
        await alice.apply_patch(patch("g", [triple("a", "p", "b")], create_if_missing=True))
        dg = graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref())])
        with pytest.raises(GraphInvalidRequestError):
            _ = [
                f
                async for f in alice.query(
                    graph_dto_pb2.QueryRequest(sparql="SELECT * WHERE { ?s ?p ?o }", graphs=dg, max_rows=0)
                )
            ]

    def test_a_term_the_engine_cannot_hold_is_a_typed_refusal(self) -> None:
        for term in (
            graph_messages_pb2.Term(blank_node="bad label"),
            graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="x", language="!!")),
            graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical="x", datatype="not an iri")),
            graph_messages_pb2.Term(),
        ):
            with pytest.raises((GraphInvalidRequestError, GraphServiceError)):
                GraphTerms.to_ox(term)

    async def test_rdf_star_in_an_import_is_refused(self, alice) -> None:
        doc = b"<< <http://e/a> <http://e/p> <http://e/b> >> <http://e/q> <http://e/c> .\n"
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )
        with pytest.raises((GraphInvalidRequestError, GraphServiceError)):
            await alice.import_graph(header, [doc])
