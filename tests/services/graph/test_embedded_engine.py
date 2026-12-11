"""The local engine's own machinery: incremental content hash, journal, caches, counters, injected clock, gate batching."""

import asyncio
import dataclasses
import gzip
import logging
import random
import threading
import time
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.models.services.services import ServicesMode
from digitalkin.services.graph import (
    DatasetTooLargeError,
    DefaultGraph,
    EmbeddedGraphDb,
    GateViolationError,
    GraphInvalidRequestError,
    QuotaExceededError,
    RdfDocumentError,
    VersionNotRestorableError,
)
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.testing import DefaultSchema, InstanceGenerator, LoadGraph
from digitalkin.services.graph.testing.shared import SharedFiles
from digitalkin.services.services_config import ServicesConfig

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(30)]


class Terms:
    """Triples with blank nodes and typed literals, and the patches that carry them."""

    USERS: ClassVar[int] = graph_enums_pb2.USERS
    XSD_INTEGER: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#integer"

    @staticmethod
    def triple(s: str, p: str, o: graph_messages_pb2.Term | str) -> graph_messages_pb2.Triple:
        """A triple; ``_:x`` subjects are blank nodes, other names are ``EX`` IRIs.

        Args:
            s: The subject.
            p: The predicate.
            o: The object term, or a name.

        Returns:
            The triple.
        """
        subject = (
            graph_messages_pb2.Term(blank_node=s[2:]) if s.startswith("_:") else graph_messages_pb2.Term(iri=EX + s)
        )
        obj = o if isinstance(o, graph_messages_pb2.Term) else graph_messages_pb2.Term(iri=EX + o)
        return graph_messages_pb2.Triple(subject=subject, predicate=graph_messages_pb2.Term(iri=EX + p), object=obj)

    @staticmethod
    def patch(
        graph_id: str,
        adds: list[graph_messages_pb2.Triple],
        removes: list[graph_messages_pb2.Triple] | None = None,
        **kw: Any,
    ) -> graph_dto_pb2.ApplyPatchRequest:
        """A patch of removes then adds.

        Args:
            graph_id: The graph.
            adds: Triples to add.
            removes: Triples to remove.
            **kw: More request fields (``create_if_missing`` sets an OPEN schema).

        Returns:
            The request.
        """
        ops = [graph_messages_pb2.PatchOperation(remove=t) for t in removes or []] + [
            graph_messages_pb2.PatchOperation(add=t) for t in adds
        ]
        if kw.get("create_if_missing"):
            kw.setdefault("schema_mode", graph_enums_pb2.OPEN)
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref(graph_id), patch=graph_messages_pb2.PatchBody(operations=ops), **kw
        )

    @staticmethod
    def stored(db: EmbeddedGraphDb) -> set[ox.Triple]:
        """The triples the store holds for the only graph (the oracle of the digest: the store normalizes literals).

        Args:
            db: The state.

        Returns:
            The triples.
        """
        rec = next(iter(db.graphs.values()))
        return {q.triple for q in db.store.quads_for_pattern(None, None, None, ox.NamedNode(rec.iri))}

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


class History:
    """A graph written one version at a time, and its readers."""

    @staticmethod
    async def write(g: DefaultGraph, versions: int) -> list[set[ox.Triple]]:
        """One triple per version, every third version also removes the previous one.

        Args:
            g: The strategy.
            versions: Versions to write.

        Returns:
            The state at each version (index 0 = empty).
        """
        states: list[set[ox.Triple]] = [set()]
        for i in range(versions):
            adds = [Terms.triple(f"s{i}", "p", f"o{i}")]
            removes = [Terms.triple(f"s{i - 1}", "p", f"o{i - 1}")] if i and i % 3 == 0 else []
            await g.apply_patch(Terms.patch("g", adds, removes, create_if_missing=i == 0))
            state = set(states[-1]) - {GraphTerms.triple_to_ox(t) for t in removes}
            states.append(state | {GraphTerms.triple_to_ox(t) for t in adds})
        return states

    @staticmethod
    async def rows_at(g: DefaultGraph, version: int) -> set[str]:
        """The subjects of ``g`` at a version.

        Args:
            g: The strategy.
            version: The version.

        Returns:
            The subject IRIs.
        """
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

    @staticmethod
    async def diff(g: DefaultGraph, start: int, end: int) -> list[graph_dto_pb2.DiffVersionsResponse]:
        """The frames of a diff.

        Args:
            g: The strategy.
            start: From version.
            end: To version.

        Returns:
            The frames.
        """
        request = graph_dto_pb2.DiffVersionsRequest(ref=Build.ref(), from_version=start, to_version=end)
        return [f async for f in g.diff_versions(request)]

    @staticmethod
    def subjects(states: set[ox.Triple]) -> set[str]:
        """The subject IRIs of a state.

        Args:
            states: The triples.

        Returns:
            The IRIs.
        """
        return {t.subject.value for t in states}


class Parked:
    """Park the first call of a wrapped engine step in its worker thread until the event loop ran."""

    def __init__(self) -> None:
        """Start with the gate closed."""
        self.entered = threading.Event()
        self.gate = threading.Event()
        self.order: list[str] = []

    def park(self) -> None:
        """Signal the entry, wait for the gate, note the release (worker thread)."""
        if not self.entered.is_set():
            self.entered.set()
            self.gate.wait(10)
            self.order.append("step resumed")

    async def loop_ran(self) -> None:
        """Wait for the parked step on the event loop, note that the loop ran, open the gate."""
        assert await asyncio.to_thread(self.entered.wait, 10)
        self.order.append("loop ran")
        self.gate.set()


@pytest.mark.unit
class TestContentHash:
    async def test_equals_the_canonical_digest_over_a_random_history(self, db, alice) -> None:
        rng = random.Random(11)  # ruff: ignore[suspicious-non-cryptographic-random-usage]
        live: list[graph_messages_pb2.Triple] = []
        for step in range(40):
            adds = []
            for _ in range(rng.randint(1, 4)):
                kind = rng.choice(["iri", "iri", "int", "int-alias", "bnode", "lang"])
                s = f"s{rng.randint(0, 6)}"
                if kind == "iri":
                    adds.append(Terms.triple(s, "p", f"o{rng.randint(0, 6)}"))
                elif kind == "int":
                    adds.append(Terms.triple(s, "n", Build.literal(str(rng.randint(0, 3)), Terms.XSD_INTEGER)))
                elif kind == "int-alias":
                    adds.append(Terms.triple(s, "n", Build.literal("0" + str(rng.randint(0, 3)), Terms.XSD_INTEGER)))
                elif kind == "bnode":
                    adds.append(Terms.triple(f"_:b{rng.randint(0, 2)}", "q", s))
                else:
                    adds.append(Terms.triple(s, "label", Build.literal("x", language="EN")))
            removes = rng.sample(live, k=min(len(live), rng.randint(0, 2))) if step % 3 == 0 else []
            result = await alice.apply_patch(Terms.patch("g", adds, removes, create_if_missing=step == 0))
            live = [GraphTerms.triple_from_ox(t) for t in Terms.stored(db)]
            assert result.unchanged is not result.HasField("version"), f"step {step}"
            if result.HasField("version"):
                assert result.version.content_sha256 == GraphCanonicalizer.digest(Terms.stored(db)), f"step {step}"

    async def test_a_graph_with_blank_nodes_hashes_to_the_canonical_digest(self, db, alice) -> None:
        bnode, plain = Terms.triple("_:x", "q", "a"), Terms.triple("a", "p", "b")
        first = await alice.apply_patch(Terms.patch("g", [plain, bnode], create_if_missing=True))
        assert first.version.content_sha256 == GraphCanonicalizer.digest(Terms.stored(db))
        by_label = await alice.apply_patch(Terms.patch("g", [], [bnode]))
        assert (by_label.unchanged, by_label.HasField("version")) == (True, False)
        update = graph_messages_pb2.PatchBody(sparql_update=f"DELETE WHERE {{ ?s <{EX}q> <{EX}a> }}")
        done = await alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=update))
        assert done.version.content_sha256 == GraphCanonicalizer.digest([GraphTerms.triple_to_ox(plain)])

    async def test_a_write_hashes_up_to_1000_triples_and_a_caller_pays_above_once(
        self, db, alice, logs: pytest.LogCaptureFixture
    ) -> None:
        request = graph_dto_pb2.ListVersionsRequest(ref=Build.ref())
        with logs.at_level(logging.INFO, logger="digitalkin"):
            at_ceiling = await alice.apply_patch(
                Terms.patch("g", [Terms.triple(f"s{i}", "p", f"o{i}") for i in range(1000)], create_if_missing=True)
            )
            assert at_ceiling.version.content_sha256 == GraphCanonicalizer.digest(Terms.stored(db))
            over = await alice.apply_patch(Terms.patch("g", [Terms.triple("t", "p", "o")]))
            assert over.version.HasField("content_sha256") is False
            head = (await alice.list_versions(request)).versions[0]
            assert (head.version, head.content_sha256) == (2, GraphCanonicalizer.digest(Terms.stored(db)))
            again = (await alice.list_versions(request)).versions[0]
            assert again.content_sha256 == head.content_sha256
        assert Terms.lines(logs, "GRAPH-CONTENT-SHA-LAZY") == [
            "[VALIDATE GRAPH-CONTENT-SHA-LAZY] content_sha256 computed for 1000 triples (ceiling 1000)",
            "[VALIDATE GRAPH-CONTENT-SHA-LAZY] content_sha256 computed for 1001 triples (ceiling 250000)",
        ]
        rec = next(iter(db.graphs.values()))
        assert rec.journal[-1].info.content_sha256 == head.content_sha256

    async def test_an_empty_graph_hashes_the_empty_string(self, alice) -> None:
        created = await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), schema_mode=graph_enums_pb2.OPEN)
        )
        page = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref()))
        assert created.graph.version == 1
        assert [(v.version, v.content_sha256) for v in page.versions] == [(1, GraphCanonicalizer.digest([]))]

    async def test_dropping_and_recreating_starts_a_fresh_index(self, alice) -> None:
        await alice.apply_patch(Terms.patch("g", [Terms.triple("a", "p", "b")], create_if_missing=True))
        await alice.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref(), expected_version=1))
        fresh = await alice.apply_patch(Terms.patch("g", [Terms.triple("c", "p", "d")], create_if_missing=True))
        assert (fresh.created, fresh.version.version) == (True, 1)
        assert fresh.version.content_sha256 == GraphCanonicalizer.digest([
            GraphTerms.triple_to_ox(Terms.triple("c", "p", "d"))
        ])


@pytest.mark.unit
class TestJournal:
    async def test_every_past_version_is_rebuilt_exactly(self, alice) -> None:
        states = await History.write(alice, 12)
        for version in range(1, 13):
            assert await History.rows_at(alice, version) == History.subjects(states[version]), version

    async def test_diff_composes_the_journal(self, alice) -> None:
        states = await History.write(alice, 10)
        for a, b in ((1, 10), (2, 7), (4, 5), (0, 10), (0, 1)):
            frames = await History.diff(alice, a, b)
            added = {t.subject.iri for f in frames if f.WhichOneof("frame") == "page" for t in f.page.added}
            removed = {t.subject.iri for f in frames if f.WhichOneof("frame") == "page" for t in f.page.removed}
            assert added == History.subjects(states[b] - states[a])
            assert removed == History.subjects(states[a] - states[b])
            assert (frames[-1].trailer.added_count, frames[-1].trailer.removed_count) == (len(added), len(removed))

    async def test_past_versions_leave_no_copy_of_the_graph_behind(self, db, alice) -> None:
        await History.write(alice, 12)
        rec = next(iter(db.graphs.values()))
        for version in range(1, 12):
            await History.rows_at(alice, version)
        assert len(db.store) == rec.triple_count == 9
        assert {f.name for f in dataclasses.fields(db)}.isdisjoint({"states", "stores"})
        assert [k for k, v in vars(db).items() if isinstance(v, ox.Store)] == ["store"]

    async def test_a_version_older_than_the_window_is_gone_and_its_delta_dropped(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(versions_retained=3))
        states = await History.write(g, 10)
        rec = next(iter(db.graphs.values()))
        assert [e.kept for e in rec.journal] == [False] * 7 + [True] * 3
        assert [(len(e.added), len(e.removed)) for e in rec.journal[:7]] == [(0, 0)] * 7
        page = await g.list_versions(
            graph_dto_pb2.ListVersionsRequest(ref=Build.ref(), pagination=pagination_pb2.PaginationRequest(limit=50))
        )
        assert ([v.version for v in page.versions], page.oldest_restorable_version) == (list(range(10, 0, -1)), 8)
        assert await History.rows_at(g, 8) == History.subjects(states[8])
        with pytest.raises(VersionNotRestorableError) as info:
            await History.rows_at(g, 7)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.VERSION_NOT_RESTORABLE,
            "version 7 is not available (restorable: 8..10)",
        )
        assert (await History.diff(g, 0, 10))[-1].trailer.added_count == len(states[10])
        with pytest.raises(VersionNotRestorableError) as info:
            await History.diff(g, 5, 10)
        assert info.value.message == "version 5 is not available (restorable: 8..10)"
        with pytest.raises(VersionNotRestorableError) as info:
            await g.restore_version(
                graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=7, expected_version=10)
            )
        assert info.value.message == "version 7 is not available (restorable: 8..10)"

    async def test_a_rebuild_over_the_triple_cap_is_refused(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_at_version_triples=2))
        await History.write(g, 5)
        with pytest.raises(DatasetTooLargeError) as info:
            await History.rows_at(g, 2)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.AT_VERSION_TOO_LARGE,
            "rebuilding that version exceeds the triple cap",
        )

    async def test_restore_goes_back_through_the_journal(self, alice) -> None:
        states = await History.write(alice, 6)
        restored = await alice.restore_version(
            graph_dto_pb2.RestoreVersionRequest(ref=Build.ref(), target_version=2, expected_version=6)
        )
        assert (restored.version.version, restored.version.kind, restored.graph.triple_count) == (
            7,
            graph_enums_pb2.RESTORE,
            len(states[2]),
        )
        assert await History.rows_at(alice, 7) == History.subjects(states[2])


@pytest.mark.unit
class TestCountersAndCaches:
    async def test_stats_are_computed_once_per_version(self, db, alice) -> None:
        await alice.apply_patch(Terms.patch("g", [Terms.triple("a", "p", "b")], create_if_missing=True))
        rec = next(iter(db.graphs.values()))
        request = graph_dto_pb2.GetGraphRequest(ref=Build.ref(), include_stats=True)
        first = await alice.get_graph(request)
        cached = rec.stats
        again = await alice.get_graph(request)
        assert cached is not None
        assert rec.stats is cached
        assert again.graph.stats == first.graph.stats
        assert [(t.iri, t.count) for t in first.graph.stats.top_predicates] == [(EX + "p", 1)]
        await alice.apply_patch(Terms.patch("g", [Terms.triple("c", "q", "d"), Terms.triple("e", "q", "f")]))
        later = await alice.get_graph(request)
        assert rec.stats is not None
        assert rec.stats[0] == 2
        assert [(t.iri, t.count) for t in later.graph.stats.top_predicates] == [(EX + "q", 2), (EX + "p", 1)]

    async def test_the_graph_count_quota_follows_drops(self, db, logs: pytest.LogCaptureFixture) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_graphs_per_scope=2))
        for name in ("a", "b"):
            await g.create_graph(
                graph_dto_pb2.CreateGraphRequest(ref=Build.ref(name), schema_mode=graph_enums_pb2.OPEN)
            )
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
            await g.create_graph(graph_dto_pb2.CreateGraphRequest(ref=Build.ref("c"), schema_mode=graph_enums_pb2.OPEN))
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.QUOTA_GRAPHS, "graph count quota exceeded")
        assert Terms.lines(logs, "GRAPH-LIMITS-TS") == [
            "[VALIDATE GRAPH-LIMITS-TS] graph quota of the scope reached: 2 graphs"
        ]
        await g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("a"), expected_version=1))
        made = await g.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref("c"), schema_mode=graph_enums_pb2.OPEN)
        )
        assert (made.graph.ref.graph_id, made.graph.version) == ("c", 1)

    async def test_the_organization_triple_quota_follows_writes_and_drops(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_triples_per_organization=3))
        two = [Terms.triple("s1", "p", "o"), Terms.triple("s2", "p", "o")]
        await g.apply_patch(Terms.patch("a", two, create_if_missing=True))
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(Terms.patch("b", two, create_if_missing=True))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUOTA_TRIPLES,
            "triple quota exceeded for the organization",
        )
        assert sorted(r.graph_id for r in db.graphs.values()) == ["a"]
        await g.drop_graph(graph_dto_pb2.DropGraphRequest(ref=Build.ref("a"), expected_version=1))
        assert db.org_triples[g.organization_id] == 0
        await g.apply_patch(Terms.patch("b", two, create_if_missing=True))
        assert db.org_triples[g.organization_id] == 2

    def test_no_process_wide_state(self) -> None:
        assert "_shared_db" not in vars(DefaultGraph)
        assert "reset_shared" not in dir(DefaultGraph)
        one, two = DefaultGraph("m", "s", "sv"), DefaultGraph("m", "s", "sv")
        assert one.db is not two.db

    def test_a_config_builds_one_database_for_every_graph_it_serves(self) -> None:
        config = ServicesConfig(mode=ServicesMode.LOCAL)
        a = config.init_strategy("graph", "m1", "setups:s", "setup_versions:v")
        b = config.init_strategy("graph", "m2", "setups:s", "setup_versions:v")
        assert a.db is b.db
        other = ServicesConfig(mode=ServicesMode.LOCAL).init_strategy("graph", "m1", "setups:s", "setup_versions:v")
        assert other.db is not a.db

    def test_a_database_given_by_the_module_wins(self) -> None:
        mine = EmbeddedGraphDb()
        config = ServicesConfig(services_config_params={"graph": {"db": mine}}, mode=ServicesMode.LOCAL)
        assert config.init_strategy("graph", "m", "setups:s", "setup_versions:v").db is mine

    def test_remote_mode_gets_no_local_database(self) -> None:
        assert "db" not in ServicesConfig(mode=ServicesMode.REMOTE).get_strategy_config("graph")


@pytest.mark.unit
class TestInjectedClock:
    GATE = graph_messages_pb2.GateDefinition(
        gate_id="BUDGETED",
        sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <urn:never> ?o } }",
        pass_when=graph_enums_pb2.EMPTY,
        budget_ms=5,
    )

    async def write(self, g: DefaultGraph) -> graph_messages_pb2.WriteResult:
        """A write checked by the budgeted gate.

        Args:
            g: The strategy.

        Returns:
            The receipt.
        """
        request = Terms.patch("g", [Terms.triple("a", "p", "b")], create_if_missing=True)
        request.call_gates.append(self.GATE)
        return await g.apply_patch(request)

    async def test_a_frozen_clock_never_goes_over_budget(self) -> None:
        g = make(EmbeddedGraphDb(clock=lambda: 42.0))
        result = await self.write(g)
        verdict = result.gate_report.verdicts[0]
        assert (verdict.status, verdict.over_budget, verdict.elapsed_ms) == (graph_enums_pb2.PASS, False, 0.0)

    async def test_a_slow_clock_goes_over_budget_on_any_machine(self, logs: pytest.LogCaptureFixture) -> None:
        ticks = iter(range(10_000))
        db = EmbeddedGraphDb(clock=lambda: float(next(ticks)))
        g = make(db)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(GateViolationError) as info:
            await self.write(g)
        verdict = info.value.gate_report.verdicts[0]
        assert (info.value.reason, verdict.gate_id, verdict.status, verdict.over_budget, verdict.elapsed_ms) == (
            graph_enums_pb2.GATE_VIOLATION,
            "BUDGETED",
            graph_enums_pb2.GATE_ERROR,
            True,
            1000.0,
        )
        assert list(verdict.hints) == ["BUDGETED: over its budget of 5 ms (fail closed)"]
        assert Terms.lines(logs, "GRAPH-GATE-BUDGETS") == [
            "[VALIDATE GRAPH-GATE-BUDGETS] gate BUDGETED took 1000.0 ms, budget 5 ms"
        ]
        assert db.graphs == {}


@pytest.mark.unit
class TestLocalGatesBatching:
    LOCAL = graph_messages_pb2.GateDefinition(
        gate_id="NEGATIVE",
        sparql="SELECT ?focus WHERE { GRAPH {{data}} { ?focus <urn:p> ?v . FILTER(?v < 0) } }",
        pass_when=graph_enums_pb2.EMPTY,
    )

    @staticmethod
    def content(count: int) -> list[ox.Triple]:
        """Nodes ``urn:n:<i>`` valued -1 for every fourth one, 1 otherwise.

        Args:
            count: Nodes.

        Returns:
            The triples.
        """
        return [
            ox.Triple(
                ox.NamedNode(f"urn:n:{i}"),
                ox.NamedNode("urn:p"),
                ox.Literal(str(-1 if i % 4 == 0 else 1), datatype=ox.NamedNode(Terms.XSD_INTEGER)),
            )
            for i in range(count)
        ]

    def run(self, touched: set[Any], batch_above: int | None = None) -> tuple[int, list[str]]:
        """Evaluate the gate over 300 nodes.

        Args:
            touched: The nodes the write touched.
            batch_above: Touched nodes above which the gate runs once unbound (the default when ``None``).

        Returns:
            ``(row_count, sorted focus rows)``.
        """
        report = EmbeddedGates.evaluate(
            [self.LOCAL],
            graph_enums_pb2.STAGE_EDIT,
            "g",
            "urn:dk:graph:g",
            self.content(300),
            touched,
            None,
            batch_above=batch_above,
        )
        verdict = report.verdicts[0]
        return verdict.row_count, sorted(r["focus"] for r in verdict.rows)

    @pytest.mark.parametrize("touched_count", [10, 100, 300])
    def test_one_unbound_run_gives_the_rows_of_the_per_node_runs(self, touched_count: int) -> None:
        touched = {ox.NamedNode(f"urn:n:{i}") for i in range(touched_count)}
        per_node = self.run(touched, batch_above=10**9)
        batched = self.run(touched, batch_above=0)
        violators = {f"<urn:n:{i}>" for i in range(touched_count) if i % 4 == 0}
        assert batched[0] == per_node[0] == len(violators)
        assert len(batched[1]) == len(per_node[1]) == min(20, len(violators))
        assert set(batched[1]) <= violators
        assert set(per_node[1]) <= violators

    @pytest.mark.parametrize(("touched_count", "batched"), [(64, False), (65, True)])
    def test_the_gate_runs_once_unbound_above_64_touched_nodes(
        self, logs: pytest.LogCaptureFixture, touched_count: int, batched: bool
    ) -> None:
        touched = {ox.NamedNode(f"urn:n:{i}") for i in range(touched_count)}
        with logs.at_level(logging.INFO, logger="digitalkin"):
            rows = self.run(touched)
        assert rows[0] == len({i for i in range(touched_count) if i % 4 == 0})
        assert Terms.lines(logs, "GRAPH-GATE-BATCH") == (
            [f"[VALIDATE GRAPH-GATE-BATCH] gate NEGATIVE ran once unbound for {touched_count} touched nodes"]
            if batched
            else []
        )

    def test_untouched_violations_are_not_reported(self) -> None:
        assert self.run({ox.NamedNode("urn:n:1")}, batch_above=0) == (0, [])


@pytest.mark.performance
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
        assert [(v.status, v.over_budget) for v in result.gate_report.verdicts] == [
            (graph_enums_pb2.PASS, False)
        ] * len(result.gate_report.verdicts)
        assert result.triples_added == len(triples)
        assert result.version.HasField("content_sha256") is False
        listed = await g.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Build.ref("load")))
        assert listed.versions[0].content_sha256 == LoadGraph.digest(triples)
        assert elapsed < 20, f"import with gates took {elapsed:.1f}s"

    async def test_an_import_is_checked_by_its_gates_off_the_event_loop(self, monkeypatch) -> None:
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
        parked = Parked()
        real = EmbeddedGates.evaluate

        def evaluate(*args: Any, **kwargs: Any) -> graph_messages_pb2.GateReport:
            parked.park()
            return real(*args, **kwargs)

        monkeypatch.setattr(EmbeddedGates, "evaluate", staticmethod(evaluate))
        task = asyncio.create_task(g.import_graph(header, [LoadGraph.ntriples(triples).encode()]))
        await parked.loop_ran()
        result = await task
        assert (result.gate_report.passed, result.triples_added) == (True, len(triples))
        assert parked.order == ["loop ran", "step resumed"]


@pytest.mark.validation
class TestRequestsAreValidatedLikeTheServer:
    async def test_the_callers_request_is_never_modified(self, alice) -> None:
        request = Terms.patch("g", [Terms.triple("a", "p", "b")], create_if_missing=True)
        before = request.SerializeToString()
        await alice.apply_patch(request)
        assert request.SerializeToString() == before
        assert not request.idempotency_key

    @pytest.mark.parametrize(
        ("graph_id", "message"),
        [
            (
                "a/b",
                r"^invalid CreateGraphRequest: ref\.graph_id: does not match regex pattern `\^\[\^\\x00-\\x1F/\]\+\$`$",
            ),
            ("", r"^invalid CreateGraphRequest: ref\.graph_id: value is required$"),
            ("x" * 256, r"^invalid CreateGraphRequest: ref\.graph_id: must be at most 255 characters$"),
        ],
    )
    async def test_a_graph_id_the_server_refuses_is_refused_here(
        self, db, alice, logs: pytest.LogCaptureFixture, graph_id: str, message: str
    ) -> None:
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(GraphInvalidRequestError, match=message):
            await alice.create_graph(
                graph_dto_pb2.CreateGraphRequest(ref=Build.ref(graph_id), schema_mode=graph_enums_pb2.OPEN)
            )
        assert Terms.lines(logs, "GRAPH-EMBEDDED-PREPARE") == [
            "[VALIDATE GRAPH-EMBEDDED-PREPARE] CreateGraphRequest refused by the proto rules"
        ]
        assert db.graphs == {}

    async def test_a_graph_id_of_255_characters_is_accepted(self, alice) -> None:
        made = await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref("x" * 255), schema_mode=graph_enums_pb2.OPEN)
        )
        assert made.graph.ref.graph_id == "x" * 255

    async def test_create_if_missing_needs_a_schema_mode(self, alice) -> None:
        request = Terms.patch("g", [Terms.triple("a", "p", "b")])
        request.create_if_missing = True
        with pytest.raises(
            GraphInvalidRequestError,
            match=r"^invalid ApplyPatchRequest: apply_patch\.create_needs_mode: create_if_missing needs schema_mode$",
        ):
            await alice.apply_patch(request)

    @pytest.mark.parametrize("max_rows", [0, 100_001])
    async def test_max_rows_outside_1_to_100000_is_refused(self, alice, max_rows: int) -> None:
        await alice.apply_patch(Terms.patch("g", [Terms.triple("a", "p", "b")], create_if_missing=True))
        dg = graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref())])
        request = graph_dto_pb2.QueryRequest(sparql="SELECT * WHERE { ?s ?p ?o }", graphs=dg, max_rows=max_rows)
        with pytest.raises(
            GraphInvalidRequestError,
            match=r"^invalid QueryRequest: max_rows: must be greater than or equal to 1 and less than or equal to 100000$",
        ):
            _ = [f async for f in alice.query(request)]

    @pytest.mark.parametrize("max_rows", [1, 100_000])
    async def test_max_rows_at_its_bounds_is_accepted(self, alice, max_rows: int) -> None:
        await alice.apply_patch(Terms.patch("g", [Terms.triple("a", "p", "b")], create_if_missing=True))
        dg = graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref())])
        request = graph_dto_pb2.QueryRequest(sparql="SELECT * WHERE { ?s ?p ?o }", graphs=dg, max_rows=max_rows)
        frames = [f async for f in alice.query(request)]
        assert frames[-1].trailer.row_count == 1

    @pytest.mark.parametrize(
        ("term", "error", "message"),
        [
            (
                graph_messages_pb2.Term(blank_node="bad label"),
                GraphInvalidRequestError,
                "invalid blank node label 'bad label'",
            ),
            (Build.literal("x", language="!!"), GraphInvalidRequestError, "invalid language tag '!!'"),
            (
                Build.literal("x", datatype="not an iri"),
                GateViolationError,
                "IRI_CONVENTION: invalid datatype IRI 'not an iri': Invalid IRI code point ' '",
            ),
            (graph_messages_pb2.Term(), GraphInvalidRequestError, "a term is required"),
        ],
    )
    def test_a_term_the_engine_cannot_hold_is_a_typed_refusal(
        self, term: graph_messages_pb2.Term, error: type[Exception], message: str
    ) -> None:
        with pytest.raises(error) as info:
            GraphTerms.to_ox(term)
        assert (type(info.value), str(info.value)) == (error, message)

    async def test_rdf_star_in_an_import_is_refused_as_a_parse_error(self, db, alice) -> None:
        doc = b"<< <http://e/a> <http://e/p> <http://e/b> >> <http://e/q> <http://e/c> .\n"
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )
        with pytest.raises(RdfDocumentError) as info:
            await alice.import_graph(header, [doc])
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.RDF_PARSE,
            (
                "Parser error at line 1 between columns 1 and 3: The subject of a triple must be an IRI or a blank "
                "node (line 1)"
            ),
        )
        assert (db.graphs, len(db.store)) == ({}, 0)
