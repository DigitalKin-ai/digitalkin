"""Timing table of the local graph engine at 1k and 10k triples (run with ``-m benchmarks``).

Rows: gated ApplyPatch of 1 / 10 / 100 operations, Validate, point and aggregate queries, ListGraphs with stats,
DiffVersions, a query at a past version, a gzip import under the schema gates, and the longest stall of the event
loop during a gated patch. Set ``DK_GRAPH_BENCH_OUT`` to a path to also write the table as JSON.
"""

import asyncio
import gzip
import json
import os
import statistics
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb
from digitalkin.services.graph.testing import DefaultSchema, GateEvaluator, InstanceGenerator, LoadGraph

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(900)]


class World:
    """One populated graph: ``triples`` triples, 20 ungated versions, then the schema gates bound."""

    EX: ClassVar[str] = "http://example.org/"
    RDF_TYPE: ClassVar[str] = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"

    def __init__(self, triples: int) -> None:
        self.triples = triples
        rules = DefaultSchema.rules()
        self.gates = GateEvaluator.unbudgeted(rules.gates)
        self.instances = InstanceGenerator(rules).instances()
        self.content = LoadGraph.build(self.instances, max(triples // 2, 1), 7)
        self.persons = sorted({
            t.subject.value
            for t in self.content
            if t.predicate.value == self.RDF_TYPE and t.object.value == self.EX + "Person"
        })
        self.db = EmbeddedGraphDb()
        self.graph = DefaultGraph(
            "missions:m", "setups:s", "setup_versions:sv", "users:bench", "organizations:bench", db=self.db
        )
        self.ref = graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="bench")
        self.run = 0

    async def populate(self) -> None:
        """Import the content, add 20 small versions, then bind the gates (audited once)."""
        header = graph_dto_pb2.ImportHeader(
            ref=self.ref,
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            compression=graph_enums_pb2.GZIP,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )
        imported = await self.graph.import_graph(header, [gzip.compress(LoadGraph.ntriples(self.content).encode())])
        assert (imported.graph.version, imported.graph.triple_count) == (1, len(self.content))
        for i in range(20):
            await self.graph.apply_patch(self.patch(1, i))
        gates = (await self.graph.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=self.gates))).gate_set_sha256
        rules = graph_dto_pb2.SetGraphRulesRequest(ref=self.ref, gate_set_sha256=gates, expected_version=21)
        await self.graph.set_graph_rules(rules)
        details = await self.graph.get_graph(graph_dto_pb2.GetGraphRequest(ref=self.ref))
        assert (details.graph.gate_set_sha256, details.graph.triple_count) == (gates, len(self.content) + 1)

    def term(self, iri: str) -> graph_messages_pb2.Term:
        """An IRI term."""
        return graph_messages_pb2.Term(iri=iri)

    def patch(self, ops: int, salt: int | None = None) -> graph_dto_pb2.ApplyPatchRequest:
        """``ops`` replace_values operations on distinct persons (each changes ``ex:nick``)."""
        if salt is None:
            self.run += 1
            salt = self.run + 100
        nick = f"n{salt % 1000:03d}"[:5]
        operations = [
            graph_messages_pb2.PatchOperation(
                replace_values=graph_messages_pb2.ReplaceValues(
                    subject=self.term(person),
                    predicate=self.term(self.EX + "nick"),
                    values=[graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=nick))],
                )
            )
            for person in self.persons[:ops]
        ]
        return graph_dto_pb2.ApplyPatchRequest(ref=self.ref, patch=graph_messages_pb2.PatchBody(operations=operations))


class Timer:
    """Median wall time of an async call, in milliseconds."""

    @staticmethod
    async def ms(call: Callable[[], Awaitable[Any]], repeat: int) -> float:
        """The median of ``repeat`` runs."""
        samples = []
        for _ in range(repeat):
            started = time.perf_counter()
            await call()
            samples.append((time.perf_counter() - started) * 1000)
        return statistics.median(samples)

    @staticmethod
    async def stall(call: Callable[[], Awaitable[Any]]) -> float:
        """Longest gap between two ticks of a 1 ms ticker while ``call`` runs, in milliseconds."""
        worst = 0.0
        stop = False

        async def tick() -> None:
            nonlocal worst
            last = time.perf_counter()
            while not stop:
                await asyncio.sleep(0.001)
                now = time.perf_counter()
                worst = max(worst, (now - last) * 1000)
                last = now

        ticker = asyncio.create_task(tick())
        await asyncio.sleep(0.01)
        await call()
        stop = True
        await ticker
        return worst


class Rows:
    """Collects the table."""

    table: ClassVar[dict[str, dict[str, float]]] = {}

    @classmethod
    def put(cls, size: int, name: str, value: float) -> None:
        """Record one cell."""
        cls.table.setdefault(name, {})[f"{size}"] = round(value, 1)


@pytest.mark.benchmarks
@pytest.mark.performance
class TestGraphBench:
    @pytest.mark.parametrize("size", [1000, 10000])
    async def test_row(self, size: int) -> None:
        world = World(size)
        started = time.perf_counter()
        await world.populate()
        Rows.put(size, "setup (import + 20 patches + bind rules) ms", (time.perf_counter() - started) * 1000)
        graph = world.graph
        for ops in (1, 10, 100):
            ms = await Timer.ms(lambda ops=ops: graph.apply_patch(world.patch(ops)), 3)
            Rows.put(size, f"gated patch x{ops} ms", ms)
        Rows.put(
            size,
            "event loop stall during a 1-op patch ms",
            await Timer.stall(lambda: graph.apply_patch(world.patch(1))),
        )
        validate = graph_dto_pb2.ValidateRequest(ref=world.ref, patch=world.patch(10).patch)
        Rows.put(size, "validate x10 ms", await Timer.ms(lambda: graph.validate(validate), 3))
        audit = graph_dto_pb2.ValidateRequest(ref=world.ref, whole_graph=True)
        Rows.put(size, "validate whole graph ms", await Timer.ms(lambda: graph.validate(audit), 1))

        def query(sparql: str, at_version: int | None = None) -> graph_dto_pb2.QueryRequest:
            dg = graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=world.ref)])
            if at_version is not None:
                dg.graphs[0].at_version = at_version
            return graph_dto_pb2.QueryRequest(graphs=dg, sparql=sparql)

        async def run(request: graph_dto_pb2.QueryRequest) -> None:
            async for _ in graph.query(request):
                pass

        point = query(f"SELECT ?p ?o WHERE {{ <{world.persons[0]}> ?p ?o }}")
        aggregate = query("SELECT ?c (COUNT(?s) AS ?n) WHERE { ?s a ?c } GROUP BY ?c")
        past = query("SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }", at_version=5)
        Rows.put(size, "query point ms", await Timer.ms(lambda: run(point), 5))
        Rows.put(size, "query aggregate ms", await Timer.ms(lambda: run(aggregate), 3))
        Rows.put(size, "query at_version 5 ms", await Timer.ms(lambda: run(past), 3))
        listing = graph_dto_pb2.ListGraphsRequest(
            include_stats=True, pagination=pagination_pb2.PaginationRequest(limit=50)
        )

        async def list_graphs() -> None:
            await graph.list_graphs(listing)

        Rows.put(size, "list_graphs with stats ms", await Timer.ms(list_graphs, 3))
        head = (await graph.get_graph(graph_dto_pb2.GetGraphRequest(ref=world.ref))).graph.version
        diff = graph_dto_pb2.DiffVersionsRequest(ref=world.ref, from_version=1, to_version=head)

        async def run_diff() -> None:
            async for _ in graph.diff_versions(diff):
                pass

        Rows.put(size, "diff versions 1..head ms", await Timer.ms(run_diff, 3))
        rules = DefaultSchema.rules()
        other = DefaultGraph(
            "missions:m", "setups:s", "setup_versions:sv", "users:imp", "organizations:imp", db=EmbeddedGraphDb()
        )
        sha = (await other.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=rules.gates))).gate_set_sha256
        ref = graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="imp")
        header = graph_dto_pb2.ImportHeader(
            ref=ref,
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            compression=graph_enums_pb2.GZIP,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
            gate_set_sha256=sha,
        )
        data = gzip.compress(LoadGraph.ntriples(world.content).encode())
        started = time.perf_counter()
        imported = await other.import_graph(header, [data])
        Rows.put(size, "gated import ms", (time.perf_counter() - started) * 1000)
        failing = [v.gate_id for v in imported.gate_report.verdicts if v.status != graph_enums_pb2.PASS]
        assert (imported.graph.triple_count, failing) == (len(world.content), [])

    def test_zz_report(self) -> None:
        assert sorted(Rows.table["gated patch x1 ms"]) == ["1000", "10000"]
        out = os.environ.get("DK_GRAPH_BENCH_OUT")
        print("\n" + json.dumps(Rows.table, indent=1))  # ruff: ignore[print]
        if out:
            Path(out).write_text(json.dumps(Rows.table, indent=1), encoding="utf-8")
