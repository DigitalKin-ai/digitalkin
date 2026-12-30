"""Time and memory of the local graph engine on a 10k triple graph (run with ``-m benchmarks``).

Rows: the retained Python memory after populating, a gated typed patch, a gated SPARQL update, a query at a past version, ListVersions (the head content hash) and
GetGraph. Memory is the tracemalloc peak (Python objects) and the RSS growth sampled every millisecond (the Rust
store and the Python heap together). Set ``DK_GRAPH_MEM_OUT`` to a path to also write the table as JSON.
"""

import asyncio
import json
import os
import statistics
import threading
import time
import tracemalloc
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_messages_pb2

from tests.benchmarks.graph.test_graph_bench import World

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(900)]


class Rss:
    """Peak resident set growth while a call runs, in KiB."""

    @staticmethod
    def now() -> int:
        """Current resident set, in KiB."""
        return int(Path("/proc/self/statm").read_text(encoding="ascii").split()[1]) * (
            os.sysconf("SC_PAGE_SIZE") // 1024
        )

    @classmethod
    async def peak(cls, call: Callable[[], Awaitable[Any]]) -> int:
        """Peak growth while ``call`` runs."""
        base = cls.now()
        top = base
        stop = threading.Event()

        def sample() -> None:
            nonlocal top
            while not stop.is_set():
                top = max(top, cls.now())
                time.sleep(0.001)

        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        try:
            await call()
        finally:
            stop.set()
            sampler.join()
        return max(top - base, 0)


@pytest.mark.benchmarks
@pytest.mark.performance
class TestGraphMemory:
    table: ClassVar[dict[str, dict[str, float]]] = {}

    async def test_ten_thousand_triples(self) -> None:
        world = World(10_000)
        tracemalloc.start()
        await world.populate()
        retained = tracemalloc.get_traced_memory()[0]
        tracemalloc.stop()
        graph = world.graph
        triples = next(iter(world.db.graphs.values())).triple_count
        assert triples == len(world.content) + 1
        self.table["populated graph"] = {
            "triples": triples,
            "python_retained_KiB": round(retained / 1024),
        }
        versions = iter(range(2, 10_000))
        person, ex = world.persons[0], World.EX

        def update() -> graph_dto_pb2.ApplyPatchRequest:
            world.run += 1
            nick = f"n{world.run % 1000:03d}"
            text = (
                f'DELETE {{ <{person}> <{ex}nick> ?o }} INSERT {{ <{person}> <{ex}nick> "{nick}" }} '
                f"WHERE {{ OPTIONAL {{ <{person}> <{ex}nick> ?o }} }}"
            )
            return graph_dto_pb2.ApplyPatchRequest(
                ref=world.ref, patch=graph_messages_pb2.PatchBody(sparql_update=text)
            )

        async def at_version() -> None:
            dg = graph_messages_pb2.DatasetGraph(ref=world.ref, at_version=2 + next(versions) % 18)
            request = graph_dto_pb2.QueryRequest(
                graphs=graph_dto_pb2.DatasetGraphs(graphs=[dg]), sparql="SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }"
            )
            async for _ in graph.query(request):
                pass

        calls: dict[str, Callable[[], Awaitable[Any]]] = {
            "gated patch x1": lambda: graph.apply_patch(world.patch(1)),
            "gated sparql_update": lambda: graph.apply_patch(update()),
            "query at_version (cold, 2..19)": at_version,
            "list_versions head sha": lambda: graph.list_versions(graph_dto_pb2.ListVersionsRequest(ref=world.ref)),
            "get_graph": lambda: graph.get_graph(graph_dto_pb2.GetGraphRequest(ref=world.ref)),
        }
        before = world.run
        for name, call in calls.items():
            await call()
            samples = []
            for _ in range(3):
                started = time.perf_counter()
                await call()
                samples.append((time.perf_counter() - started) * 1000)
            rss = await Rss.peak(call)
            tracemalloc.start()
            await call()
            peak = tracemalloc.get_traced_memory()[1]
            tracemalloc.stop()
            self.table[name] = {
                "ms": round(statistics.median(samples), 1),
                "tracemalloc_peak_KiB": round(peak / 1024),
                "rss_growth_KiB": rss,
            }
            await asyncio.sleep(0)
        assert (world.run - before, sorted(self.table)) == (
            12,
            sorted(["populated graph", *calls]),
        )
        print("\n" + json.dumps(self.table, indent=1))  # ruff: ignore[print]
        out = os.environ.get("DK_GRAPH_MEM_OUT")
        if out:
            await asyncio.to_thread(Path(out).write_text, json.dumps(self.table, indent=1), encoding="utf-8")
