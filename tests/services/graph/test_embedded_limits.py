"""The limits of the local engine: the values the spec fixes, each one met (accepted) and passed by one (refused).

Spec: ``GraphLimits`` and the request rules of the graph proto, plan §5.8 (quotas), the shared ``limits.json``.
Time limits run on an injected clock: no assertion depends on how fast the machine is.
"""

import dataclasses
import datetime as dt
import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build, make

from digitalkin.services.graph import (
    DatasetTooLargeError,
    DefaultGraph,
    DefinitionInvalidError,
    EmbeddedGraphDb,
    GateViolationError,
    GraphInvalidRequestError,
    QueryRefusedError,
    QuotaExceededError,
    RdfDocumentError,
)
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import GraphTerms

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Shared:
    """The shared ``tests/shared/limits.json``."""

    @staticmethod
    def load() -> dict[str, Any]:
        """Read the file.

        Returns:
            Its content.
        """
        return json.loads(Path(__file__).parents[2].joinpath("shared/limits.json").read_text())


class Ticker:
    """A monotonic clock that moves by ``step`` seconds at each reading."""

    def __init__(self, step: float) -> None:
        """Start at 0.

        Args:
            step: Seconds per reading.
        """
        self.at, self.step = 0.0, step

    def __call__(self) -> float:
        """Read the clock.

        Returns:
            The time after the step.
        """
        self.at += self.step
        return self.at


class Script:
    """A monotonic clock that reads the given values in turn, then stays on the last one."""

    def __init__(self, *values: float) -> None:
        """Keep the values.

        Args:
            *values: The readings, in order.
        """
        self.values = list(values)

    def __call__(self) -> float:
        """Read the clock.

        Returns:
            The next value.
        """
        return self.values.pop(0) if len(self.values) > 1 else self.values[0]


class Ask:
    """Writes and queries shared by the tests."""

    USERS: ClassVar[int] = graph_enums_pb2.USERS

    @staticmethod
    async def seed(g: DefaultGraph, graph_id: str, count: int, start: int = 0) -> graph_messages_pb2.WriteResult:
        """Create (or extend) a graph with ``count`` triples ``s<i> p <i>``.

        Args:
            g: The strategy.
            graph_id: The graph.
            count: Triples.
            start: First index.

        Returns:
            The receipt.
        """
        triples = [(f"s{i}", "p", i) for i in range(start, start + count)]
        return await g.apply_patch(Build.patch(graph_id, Ask.USERS, *triples, create_if_missing=True))

    @staticmethod
    async def rows(
        g: DefaultGraph, *graph_ids: str, at: int | None = None, **kw: Any
    ) -> tuple[int, int, list[graph_dto_pb2.QueryResponse]]:
        """Run ``SELECT ?s`` over named graphs.

        Args:
            g: The strategy.
            *graph_ids: The graphs.
            at: A past version to read them at.
            **kw: More request fields.

        Returns:
            ``(row_count, truncated_by, frames)``.
        """
        request = graph_dto_pb2.QueryRequest(
            sparql="SELECT ?s WHERE { ?s ?p ?o }", graphs=Build.named(*graph_ids, at=at), **kw
        )
        frames = [f async for f in g.query(request)]
        return frames[-1].trailer.row_count, frames[-1].trailer.truncated_by, frames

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


@pytest.mark.contract
class TestDefaults:
    def test_the_defaults_are_the_values_the_spec_fixes(self) -> None:
        limits = EmbeddedLimits()
        assert (
            limits.max_triples_per_graph,
            limits.max_triples_per_organization,
            limits.max_graphs_per_scope,
            limits.max_import_bytes,
        ) == (10_000_000, 20_000_000, 100, 256 * 1024 * 1024)
        assert (limits.max_operations_per_patch, limits.max_request_bytes) == (1000, 3_670_016)
        assert (limits.max_query_timeout_ms, limits.max_query_rows, limits.max_query_bytes) == (
            30_000,
            100_000,
            64 * 1024 * 1024,
        )
        assert (limits.max_dataset_graphs, limits.gate_max_rows_default, limits.gate_max_rows_cap) == (100, 20, 50)

    def test_code_defaults_equal_the_shared_file(self) -> None:
        shared = Shared.load()
        flat = {
            **shared["limits"],
            "engine_slots": shared["engine"]["slots"],
            "engine_queue": shared["engine"]["queue"],
            "overdue_hold_s": shared["engine"]["overdue_hold_s"],
            "org_places": shared["engine"]["org_places"],
            "gate_budget_local_ms": shared["gates"]["budget_ms"]["LOCAL"],
            "gate_budget_path_ms": shared["gates"]["budget_ms"]["PATH"],
            "gate_budget_global_ms": shared["gates"]["budget_ms"]["GLOBAL"],
            "gate_max_rows_default": shared["gates"]["max_rows_default"],
            "gate_max_rows_cap": shared["gates"]["max_rows_cap"],
            "local_batch_min": shared["gates"]["local_batch"]["min"],
            "local_batch_divisor": shared["gates"]["local_batch"]["triples_divisor"],
            "local_batch_max": shared["gates"]["local_batch"]["max"],
            "audit_ask_nodes": shared["gates"]["audit_ask_nodes"],
            "named_query_budget_ms": shared["named_query"]["default_budget_ms"],
            "at_version_rebuild_ms": shared["at_version"]["rebuild_deadline_ms"],
            "max_at_version_chars": shared["at_version"]["max_chars"],
            **shared["writes"],
            **shared["query"],
        }
        assert dataclasses.asdict(EmbeddedLimits()) == flat

    def test_the_strategy_limits_are_those_defaults(self, db: EmbeddedGraphDb) -> None:
        limits = make(db).limits
        assert {f.name: v for f, v in limits.ListFields()} == Shared.load()["limits"]

    def test_a_zero_field_keeps_the_default_and_a_set_one_wins(self, db: EmbeddedGraphDb) -> None:
        limits = make(db, limits=graph_messages_pb2.GraphLimits(max_graphs_per_scope=2, max_query_rows=0)).limits
        assert (limits.max_graphs_per_scope, limits.max_query_rows, limits.max_triples_per_graph) == (
            2,
            100_000,
            10_000_000,
        )

    def test_the_db_takes_its_engine_numbers_from_them(self) -> None:
        db = EmbeddedGraphDb()
        assert (db.engine_slots, db.engine_queue, db.overdue_hold_s, db.org_places) == (8, 32, 300, 3)

    def test_the_default_budgets_follow_the_scope_class(self) -> None:
        assert {
            "LOCAL": EmbeddedGates.default_budget(graph_enums_pb2.LOCAL),
            "PATH": EmbeddedGates.default_budget(graph_enums_pb2.PATH),
            "GLOBAL": EmbeddedGates.default_budget(graph_enums_pb2.GLOBAL),
        } == Shared.load()["gates"]["budget_ms"]


@pytest.mark.edge_case
class TestTripleQuotas:
    async def test_a_graph_fills_up_to_its_cap_and_refuses_one_more(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_triples_per_graph=3))
        full = await Ask.seed(g, "g", 3)
        assert full.graph.triple_count == 3
        with pytest.raises(QuotaExceededError) as info:
            await Ask.seed(g, "g", 1, start=3)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUOTA_TRIPLES,
            "triple quota exceeded for the graph",
        )
        rec = next(iter(db.graphs.values()))
        assert (rec.version, rec.triple_count, len(db.store)) == (1, 3, 3)

    async def test_the_cap_counts_the_net_change_of_a_write(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_triples_per_graph=3))
        await Ask.seed(g, "g", 3)
        swap = Build.ops("g", Build.remove("s0", "p", 0), *Build.add(("n", "p", 9)).operations)
        result = await g.apply_patch(swap)
        assert (result.triples_added, result.triples_removed, result.graph.triple_count) == (1, 1, 3)

    async def test_an_import_past_the_cap_is_refused(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_triples_per_graph=3))
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            create_if_missing=True,
            schema_mode=graph_enums_pb2.OPEN,
        )
        doc = "".join(f"<urn:s{i}> <urn:p> <urn:o> .\n" for i in range(4)).encode()
        with pytest.raises(QuotaExceededError) as info:
            await g.import_graph(header, [doc])
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUOTA_TRIPLES,
            "triple quota exceeded for the graph",
        )
        assert (db.graphs, len(db.store)) == ({}, 0)

    async def test_an_organization_fills_up_to_its_cap_across_graphs_and_alone(self, db) -> None:
        limits = graph_messages_pb2.GraphLimits(max_triples_per_organization=3)
        acme, other = make(db, limits=limits), make(db, "eve", org="other", limits=limits)
        await Ask.seed(acme, "a", 2)
        await Ask.seed(acme, "b", 1)
        with pytest.raises(QuotaExceededError) as info:
            await Ask.seed(acme, "b", 1, start=1)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUOTA_TRIPLES,
            "triple quota exceeded for the organization",
        )
        assert (await Ask.seed(other, "a", 3)).graph.triple_count == 3
        assert db.org_triples == {acme.organization_id: 3, other.organization_id: 3}


@pytest.mark.edge_case
class TestGraphQuota:
    async def test_a_context_holds_up_to_its_cap_and_refuses_one_more(self, db, logs: pytest.LogCaptureFixture) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_graphs_per_scope=2))
        for name in ("a", "b"):
            await g.create_graph(
                graph_dto_pb2.CreateGraphRequest(ref=Build.ref(name), schema_mode=graph_enums_pb2.OPEN)
            )
        with logs.at_level(logging.INFO, logger="digitalkin"):
            with pytest.raises(QuotaExceededError) as created:
                await g.create_graph(
                    graph_dto_pb2.CreateGraphRequest(ref=Build.ref("c"), schema_mode=graph_enums_pb2.OPEN)
                )
            with pytest.raises(QuotaExceededError) as patched:
                await Ask.seed(g, "c", 1)
        assert {(e.reason, e.message) for e in (created.value, patched.value)} == {
            (graph_enums_pb2.QUOTA_GRAPHS, "graph count quota exceeded")
        }
        assert (
            Ask.lines(logs, "GRAPH-LIMITS-TS")
            == ["[VALIDATE GRAPH-LIMITS-TS] graph quota of the scope reached: 2 graphs"] * 2
        )
        assert sorted(r.graph_id for r in db.graphs.values()) == ["a", "b"]

    async def test_the_cap_is_per_context(self, db) -> None:
        limits = graph_messages_pb2.GraphLimits(max_graphs_per_scope=1)
        alice, bob = make(db, limits=limits), make(db, "bob", limits=limits)
        await Ask.seed(alice, "g", 1)
        await Ask.seed(bob, "g", 1)
        assert db.scope_graphs == {
            ("users:alice", alice.organization_id): 1,
            ("users:bob", bob.organization_id): 1,
        }


@pytest.mark.edge_case
class TestPatchSize:
    async def test_a_configured_cap_is_met_and_passed_by_one(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_operations_per_patch=3))
        assert (await Ask.seed(g, "g", 3)).triples_added == 3
        with pytest.raises(QuotaExceededError) as info:
            await Ask.seed(g, "g", 4, start=3)
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.PATCH_TOO_LARGE, "4 operations, at most 3")
        assert next(iter(db.graphs.values())).triple_count == 3

    async def test_1000_operations_pass_and_1001_break_the_proto_rule(self, db, alice) -> None:
        assert (await Ask.seed(alice, "g", 1000)).triples_added == 1000
        with pytest.raises(
            GraphInvalidRequestError,
            match=r"^invalid ApplyPatchRequest: patch\.operations: must contain no more than 1000 item\(s\)$",
        ):
            await Ask.seed(alice, "g", 1001, start=1000)
        assert next(iter(db.graphs.values())).triple_count == 1000

    async def test_a_batch_holds_1000_operations_in_all(self, db, alice) -> None:
        await Ask.seed(alice, "a", 1)
        await Ask.seed(alice, "b", 1)

        def batch(first: int, second: int) -> graph_dto_pb2.ApplyBatchRequest:
            return graph_dto_pb2.ApplyBatchRequest(
                items=[
                    graph_dto_pb2.BatchItem(
                        ref=Build.ref(name), patch=Build.add(*[(f"{name}{i}", "p", i) for i in range(count)])
                    )
                    for name, count in (("a", first), ("b", second))
                ]
            )

        with pytest.raises(QuotaExceededError) as info:
            await alice.apply_batch(batch(600, 401))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            "1001 operations in the batch, at most 1000",
        )
        assert sorted(r.triple_count for r in db.graphs.values()) == [1, 1]
        done = await alice.apply_batch(batch(600, 400))
        assert [r.triples_added for r in done.results] == [600, 400]


@pytest.mark.edge_case
class TestDeltaCaps:
    SPLIT: ClassVar[list[str]] = ["Split the change into several patches, or use Import REPLACE for a bulk rewrite."]

    @staticmethod
    def update(sparql: str) -> graph_dto_pb2.ApplyPatchRequest:
        """A SPARQL update on the personal graph ``g``.

        Args:
            sparql: The update.

        Returns:
            The request.
        """
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=sparql)
        )

    async def test_a_delta_past_its_triple_cap_is_refused(self, db, logs, monkeypatch) -> None:
        monkeypatch.setattr(EmbeddedLimits, "max_delta_triples", 3)
        g = make(db)
        assert (await Ask.seed(g, "g", 3)).triples_added == 3
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
            await Ask.seed(g, "g", 4, start=3)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            "A patch may change at most 3 triples",
            self.SPLIT,
        )
        assert Ask.lines(logs, "GRAPH-DELTA-CAPS") == [
            "[VALIDATE GRAPH-DELTA-CAPS] delta of 4 triples, 388 bytes refused"
        ]
        assert next(iter(db.graphs.values())).triple_count == 3

    async def test_a_delta_past_its_text_cap_is_refused(self, db, monkeypatch) -> None:
        line = f'<{EX}s0> <{EX}p> "0"^^<http://www.w3.org/2001/XMLSchema#integer> .'
        monkeypatch.setattr(EmbeddedLimits, "max_delta_bytes", len(line) + 1)
        g = make(db)
        assert (await Ask.seed(g, "g", 1)).triples_added == 1
        with pytest.raises(QuotaExceededError) as info:
            await Ask.seed(g, "g", 2, start=1)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            f"A patch may change at most {len(line) + 1} bytes of triples",
            ["Split the change into several patches, or use Import for large literals."],
        )

    async def test_a_pattern_reading_past_the_cap_and_the_reads_of_a_patch_are_capped(self, db, monkeypatch) -> None:
        monkeypatch.setattr(EmbeddedLimits, "max_delta_triples", 3)
        g = make(db)
        await Ask.seed(g, "g", 3)
        await Ask.seed(g, "g", 1, start=3)
        every = graph_messages_pb2.PatchOperation(
            remove_matching=graph_messages_pb2.TriplePattern(predicate=Build.term("p"))
        )
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(Build.ops("g", every))
        assert info.value.message == "A patch may change at most 3 triples"
        one = graph_messages_pb2.PatchOperation(
            remove_matching=graph_messages_pb2.TriplePattern(subject=Build.term("s0"))
        )
        assert (await g.apply_patch(Build.ops("g", *[one] * 12))).triples_removed == 1
        await Ask.seed(g, "g", 1)
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(Build.ops("g", *[one] * 13))
        assert info.value.message == "A patch may change at most 3 triples"

    async def test_an_update_where_past_the_cap_is_refused(self, db, logs, monkeypatch) -> None:
        monkeypatch.setattr(EmbeddedLimits, "max_delta_triples", 3)
        g = make(db)
        await Ask.seed(g, "g", 3)
        update = f"DELETE {{ ?s <{EX}p> ?o }} WHERE {{ ?s <{EX}p> ?o }}"
        assert (await g.apply_patch(self.update(update))).triples_removed == 3
        await Ask.seed(g, "g", 3)
        await Ask.seed(g, "g", 1, start=3)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(self.update(update))
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            "The WHERE matches more than 3 solutions",
            ["Narrow the WHERE, or split the change."],
        )
        assert Ask.lines(logs, "GRAPH-UPDATE-CAPS") == [
            "[VALIDATE GRAPH-UPDATE-CAPS] update WHERE past 3 solutions refused"
        ]

    async def test_an_update_side_past_the_cap_is_refused(self, db, monkeypatch) -> None:
        monkeypatch.setattr(EmbeddedLimits, "max_delta_triples", 3)
        g = make(db)
        await Ask.seed(g, "g", 2)
        update = f"INSERT {{ ?s <{EX}q> 1 . ?s <{EX}r> 2 }} WHERE {{ ?s <{EX}p> ?o }}"
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(self.update(update))
        assert (info.value.message, info.value.hints) == (
            "The update changes more than 3 triples on one side",
            ["Narrow the WHERE, use fewer templates, or split the change."],
        )

    async def test_an_update_counts_every_filled_template_triple_as_the_service_does(
        self, db, logs, monkeypatch
    ) -> None:
        monkeypatch.setattr(EmbeddedLimits, "max_delta_triples", 3)
        g = make(db)
        await Ask.seed(g, "g", 3)
        update = f'INSERT {{ <{EX}x> <{EX}q> "v" . <{EX}x> <{EX}r> "v" }} WHERE {{ ?s <{EX}p> ?o }}'
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(self.update(update))
        assert info.value.message == "The update changes more than 3 triples on one side"
        assert Ask.lines(logs, "GRAPH-UPDATE-CAPS") == [
            "[VALIDATE GRAPH-UPDATE-CAPS] update side past 3 filled triples refused (2 distinct)"
        ]

    async def test_an_update_counts_the_bytes_of_every_filled_template_triple(self, db, monkeypatch) -> None:
        line = len(str(ox.Triple(ox.NamedNode(f"{EX}x"), ox.NamedNode(f"{EX}q"), ox.Literal("v")))) + 3
        g = make(db)
        await Ask.seed(g, "g", 3)
        monkeypatch.setattr(EmbeddedLimits, "max_delta_bytes", 2 * line)
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(self.update(f'INSERT {{ <{EX}x> <{EX}q> "v" }} WHERE {{ ?s <{EX}p> ?o }}'))
        assert info.value.message == f"A patch may change at most {2 * line} bytes of triples"

    async def test_the_net_bytes_of_an_update_are_capped_after_every_operation(self, db, monkeypatch) -> None:
        line = len(str(ox.Triple(ox.NamedNode(f"{EX}a"), ox.NamedNode(f"{EX}q"), ox.Literal("é")))) + 3
        g = make(db)
        await Ask.seed(g, "g", 1)
        monkeypatch.setattr(EmbeddedLimits, "max_delta_bytes", line)
        one = f'INSERT DATA {{ <{EX}a> <{EX}q> "é" }}'
        assert (await g.apply_patch(self.update(one))).triples_added == 1
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(self.update(f"{one.replace('a>', 'b>', 1)} ; {one.replace('a>', 'c>', 1)}"))
        assert info.value.message == f"A patch may change at most {line} bytes of triples"

    async def test_an_update_building_past_the_text_cap_is_refused(self, db, monkeypatch) -> None:
        monkeypatch.setattr(EmbeddedLimits, "max_delta_bytes", 10)
        g = make(db)
        with pytest.raises(QuotaExceededError) as info:
            await g.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref(),
                    patch=graph_messages_pb2.PatchBody(sparql_update=f"INSERT DATA {{ <{EX}a> <{EX}p> 1 }}"),
                    create_if_missing=True,
                    schema_mode=graph_enums_pb2.OPEN,
                )
            )
        assert info.value.message == "A patch may change at most 10 bytes of triples"

    async def test_an_ontology_past_its_statement_cap_is_refused(self, alice, logs, monkeypatch) -> None:
        monkeypatch.setattr(EmbeddedLimits, "max_ontology_triples", 1)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QuotaExceededError) as info:
            await Build.pin(alice)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            "The document holds more than 1 triples",
            [],
        )
        assert Ask.lines(logs, "GRAPH-ONTOLOGY-CAP") == [
            "[VALIDATE GRAPH-ONTOLOGY-CAP] ontology of 2 statements refused"
        ]
        monkeypatch.setattr(EmbeddedLimits, "max_ontology_triples", 2)
        assert await Build.pin(alice)


@pytest.mark.edge_case
class TestDatasetCaps:
    async def test_a_dataset_selects_up_to_the_graph_cap(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_dataset_graphs=2))
        for name in ("a", "b", "c"):
            await Ask.seed(g, name, 1)
        assert (await Ask.rows(g, "a", "b"))[0] == 2
        with pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "a", "b", "c")
        assert (info.value.reason, info.value.message, list(info.value.hints)) == (
            graph_enums_pb2.DATASET_TOO_LARGE,
            "the dataset selects 3 graphs, at most 2",
            ["narrow the filter with graph_uids taken from ListGraphs"],
        )

    async def test_a_readable_filter_is_capped_the_same_way(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_dataset_graphs=2))
        for name in ("a", "b", "c"):
            await Ask.seed(g, name, 1)
        request = graph_dto_pb2.QueryRequest(
            sparql="SELECT ?s WHERE { ?s ?p ?o }",
            readable=graph_dto_pb2.GraphFilter(scopes=[graph_enums_pb2.USERS]),
        )
        with pytest.raises(DatasetTooLargeError) as info:
            _ = [f async for f in g.query(request)]
        assert info.value.message == "the dataset selects 3 graphs, at most 2"

    async def test_a_dataset_holds_up_to_the_triple_cap(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_dataset_triples=3))
        await Ask.seed(g, "a", 2)
        await Ask.seed(g, "b", 1)
        await Ask.seed(g, "c", 1)
        assert (await Ask.rows(g, "a", "b"))[0] == 3
        with pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "a", "b", "c")
        assert (info.value.reason, info.value.message, list(info.value.hints)) == (
            graph_enums_pb2.DATASET_TOO_LARGE,
            "the dataset holds 4 triples, at most 3",
            ["narrow the filter with graph_uids taken from ListGraphs"],
        )

    async def test_a_past_version_counts_the_triples_it_had(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_dataset_triples=3))
        await Ask.seed(g, "a", 4)
        removed = await g.apply_patch(Build.ops("a", Build.remove("s0", "p", 0)))
        assert removed.graph.triple_count == 3
        assert (await Ask.rows(g, "a"))[0] == 3
        with pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "a", at=1)
        assert info.value.message == "the dataset holds 4 triples, at most 3"

    async def test_a_past_version_counts_the_head_it_is_rebuilt_from(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_dataset_triples=3))
        await Ask.seed(g, "a", 2)
        await Ask.seed(g, "a", 2, start=2)
        with pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "a", at=1)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.DATASET_TOO_LARGE,
            "the dataset holds 4 triples, at most 3",
        )


@pytest.mark.edge_case
class TestAtVersionCaps:
    async def test_the_triple_cap_is_met_by_the_version_and_the_head(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_at_version_triples=3))
        await Ask.seed(g, "g", 3)
        await g.apply_patch(Build.ops("g", Build.remove("s0", "p", 0)))
        assert (await Ask.rows(g, "g", at=1))[0] == 3

    async def test_the_text_of_a_rebuilt_version_is_capped(self, db, logs, monkeypatch) -> None:
        line = len(f'<{EX}s0> <{EX}p> "0"^^<http://www.w3.org/2001/XMLSchema#integer>') + 2
        g = make(db)
        await Ask.seed(g, "g", 3)
        await Ask.seed(g, "g", 1, start=3)
        monkeypatch.setattr(EmbeddedLimits, "max_at_version_chars", 3 * line)
        assert (await Ask.rows(g, "g", at=1))[0] == 3
        monkeypatch.setattr(EmbeddedLimits, "max_at_version_chars", 3 * line - 1)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "g", at=1)
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.AT_VERSION_TOO_LARGE,
            f"Rebuilding version 1 holds more than {3 * line - 1} characters",
            ["Read the head, or a version closer to it in size; DiffVersions shows what changed."],
        )
        assert len(Ask.lines(logs, "GRAPH-AT-VERSION-CHARS")) == 1

    async def test_a_version_over_the_triple_cap_is_refused(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_at_version_triples=3))
        await Ask.seed(g, "g", 3)
        await Ask.seed(g, "g", 1, start=3)
        await g.apply_patch(Build.ops("g", Build.remove("s0", "p", 0)))
        with pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "g", at=2)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.AT_VERSION_TOO_LARGE,
            "rebuilding that version exceeds the triple cap",
        )

    async def test_a_head_over_the_triple_cap_refuses_a_small_version(self, db) -> None:
        """Kept as the engine decides: the rebuild streams the head in first (see the report, missing definitions)."""
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_at_version_triples=3))
        await Ask.seed(g, "g", 2)
        await Ask.seed(g, "g", 2, start=2)
        with pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "g", at=1)
        assert info.value.reason == graph_enums_pb2.AT_VERSION_TOO_LARGE

    async def test_a_head_over_the_triple_cap_is_refused_before_any_copy(
        self, db, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_at_version_triples=3))
        await Ask.seed(g, "g", 2)
        await Ask.seed(g, "g", 2, start=2)
        rebuilt: list[int] = []
        real = DefaultGraph._past_store
        monkeypatch.setattr(DefaultGraph, "_past_store", lambda *a: rebuilt.append(1) or real(*a))
        with pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "g", at=1)
        assert (info.value.reason, info.value.message, rebuilt) == (
            graph_enums_pb2.AT_VERSION_TOO_LARGE,
            "rebuilding that version exceeds the triple cap",
            [],
        )

    async def test_a_check_only_query_over_a_past_version_does_not_rebuild(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_at_version_triples=3))
        await Ask.seed(g, "g", 2)
        await Ask.seed(g, "g", 2, start=2)
        count, _, frames = await Ask.rows(g, "g", at=1, check_only=True)
        assert (count, frames[0].header.graphs_read[0].past_version) == (0, True)

    async def test_the_rebuild_holds_no_database_lock(self, db, monkeypatch: pytest.MonkeyPatch) -> None:
        g = make(db)
        await Ask.seed(g, "g", 2)
        await g.apply_patch(Build.ops("g", Build.remove("s1", "p", 1)))
        free: list[bool] = []

        def other_thread_takes_the_lock() -> bool:
            taken = db.lock.acquire(blocking=False)
            if taken:
                db.lock.release()
            return taken

        real = DefaultGraph._net

        def net(graph: DefaultGraph, *args: Any) -> Any:
            with ThreadPoolExecutor(1) as other:
                free.append(other.submit(other_thread_takes_the_lock).result())
            return real(graph, *args)

        monkeypatch.setattr(DefaultGraph, "_net", net)
        count, _, frames = await Ask.rows(g, "g", at=1)
        assert (count, free, frames[0].header.graphs_read[0].past_version) == (2, [True], True)

    async def test_the_journal_walk_stops_at_the_deadline_before_the_head_is_copied(
        self, logs: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        await Ask.seed(g, "g", 2)
        await Ask.seed(g, "g", 1, start=2)
        await Ask.seed(g, "g", 1, start=3)
        db.clock = Script(100.0, 100.0, 100.0, 100.0, 111.0)
        placed: list[int] = []
        real = GraphTerms.quads
        monkeypatch.setattr(GraphTerms, "quads", staticmethod(lambda *a: placed.append(1) or real(*a)))
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "g", at=1, timeout_ms=30_000)
        uid = next(iter(db.graphs.values())).uid
        assert (info.value.reason, info.value.message, placed) == (
            graph_enums_pb2.AT_VERSION_TOO_LARGE,
            "rebuilding that version exceeds the time cap",
            [],
        )
        assert Ask.lines(logs, "GRAPH-AT-VERSION-DEADLINE") == [
            f"[VALIDATE GRAPH-AT-VERSION-DEADLINE] rebuild of {uid} stopped after 10.0 s"
        ]

    async def test_a_rebuild_of_exactly_10_s_is_kept(self, db) -> None:
        g = make(EmbeddedGraphDb(clock=Script(100.0, 100.0, 100.0, 110.0)))
        await Ask.seed(g, "g", 2)
        await g.apply_patch(Build.ops("g", Build.remove("s1", "p", 1)))
        count, _, frames = await Ask.rows(g, "g", at=1, timeout_ms=30_000)
        assert (count, frames[0].header.graphs_read[0].past_version) == (2, True)

    async def test_a_rebuild_past_10_s_is_refused(self, logs: pytest.LogCaptureFixture) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        await Ask.seed(g, "g", 2)
        await g.apply_patch(Build.ops("g", Build.remove("s1", "p", 1)))
        db.clock = Script(100.0, 100.0, 100.0, 110.001)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(DatasetTooLargeError) as info:
            await Ask.rows(g, "g", at=1, timeout_ms=30_000)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.AT_VERSION_TOO_LARGE,
            "rebuilding that version exceeds the time cap",
        )
        uid = next(iter(db.graphs.values())).uid
        assert Ask.lines(logs, "GRAPH-AT-VERSION-DEADLINE") == [
            f"[VALIDATE GRAPH-AT-VERSION-DEADLINE] rebuild of {uid} stopped after 10.0 s"
        ]


@pytest.mark.edge_case
class TestQueryCaps:
    async def test_max_rows_met_is_not_truncated_and_passed_by_one_is(self, alice) -> None:
        await Ask.seed(alice, "g", 3)
        assert (await Ask.rows(alice, "g", max_rows=3))[:2] == (3, graph_enums_pb2.NOT_TRUNCATED)
        assert (await Ask.rows(alice, "g", max_rows=2))[:2] == (2, graph_enums_pb2.MAX_ROWS)

    async def test_the_configured_row_cap_bounds_the_request(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_query_rows=2))
        await Ask.seed(g, "g", 3)
        assert (await Ask.rows(g, "g", max_rows=3))[:2] == (2, graph_enums_pb2.MAX_ROWS)
        assert (await Ask.rows(g, "g", max_rows=2))[:2] == (2, graph_enums_pb2.MAX_ROWS)

    async def test_a_query_past_its_deadline_is_stopped(self, logs: pytest.LogCaptureFixture) -> None:
        db = EmbeddedGraphDb()
        g = make(db)
        await Ask.seed(g, "g", 3)
        db.clock = Ticker(6.0)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await Ask.rows(g, "g")
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_TIMEOUT,
            "the query exceeded its deadline",
        )
        assert Ask.lines(logs, "GRAPH-QUERY-DEADLINE") == [
            "[VALIDATE GRAPH-QUERY-DEADLINE] query stopped at its deadline after 0 rows"
        ]

    async def test_the_configured_timeout_cap_bounds_the_request(self, db) -> None:
        capped = make(db, limits=graph_messages_pb2.GraphLimits(max_query_timeout_ms=5000))
        free = make(db)
        await Ask.seed(free, "g", 1)
        db.clock = Ticker(6.0)
        with pytest.raises(QueryRefusedError) as info:
            await Ask.rows(capped, "g", timeout_ms=30_000)
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT
        db.clock = Ticker(6.0)
        assert (await Ask.rows(free, "g", timeout_ms=30_000))[0] == 1

    @staticmethod
    def pages(frames: list[graph_dto_pb2.QueryResponse]) -> list[int]:
        """Rows per solution page.

        Args:
            frames: The query frames.

        Returns:
            The row count of each ``SolutionPage``.
        """
        return [len(f.solutions.rows) for f in frames if f.WhichOneof("frame") == "solutions"]

    async def test_a_page_holds_1000_rows(self, alice, logs: pytest.LogCaptureFixture) -> None:
        await Ask.seed(alice, "g", 1000)
        await Ask.seed(alice, "g", 1, start=1000)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            _, _, frames = await Ask.rows(alice, "g")
        assert self.pages(frames) == [1000, 1]
        assert Ask.lines(logs, "GRAPH-SOLUTION-PAGE") == ["[VALIDATE GRAPH-SOLUTION-PAGE] 1001 solutions in 2 pages"]

    async def test_a_page_holds_one_frame_and_a_solution_past_it_is_refused(self, db) -> None:
        size = graph_dto_pb2.Solution(values=[graph_messages_pb2.Term(iri=f"{EX}s0")]).ByteSize() + 4
        g = make(db, limits=graph_messages_pb2.GraphLimits(chunk_bytes=1024 + 2 * size))
        await Ask.seed(g, "g", 3)
        assert self.pages((await Ask.rows(g, "g"))[2]) == [2, 1]
        tight = make(db, limits=graph_messages_pb2.GraphLimits(chunk_bytes=1024 + size - 1))
        with pytest.raises(QueryRefusedError) as info:
            await Ask.rows(tight, "g")
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_RESULT_TOO_LARGE,
            "A solution runs past 1 MiB: no page holds it",
            ["Ask for SPARQL_TSV or SPARQL_JSON: they cut a row across chunks."],
        )

    async def test_a_named_query_without_budget_runs_on_the_named_query_default(self, db, monkeypatch) -> None:
        g = make(db)
        await Ask.seed(g, "g", 1)
        registered = await g.register_queries(
            graph_dto_pb2.RegisterQueriesRequest(
                queries=[graph_messages_pb2.NamedQuery(query_id="q", sparql="SELECT ?s WHERE { ?s ?p ?o }")]
            )
        )
        request = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=registered.query_set_sha256, query_id="q", graphs=Build.named("g")
        )
        db.clock = Ticker(2.0)
        assert [f async for f in g.run_named_query(request)][-1].trailer.row_count == 1
        monkeypatch.setattr(EmbeddedLimits, "named_query_budget_ms", 1000)
        db.clock = Ticker(2.0)
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in g.run_named_query(request)]
        assert info.value.reason == graph_enums_pb2.QUERY_TIMEOUT

    @pytest.mark.parametrize("timeout_ms", [0, 30_001])
    async def test_a_timeout_outside_1_to_30000_breaks_the_proto_rule(self, alice, timeout_ms: int) -> None:
        await Ask.seed(alice, "g", 1)
        with pytest.raises(
            GraphInvalidRequestError,
            match=r"^invalid QueryRequest: timeout_ms: must be greater than or equal to 1 and less than or equal to "
            r"30000$",
        ):
            await Ask.rows(alice, "g", timeout_ms=timeout_ms)


@pytest.mark.edge_case
class TestImportBytes:
    HEADER: ClassVar[dict[str, Any]] = {
        "mode": graph_enums_pb2.MERGE,
        "format": graph_enums_pb2.N_TRIPLES,
        "create_if_missing": True,
        "schema_mode": graph_enums_pb2.OPEN,
    }
    DOC: ClassVar[bytes] = b"<urn:a> <urn:p> <urn:b> .\n"

    async def test_an_import_of_exactly_the_cap_is_written(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_import_bytes=len(self.DOC)))
        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), declared_bytes=len(self.DOC), **self.HEADER)
        assert (await g.import_graph(header, [self.DOC[:10], self.DOC[10:]])).triples_added == 1

    async def test_declared_bytes_over_the_cap_are_judged_on_the_bytes_that_arrive(self, db) -> None:
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_import_bytes=len(self.DOC)))
        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), declared_bytes=len(self.DOC) + 1, **self.HEADER)
        with pytest.raises(RdfDocumentError) as info:
            await g.import_graph(header, [self.DOC])
        assert info.value.reason == graph_enums_pb2.RDF_PARSE
        assert db.graphs == {}

    async def test_chunks_past_the_cap_are_patch_too_large(self, db, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        g = make(db, limits=graph_messages_pb2.GraphLimits(max_import_bytes=len(self.DOC)))
        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), **self.HEADER)
        with pytest.raises(QuotaExceededError) as info:
            await g.import_graph(header, [self.DOC, b" "])
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            f"An import holds at most {len(self.DOC)} bytes",
            [],
        )
        assert Build.logged(caplog, "GRAPH-IMPORT-PATCH-TOO-LARGE") == [
            f"[VALIDATE GRAPH-IMPORT-PATCH-TOO-LARGE] import refused past {len(self.DOC)} bytes"
        ]
        assert db.graphs == {}

    async def test_a_merge_over_its_statement_cap_is_patch_too_large(self, db, caplog, monkeypatch) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        monkeypatch.setattr(EmbeddedLimits, "max_import_merge_triples", 2)
        g = make(db)
        doc = b"".join(f"<urn:s{i}> <urn:p> <urn:o> .\n".encode() for i in range(3))
        with pytest.raises(QuotaExceededError) as info:
            await g.import_graph(graph_dto_pb2.ImportHeader(ref=Build.ref(), **self.HEADER), [doc])
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.PATCH_TOO_LARGE,
            "A MERGE imports at most 2 triples",
            ["Import a larger document with mode REPLACE."],
        )
        assert Build.logged(caplog, "GRAPH-IMPORT-MERGE-CAP") == [
            "[VALIDATE GRAPH-IMPORT-MERGE-CAP] MERGE import refused past 2 statements"
        ]
        replace = graph_dto_pb2.ImportHeader(ref=Build.ref(), **{**self.HEADER, "mode": graph_enums_pb2.REPLACE})
        assert (await g.import_graph(replace, [doc])).triples_added == 3


@pytest.mark.edge_case
class TestGateLimits:
    @staticmethod
    def gate(**kw: Any) -> graph_messages_pb2.GateDefinition:
        """A gate over ``ex:bad`` values.

        Args:
            **kw: More gate fields.

        Returns:
            The gate.
        """
        return Build.gate("G", **kw)

    @pytest.mark.parametrize(
        ("scope", "budget_s"),
        [(graph_enums_pb2.LOCAL, 0.25), (graph_enums_pb2.PATH, 1.0), (graph_enums_pb2.GLOBAL, 10.0)],
    )
    def test_the_default_budget_is_met_and_passed(
        self, logs: pytest.LogCaptureFixture, scope: int, budget_s: float
    ) -> None:
        gate = EmbeddedGates.describe(self.gate(scope_class=scope))
        touched = set() if scope == graph_enums_pb2.LOCAL else None
        verdicts = []
        with logs.at_level(logging.INFO, logger="digitalkin"):
            for step in (budget_s, budget_s + 0.001):
                report = EmbeddedGates.evaluate(
                    [gate],
                    graph_enums_pb2.STAGE_EDIT,
                    "g",
                    "urn:dk:graph:g",
                    [],
                    touched,
                    None,
                    clock=Ticker(step),
                    described=True,
                )
                verdicts.append((report.verdicts[0].status, report.verdicts[0].over_budget))
        assert verdicts == [(graph_enums_pb2.PASS, False), (graph_enums_pb2.GATE_ERROR, True)]
        budget = int(budget_s * 1000)
        assert Ask.lines(logs, "GRAPH-GATE-BUDGETS") == [
            f"[VALIDATE GRAPH-GATE-BUDGETS] gate G took {budget + 1:.1f} ms, budget {budget} ms"
        ]

    def test_an_explicit_budget_wins(self) -> None:
        gate = EmbeddedGates.describe(self.gate(scope_class=graph_enums_pb2.GLOBAL, budget_ms=100))
        verdicts = [
            EmbeddedGates.evaluate(
                [gate],
                graph_enums_pb2.STAGE_EDIT,
                "g",
                "urn:dk:graph:g",
                [],
                None,
                None,
                clock=Ticker(s),
                described=True,
            ).verdicts[0]
            for s in (0.1, 0.101)
        ]
        assert [(v.status, v.over_budget) for v in verdicts] == [
            (graph_enums_pb2.PASS, False),
            (graph_enums_pb2.GATE_ERROR, True),
        ]

    @staticmethod
    def verdicts(
        gate: graph_messages_pb2.GateDefinition,
        touched: set[Any] | None,
        steps: tuple[float, ...],
        stage: int = graph_enums_pb2.STAGE_EDIT,
    ) -> list[tuple[int, bool, list[str]]]:
        """Evaluate a gate once per clock step, a LOCAL gate run once above 16 touched nodes.

        Args:
            gate: The gate.
            touched: The touched nodes (``None`` = audit).
            steps: Seconds per clock reading, one evaluation each.
            stage: The ``GateStage``.

        Returns:
            ``(status, over_budget, hints)`` per evaluation.
        """
        out = []
        for step in steps:
            verdict = EmbeddedGates.evaluate(
                [EmbeddedGates.describe(gate)],
                stage,
                "g",
                "urn:dk:graph:g",
                [],
                touched,
                None,
                clock=Ticker(step),
                described=True,
                batch_above=16,
            ).verdicts[0]
            out.append((verdict.status, verdict.over_budget, list(verdict.hints)))
        return out

    def test_an_explicit_budget_above_its_class_default_is_capped(self, logs: pytest.LogCaptureFixture) -> None:
        gate = self.gate(scope_class=graph_enums_pb2.LOCAL, budget_ms=900)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            verdicts = self.verdicts(gate, set(), (0.25, 0.251))
        assert verdicts == [
            (graph_enums_pb2.PASS, False, []),
            (graph_enums_pb2.GATE_ERROR, True, ["G: over its budget of 250 ms (fail closed)"]),
        ]
        assert (
            Ask.lines(logs, "GRAPH-GATE-BUDGET-CAP")
            == ["[VALIDATE GRAPH-GATE-BUDGET-CAP] gate G runs on 250 ms (own 900, stage STAGE_EDIT, one pass: False)"]
            * 2
        )

    @pytest.mark.parametrize(("budget_ms", "budget_s"), [(5000, 5.0), (None, 10.0)])
    def test_an_audit_caps_every_gate_at_the_global_default(
        self, logs: pytest.LogCaptureFixture, budget_ms: int | None, budget_s: float
    ) -> None:
        gate = self.gate(scope_class=graph_enums_pb2.LOCAL, **({} if budget_ms is None else {"budget_ms": budget_ms}))
        with logs.at_level(logging.INFO, logger="digitalkin"):
            verdicts = self.verdicts(gate, None, (budget_s, budget_s + 0.001), stage=graph_enums_pb2.STAGE_AUDIT)
        assert verdicts == [
            (graph_enums_pb2.PASS, False, []),
            (graph_enums_pb2.GATE_ERROR, True, [f"G: over its budget of {int(budget_s * 1000)} ms (fail closed)"]),
        ]
        assert Ask.lines(logs, "GRAPH-GATE-BUDGET-CAP") == []

    def test_an_audit_logs_only_an_explicit_budget_it_lowers(self, logs: pytest.LogCaptureFixture) -> None:
        gate = self.gate(scope_class=graph_enums_pb2.GLOBAL, budget_ms=20000)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            self.verdicts(gate, None, (0.0,), stage=graph_enums_pb2.STAGE_AUDIT)
        assert Ask.lines(logs, "GRAPH-GATE-BUDGET-CAP") == [
            "[VALIDATE GRAPH-GATE-BUDGET-CAP] gate G runs on 10000 ms (own 20000, stage STAGE_AUDIT, one pass: False)"
        ]

    @staticmethod
    def ask(
        sparql: str = f"ASK {{ GRAPH {{{{data}}}} {{ $focus <{EX}bad> ?o }} }}",
    ) -> graph_messages_pb2.GateDefinition:
        """A LOCAL ASK_FALSE gate.

        Args:
            sparql: Its query.

        Returns:
            The gate.
        """
        return Build.gate(
            "G", sparql=sparql, pass_when=graph_enums_pb2.ASK_FALSE, scope_class=graph_enums_pb2.LOCAL, budget_ms=100
        )

    def test_a_local_gate_run_once_has_the_global_budget_and_the_service_hint(self) -> None:
        gate = self.ask()
        touched = {ox.NamedNode(f"urn:n:{i}") for i in range(17)}
        assert self.verdicts(gate, touched, (10.0, 10.001)) == [
            (graph_enums_pb2.PASS, False, []),
            (graph_enums_pb2.GATE_ERROR, True, ["Import the document with REPLACE, or in smaller MERGEs."]),
        ]

    @pytest.mark.parametrize(
        ("pass_when", "failing"), [(graph_enums_pb2.ASK_TRUE, 499), (graph_enums_pb2.ASK_FALSE, 2)]
    )
    def test_an_ask_gate_past_500_nodes_runs_once_on_what_the_touched_nodes_match(
        self, logs: pytest.LogCaptureFixture, pass_when: int, failing: int
    ) -> None:
        gate = self.ask(f"ASK {{ GRAPH {{{{data}}}} {{ $focus <{EX}due> ?d }} }}")
        gate.pass_when = pass_when
        due = ox.NamedNode(f"{EX}due")
        content = [ox.Triple(ox.NamedNode(n), due, ox.Literal("x")) for n in ("urn:n:0", "urn:n:2", "urn:elsewhere")]
        touched = {ox.NamedNode(f"urn:n:{i}") for i in range(501)}
        with logs.at_level(logging.INFO, logger="digitalkin"):
            verdict = EmbeddedGates.evaluate(
                [gate], graph_enums_pb2.STAGE_EDIT, "g", "urn:dk:graph:g", content, touched, None, batch_above=16
            ).verdicts[0]
        assert (verdict.status, verdict.row_count) == (graph_enums_pb2.FAIL, failing)
        assert Ask.lines(logs, "GRAPH-GATE-BATCH") == [
            "[VALIDATE GRAPH-GATE-BATCH] gate G ran once over the graph for 501 touched nodes"
        ]
        assert Ask.lines(logs, "GRAPH-LOCAL-BATCH-CAP") == []

    @pytest.mark.parametrize(
        ("cap", "status", "hints"),
        [
            (2, graph_enums_pb2.FAIL, []),
            (
                1,
                graph_enums_pb2.GATE_ERROR,
                ["G: more than 1 nodes to ask one by one; write the gate as a SELECT (fail closed)"],
            ),
        ],
    )
    def test_an_audit_asks_a_local_ask_gate_about_every_subject(
        self, logs: pytest.LogCaptureFixture, monkeypatch, cap: int, status: int, hints: list[str]
    ) -> None:
        monkeypatch.setattr(EmbeddedLimits, "audit_ask_nodes", cap)
        gate = self.ask(f"ASK {{ GRAPH {{{{data}}}} {{ $focus <{EX}due> ?d }} }}")
        gate.pass_when = graph_enums_pb2.ASK_TRUE
        content = [
            ox.Triple(ox.NamedNode("urn:n:0"), ox.NamedNode(f"{EX}due"), ox.Literal("x")),
            ox.Triple(ox.NamedNode("urn:n:1"), ox.NamedNode(f"{EX}other"), ox.Literal("x")),
        ]
        with logs.at_level(logging.INFO, logger="digitalkin"):
            verdict = EmbeddedGates.evaluate(
                [gate], graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", content, None, None
            ).verdicts[0]
        assert (verdict.status, verdict.row_count, list(verdict.hints)) == (status, 1 if cap == 2 else 0, hints)
        assert Ask.lines(logs, "GRAPH-AUDIT-ASK-NODES") == [
            "[VALIDATE GRAPH-AUDIT-ASK-NODES] gate G asked about 2 subjects one by one"
        ]

    @pytest.mark.parametrize(
        "sparql",
        [
            f"ASK {{ GRAPH {{{{data}}}} {{ ?s <{EX}bad> ?o OPTIONAL {{ $focus <{EX}q> ?s }} }} }}",
            f"ASK {{ GRAPH {{{{data}}}} {{ {{ $focus <{EX}bad> ?o }} UNION {{ $focus <{EX}q> ?o }} }} }}",
            f"ASK {{ GRAPH {{{{data}}}} {{ $focus <{EX}bad> $this }} }}",
            f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }} OFFSET 1",
        ],
        ids=["focus in an optional", "focus in a union", "focus and this", "offset"],
    )
    @pytest.mark.parametrize(("nodes", "fails"), [(500, False), (501, True)])
    def test_a_gate_one_pass_would_change_fails_closed_past_500_nodes(
        self, logs: pytest.LogCaptureFixture, sparql: str, nodes: int, fails: bool
    ) -> None:
        gate = self.ask(sparql)
        if sparql.startswith("SELECT"):
            gate.pass_when = graph_enums_pb2.EMPTY
        touched = {ox.NamedNode(f"urn:n:{i}") for i in range(nodes)}
        with logs.at_level(logging.INFO, logger="digitalkin"):
            (verdict,) = self.verdicts(gate, touched, (0.0,))
        message = "the patch touches more than 500 nodes. Import the document with REPLACE, or in smaller MERGEs."
        assert verdict == (
            (graph_enums_pb2.GATE_ERROR, False, [f"G: {message} (fail closed)"])
            if fails
            else (graph_enums_pb2.PASS, False, [])
        )
        assert Ask.lines(logs, "GRAPH-LOCAL-BATCH-CAP") == (
            ["[VALIDATE GRAPH-LOCAL-BATCH-CAP] gate G: 501 nodes to check one by one, fail closed"] if fails else []
        )
        assert Ask.lines(logs, "GRAPH-GATE-BATCH") == []

    @pytest.mark.parametrize(("cap", "touched", "batched"), [(500, 19, False), (500, 20, True), (18, 19, True)])
    async def test_a_write_runs_a_local_gate_once_past_min_cap_and_its_graph_size_before_the_write(
        self, alice, logs: pytest.LogCaptureFixture, monkeypatch, cap: int, touched: int, batched: bool
    ) -> None:
        monkeypatch.setattr(EmbeddedLimits, "local_batch_max", cap)
        for start in range(0, 3990, 998):
            await Ask.seed(alice, "g", min(998, 3990 - start), start)
        gate = self.gate(
            scope_class=graph_enums_pb2.LOCAL,
            sparql=f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}bad> ?o }} }}",
        )
        request = Build.patch("g", Ask.USERS, *[(f"t{i}", "q", i) for i in range(touched)])
        request.call_gates.append(gate)
        with logs.at_level(logging.INFO, logger="digitalkin"):
            await alice.apply_patch(request)
        assert Ask.lines(logs, "GRAPH-GATE-BATCH") == (
            [f"[VALIDATE GRAPH-GATE-BATCH] gate G ran once over the graph for {touched} touched nodes"]
            if batched
            else []
        )

    @pytest.mark.parametrize(("max_rows", "reported"), [(None, 20), (1, 1), (50, 50)])
    async def test_a_gate_reports_up_to_max_rows_and_counts_them_all(
        self, alice, max_rows: int | None, reported: int
    ) -> None:
        await Ask.seed(alice, "g", 1)
        gate = self.gate() if max_rows is None else self.gate(max_rows=max_rows)
        request = Build.patch("g", Ask.USERS, *[(f"b{i}", "bad", i) for i in range(60)])
        request.call_gates.append(gate)
        with pytest.raises(GateViolationError) as info:
            await alice.apply_patch(request)
        verdict = info.value.gate_report.verdicts[0]
        assert (info.value.reason, verdict.status, verdict.row_count, len(verdict.rows)) == (
            graph_enums_pb2.GATE_VIOLATION,
            graph_enums_pb2.FAIL,
            60,
            reported,
        )

    @pytest.mark.parametrize("max_rows", [0, 51])
    async def test_max_rows_outside_1_to_50_breaks_the_proto_rule(self, alice, max_rows: int) -> None:
        with pytest.raises(
            GraphInvalidRequestError,
            match=r"^invalid RegisterGatesRequest: gates\.max_rows: must be greater than or equal to 1 and less "
            r"than or equal to 50$",
        ):
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[self.gate(max_rows=max_rows)]))

    @pytest.mark.timeout(120)
    async def test_the_benchmark_measure_keeps_a_gate_at_its_budget_and_refuses_one_over(
        self, logs: pytest.LogCaptureFixture
    ) -> None:
        request = graph_dto_pb2.RegisterGatesRequest(gates=[self.gate(scope_class=graph_enums_pb2.GLOBAL)])
        kept = await make(EmbeddedGraphDb(measure_gates=True, clock=Ticker(10.0))).register_gates(request)
        assert [g.gate_id for g in kept.gates] == ["G"]
        db = EmbeddedGraphDb(measure_gates=True, clock=Ticker(10.001))
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(DefinitionInvalidError) as info:
            await make(db).register_gates(request)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.GATE_DEFINITION_INVALID,
            "gate G took 10001 ms on a 100000-triple graph, over its budget",
        )
        assert Ask.lines(logs, "GRAPH-GATE-BENCH") == [
            "[VALIDATE GRAPH-GATE-BENCH] gate G took 10001 ms on the benchmark graph"
        ]
        assert db.gate_sets == {}


@pytest.mark.edge_case
class TestSparqlCaps:
    DEEP: ClassVar[str] = "{ " * 64 + "?s ?p ?o" + " }" * 64
    FLATTEN: ClassVar[list[str]] = ["Flatten the query: split nested groups, paths or expressions."]

    @staticmethod
    async def query(g: DefaultGraph, sparql: str) -> list[graph_dto_pb2.QueryResponse]:
        """Run a query over the personal graph ``g``.

        Args:
            g: The strategy.
            sparql: The query.

        Returns:
            The frames.
        """
        request = graph_dto_pb2.QueryRequest(sparql=sparql, graphs=Build.named("g"))
        return [f async for f in g.query(request)]

    async def test_an_unknown_function_is_a_definition_error_with_the_service_text(self, alice) -> None:
        await Ask.seed(alice, "g", 1)
        with pytest.raises(DefinitionInvalidError) as info:
            await self.query(alice, "SELECT ?s WHERE { ?s ?p ?o FILTER(<http://ex/fn>(?o)) }")
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_FUNCTION_UNSUPPORTED,
            "The function <http://ex/fn> is not supported",
            ["Only the SPARQL 1.1 built-ins and the XSD casts (xsd:integer(…), xsd:dateTime(…)…) are available."],
        )

    async def test_a_query_nested_past_64_is_refused_before_parsing(self, alice, logs) -> None:
        await Ask.seed(alice, "g", 1)
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await self.query(alice, f"SELECT * WHERE {{ {self.DEEP} }}")
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            "SPARQL nested more than 64 deep",
            self.FLATTEN,
        )
        assert Ask.lines(logs, "GRAPH-SPARQL-NESTING") == [
            "[VALIDATE GRAPH-SPARQL-NESTING] SPARQL nested past 64 refused"
        ]

    async def test_an_update_and_a_gate_nested_past_64_are_refused_as_queries_are(self, alice) -> None:
        await Ask.seed(alice, "g", 1)
        update = f"DELETE {{ ?s ?p ?o }} WHERE {{ {self.DEEP} }}"
        with pytest.raises(QueryRefusedError) as info:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update)
                )
            )
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.QUERY_REJECTED,
            "SPARQL nested more than 64 deep",
        )
        gate = Build.gate("G", sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {self.DEEP} }}")
        with pytest.raises(QueryRefusedError) as info:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            "SPARQL nested more than 64 deep",
            self.FLATTEN,
        )

    async def test_a_regex_pattern_past_256_characters_and_bad_flags_are_refused(self, alice, logs) -> None:
        await Ask.seed(alice, "g", 1)
        problem = "regex pattern of 257 characters: at most 256 are allowed"
        with logs.at_level(logging.INFO, logger="digitalkin"), pytest.raises(QueryRefusedError) as info:
            await self.query(alice, f'SELECT ?s WHERE {{ ?s ?p ?o FILTER(REGEX(STR(?o), "{"a" * 257}")) }}')
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            f"The query is refused: {problem}",
            [problem],
        )
        assert Ask.lines(logs, "GRAPH-REGEX-RULES") == [
            "[VALIDATE GRAPH-REGEX-RULES] 1 of 1 REGEX/REPLACE call(s) refused"
        ]
        with pytest.raises(QueryRefusedError) as info:
            await self.query(alice, 'SELECT ?s WHERE { ?s ?p ?o BIND(REPLACE(STR(?o), "a", "b", "g") AS ?r) }')
        assert (
            info.value.message == 'The query is refused: regex flags "g": only the flags i, s, m, x and q are allowed'
        )
        frames = await self.query(alice, f'SELECT ?s WHERE {{ ?s ?p ?o FILTER(REGEX(STR(?o), "{"a" * 256}", "is")) }}')
        assert frames[-1].trailer.row_count == 0

    async def test_an_update_where_and_a_gate_take_only_literal_regex_patterns(self, alice) -> None:
        await Ask.seed(alice, "g", 1)
        literal = "the pattern and flags of REGEX() must be string literals, checked before the query runs"
        update = f"INSERT {{ ?s <{EX}q> 1 }} WHERE {{ ?s ?p ?o FILTER(REGEX(STR(?o), STR(?p))) }}"
        with pytest.raises(QueryRefusedError) as info:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=update)
                )
            )
        assert (info.value.reason, info.value.message, info.value.hints) == (
            graph_enums_pb2.QUERY_REJECTED,
            literal,
            [],
        )
        gate = Build.gate("G", sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s ?p ?o FILTER(REGEX(STR(?o), STR(?p))) } }")
        with pytest.raises(DefinitionInvalidError) as info:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.GATE_DEFINITION_INVALID,
            f"G: the query is too costly to run on every write: {literal}",
        )

    async def test_rewritten_calls_nested_past_3_are_refused(self, alice) -> None:
        await Ask.seed(alice, "g", 1)
        with pytest.raises(QueryRefusedError) as info:
            await self.query(alice, 'SELECT ?s WHERE { ?s ?p ?o FILTER(STR(STR(isIRI(STR(?o)))) = "x") }')
        assert (info.value.message, info.value.hints) == (
            "The query is refused: STR, isIRI, isURI and isBLANK may be nested 3 deep at most",
            [
                "STR, isIRI, isURI and isBLANK may be nested 3 deep at most",
                "BIND the inner result to a variable and apply the next function to that variable.",
            ],
        )
        gate = Build.gate(
            "G", sparql='SELECT ?s WHERE { GRAPH {{data}} { ?s ?p ?o FILTER(STR(STR(STR(STR(?o)))) = "x") } }'
        )
        with pytest.raises(DefinitionInvalidError) as info:
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.GATE_DEFINITION_INVALID,
            "G: the query is too costly to run on every write: STR, isIRI, isURI and isBLANK may be nested 3 deep at most",
        )


@pytest.mark.unit
class TestNowClock:
    async def test_now_is_the_injected_wall_clock(self) -> None:
        fixed = dt.datetime(2031, 5, 6, 7, 8, 9, tzinfo=dt.UTC)
        g = make(EmbeddedGraphDb(now=lambda: fixed))
        sparql = "SELECT ?n WHERE { { SELECT ?n WHERE { BIND(NOW() AS ?n) } } }"
        gate = graph_messages_pb2.GateDefinition(
            gate_id="TIME", sparql=sparql, pass_when=graph_enums_pb2.EMPTY, severity=graph_enums_pb2.WARNING
        )
        sha = (await g.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
        await g.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref(), gate_set_sha256=sha, schema_mode=graph_enums_pb2.OPEN)
        )
        result = await g.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref(), whole_graph=True))
        assert result.report.evaluated_at.ToDatetime(dt.UTC) == fixed
        assert [r["n"] for r in result.report.verdicts[0].rows] == [
            '"2031-05-06T07:08:09Z"^^<http://www.w3.org/2001/XMLSchema#dateTime>'
        ]

    def test_with_now_skips_strings_iris_comments_and_variables(self) -> None:
        text = 'SELECT * WHERE { <urn:NOW()> ?p "NOW()" . BIND(now ( ) AS ?a) BIND(?now AS ?b) } # NOW()'
        out = GraphChecks.with_now(text, "T")
        assert out == 'SELECT * WHERE { <urn:NOW()> ?p "NOW()" . BIND(T AS ?a) BIND(?now AS ?b) } # NOW()'


@pytest.mark.unit
class TestPureChecks:
    @pytest.mark.parametrize("count", [0, 1000])
    def test_patch_operations_up_to_the_limit_pass(self, count: int) -> None:
        assert GraphChecks.patch_operations(count, 1000) is None
        assert GraphChecks.patch_operations(count, 1000, batch=True) is None

    @pytest.mark.parametrize(
        ("batch", "message"),
        [(False, "1001 operations, at most 1000"), (True, "1001 operations in the batch, at most 1000")],
    )
    def test_patch_operations_past_the_limit_are_refused(self, batch: bool, message: str) -> None:
        with pytest.raises(QuotaExceededError) as info:
            GraphChecks.patch_operations(1001, 1000, batch=batch)
        assert (info.value.reason, info.value.message) == (graph_enums_pb2.PATCH_TOO_LARGE, message)

    def test_dataset_graphs(self) -> None:
        assert GraphChecks.dataset_graphs(100, 100) is None
        with pytest.raises(DatasetTooLargeError) as info:
            GraphChecks.dataset_graphs(101, 100)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.DATASET_TOO_LARGE,
            "the dataset selects 101 graphs, at most 100",
        )

    @pytest.mark.parametrize("max_rows", [1, 50])
    def test_gate_max_rows_within_1_to_the_cap_pass(self, max_rows: int) -> None:
        assert GraphChecks.gate_max_rows(max_rows, 50) is None

    @pytest.mark.parametrize("max_rows", [0, 51])
    def test_gate_max_rows_outside_are_refused(self, max_rows: int) -> None:
        with pytest.raises(DefinitionInvalidError) as info:
            GraphChecks.gate_max_rows(max_rows, 50)
        assert (info.value.reason, info.value.message) == (
            graph_enums_pb2.GATE_DEFINITION_INVALID,
            f"max_rows is {max_rows}, it must be between 1 and 50",
        )
