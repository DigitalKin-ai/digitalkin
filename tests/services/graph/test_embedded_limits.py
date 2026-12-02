"""The defaults of the local engine are the shared ``limits.json``, and the engine decides like the TS service."""

import dataclasses
import datetime as dt
import json
from pathlib import Path

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import Build, make

from digitalkin.services.graph import EmbeddedGraphDb, GraphInvalidRequestError, GraphServiceError
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.limits import EmbeddedLimits

SHARED = json.loads(Path(__file__).parents[2].joinpath("shared/limits.json").read_text())
USERS = graph_enums_pb2.USERS


class TestSharedFile:
    def test_code_defaults_equal_the_shared_file(self) -> None:
        shared = SHARED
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
            "bench_nodes": shared["gates"]["bench_nodes"],
            "named_query_budget_ms": shared["named_query"]["default_budget_ms"],
            "at_version_rebuild_ms": shared["at_version"]["rebuild_deadline_ms"],
        }
        assert dataclasses.asdict(EmbeddedLimits()) == flat

    def test_the_strategy_limits_are_those_defaults(self, db: EmbeddedGraphDb) -> None:
        limits = make(db).limits
        assert {f.name: v for f, v in limits.ListFields()} == SHARED["limits"]

    def test_the_db_takes_its_engine_numbers_from_them(self) -> None:
        db = EmbeddedGraphDb()
        assert (db.engine_slots, db.engine_queue, db.overdue_hold_s, db.org_places) == (8, 32, 300, 3)

    def test_the_default_budgets_follow_the_scope_class(self) -> None:
        budgets = SHARED["gates"]["budget_ms"]
        assert {
            "LOCAL": EmbeddedGates.default_budget(graph_enums_pb2.LOCAL),
            "PATH": EmbeddedGates.default_budget(graph_enums_pb2.PATH),
            "GLOBAL": EmbeddedGates.default_budget(graph_enums_pb2.GLOBAL),
        } == budgets


class Ticker:
    """A monotonic clock that advances by ``step`` at each reading."""

    def __init__(self, step: float) -> None:
        self.at, self.step = 0.0, step

    def __call__(self) -> float:
        self.at += self.step
        return self.at


class TestGateBudgets:
    @staticmethod
    def gate(**kw) -> graph_messages_pb2.GateDefinition:
        return graph_messages_pb2.GateDefinition(
            gate_id="G",
            sparql="SELECT ?s WHERE { GRAPH {{data}} { ?s <http://example.org/bad> ?o } }",
            pass_when=graph_enums_pb2.EMPTY,
            **kw,
        )

    @pytest.mark.parametrize(
        ("scope", "step", "over"),
        [
            (graph_enums_pb2.LOCAL, 0.3, True),
            (graph_enums_pb2.LOCAL, 0.2, False),
            (graph_enums_pb2.PATH, 1.2, True),
            (graph_enums_pb2.PATH, 0.9, False),
            (graph_enums_pb2.GLOBAL, 10.5, True),
            (graph_enums_pb2.GLOBAL, 9.0, False),
        ],
    )
    def test_default_budget_is_enforced_with_the_injected_clock(self, scope: int, step: float, over: bool) -> None:
        gate = EmbeddedGates.describe(self.gate(scope_class=scope))
        touched = None if scope != graph_enums_pb2.LOCAL else set()
        report = EmbeddedGates.evaluate(
            [gate], 1, "g", "urn:dk:graph:g", [], touched, None, clock=Ticker(step), described=True
        )
        verdict = report.verdicts[0]
        assert verdict.over_budget is over
        assert (verdict.status == graph_enums_pb2.GATE_ERROR) is over

    def test_an_explicit_budget_wins(self) -> None:
        gate = EmbeddedGates.describe(self.gate(scope_class=graph_enums_pb2.GLOBAL, budget_ms=100))
        report = EmbeddedGates.evaluate(
            [gate], 1, "g", "urn:dk:graph:g", [], None, None, clock=Ticker(0.2), described=True
        )
        assert report.verdicts[0].over_budget

    async def test_max_rows_over_the_cap_is_refused_at_registration(self, alice) -> None:
        with pytest.raises(GraphInvalidRequestError, match="max_rows"):  # the proto validation, before the engine
            await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[self.gate(max_rows=51)]))

    def test_the_pure_check_refuses_max_rows_over_the_cap(self) -> None:
        GraphChecks.gate_max_rows(50, 50)
        with pytest.raises(GraphServiceError) as info:
            GraphChecks.gate_max_rows(51, 50)
        assert info.value.reason == graph_enums_pb2.GATE_DEFINITION_INVALID

    async def test_gate_measure_on_the_benchmark_graph_is_optional_and_refuses_a_slow_gate(self) -> None:
        db = EmbeddedGraphDb(measure_gates=True, clock=Ticker(30.0))  # every reading is 30 s later: over any budget
        g = make(db)
        with pytest.raises(GraphServiceError) as info:
            await g.register_gates(
                graph_dto_pb2.RegisterGatesRequest(gates=[self.gate(scope_class=graph_enums_pb2.GLOBAL)])
            )
        assert info.value.reason == graph_enums_pb2.GATE_DEFINITION_INVALID
        assert (
            await make(EmbeddedGraphDb()).register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[self.gate()]))
        ).gate_set_sha256


class TestNowClock:
    async def test_now_is_the_injected_wall_clock(self) -> None:
        fixed = dt.datetime(2031, 5, 6, 7, 8, 9, tzinfo=dt.UTC)
        db = EmbeddedGraphDb(now=lambda: fixed)
        g = make(db)
        sparql = "SELECT ?n WHERE { { SELECT ?n WHERE { BIND(NOW() AS ?n) } } }"
        gate = graph_messages_pb2.GateDefinition(
            gate_id="TIME", sparql=sparql, pass_when=graph_enums_pb2.EMPTY, severity=graph_enums_pb2.WARNING
        )
        sha = (await g.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256
        await g.create_graph(
            graph_dto_pb2.CreateGraphRequest(
                ref=Build.ref("g", USERS), gate_set_sha256=sha, schema_mode=graph_enums_pb2.OPEN
            )
        )
        result = await g.validate(graph_dto_pb2.ValidateRequest(ref=Build.ref("g", USERS), whole_graph=True))
        assert result.report.evaluated_at.ToDatetime(dt.UTC) == fixed
        row = result.report.verdicts[0].rows[0]["n"]
        assert row.startswith('"2031-05-06T07:08:09Z"^^')

    def test_with_now_skips_strings_iris_comments_and_variables(self) -> None:
        text = 'SELECT * WHERE { <urn:NOW()> ?p "NOW()" . BIND(now ( ) AS ?a) BIND(?now AS ?b) } # NOW()'
        out = GraphChecks.with_now(text, "T")
        assert out == 'SELECT * WHERE { <urn:NOW()> ?p "NOW()" . BIND(T AS ?a) BIND(?now AS ?b) } # NOW()'


class TestPureChecks:
    def test_patch_operations(self) -> None:
        GraphChecks.patch_operations(1000, 1000)
        with pytest.raises(GraphServiceError) as info:
            GraphChecks.patch_operations(1001, 1000, batch=True)
        assert info.value.reason == graph_enums_pb2.PATCH_TOO_LARGE

    def test_dataset_graphs(self) -> None:
        GraphChecks.dataset_graphs(100, 100)
        with pytest.raises(GraphServiceError) as info:
            GraphChecks.dataset_graphs(101, 100)
        assert info.value.reason == graph_enums_pb2.DATASET_TOO_LARGE
