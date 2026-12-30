"""Replay of ``tests/shared/digests.jsonl``: the documented byte formats of the local digests."""

import hashlib
import json
import operator
import runpy
from pathlib import Path
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req

from digitalkin.services.graph import DefaultGraph
from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.gates import EmbeddedGates

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Cases:
    """Loading and rebuilding the cases."""

    SHARED: ClassVar[Path] = Path(__file__).parents[2] / "shared"

    @classmethod
    def load(cls) -> list[dict[str, Any]]:
        """The cases of ``digests.jsonl``."""
        return [json.loads(line) for line in (cls.SHARED / "digests.jsonl").read_text(encoding="utf-8").splitlines()]

    @staticmethod
    def term(spec: dict[str, Any]) -> graph_messages_pb2.Term:
        """A term from its JSON form."""
        if "iri" in spec:
            return graph_messages_pb2.Term(iri=spec["iri"])
        if "blank_node" in spec:
            return graph_messages_pb2.Term(blank_node=spec["blank_node"])
        return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(**spec["literal"]))

    @classmethod
    def bindings(cls, specs: list[dict[str, Any]]) -> list[graph_messages_pb2.Binding]:
        """Bindings from their JSON form."""
        return [graph_messages_pb2.Binding(name=b["name"], value=cls.term(b["value"])) for b in specs]

    @classmethod
    def queries(cls, spec: dict[str, Any]) -> list[graph_messages_pb2.NamedQuery]:
        """Named queries from their JSON form."""
        out = []
        for q in spec["queries"]:
            params = [
                graph_messages_pb2.QueryParameter(
                    name=p["name"],
                    kind=graph_enums_pb2.QueryParameterKind.Value(p["kind"]),
                    required=p.get("required", False),
                    **({"datatype": p["datatype"]} if "datatype" in p else {}),
                )
                for p in q.get("parameters", [])
            ]
            extra = {"budget_ms": q["budget_ms"]} if "budget_ms" in q else {}
            out.append(
                graph_messages_pb2.NamedQuery(
                    query_id=q["query_id"],
                    version=q.get("version", ""),
                    description=q.get("description", ""),
                    sparql_sha256=q["sparql_sha256"],
                    parameters=params,
                    **extra,
                )
            )
        return out

    @staticmethod
    def gates(spec: dict[str, Any]) -> list[graph_messages_pb2.GateDefinition]:
        """Stored gates from their JSON form (``sparql_sha256`` derived from the ``sparql`` as the engine does)."""
        return [
            graph_messages_pb2.GateDefinition(
                gate_id=g["gate_id"],
                sparql=g["sparql"],
                sparql_sha256=GraphDigests.sparql(g["sparql"]),
                pass_when=graph_enums_pb2.GatePassRule.Value(g["pass_when"]),
                severity=graph_enums_pb2.GateSeverity.Value(g["severity"]) if "severity" in g else 0,
                version=g.get("version", ""),
                scope_class=graph_enums_pb2.GateScopeClass.Value(g["scope_class"]) if "scope_class" in g else 0,
                stages=[graph_enums_pb2.GateStage.Value(n) for n in g.get("stages", [])],
                graph_patterns=g.get("graph_patterns", []),
                description=g.get("description", ""),
                **{k: g[k] for k in ("budget_ms", "max_rows") if k in g},
            )
            for g in spec["gates"]
        ]

    @classmethod
    def dataset(cls, spec: dict[str, Any]) -> graph_dto_pb2.QueryRequest:
        """A query request carrying the dataset of ``spec``."""
        if "readable" in spec:
            flt = spec["readable"]
            return graph_dto_pb2.QueryRequest(
                readable=graph_dto_pb2.GraphFilter(
                    scopes=[graph_enums_pb2.GraphScope.Value(s) for s in flt["scopes"]],
                    responsible_user_ids=flt.get("responsible_user_ids", []),
                    graph_uids=flt.get("graph_uids", []),
                    **({"graph_id_prefix": flt["graph_id_prefix"]} if "graph_id_prefix" in flt else {}),
                )
            )
        graphs = []
        for g in spec["graphs"]:
            ref = graph_messages_pb2.GraphRef(
                scope=graph_enums_pb2.GraphScope.Value(g["scope"]),
                graph_id=g["graph_id"],
                **{k: g[k] for k in ("setup_id", "setup_version_id") if k in g},
            )
            dg = graph_messages_pb2.DatasetGraph(ref=ref)
            if "at_version" in g:
                dg.at_version = g["at_version"]
            graphs.append(dg)
        return graph_dto_pb2.QueryRequest(graphs=graph_dto_pb2.DatasetGraphs(graphs=graphs))

    @classmethod
    def preimage(cls, case: dict[str, Any]) -> bytes | None:
        """The preimage our implementation writes (``None`` for the text-only digests)."""
        spec = case["input"]
        kind = case["kind"]
        if kind == "query_set":
            return GraphDigests.query_set_preimage(cls.queries(spec), spec.get("ontology_sha256"))
        if kind == "gate_set":
            return GraphDigests.gate_set_preimage(cls.gates(spec), spec.get("ontology_sha256"))
        if kind == "query":
            return GraphDigests.query_preimage(spec["sparql"], cls.bindings(spec.get("bindings", [])))
        if kind == "named_query":
            return GraphDigests.named_query_preimage(
                spec["query_set_sha256"], spec["query_id"], cls.bindings(spec.get("parameters", []))
            )
        if kind == "dataset":
            return GraphDigests.dataset_preimage(cls.dataset(spec))
        return None

    @classmethod
    def digest(cls, case: dict[str, Any]) -> str:
        """The digest our implementation computes."""
        spec = case["input"]
        kind = case["kind"]
        if kind == "query_set":
            return GraphDigests.query_set(cls.queries(spec), spec.get("ontology_sha256"))
        if kind == "gate_set":
            return GraphDigests.gate_set(cls.gates(spec), spec.get("ontology_sha256"))
        if kind == "query":
            return GraphDigests.query(spec["sparql"], cls.bindings(spec.get("bindings", [])))
        if kind == "named_query":
            return GraphDigests.named_query(
                spec["query_set_sha256"], spec["query_id"], cls.bindings(spec.get("parameters", []))
            )
        if kind == "dataset":
            return GraphDigests.dataset(cls.dataset(spec))
        if kind == "sparql":
            return GraphDigests.sparql(spec["sparql"])
        return EmbeddedGates.set_sha(cls.gates(spec))


@pytest.mark.regression
class TestSharedDigests:
    @pytest.mark.parametrize("case", Cases.load(), ids=operator.itemgetter("id"))
    def test_digest(self, case: dict[str, Any]) -> None:
        assert Cases.digest(case) == case["sha256"]

    @pytest.mark.parametrize(
        "case", [c for c in Cases.load() if c["kind"] not in {"sparql", "gate_report"}], ids=operator.itemgetter("id")
    )
    def test_preimage_bytes_and_their_sha256(self, case: dict[str, Any]) -> None:
        preimage = Cases.preimage(case) or b""
        assert (preimage.hex(), hashlib.sha256(preimage).hexdigest()) == (case["preimage_hex"], case["sha256"])

    def test_fifteen_cases_with_unique_ids(self) -> None:
        cases = Cases.load()
        assert (len(cases), len({c["id"] for c in cases})) == (15, 15)
        assert sorted(c["kind"] for c in cases) == sorted(
            ["query_set"] * 4
            + ["gate_set"] * 3
            + ["dataset"] * 3
            + ["query"] * 2
            + ["named_query", "gate_report", "sparql"]
        )

    def test_generated_file_is_current(self) -> None:
        """Re-run ``tests/shared/generate_digests.py`` when this fails (``digests.jsonl`` is stale)."""
        generator = runpy.run_path(str(Cases.SHARED / "generate_digests.py"))["DigestCases"]
        assert Cases.load() == json.loads(json.dumps(generator.cases()))


@pytest.mark.contract
class TestOrderFree:
    def test_bindings_in_any_order_have_one_preimage(self) -> None:
        a = Cases.bindings([{"name": "a", "value": {"iri": "urn:x"}}, {"name": "b", "value": {"iri": "urn:y"}}])
        expected = (
            b"\x00\x00\x00\x0bdk.query.v1\x00\x00\x00\x0bSELECT * {}\x00\x00\x00\x02"
            b"\x00\x00\x00\x01aI\x00\x00\x00\x05urn:x\x00\x00\x00\x01bI\x00\x00\x00\x05urn:y"
        )
        assert (
            GraphDigests.query_preimage("SELECT * {}", a)
            == GraphDigests.query_preimage("SELECT * {}", a[::-1])
            == expected
        )
        assert GraphDigests.query("SELECT * {}", a[::-1]) == hashlib.sha256(expected).hexdigest()

    def test_fields_are_length_prefixed_so_they_never_run_together(self) -> None:
        """The old format concatenated without separators: ('ab', 'c') collided with ('a', 'bc')."""
        one = Cases.bindings([{"name": "ab", "value": {"literal": {"lexical": "c"}}}])
        two = Cases.bindings([{"name": "a", "value": {"literal": {"lexical": "bc"}}}])
        head = b"\x00\x00\x00\x0bdk.query.v1\x00\x00\x00\x01Q\x00\x00\x00\x01"
        tail = b"\x00" * 12
        assert GraphDigests.query_preimage("Q", one) == head + b"\x00\x00\x00\x02abL\x00\x00\x00\x01c" + tail
        assert GraphDigests.query_preimage("Q", two) == head + b"\x00\x00\x00\x01aL\x00\x00\x00\x02bc" + tail

    def test_the_graph_id_is_part_of_the_dataset_preimage(self) -> None:
        preimages = [
            GraphDigests.dataset_preimage(Cases.dataset({"graphs": [{"scope": "USERS", "graph_id": g}]})) for g in "ab"
        ]
        assert preimages == [
            b"\x00\x00\x00\rdk.dataset.v1G\x00\x00\x00\x01\x00\x00\x00\x03\x00\x00\x00\x01" + g + b"\x00" * 10
            for g in (b"a", b"b")
        ]


@pytest.mark.contract
class TestRegisteredSetIds:
    """``dk.gate-set.v2`` and ``dk.query-set.v2``: every field of a registered set is part of its id."""

    GATE: ClassVar[dict[str, Any]] = {
        "gate_id": "G",
        "sparql": "SELECT ?focus WHERE { GRAPH {{data}} { ?focus <urn:bad> ?o } }",
        "pass_when": graph_enums_pb2.EMPTY,
        "severity": graph_enums_pb2.BLOCKING,
        "version": "2",
        "stages": [graph_enums_pb2.STAGE_EDIT],
        "graph_patterns": ["a-*"],
        "max_rows": 5,
        "scope_class": graph_enums_pb2.LOCAL,
        "budget_ms": 100,
        "description": "d",
    }
    GATE_CHANGES: ClassVar[dict[str, Any]] = {
        "gate_id": "H",
        "sparql": "SELECT ?focus WHERE { GRAPH {{data}} { ?focus <urn:worse> ?o } }",
        "pass_when": graph_enums_pb2.ASK_FALSE,
        "severity": graph_enums_pb2.WARNING,
        "version": "3",
        "stages": [graph_enums_pb2.STAGE_EDIT, graph_enums_pb2.STAGE_AUDIT],
        "graph_patterns": ["a-*", "b-*"],
        "max_rows": 6,
        "scope_class": graph_enums_pb2.PATH,
        "budget_ms": 101,
        "description": "e",
    }
    QUERY: ClassVar[dict[str, Any]] = {
        "query_id": "q",
        "version": "1",
        "sparql": "SELECT ?s WHERE { ?s ?p ?o }",
        "budget_ms": 100,
        "description": "d",
    }
    QUERY_CHANGES: ClassVar[dict[str, Any]] = {
        "query_id": "r",
        "version": "2",
        "sparql": "SELECT ?o WHERE { ?s ?p ?o }",
        "budget_ms": 101,
        "description": "e",
    }

    @classmethod
    def stored(cls, **changes: Any) -> graph_messages_pb2.GateDefinition:
        """The base gate as a registered set stores it, ``changes`` applied."""
        fields = {**cls.GATE, **changes}
        return graph_messages_pb2.GateDefinition(**fields, sparql_sha256=GraphDigests.sparql(fields["sparql"]))

    @classmethod
    def query(cls, **changes: Any) -> graph_messages_pb2.NamedQuery:
        """The base query as a registered set stores it, ``changes`` applied."""
        fields = {**cls.QUERY, **changes}
        return graph_messages_pb2.NamedQuery(**fields, sparql_sha256=GraphDigests.sparql(fields["sparql"]))

    @pytest.mark.parametrize("field", sorted(GATE_CHANGES))
    def test_a_gate_set_differing_by_one_field_has_another_id(self, field: str) -> None:
        base = GraphDigests.gate_set([self.stored()])
        assert GraphDigests.gate_set([self.stored(**{field: self.GATE_CHANGES[field]})]) != base

    @pytest.mark.parametrize(
        "field", ["stages", "graph_patterns", "max_rows", "scope_class", "budget_ms", "description", "version"]
    )
    async def test_the_service_gives_another_id_to_a_gate_set_differing_by_one_field(
        self, field: str, alice: DefaultGraph
    ) -> None:
        ids = []
        for gate in (self.GATE, {**self.GATE, field: self.GATE_CHANGES[field]}):
            request = graph_dto_pb2.RegisterGatesRequest(gates=[graph_messages_pb2.GateDefinition(**gate)])
            ids.append((await alice.register_gates(request)).gate_set_sha256)
        assert ids[0] != ids[1]

    @pytest.mark.parametrize("field", ["version", "budget_ms", "description"])
    async def test_the_service_gives_another_id_to_a_query_set_differing_by_one_field(
        self, field: str, alice: DefaultGraph
    ) -> None:
        ids = []
        for query in (self.QUERY, {**self.QUERY, field: self.QUERY_CHANGES[field]}):
            request = graph_dto_pb2.RegisterQueriesRequest(queries=[graph_messages_pb2.NamedQuery(**query)])
            ids.append((await alice.register_queries(request)).query_set_sha256)
        assert ids[0] != ids[1]

    async def test_the_service_gives_another_id_to_the_same_sets_under_another_ontology(
        self, alice: DefaultGraph
    ) -> None:
        pinned = [await Build.pin(alice), await Build.pin(alice, f"<{EX}Other> <{Req.RDF_TYPE}> <{Req.OWL}Class> .\n")]
        gates = [graph_messages_pb2.GateDefinition(**self.GATE)]
        queries = [graph_messages_pb2.NamedQuery(**self.QUERY)]
        extras: list[dict[str, str]] = [{}, {"ontology_sha256": pinned[0]}, {"ontology_sha256": pinned[1]}]
        gate_ids = {
            (await alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=gates, **e))).gate_set_sha256
            for e in extras
        }
        query_ids = {
            (await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=queries, **e))).query_set_sha256
            for e in extras
        }
        assert (len(pinned), len(set(pinned)), len(gate_ids), len(query_ids)) == (2, 2, 3, 3)

    def test_a_gate_set_differing_by_its_ontology_has_another_id(self) -> None:
        ids = {GraphDigests.gate_set([self.stored()], o) for o in (None, "a" * 64, "b" * 64)}
        assert len(ids) == 3
        assert GraphDigests.gate_set([self.stored()]) == GraphDigests.gate_set([self.stored()], "")

    def test_a_gate_set_does_not_depend_on_the_order_of_gates_stages_and_patterns(self) -> None:
        one = self.stored(gate_id="A", stages=[2, 4], graph_patterns=["x", "y"])
        two = self.stored(gate_id="B")
        shuffled = self.stored(gate_id="A", stages=[4, 2], graph_patterns=["y", "x"])
        assert GraphDigests.gate_set([one, two]) == GraphDigests.gate_set([two, shuffled])

    @pytest.mark.parametrize("field", sorted(set(QUERY_CHANGES) - {"sparql"}) + ["sparql"])
    def test_a_query_set_differing_by_one_field_has_another_id(self, field: str) -> None:
        base = GraphDigests.query_set([self.query()])
        assert GraphDigests.query_set([self.query(**{field: self.QUERY_CHANGES[field]})]) != base

    def test_a_query_set_differing_by_its_ontology_has_another_id(self) -> None:
        ids = {GraphDigests.query_set([self.query()], o) for o in (None, "a" * 64, "b" * 64)}
        assert len(ids) == 3
        assert GraphDigests.query_set([self.query()]) == GraphDigests.query_set([self.query()], "")

    def test_the_gate_set_layout_is_the_documented_one(self) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="G",
            sparql_sha256="a" * 64,
            pass_when=graph_enums_pb2.EMPTY,
            severity=graph_enums_pb2.WARNING,
            version="1",
            scope_class=graph_enums_pb2.GLOBAL,
            budget_ms=7,
            max_rows=3,
            stages=[graph_enums_pb2.STAGE_AUDIT, graph_enums_pb2.STAGE_EDIT],
            graph_patterns=["b", "a"],
            description="é",
        )
        expected = (
            b"\x00\x00\x00\x0edk.gate-set.v2"
            + b"\x00\x00\x00\x03abc"
            + b"\x00\x00\x00\x01G"
            + b"\x00\x00\x00\x40"
            + b"a" * 64
            + b"\x00\x00\x00\x01"
            + b"\x00\x00\x00\x02"
            + b"\x00\x00\x00\x011"
            + b"\x00\x00\x00\x03"
            + b"\x00\x00\x00\x07"
            + b"\x00\x00\x00\x03"
            + b"\x00\x00\x00\x02\x00\x00\x00\x02\x00\x00\x00\x04"
            + b"\x00\x00\x00\x02\x00\x00\x00\x01a\x00\x00\x00\x01b"
            + b"\x00\x00\x00\x02\xc3\xa9"
        )
        assert GraphDigests.gate_set_preimage([gate], "abc") == expected

    def test_the_query_set_layout_is_the_documented_one(self) -> None:
        query = graph_messages_pb2.NamedQuery(
            query_id="q",
            version="2",
            sparql_sha256="a" * 64,
            budget_ms=9,
            parameters=[
                graph_messages_pb2.QueryParameter(
                    name="n", kind=graph_enums_pb2.PARAMETER_LITERAL, datatype="d", required=True
                )
            ],
            description="é",
        )
        expected = (
            b"\x00\x00\x00\x0fdk.query-set.v2"
            + b"\x00\x00\x00\x00"
            + b"\x00\x00\x00\x01q"
            + b"\x00\x00\x00\x012"
            + b"\x00\x00\x00\x40"
            + b"a" * 64
            + b"\x00\x00\x00\x09"
            + b"\x00\x00\x00\x01\x00\x00\x00\x01n\x00\x00\x00\x02\x00\x00\x00\x01d\x01"
            + b"\x00\x00\x00\x02\xc3\xa9"
        )
        assert GraphDigests.query_set_preimage([query]) == expected
