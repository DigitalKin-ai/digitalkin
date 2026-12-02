"""Replay of ``tests/shared/digests.jsonl``: the documented byte formats of the local digests."""

import importlib.util
import json
import operator
from pathlib import Path
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.gates import EmbeddedGates

SHARED = Path(__file__).parents[2] / "shared"


class Cases:
    """Loading and rebuilding the cases."""

    @staticmethod
    def load() -> list[dict[str, Any]]:
        return [json.loads(line) for line in (SHARED / "digests.jsonl").read_text(encoding="utf-8").splitlines()]

    @staticmethod
    def term(spec: dict[str, Any]) -> graph_messages_pb2.Term:
        if "iri" in spec:
            return graph_messages_pb2.Term(iri=spec["iri"])
        if "blank_node" in spec:
            return graph_messages_pb2.Term(blank_node=spec["blank_node"])
        return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(**spec["literal"]))

    @classmethod
    def bindings(cls, specs: list[dict[str, Any]]) -> list[graph_messages_pb2.Binding]:
        return [graph_messages_pb2.Binding(name=b["name"], value=cls.term(b["value"])) for b in specs]

    @classmethod
    def queries(cls, spec: dict[str, Any]) -> list[graph_messages_pb2.NamedQuery]:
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
                    query_id=q["query_id"], sparql_sha256=q["sparql_sha256"], parameters=params, **extra
                )
            )
        return out

    @classmethod
    def dataset(cls, spec: dict[str, Any]) -> graph_dto_pb2.QueryRequest:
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
            return GraphDigests.query_set_preimage(cls.queries(spec))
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
        spec = case["input"]
        kind = case["kind"]
        if kind == "query_set":
            return GraphDigests.query_set(cls.queries(spec))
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
        gates = [
            graph_messages_pb2.GateDefinition(
                gate_id=g["gate_id"],
                sparql=g["sparql"],
                pass_when=graph_enums_pb2.GatePassRule.Value(g["pass_when"]),
                severity=graph_enums_pb2.GateSeverity.Value(g["severity"]),
                version=g["version"],
            )
            for g in spec["gates"]
        ]
        return EmbeddedGates.set_sha(gates)


@pytest.mark.contract
class TestSharedDigests:
    @pytest.mark.parametrize("case", Cases.load(), ids=operator.itemgetter("id"))
    def test_digest(self, case: dict[str, Any]) -> None:
        assert Cases.digest(case) == case["sha256"]

    @pytest.mark.parametrize(
        "case", [c for c in Cases.load() if c["kind"] not in {"sparql", "gate_set"}], ids=operator.itemgetter("id")
    )
    def test_preimage_bytes(self, case: dict[str, Any]) -> None:
        assert Cases.preimage(case) is not None
        assert Cases.preimage(case).hex() == case["preimage_hex"]  # type: ignore[union-attr]

    def test_ids_are_unique(self) -> None:
        ids = [c["id"] for c in Cases.load()]
        assert len(ids) == len(set(ids))

    def test_generated_file_is_current(self) -> None:
        spec = importlib.util.spec_from_file_location("generate_digests", SHARED / "generate_digests.py")
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        assert Cases.load() == json.loads(json.dumps(module.DigestCases.cases())), (
            "re-run tests/shared/generate_digests.py (digests.jsonl is stale)"
        )


class TestOrderFree:
    def test_bindings_and_queries_in_any_order_hash_alike(self) -> None:
        a = Cases.bindings([{"name": "a", "value": {"iri": "urn:x"}}, {"name": "b", "value": {"iri": "urn:y"}}])
        assert GraphDigests.query("SELECT * {}", a) == GraphDigests.query("SELECT * {}", reversed(a))

    def test_fields_never_run_together(self) -> None:
        """The old format concatenated without separators: ('ab', 'c') collided with ('a', 'bc')."""
        one = Cases.bindings([{"name": "ab", "value": {"literal": {"lexical": "c"}}}])
        two = Cases.bindings([{"name": "a", "value": {"literal": {"lexical": "bc"}}}])
        assert GraphDigests.query("Q", one) != GraphDigests.query("Q", two)

    def test_dataset_is_part_of_the_digest(self) -> None:
        a = Cases.dataset({"graphs": [{"scope": "USERS", "graph_id": "a"}]})
        b = Cases.dataset({"graphs": [{"scope": "USERS", "graph_id": "b"}]})
        assert GraphDigests.dataset(a) != GraphDigests.dataset(b)
