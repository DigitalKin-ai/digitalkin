"""Replay of ``tests/shared/digests.jsonl``: the documented byte formats of the local digests."""

import hashlib
import json
import operator
import runpy
from pathlib import Path
from typing import Any, ClassVar

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.gates import EmbeddedGates

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(30)]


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
                    query_id=q["query_id"], sparql_sha256=q["sparql_sha256"], parameters=params, **extra
                )
            )
        return out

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
        """The digest our implementation computes."""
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


@pytest.mark.regression
class TestSharedDigests:
    @pytest.mark.parametrize("case", Cases.load(), ids=operator.itemgetter("id"))
    def test_digest(self, case: dict[str, Any]) -> None:
        assert Cases.digest(case) == case["sha256"]

    @pytest.mark.parametrize(
        "case", [c for c in Cases.load() if c["kind"] not in {"sparql", "gate_set"}], ids=operator.itemgetter("id")
    )
    def test_preimage_bytes_and_their_sha256(self, case: dict[str, Any]) -> None:
        preimage = Cases.preimage(case) or b""
        assert (preimage.hex(), hashlib.sha256(preimage).hexdigest()) == (case["preimage_hex"], case["sha256"])

    def test_eleven_cases_with_unique_ids(self) -> None:
        cases = Cases.load()
        assert (len(cases), len({c["id"] for c in cases})) == (11, 11)
        assert sorted(c["kind"] for c in cases) == sorted(
            ["query_set"] * 3 + ["dataset"] * 3 + ["query"] * 2 + ["named_query", "gate_set", "sparql"]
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
