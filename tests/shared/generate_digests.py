"""Generate ``digests.jsonl`` of the shared graph corpus.

Run from the repository root: ``uv run python tests/shared/generate_digests.py``. Every case gives the input of a
digest, the exact preimage as hex and its sha256. The preimages are written here with ``struct`` and plain string
operations, independently of ``digitalkin.services.graph.digests``: the format is the one documented there, and the
TypeScript back reproduces the same bytes.
"""

import hashlib
import json
import struct
from pathlib import Path
from typing import Any

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2


class DigestCases:
    """The cases of ``digests.jsonl``."""

    @staticmethod
    def u32(n: int) -> bytes:
        return struct.pack(">I", n)

    @classmethod
    def lp(cls, text: str) -> bytes:
        data = text.encode("utf-8")
        return cls.u32(len(data)) + data

    @classmethod
    def term(cls, term: dict[str, Any]) -> bytes:
        if "iri" in term:
            return b"I" + cls.lp(term["iri"])
        if "blank_node" in term:
            return b"B" + cls.lp(term["blank_node"])
        lit = term["literal"]
        return (
            b"L"
            + cls.lp(lit["lexical"])
            + cls.lp(lit.get("datatype", ""))
            + cls.lp(lit.get("language", ""))
            + cls.lp(lit.get("direction", ""))
        )

    @classmethod
    def bindings(cls, bindings: list[dict[str, Any]]) -> bytes:
        ordered = sorted(bindings, key=lambda b: b["name"].encode("utf-8"))
        return cls.u32(len(ordered)) + b"".join(cls.lp(b["name"]) + cls.term(b["value"]) for b in ordered)

    @classmethod
    def query_set(cls, spec: dict[str, Any]) -> bytes:
        out = cls.lp("dk.query-set.v2") + cls.lp(spec.get("ontology_sha256", ""))
        for q in sorted(spec["queries"], key=lambda q: q["query_id"].encode("utf-8")):
            out += cls.lp(q["query_id"]) + cls.lp(q.get("version", "")) + cls.lp(q["sparql_sha256"])
            out += cls.u32(q.get("budget_ms", 0))
            params = sorted(q.get("parameters", []), key=lambda p: p["name"].encode("utf-8"))
            out += cls.u32(len(params))
            for p in params:
                kind = graph_enums_pb2.QueryParameterKind.Value(p["kind"])
                out += cls.lp(p["name"]) + cls.u32(kind) + cls.lp(p.get("datatype", ""))
                out += b"\x01" if p.get("required") else b"\x00"
            out += cls.lp(q.get("description", ""))
        return out

    @classmethod
    def query(cls, spec: dict[str, Any]) -> bytes:
        return cls.lp("dk.query.v1") + cls.lp(spec["sparql"]) + cls.bindings(spec.get("bindings", []))

    @classmethod
    def named_query(cls, spec: dict[str, Any]) -> bytes:
        head = cls.lp("dk.named-query.v1") + cls.lp(spec["query_set_sha256"]) + cls.lp(spec["query_id"])
        return head + cls.bindings(spec.get("parameters", []))

    @classmethod
    def dataset(cls, spec: dict[str, Any]) -> bytes:
        out = cls.lp("dk.dataset.v1")
        if "graphs" in spec:
            out += b"G" + cls.u32(len(spec["graphs"]))
            for g in spec["graphs"]:
                target = (2, g["setup_version_id"]) if "setup_version_id" in g else (1, g.get("setup_id", ""))
                if "setup_id" not in g and "setup_version_id" not in g:
                    target = (0, "")
                out += cls.u32(graph_enums_pb2.GraphScope.Value(g["scope"])) + cls.lp(g["graph_id"])
                out += bytes([target[0]]) + cls.lp(target[1])
                out += (b"\x01" + cls.u32(g["at_version"])) if "at_version" in g else (b"\x00" + cls.u32(0))
            return out
        flt = spec["readable"]
        scopes = sorted(graph_enums_pb2.GraphScope.Value(s) for s in flt["scopes"])
        out += b"F" + cls.u32(len(scopes)) + b"".join(cls.u32(s) for s in scopes)
        out += (b"\x01" + cls.lp(flt["graph_id_prefix"])) if "graph_id_prefix" in flt else (b"\x00" + cls.lp(""))
        for key in ("responsible_user_ids", "graph_uids"):
            ids = sorted(flt.get(key, []), key=lambda i: i.encode("utf-8"))
            out += cls.u32(len(ids)) + b"".join(cls.lp(i) for i in ids)
        return out

    @staticmethod
    def sparql_text(spec: dict[str, Any]) -> bytes:
        return " ".join(spec["sparql"].split()).encode("utf-8")

    @classmethod
    def gate_report(cls, spec: dict[str, Any]) -> bytes:
        lines = []
        for g in spec["gates"]:
            sha = hashlib.sha256(" ".join(g["sparql"].split()).encode("utf-8")).hexdigest()
            pass_when = graph_enums_pb2.GatePassRule.Value(g["pass_when"])
            severity = graph_enums_pb2.GateSeverity.Value(g["severity"]) if g.get("severity") else 0
            lines.append(f"{g['gate_id']}|{sha}|{pass_when}|{severity}|{g.get('version', '')}")
        return "\n".join(sorted(lines)).encode("utf-8")

    @classmethod
    def gate_set(cls, spec: dict[str, Any]) -> bytes:
        out = cls.lp("dk.gate-set.v2") + cls.lp(spec.get("ontology_sha256", ""))
        for g in sorted(spec["gates"], key=lambda g: g["gate_id"].encode("utf-8")):
            sha = hashlib.sha256(" ".join(g["sparql"].split()).encode("utf-8")).hexdigest()
            severity = graph_enums_pb2.GateSeverity.Value(g["severity"]) if g.get("severity") else 0
            out += cls.lp(g["gate_id"]) + cls.lp(sha) + cls.u32(graph_enums_pb2.GatePassRule.Value(g["pass_when"]))
            out += (
                cls.u32(severity)
                + cls.lp(g.get("version", ""))
                + cls.u32(graph_enums_pb2.GateScopeClass.Value(g["scope_class"]))
            )
            out += cls.u32(g.get("budget_ms", 0)) + cls.u32(g.get("max_rows", 0))
            stages = sorted(graph_enums_pb2.GateStage.Value(n) for n in g.get("stages", []))
            out += cls.u32(len(stages)) + b"".join(cls.u32(n) for n in stages)
            patterns = sorted(g.get("graph_patterns", []), key=lambda p: p.encode("utf-8"))
            out += cls.u32(len(patterns)) + b"".join(cls.lp(p) for p in patterns) + cls.lp(g.get("description", ""))
        return out

    @classmethod
    def cases(cls) -> list[dict[str, Any]]:
        iri = lambda v: {"iri": v}  # ruff: ignore[lambda-assignment]
        raw: list[tuple[str, str, dict[str, Any]]] = [
            ("query-set-one", "query_set", {"queries": [{"query_id": "q1", "sparql_sha256": "a" * 64}]}),
            (
                "query-set-order-free",
                "query_set",
                {
                    "queries": [
                        {"query_id": "b", "sparql_sha256": "b" * 64, "budget_ms": 2500},
                        {
                            "query_id": "a",
                            "sparql_sha256": "a" * 64,
                            "parameters": [
                                {"name": "z", "kind": "PARAMETER_IRI"},
                                {"name": "n", "kind": "PARAMETER_LITERAL", "datatype": "xsd:integer", "required": True},
                            ],
                        },
                    ]
                },
            ),
            (
                "query-set-unicode-id-order",
                "query_set",
                {
                    "queries": [
                        {"query_id": "qé", "sparql_sha256": "c" * 64},
                        {"query_id": "qz", "sparql_sha256": "d" * 64},
                    ]
                },
            ),
            (
                "query-set-v2-full",
                "query_set",
                {
                    "ontology_sha256": "d" * 64,
                    "queries": [
                        {
                            "query_id": "by-name",
                            "version": "3",
                            "sparql_sha256": "e" * 64,
                            "budget_ms": 1200,
                            "parameters": [{"name": "who", "kind": "PARAMETER_TERM"}],
                            "description": "who has this name (é)",
                        }
                    ],
                },
            ),
            ("query-plain", "query", {"sparql": "SELECT * WHERE { ?s ?p ?o }"}),
            (
                "query-bindings-order-free",
                "query",
                {
                    "sparql": "SELECT ?s WHERE { ?s ?p ?o }",
                    "bindings": [
                        {"name": "p", "value": iri("http://example.org/p")},
                        {"name": "o", "value": {"literal": {"lexical": "café", "language": "fr"}}},
                        {"name": "b", "value": {"blank_node": "x1"}},
                        {
                            "name": "n",
                            "value": {
                                "literal": {"lexical": "7", "datatype": "http://www.w3.org/2001/XMLSchema#integer"}
                            },
                        },
                    ],
                },
            ),
            (
                "named-query-params",
                "named_query",
                {
                    "query_set_sha256": "e" * 64,
                    "query_id": "by-name",
                    "parameters": [
                        {"name": "who", "value": {"literal": {"lexical": "Ann"}}},
                        {"name": "kind", "value": iri("http://example.org/Person")},
                    ],
                },
            ),
            (
                "dataset-named-graphs",
                "dataset",
                {
                    "graphs": [
                        {"scope": "USERS", "graph_id": "notes"},
                        {"scope": "ORGANIZATIONS", "graph_id": "shared", "at_version": 3},
                        {"scope": "SETUP_VERSIONS", "graph_id": "cfg", "setup_id": "setups:s1"},
                        {"scope": "SETUP_VERSIONS", "graph_id": "cfg", "setup_version_id": "setup_versions:v1"},
                    ]
                },
            ),
            (
                "dataset-filter-order-free",
                "dataset",
                {
                    "readable": {
                        "scopes": ["ORGANIZATIONS", "USERS"],
                        "graph_id_prefix": "kg-",
                        "responsible_user_ids": ["users:b", "users:a"],
                        "graph_uids": ["graph:2", "graph:1"],
                    }
                },
            ),
            ("dataset-filter-no-prefix", "dataset", {"readable": {"scopes": ["USERS"]}}),
            (
                "gate-report-order-free",
                "gate_report",
                {
                    "gates": [
                        {
                            "gate_id": "G2",
                            "sparql": "ASK { ?s ?p ?o }",
                            "pass_when": "ASK_TRUE",
                            "severity": "WARNING",
                            "version": "2",
                        },
                        {
                            "gate_id": "G1",
                            "sparql": "SELECT ?s\n WHERE {\t?s ?p ?o }",
                            "pass_when": "EMPTY",
                            "severity": "BLOCKING",
                            "version": "1",
                        },
                    ]
                },
            ),
            (
                "gate-set-v2-one",
                "gate_set",
                {
                    "gates": [
                        {
                            "gate_id": "NO-BAD",
                            "sparql": "SELECT ?focus WHERE { GRAPH {{data}} { ?focus <urn:bad> ?o } }",
                            "pass_when": "EMPTY",
                            "version": "1",
                            "scope_class": "LOCAL",
                        }
                    ]
                },
            ),
            (
                "gate-set-v2-order-free",
                "gate_set",
                {
                    "ontology_sha256": "c" * 64,
                    "gates": [
                        {
                            "gate_id": "G2",
                            "sparql": "ASK { ?s ?p ?o }",
                            "pass_when": "ASK_TRUE",
                            "severity": "WARNING",
                            "version": "2",
                            "scope_class": "GLOBAL",
                            "budget_ms": 2500,
                            "max_rows": 7,
                            "stages": ["STAGE_AUDIT", "STAGE_EDIT"],
                            "graph_patterns": ["tmp-*", "kg-é*", "kg-*"],
                            "description": "every graph has a triple (é)",
                        },
                        {
                            "gate_id": "G1",
                            "sparql": "SELECT ?s\n WHERE {\t?s ?p ?o }",
                            "pass_when": "EMPTY",
                            "severity": "BLOCKING",
                            "version": "1",
                            "scope_class": "PATH",
                        },
                    ],
                },
            ),
            (
                "gate-set-v2-id-byte-order",
                "gate_set",
                {
                    "gates": [
                        {
                            "gate_id": "G_1",
                            "sparql": "ASK { ?s ?p ?o }",
                            "pass_when": "ASK_FALSE",
                            "version": "1",
                            "scope_class": "GLOBAL",
                        },
                        {
                            "gate_id": "G1",
                            "sparql": "ASK { ?s ?p ?o }",
                            "pass_when": "ASK_FALSE",
                            "version": "1",
                            "scope_class": "GLOBAL",
                        },
                        {
                            "gate_id": "G-1",
                            "sparql": "ASK { ?s ?p ?o }",
                            "pass_when": "ASK_FALSE",
                            "version": "1",
                            "scope_class": "GLOBAL",
                        },
                        {
                            "gate_id": "G:a",
                            "sparql": "ASK { ?s ?p ?o }",
                            "pass_when": "ASK_FALSE",
                            "version": "1",
                            "scope_class": "GLOBAL",
                        },
                    ]
                },
            ),
            ("sparql-whitespace", "sparql", {"sparql": "SELECT  *\n\tWHERE {  ?s ?p ?o  }\r\n"}),
        ]
        builders = {
            "query_set": cls.query_set,
            "query": cls.query,
            "named_query": cls.named_query,
            "dataset": cls.dataset,
            "gate_set": cls.gate_set,
            "gate_report": cls.gate_report,
            "sparql": cls.sparql_text,
        }
        out = []
        for case_id, kind, spec in raw:
            for q in spec.get("queries", []):
                for p in q.get("parameters", []):
                    p["datatype"] = p.get("datatype", "").replace("xsd:", "http://www.w3.org/2001/XMLSchema#")
                    if not p["datatype"]:
                        del p["datatype"]
            preimage = builders[kind](spec)
            out.append({
                "id": case_id,
                "kind": kind,
                "input": spec,
                "preimage_hex": preimage.hex(),
                "sha256": hashlib.sha256(preimage).hexdigest(),
            })
        return out


class Generator:
    """Write ``digests.jsonl`` next to this script."""

    @classmethod
    def run(cls) -> None:
        """Write the file."""
        cases = DigestCases.cases()
        lines = (json.dumps(c, ensure_ascii=False, separators=(", ", ": ")) for c in cases)
        (Path(__file__).parent / "digests.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"digests.jsonl: {len(cases)} cases")  # ruff: ignore[print]


if __name__ == "__main__":
    Generator.run()
