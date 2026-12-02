"""Shared-corpus files written from the generator: verdict and hash cases, and the load graph index."""

import hashlib
import json
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.testing.gates import GateEvaluator
from digitalkin.services.graph.testing.instances import InstanceGenerator
from digitalkin.services.graph.testing.load import LoadGraph
from digitalkin.services.graph.testing.mutations import MutationReport, MutationRunner
from digitalkin.services.graph.testing.schema import DefaultSchema


class SharedCases:
    """Cases in the format of ``verdicts.jsonl`` and ``hashes.jsonl``, built from direct pyoxigraph verdicts."""

    @staticmethod
    def gate(gate: graph_messages_pb2.GateDefinition) -> dict[str, str]:
        """Describe a gate as a ``call_gates`` entry.

        Args:
            gate: The gate.

        Returns:
            The entry.
        """
        out = {"gate_id": gate.gate_id, "sparql": gate.sparql, "pass_when": "EMPTY"}
        if gate.severity == graph_enums_pb2.WARNING:
            out["severity"] = "WARNING"
        out["scope_class"] = graph_enums_pb2.GateScopeClass.Name(gate.scope_class)
        return out

    @classmethod
    def verdict(
        cls,
        case_id: str,
        gates: Iterable[graph_messages_pb2.GateDefinition],
        triples: Iterable[ox.Triple],
        note: str,
    ) -> dict[str, Any]:
        """Write a patch of a whole graph onto an empty one; the expectation is the direct evaluation.

        Args:
            case_id: The case id.
            gates: The call gates.
            triples: The patch content.
            note: What the case shows.

        Returns:
            The case.
        """
        gates = list(gates)
        content = frozenset(triples)
        verdicts = GateEvaluator.verdicts(GateEvaluator.unbudgeted(gates), content)
        refused = any(
            v.status != graph_enums_pb2.PASS and g.severity != graph_enums_pb2.WARNING
            for v, g in zip(verdicts, gates, strict=True)
        )
        expect: dict[str, Any] = {
            "outcome": "refused" if refused else "committed",
            "triples_after": 0 if refused else len(content),
            "verdicts": [
                {"gate_id": v.gate_id, "status": graph_enums_pb2.GateStatus.Name(v.status), "row_count": v.row_count}
                for v in verdicts
            ],
        }
        if refused:
            expect["reason"] = "GATE_VIOLATION"
        return {
            "id": case_id,
            "graph": "",
            "patch": {"add": LoadGraph.ntriples(content)},
            "call_gates": [cls.gate(g) for g in gates],
            "expect": expect,
            "note": note,
        }

    @classmethod
    def mutations(cls, report: MutationReport) -> list[dict[str, Any]]:
        """Two cases per proof: the breaking edit (refused or FAIL) and the neighbour (PASS).

        Args:
            report: A mutation run.

        Returns:
            The cases, ids unique.
        """
        out: list[dict[str, Any]] = []
        seen: set[str] = set()
        for p in report.proofs:
            if not p.ok:
                continue
            base = f"gen-{p.gate_id}-{p.label}"
            n = 1
            while f"{base}-{n}" in seen:
                n += 1
            seen.add(f"{base}-{n}")
            gate = report.gates[p.gate_id]
            for side, triples in (("break", p.broken), ("pass", p.neighbour)):
                if triples:
                    note = f"{p.component} ({p.label}) on a {p.base} instance: the gate must {side}"
                    out.append(cls.verdict(f"{base}-{n}-{side}", [gate], triples, note))
        return out

    @classmethod
    def instances(
        cls, gates: Iterable[graph_messages_pb2.GateDefinition], instances: Mapping[ox.NamedNode, frozenset[ox.Triple]]
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Verdict cases (every gate passes) and one hash case per generated instance.

        A call carries at most 10 gates (``ApplyPatchRequest.call_gates``), so the compiled gate set is split into
        consecutive chunks of 10, one case per chunk: together they hold the instance against every gate.

        Args:
            gates: Every compiled gate.
            instances: The generated instances.

        Returns:
            (verdict cases, hash cases).
        """
        gates = list(gates)
        verdicts, hashes = [], []
        for kind in sorted(instances, key=str):
            triples = instances[kind]
            name = kind.value.rsplit("/", 1)[-1].rsplit("#", 1)[-1]
            chunks = [gates[i : i + 10] for i in range(0, len(gates), 10)]
            for n, chunk in enumerate(chunks, 1):
                case_id = f"gen-valid-{name}" if len(chunks) == 1 else f"gen-valid-{name}-{n}"
                note = f"a generated {name}: every gate passes" + (
                    f" (chunk {n} of {len(chunks)})" if len(chunks) > 1 else ""
                )
                verdicts.append(cls.verdict(case_id, chunk, triples, note))
            hashes.append({
                "id": f"gen-instance-{name}",
                "format": "nt",
                "graph": LoadGraph.ntriples(triples),
                "sha256": GraphCanonicalizer.digest(triples),
                "note": f"a generated {name}",
            })
        return verdicts, hashes


class SharedFiles:
    """The generated files under ``tests/shared``."""

    SEED = 20261125
    SIZES = (1000, 10000, 100000)
    NAMES: Mapping[int, str] = {1000: "1k", 10000: "10k", 100000: "100k"}

    @classmethod
    def lines(cls, cases: Iterable[Mapping[str, Any]]) -> str:
        """Write JSON Lines.

        Args:
            cases: The objects.

        Returns:
            One object per line.
        """
        return "".join(json.dumps(c, ensure_ascii=False) + "\n" for c in cases)

    @classmethod
    def graph_entry(cls, nodes: int, triples: list[ox.Triple]) -> dict[str, Any]:
        """Describe a load graph for ``graphs.jsonl``.

        Args:
            nodes: Its node count.
            triples: Its triples.

        Returns:
            The entry: seed, size, hash, the command that regenerates it and, for the 1k graph, the file.
        """
        name = cls.NAMES[nodes]
        schema = DefaultSchema.ONTOLOGY + DefaultSchema.SHAPES
        entry: dict[str, Any] = {
            "id": f"load-{name}",
            "nodes": nodes,
            "seed": cls.SEED,
            "triples": len(triples),
            "sha256": GraphCanonicalizer.digest(triples),
            "schema": "digitalkin.services.graph.testing.schema.DefaultSchema",
            "schema_sha256": hashlib.sha256(schema.encode()).hexdigest(),
            "command": (
                f"python -m digitalkin.services.graph.testing.generate --nodes {nodes} --seed {cls.SEED} "
                f"--out graph-{name}.nt"
            ),
        }
        if nodes == cls.SIZES[0]:
            entry["file"] = f"load/graph-{name}.nt"
        return entry

    @classmethod
    def render(cls, sizes: Iterable[int] | None = None) -> dict[str, str]:
        """Compute the content of every generated file.

        Args:
            sizes: Load graph sizes (default: 1k, 10k, 100k).

        Returns:
            Path relative to ``tests/shared`` to content.
        """
        rules = DefaultSchema.rules()
        instances = InstanceGenerator(rules).instances()
        report = MutationRunner(rules, instances).run()
        report.assert_all_fire()
        valid, hashes = SharedCases.instances(rules.gates, instances)
        files = {
            "generated_verdicts.jsonl": cls.lines([*SharedCases.mutations(report), *valid]),
            "generated_hashes.jsonl": cls.lines(hashes),
        }
        entries = []
        for nodes in sizes or cls.SIZES:
            triples = LoadGraph.build(instances, nodes, cls.SEED)
            entries.append(cls.graph_entry(nodes, triples))
            if nodes == cls.SIZES[0]:
                files[entries[-1]["file"]] = LoadGraph.ntriples(triples)
        files["load/graphs.jsonl"] = cls.lines(entries)
        return files

    @classmethod
    def write(cls, root: Path, sizes: Iterable[int] | None = None) -> list[Path]:
        """Write the generated files.

        Args:
            root: ``tests/shared``.
            sizes: Load graph sizes.

        Returns:
            The files written.
        """
        out = []
        for name, content in cls.render(sizes).items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
            out.append(path)
        return out
