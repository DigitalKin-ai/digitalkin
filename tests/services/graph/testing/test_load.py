"""Load graphs: deterministic, valid, committed for 1k and reproducible by the CLI for 10k and 100k."""

import json
import os
from collections.abc import Mapping
from pathlib import Path

import pyoxigraph as ox
import pytest

from digitalkin.services.graph.testing import DefaultSchema, GateEvaluator, InstanceGenerator, LoadGraph
from digitalkin.services.graph.testing.generate import GenerateCli
from digitalkin.services.graph.testing.shared import SharedFiles

SHARED = Path(__file__).parents[3] / "shared"


class Index:
    """``tests/shared/load/graphs.jsonl``."""

    @staticmethod
    def entries() -> dict[str, dict]:
        lines = (SHARED / "load" / "graphs.jsonl").read_text(encoding="utf-8").splitlines()
        return {e["id"]: e for e in map(json.loads, lines)}


class TestLoadGraph:
    @pytest.fixture(scope="class")
    @classmethod
    def instances(cls) -> Mapping[ox.NamedNode, frozenset[ox.Triple]]:
        return InstanceGenerator(DefaultSchema.rules()).instances()

    @pytest.mark.unit
    def test_same_seed_same_hash_other_seed_other_graph(self, instances) -> None:
        a, b = LoadGraph.build(instances, 500, 7), LoadGraph.build(instances, 500, 7)
        assert LoadGraph.digest(a) == LoadGraph.digest(b)
        assert LoadGraph.ntriples(a) == LoadGraph.ntriples(b)
        assert LoadGraph.digest(a) != LoadGraph.digest(LoadGraph.build(instances, 500, 8))

    @pytest.mark.unit
    @pytest.mark.parametrize("nodes", [1, 10, 1000])
    def test_node_count_is_exact(self, instances, nodes: int) -> None:
        assert len({t.subject for t in LoadGraph.build(instances, nodes, 1)}) == nodes

    @pytest.mark.unit
    def test_every_gate_accepts_the_1k_graph(self, instances) -> None:
        rules = DefaultSchema.rules()
        triples = LoadGraph.build(instances, 1000, SharedFiles.SEED)
        assert GateEvaluator.failing(GateEvaluator.unbudgeted(rules.gates), triples) == {}

    @pytest.mark.unit
    def test_1k_graph_is_the_committed_file(self, instances) -> None:
        entry = Index.entries()["load-1k"]
        text = (SHARED / entry["file"]).read_text(encoding="utf-8")
        triples = LoadGraph.build(instances, entry["nodes"], entry["seed"])
        assert LoadGraph.ntriples(triples) == text
        assert len(triples) == entry["triples"]
        assert LoadGraph.digest(triples) == entry["sha256"]
        assert LoadGraph.digest(q.triple for q in ox.parse(text, format=ox.RdfFormat.N_TRIPLES)) == entry["sha256"]

    @pytest.mark.unit
    def test_10k_graph_hash_is_recorded(self, instances) -> None:
        entry = Index.entries()["load-10k"]
        assert "file" not in entry
        triples = LoadGraph.build(instances, entry["nodes"], entry["seed"])
        assert (len(triples), LoadGraph.digest(triples)) == (entry["triples"], entry["sha256"])

    @pytest.mark.unit
    def test_index_describes_the_schema_and_the_command(self) -> None:
        schema = DefaultSchema.ONTOLOGY + DefaultSchema.SHAPES
        import hashlib

        for entry in Index.entries().values():
            assert entry["schema_sha256"] == hashlib.sha256(schema.encode()).hexdigest()
            assert f"--nodes {entry['nodes']} --seed {entry['seed']}" in entry["command"]

    @pytest.mark.stress
    @pytest.mark.timeout(300)
    @pytest.mark.skipif(not os.environ.get("DK_GRAPH_LOAD_100K"), reason="set DK_GRAPH_LOAD_100K=1 to build 100k nodes")
    def test_100k_graph_hash_is_recorded(self, instances) -> None:
        entry = Index.entries()["load-100k"]
        triples = LoadGraph.build(instances, entry["nodes"], entry["seed"])
        assert (len(triples), LoadGraph.digest(triples)) == (entry["triples"], entry["sha256"])


class TestCli:
    @pytest.mark.unit
    def test_cli_writes_the_committed_1k_graph(self, tmp_path: Path, capsys) -> None:
        entry = Index.entries()["load-1k"]
        out = tmp_path / "g.nt"
        assert GenerateCli.main(["--nodes", "1000", "--seed", str(entry["seed"]), "--out", str(out)]) == 0
        assert out.read_text(encoding="utf-8") == (SHARED / entry["file"]).read_text(encoding="utf-8")
        summary = json.loads(capsys.readouterr().out)
        assert summary == {"nodes": 1000, "seed": entry["seed"], "triples": entry["triples"], "sha256": entry["sha256"]}

    @pytest.mark.unit
    def test_cli_takes_its_own_schema(self, tmp_path: Path, capsys) -> None:
        onto, out = tmp_path / "o.ttl", tmp_path / "g.nt"
        onto.write_text("@prefix owl: <http://www.w3.org/2002/07/owl#> . <http://x/A> a owl:Class .")
        assert GenerateCli.main(["--nodes", "3", "--out", str(out), "--ontology", str(onto)]) == 0
        assert len(out.read_text().splitlines()) == 3
        assert json.loads(capsys.readouterr().out)["nodes"] == 3

    @pytest.mark.unit
    def test_cli_needs_nodes_and_out(self) -> None:
        with pytest.raises(SystemExit):
            GenerateCli.main(["--nodes", "5"])
