"""Load graphs: deterministic, valid, committed for 1k and reproducible by the CLI for 10k and 100k."""

import hashlib
import json
import os
from collections.abc import Mapping
from pathlib import Path
from typing import ClassVar

import pyoxigraph as ox
import pytest

from digitalkin.services.graph.testing import DefaultSchema, GateEvaluator, InstanceGenerator, LoadGraph
from digitalkin.services.graph.testing.generate import GenerateCli
from digitalkin.services.graph.testing.shared import SharedFiles

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(120)]


class Index:
    """``tests/shared/load/graphs.jsonl``."""

    SHARED: ClassVar[Path] = Path(__file__).parents[3] / "shared"

    @classmethod
    def entries(cls) -> dict[str, dict]:
        """The index entries by id."""
        lines = (cls.SHARED / "load" / "graphs.jsonl").read_text(encoding="utf-8").splitlines()
        return {e["id"]: e for e in map(json.loads, lines)}


@pytest.fixture(scope="module")
def instances() -> Mapping[ox.NamedNode, frozenset[ox.Triple]]:
    return InstanceGenerator(DefaultSchema.rules()).instances()


@pytest.mark.contract
class TestLoadGraph:
    def test_same_seed_same_hash_other_seed_other_graph(
        self, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]]
    ) -> None:
        a, b = LoadGraph.build(instances, 500, 7), LoadGraph.build(instances, 500, 7)
        assert (LoadGraph.digest(a), LoadGraph.ntriples(a)) == (LoadGraph.digest(b), LoadGraph.ntriples(b))
        assert LoadGraph.digest(a) != LoadGraph.digest(LoadGraph.build(instances, 500, 8))

    @pytest.mark.parametrize("nodes", [1, 10, 1000])
    def test_node_count_is_exact(self, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]], nodes: int) -> None:
        assert len({t.subject for t in LoadGraph.build(instances, nodes, 1)}) == nodes

    def test_every_gate_accepts_the_1k_graph(self, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]]) -> None:
        triples = LoadGraph.build(instances, 1000, SharedFiles.SEED)
        assert GateEvaluator.failing(GateEvaluator.unbudgeted(DefaultSchema.rules().gates), triples) == {}


@pytest.mark.regression
class TestCommittedGraphs:
    def test_1k_graph_is_the_committed_file(self, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]]) -> None:
        entry = Index.entries()["load-1k"]
        text = (Index.SHARED / entry["file"]).read_text(encoding="utf-8")
        triples = LoadGraph.build(instances, entry["nodes"], entry["seed"])
        assert (LoadGraph.ntriples(triples), len(triples), LoadGraph.digest(triples)) == (
            text,
            1974,
            "5c6cad3fe09891507c091649742ba68ffa0365056067476d48edb13b61ee73be",
        )
        assert (entry["triples"], entry["sha256"]) == (1974, LoadGraph.digest(triples))
        assert LoadGraph.digest(q.triple for q in ox.parse(text, format=ox.RdfFormat.N_TRIPLES)) == entry["sha256"]

    def test_10k_graph_hash_is_recorded_without_a_file(
        self, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]]
    ) -> None:
        entry = Index.entries()["load-10k"]
        triples = LoadGraph.build(instances, entry["nodes"], entry["seed"])
        assert (entry.get("file"), len(triples), LoadGraph.digest(triples)) == (None, entry["triples"], entry["sha256"])

    def test_index_describes_the_schema_and_the_command(self) -> None:
        schema_sha = hashlib.sha256((DefaultSchema.ONTOLOGY + DefaultSchema.SHAPES).encode()).hexdigest()
        assert {k: (e["schema_sha256"], e["command"]) for k, e in Index.entries().items()} == {
            k: (
                schema_sha,
                f"python -m digitalkin.services.graph.testing.generate --nodes {n} --seed 20261125 --out graph-{k[5:]}.nt",
            )
            for k, n in (("load-1k", 1000), ("load-10k", 10000), ("load-100k", 100000))
        }


@pytest.mark.performance
@pytest.mark.stress
class TestHundredThousandNodes:
    @pytest.mark.timeout(300)
    @pytest.mark.skipif(not os.environ.get("DK_GRAPH_LOAD_100K"), reason="set DK_GRAPH_LOAD_100K=1 to build 100k nodes")
    def test_100k_graph_hash_is_recorded(self, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]]) -> None:
        entry = Index.entries()["load-100k"]
        triples = LoadGraph.build(instances, entry["nodes"], entry["seed"])
        assert (len(triples), LoadGraph.digest(triples)) == (entry["triples"], entry["sha256"])


@pytest.mark.contract
class TestCli:
    def test_cli_writes_the_committed_1k_graph(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        entry = Index.entries()["load-1k"]
        out = tmp_path / "g.nt"
        assert GenerateCli.main(["--nodes", "1000", "--seed", str(entry["seed"]), "--out", str(out)]) == 0
        assert out.read_text(encoding="utf-8") == (Index.SHARED / entry["file"]).read_text(encoding="utf-8")
        assert json.loads(capsys.readouterr().out) == {
            "nodes": 1000,
            "seed": entry["seed"],
            "triples": entry["triples"],
            "sha256": entry["sha256"],
        }

    def test_cli_takes_its_own_schema(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        onto, out = tmp_path / "o.ttl", tmp_path / "g.nt"
        onto.write_text("@prefix owl: <http://www.w3.org/2002/07/owl#> . <http://x/A> a owl:Class .")
        assert GenerateCli.main(["--nodes", "3", "--out", str(out), "--ontology", str(onto)]) == 0
        assert out.read_text() == "".join(
            f"<urn:dk:node:0000000{i}> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> <http://x/A> .\n"
            for i in range(3)
        )
        assert json.loads(capsys.readouterr().out) == {
            "nodes": 3,
            "seed": 20261125,
            "triples": 3,
            "sha256": "9fc056496a9e54ff35ed080873ca872957df2ce47a64b7d932dd0c9a71b896d1",
        }

    def test_cli_needs_nodes_and_out(self, capsys: pytest.CaptureFixture[str]) -> None:
        with pytest.raises(SystemExit) as e:
            GenerateCli.main(["--nodes", "5"])
        assert e.value.code == 2
        assert capsys.readouterr().err.endswith("error: --nodes and --out are required (or --shared-dir)\n")
