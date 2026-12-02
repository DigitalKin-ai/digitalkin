"""Generated shared cases: files in sync with the generator, replayed through DefaultGraph (parity with direct evaluation)."""

import json
import os
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.live import LiveGraph
from tests.services.graph.test_shared_corpus import VerdictReplay, World
from tests.services.graph.testing.schemas import Schemas

from digitalkin.services.graph import EmbeddedGraphDb, GraphServiceError, GraphStrategy
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.testing import (
    DefaultSchema,
    InstanceGenerator,
    MutationRunner,
    SharedCases,
    SharedFiles,
)

SHARED = Path(__file__).parents[3] / "shared"


class Cases:
    @staticmethod
    def load(name: str) -> list[Any]:
        lines = (SHARED / name).read_text(encoding="utf-8").splitlines()
        return [pytest.param(c, id=c["id"]) for c in map(json.loads, lines)]


class Replay:
    """The replay of ``verdicts.jsonl`` (same steps as ``TestVerdicts``), returning the outcome instead of asserting."""

    @staticmethod
    async def run(
        case: dict[str, Any], alice: GraphStrategy | None = None
    ) -> tuple[str, str | None, list[tuple[str, str, int]], int]:
        alice = alice or World.graph(EmbeddedGraphDb(), "alice", "org-a")
        ref = World.ref("USERS")
        seed = VerdictReplay.operations(case["graph"], "add")
        gates = [VerdictReplay.gate(g) for g in case["call_gates"]]
        if seed:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=ref,
                    patch=graph_messages_pb2.PatchBody(operations=seed),
                    create_if_missing=True,
                    schema_mode=graph_enums_pb2.OPEN,
                )
            )
        else:  # an empty patch is an invalid request: an empty graph is created
            await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, schema_mode=graph_enums_pb2.OPEN))
        request = graph_dto_pb2.ApplyPatchRequest(
            ref=ref,
            patch=graph_messages_pb2.PatchBody(operations=VerdictReplay.operations(case["patch"]["add"], "add")),
            call_gates=gates,
        )
        reason = None
        try:
            result = await alice.apply_patch(request)
            outcome, report = ("unchanged" if result.unchanged else "committed"), result.gate_report
        except GraphServiceError as e:
            outcome, report, reason = "refused", e.gate_report, e.reason_name
        got = [(v.gate_id, graph_enums_pb2.GateStatus.Name(v.status), v.row_count) for v in report.verdicts]
        details = await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))
        return outcome, reason, got, details.graph.triple_count

    @classmethod
    async def check(cls, case: dict[str, Any], alice: GraphStrategy | None = None) -> None:
        outcome, reason, got, count = await cls.run(case, alice)
        expect = case["expect"]
        assert (outcome, reason) == (expect["outcome"], expect.get("reason"))
        assert got == [(v["gate_id"], v["status"], v["row_count"]) for v in expect["verdicts"]]
        assert count == expect["triples_after"]


class TestCommittedFiles:
    @pytest.mark.contract
    def test_files_are_what_the_generator_writes(self) -> None:
        """Re-run ``python -m digitalkin.services.graph.testing.generate --shared-dir tests/shared`` when this fails."""
        files = SharedFiles.render(sizes=(1000, 10000))
        for name, content in files.items():
            on_disk = (SHARED / name).read_text(encoding="utf-8")
            if name == "load/graphs.jsonl":
                assert on_disk.splitlines()[:2] == content.splitlines()
                assert len(on_disk.splitlines()) == 3
            else:
                assert on_disk == content, f"{name} is stale"

    @pytest.mark.contract
    @pytest.mark.timeout(300)
    @pytest.mark.skipif(not os.environ.get("DK_GRAPH_LOAD_100K"), reason="set DK_GRAPH_LOAD_100K=1 to build 100k nodes")
    def test_index_with_the_100k_graph_is_current(self) -> None:
        assert (SHARED / "load/graphs.jsonl").read_text(encoding="utf-8") == SharedFiles.render()["load/graphs.jsonl"]

    @pytest.mark.contract
    @pytest.mark.parametrize("name", ["generated_verdicts.jsonl", "generated_hashes.jsonl"])
    def test_ids_are_unique_and_do_not_clash_with_the_hand_written_files(self, name: str) -> None:
        ids = [json.loads(line)["id"] for line in (SHARED / name).read_text(encoding="utf-8").splitlines()]
        assert len(ids) == len(set(ids)) > 0
        other = "verdicts.jsonl" if "verdicts" in name else "hashes.jsonl"
        assert not set(ids) & {json.loads(line)["id"] for line in (SHARED / other).read_text().splitlines()}


@pytest.fixture(params=["default", pytest.param("live", marks=[pytest.mark.grpc, LiveGraph.skip()])])
async def alice(request: pytest.FixtureRequest) -> AsyncIterator[GraphStrategy]:
    """Alice on a fresh graph store: the local engine, or a live graph-service shard (same verdicts, same hashes).

    Yields:
        The caller.
    """
    if request.param == "default":
        yield World.graph(EmbeddedGraphDb(), "alice", "org-a")
        return
    async with LiveGraph.caller("alice", "org-a") as client:
        yield client


class TestReplayThroughDefaultGraph:
    @pytest.mark.contract
    @pytest.mark.parametrize("case", Cases.load("generated_verdicts.jsonl"))
    async def test_verdicts_match_direct_evaluation(self, case: dict[str, Any], alice: GraphStrategy) -> None:
        await Replay.check(case, alice)

    @pytest.mark.contract
    @pytest.mark.parametrize("case", Cases.load("generated_hashes.jsonl"))
    def test_instance_digest(self, case: dict[str, Any]) -> None:
        assert GraphCanonicalizer.digest_document(case["graph"], ox.RdfFormat.N_TRIPLES) == case["sha256"]

    @pytest.mark.contract
    @pytest.mark.parametrize("case", Cases.load("generated_hashes.jsonl"))
    async def test_instance_version_hash(self, case: dict[str, Any], alice: GraphStrategy) -> None:
        triples = [GraphTerms.triple_from_ox(q.triple) for q in ox.parse(case["graph"], format=ox.RdfFormat.N_TRIPLES)]
        patch = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=t) for t in triples])
        result = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=World.ref("USERS"), patch=patch, create_if_missing=True, schema_mode=graph_enums_pb2.OPEN
            )
        )
        assert result.version.content_sha256 == case["sha256"]

    @pytest.mark.contract
    @pytest.mark.parametrize("schema", ["rules-tests", "advanced"])
    async def test_every_proof_of_other_schemas_gives_the_same_verdict_in_default_graph(self, schema: str) -> None:
        """Same check on the rules tests' schema and the advanced SPARQL one, not only the committed default schema."""
        rules = Schemas.rules_tests() if schema == "rules-tests" else Schemas.advanced()
        extra = [] if schema == "rules-tests" else Schemas.advanced_mutations(rules)
        report = MutationRunner(rules, InstanceGenerator(rules).instances()).run(extra)
        report.assert_all_fire()
        cases = SharedCases.mutations(report)
        assert len(cases) >= 2 * len(rules.gates)
        for case in cases:
            await Replay.check(case)

    @pytest.mark.contract
    def test_generated_cases_cover_every_gate_of_the_default_schema(self) -> None:
        rules = DefaultSchema.rules()
        covered = {g["gate_id"] for c in Cases.load("generated_verdicts.jsonl") for g in c.values[0]["call_gates"]}
        assert covered == {g.gate_id for g in rules.gates}
