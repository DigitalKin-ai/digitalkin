"""Generated shared cases: files in sync with the generator, replayed through DefaultGraph (parity with direct evaluation)."""

import json
import os
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any, ClassVar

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

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(120)]


class Cases:
    """The committed generated files, as test parameters."""

    SHARED: ClassVar[Path] = Path(__file__).parents[3] / "shared"
    LIVE_GROUP_BY_BUG: ClassVar[frozenset[str]] = frozenset({
        "gen-ONT-CARD-MIN:6f0ffb85924c-grid-1-break",
        "gen-ONT-CARD-MIN:6f0ffb85924c-grid-1-pass",
        *(
            f"gen-valid-{c}-{n}"
            for c in ("Agent", "Employee", "Organization", "Person", "Task", "Thing")
            for n in (1, 3)
        ),
    })

    @classmethod
    def raw(cls, name: str) -> list[dict[str, Any]]:
        """The cases of one file."""
        return [json.loads(line) for line in (cls.SHARED / name).read_text(encoding="utf-8").splitlines()]

    @classmethod
    def load(cls, name: str) -> list[Any]:
        """One parameter per case."""
        return [pytest.param(c, id=c["id"]) for c in cls.raw(name)]

    @classmethod
    def on_backends(cls, name: str) -> list[Any]:
        """One ``(backend, case)`` parameter per case and backend; the live LOCAL-gate GROUP BY divergence is an xfail."""
        out = []
        for c in cls.raw(name):
            out.append(pytest.param("default", c, id=f"default-{c['id']}"))
            marks = [pytest.mark.grpc, LiveGraph.skip()]
            if c["id"] in cls.LIVE_GROUP_BY_BUG:
                marks.append(
                    pytest.mark.xfail(
                        strict=True,
                        reason="BUG(back): a LOCAL gate loses GROUP BY ?focus when the shard binds the focus, "
                        "so zero rows become one group with COUNT 0",
                    )
                )
            out.append(pytest.param("live", c, id=f"live-{c['id']}", marks=marks))
        return out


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
        """Replay ``case`` and compare outcome, reason, verdicts and triple count with its expectation."""
        outcome, reason, got, count = await cls.run(case, alice)
        expect = case["expect"]
        assert (outcome, reason) == (expect["outcome"], expect.get("reason"))
        assert got == [(v["gate_id"], v["status"], v["row_count"]) for v in expect["verdicts"]]
        assert count == expect["triples_after"]


@pytest.mark.regression
class TestCommittedFiles:
    def test_files_are_what_the_generator_writes(self) -> None:
        """Re-run ``python -m digitalkin.services.graph.testing.generate --shared-dir tests/shared`` when this fails."""
        files = SharedFiles.render(sizes=(1000, 10000))
        on_disk = {name: (Cases.SHARED / name).read_text(encoding="utf-8") for name in files}
        index = on_disk.pop("load/graphs.jsonl").splitlines()
        rendered = files.pop("load/graphs.jsonl").splitlines()
        assert (index[:2], len(index)) == (rendered, 3)
        assert on_disk == files

    @pytest.mark.timeout(300)
    @pytest.mark.skipif(not os.environ.get("DK_GRAPH_LOAD_100K"), reason="set DK_GRAPH_LOAD_100K=1 to build 100k nodes")
    def test_index_with_the_100k_graph_is_current(self) -> None:
        assert (Cases.SHARED / "load/graphs.jsonl").read_text(encoding="utf-8") == SharedFiles.render()[
            "load/graphs.jsonl"
        ]

    @pytest.mark.parametrize(
        ("name", "other", "count"),
        [("generated_verdicts.jsonl", "verdicts.jsonl", 96), ("generated_hashes.jsonl", "hashes.jsonl", 6)],
    )
    def test_ids_are_unique_and_do_not_clash_with_the_hand_written_files(
        self, name: str, other: str, count: int
    ) -> None:
        ids = [c["id"] for c in Cases.raw(name)]
        assert (len(ids), len(set(ids))) == (count, count)
        assert set(ids) & {c["id"] for c in Cases.raw(other)} == set()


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


@pytest.mark.parity
class TestReplayThroughDefaultGraph:
    @pytest.mark.parametrize(("alice", "case"), Cases.on_backends("generated_verdicts.jsonl"), indirect=["alice"])
    async def test_verdicts_match_direct_evaluation(self, case: dict[str, Any], alice: GraphStrategy) -> None:
        await Replay.check(case, alice)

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

    @pytest.mark.parametrize(("schema", "count"), [("rules-tests", 52), ("advanced", 10)])
    async def test_every_proof_of_other_schemas_gives_the_same_verdict_in_default_graph(
        self, schema: str, count: int
    ) -> None:
        """Same check on the rules tests' schema and the advanced SPARQL one, not only the committed default schema."""
        rules = Schemas.rules_tests() if schema == "rules-tests" else Schemas.advanced()
        extra = [] if schema == "rules-tests" else Schemas.advanced_mutations(rules)
        report = MutationRunner(rules, InstanceGenerator(rules).instances()).run(extra)
        report.assert_all_fire()
        cases = SharedCases.mutations(report)
        assert len(cases) == count == 2 * len(report.proofs)
        for case in cases:
            await Replay.check(case)


@pytest.mark.contract
class TestGeneratedCases:
    @pytest.mark.parametrize("case", Cases.load("generated_hashes.jsonl"))
    def test_instance_digest(self, case: dict[str, Any]) -> None:
        assert GraphCanonicalizer.digest_document(case["graph"], ox.RdfFormat.N_TRIPLES) == case["sha256"]

    def test_generated_cases_cover_every_gate_of_the_default_schema(self) -> None:
        covered = {g["gate_id"] for c in Cases.raw("generated_verdicts.jsonl") for g in c["call_gates"]}
        assert covered == {g.gate_id for g in DefaultSchema.rules().gates}
