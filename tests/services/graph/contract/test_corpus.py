"""The shared corpus (``tests/shared/*.jsonl``) replayed on DefaultGraph and on GrpcGraph over a real server.

Same loaders, same expected-failure lists (``Gaps``) as ``test_shared_corpus.py``: a case DefaultGraph gets wrong is
an xfail on both strategies. A mismatch between the two strategies shows up as a failure of one parameter only.
"""

from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.test_shared_corpus import AclReplay, Corpus, Gaps, VerdictReplay, World

from digitalkin.services.graph import EmbeddedGraphDb, GraphServiceError, GraphStrategy
from digitalkin.services.graph.embedded.rdf import GraphTerms

pytestmark = pytest.mark.contract


class Seed:
    """Create the personal graph a case starts from, with requests the server's validation accepts."""

    @staticmethod
    async def empty(alice: GraphStrategy) -> None:
        await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=World.ref("USERS"), schema_mode=graph_enums_pb2.OPEN)
        )

    @staticmethod
    async def apply(alice: GraphStrategy, body: graph_messages_pb2.PatchBody, **kw: Any) -> graph_messages_pb2.WriteResult:
        return await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=World.ref("USERS"),
                patch=body,
                create_if_missing=True,
                schema_mode=graph_enums_pb2.OPEN,
                **kw,
            )
        )


class Acl:
    """``AclReplay`` with the requests the server's validation refuses fixed (schema mode, rules change)."""

    @staticmethod
    async def build(case: dict[str, Any]) -> tuple[EmbeddedGraphDb, graph_messages_pb2.GraphRef]:
        """``AclReplay.build`` with a valid ``CreateGraphRequest`` (``schema_mode`` is required).

        Args:
            case: The case.

        Returns:
            The database and the reference the caller names the graph by when it can.
        """
        g = case["graph"]
        db = EmbeddedGraphDb()
        scope = g["scope"]
        setup = scope == "SETUP_VERSIONS"
        creator = World.graph(db, g["responsible"], g["organization"], setup_version=AclReplay.FIRST if setup else "")
        request = graph_dto_pb2.CreateGraphRequest(ref=World.ref(scope), schema_mode=graph_enums_pb2.OPEN)
        if scope == "USERS":
            request.visibility = common_enums_pb2.Visibility.Value(g["visibility"])
        await creator.create_graph(request)
        await creator.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=World.ref(scope), patch=World.add()))
        rec = next(iter(db.graphs.values()))
        if scope != "SETUP_VERSIONS":
            rec.entries = [AclReplay.entry(g, e) for e in g["entries"]]
        if g["status"] == "READ_ONLY":
            rec.status = graph_enums_pb2.READ_ONLY
        if setup:
            if g["setup"]["version"] == "past":
                World.graph(db, g["responsible"], g["organization"], setup_version=AclReplay.CURRENT)
            db.setups[AclReplay.SETUP].public = g["setup"]["public"]
            if case["caller"]["producer_grant"]:
                db.setups[AclReplay.SETUP].shared_with.add(World.org(case["caller"]["org"]))
            return db, World.ref(scope, setup_version=AclReplay.FIRST)
        return db, World.ref(scope)

    @staticmethod
    async def call(caller: GraphStrategy, db: Any, ref: graph_messages_pb2.GraphRef, action: str) -> None:
        if action == "SET_RULES":  # an empty SetGraphRulesRequest is INVALID_ARGUMENT: clear the (absent) gate set
            rec = next(iter(db.graphs.values()))
            await caller.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(
                    ref=ref, clear_gate_set=True, expected_version=rec.version, idempotency_key="k" * 16
                )
            )
            return
        await AclReplay.call(caller, db, ref, action)


class TestAcl:
    """One (graph, caller, action) per case, decided the same through the wire."""

    @pytest.mark.parametrize("case", Corpus.load("acl", Gaps.ACL))
    async def test_decision(self, case: dict[str, Any], harness) -> None:
        db, ref = await Acl.build(case)
        c, g, expect = case["caller"], case["graph"], case["expect"]
        caller = await harness.wrap(World.graph(db, c["user"], c["org"], c["org_role"]))
        nameable = (
            (g["scope"] == "USERS" and c["user"] == g["responsible"] and c["org"] == g["organization"])
            or (g["scope"] == "ORGANIZATIONS" and c["org"] == g["organization"])
            or g["scope"] == "SETUP_VERSIONS"
        )
        state_refusal = expect.get("reason") in {"SETUP_VERSION_READ_ONLY", "READ_ONLY_SCOPE"} and (
            g["status"] == "READ_ONLY" or (g["setup"] or {}).get("version") == "past"
        )

        held = await AclReplay.held(caller, case)
        assert (held is not None) == (expect.get("reason") != "GRAPH_NOT_FOUND"), "graph visibility"
        if held is not None and not state_refusal:
            holds = (
                bool(held & {"VIEW", "VIEW_CURRENT"}) if case["action"] == "VIEW_CURRENT" else case["action"] in held
            )
            assert holds == expect["allowed"], f"actions held {sorted(held)}"

        if not nameable:
            return
        if expect["allowed"]:
            await Acl.call(caller, db, ref, case["action"])
            return
        with pytest.raises(GraphServiceError) as refused:
            await Acl.call(caller, db, ref, case["action"])
        assert refused.value.reason_name == expect["reason"]


class TestQueries:
    """The query guard through the wire."""

    @pytest.mark.parametrize("case", Corpus.load("queries", Gaps.QUERIES))
    async def test_guard(self, case: dict[str, Any], harness) -> None:
        alice = await harness.wrap(World.graph(harness.db, "alice", "org-a"))
        await Seed.apply(alice, World.add())
        request = graph_dto_pb2.QueryRequest(
            sparql=case["sparql"],
            check_only=True,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=World.ref("USERS"))]),
        )
        expect = case["expect"]
        if expect["verdict"] == "refused":
            with pytest.raises(GraphServiceError) as refused:
                _ = [f async for f in alice.query(request)]
            assert refused.value.reason_name == expect["reason"]
            return
        frames = [f async for f in alice.query(request)]
        assert graph_enums_pb2.QueryForm.Name(frames[0].header.form) == expect["form"]


class Verdicts:
    """Replay one ``verdicts``-format case."""

    @staticmethod
    async def replay(case: dict[str, Any], harness) -> None:
        alice = await harness.wrap(World.graph(harness.db, "alice", "org-a"))
        ref = World.ref("USERS")
        seed = VerdictReplay.operations(case["graph"], "add")
        if seed:
            await Seed.apply(alice, graph_messages_pb2.PatchBody(operations=seed))
        else:
            await Seed.empty(alice)
        patch = case["patch"]
        body = graph_messages_pb2.PatchBody(
            operations=[
                *VerdictReplay.operations(patch.get("remove", ""), "remove"),
                *VerdictReplay.operations(patch.get("add", ""), "add"),
            ],
            sparql_update=patch.get("sparql_update", ""),
        )
        request = graph_dto_pb2.ApplyPatchRequest(
            ref=ref, patch=body, call_gates=[VerdictReplay.gate(g) for g in case["call_gates"]]
        )
        expect = case["expect"]
        report, reason = None, None
        try:
            result = await alice.apply_patch(request)
            outcome, report = ("unchanged" if result.unchanged else "committed"), result.gate_report
        except GraphServiceError as e:
            outcome, report, reason = "refused", e.gate_report, e.reason_name
        assert (outcome, reason) == (expect["outcome"], expect.get("reason"))
        if "verdicts" in expect:
            got = [(v.gate_id, graph_enums_pb2.GateStatus.Name(v.status), v.row_count) for v in report.verdicts]
            want = [(v["gate_id"], v["status"], v.get("row_count")) for v in expect["verdicts"]]
            assert [(i, s) for i, s, _ in got] == [(i, s) for i, s, _ in want]
            assert [r for (_, _, r), (_, _, w) in zip(got, want, strict=True) if w is not None] == [
                w for _, _, w in want if w is not None
            ]
        details = await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))
        assert details.graph.triple_count == expect["triples_after"]


class TestVerdicts:
    """Patch outcome and gate verdicts (hand-written and generated files)."""

    @pytest.mark.parametrize("case", Corpus.load("verdicts", Gaps.VERDICTS))
    async def test_outcome(self, case: dict[str, Any], harness) -> None:
        await Verdicts.replay(case, harness)

    @pytest.mark.parametrize("case", Corpus.load("generated_verdicts"))
    async def test_generated_outcome(self, case: dict[str, Any], harness) -> None:
        await Verdicts.replay(case, harness)


class TestLiterals:
    """A literal and its canonical form are one term in the store, through the wire."""

    @pytest.mark.parametrize("case", Corpus.load("literals", Gaps.LITERALS))
    async def test_store_holds_one_term(self, case: dict[str, Any], harness) -> None:
        alice = await harness.wrap(World.graph(harness.db, "alice", "org-a"))
        datatype = Corpus.datatype(case["datatype"])

        async def put(lexical: str) -> graph_messages_pb2.WriteResult:
            term = graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=lexical, datatype=datatype))
            triple = graph_messages_pb2.Triple(
                subject=graph_messages_pb2.Term(iri="http://example.org/a"),
                predicate=graph_messages_pb2.Term(iri="http://example.org/p"),
                object=term,
            )
            return await Seed.apply(
                alice, graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=triple)])
            )

        await put(case["lexical"])
        assert (await put(case["canonical"])).unchanged, "the canonical form is a second term"
        for other in case.get("distinct_from", []):
            assert not (await put(other)).unchanged, f"{other} collapsed into {case['lexical']}"


class TestHashes:
    """The content hash stamped on a version, through the wire (hand-written and generated files)."""

    @staticmethod
    async def stamp(case: dict[str, Any], harness) -> None:
        fmt = ox.RdfFormat.TURTLE if case["format"] == "ttl" else ox.RdfFormat.N_TRIPLES
        triples = [GraphTerms.triple_from_ox(q.triple) for q in ox.parse(case["graph"], format=fmt)]
        if not triples:
            pytest.skip("an empty graph commits no version")
        alice = await harness.wrap(World.graph(harness.db, "alice", "org-a"))
        body = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=t) for t in triples])
        result = await Seed.apply(alice, body)
        assert result.version.content_sha256 == case["sha256"]

    @pytest.mark.parametrize("case", Corpus.load("hashes"))
    async def test_version_hash(self, case: dict[str, Any], harness) -> None:
        await self.stamp(case, harness)

    @pytest.mark.parametrize("case", Corpus.load("generated_hashes"))
    async def test_generated_version_hash(self, case: dict[str, Any], harness) -> None:
        await self.stamp(case, harness)
