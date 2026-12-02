"""The shared corpus (``tests/shared/*.jsonl``) replayed on every backend: the engine, the gRPC path, the live shard.

The corpus is the single source of cases for the Python SDK and the TypeScript graph back (``tests/shared/README.md``).
A case a backend gets wrong is listed in ``Gaps`` for that backend, a strict xfail with the reason. ACL cases build
their graph through the store on the in-process backends (any state, READ_ONLY and entries the API refuses
included) and through the API on the live shard, which skips the states the API cannot reach.
"""

import json
from pathlib import Path
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphServiceError, GraphStrategy
from digitalkin.services.graph.embedded.rdf import GraphTerms

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(120)]


class Corpus:
    """Read the shared files."""

    ROOT = Path(__file__).parents[3] / "shared"
    XSD = "http://www.w3.org/2001/XMLSchema#"

    @classmethod
    def load(cls, name: str) -> list[Any]:
        """Parametrize-ready cases of one file (one JSON object per line), identified by the case id."""
        lines = (cls.ROOT / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()
        return [pytest.param(case, id=case["id"]) for case in map(json.loads, lines)]

    @classmethod
    def datatype(cls, short: str) -> str:
        """Expand ``xsd:name``; a full IRI is returned as is."""
        return cls.XSD + short[4:] if short.startswith("xsd:") else short

    @staticmethod
    def ref(scope: str, setup_version: str = "") -> graph_messages_pb2.GraphRef:
        ref = graph_messages_pb2.GraphRef(scope=graph_enums_pb2.GraphScope.Value(scope), graph_id="g")
        if setup_version:
            ref.setup_version_id = setup_version
        return ref

    @staticmethod
    def add(subject: str = "a", obj: str = "1") -> graph_messages_pb2.PatchBody:
        triple = graph_messages_pb2.Triple(
            subject=graph_messages_pb2.Term(iri=f"http://example.org/{subject}"),
            predicate=graph_messages_pb2.Term(iri="http://example.org/p"),
            object=graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=obj)),
        )
        return graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=triple)])

    @staticmethod
    async def seed(alice: GraphStrategy, body: graph_messages_pb2.PatchBody | None = None) -> None:
        """Alice's personal graph ``g``: created empty, then ``body`` written."""
        ref = Corpus.ref("USERS")
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, schema_mode=graph_enums_pb2.OPEN))
        if body is not None and body.operations:
            await alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=ref, patch=body, expected_version=1))


class Gaps:
    """Cases a backend gets wrong, by file and case id, with the reason (a strict xfail)."""

    CALL_GATE = (
        "BUG(back): a call gate that does not project ?focus (ASK, SELECT ?s, GLOBAL) is never evaluated: no verdict, "
        "the write commits (fail-open); GateScopeClass says GLOBAL is evaluated on the full graph"
    )
    HAVING = (
        "BUG(back): a LOCAL gate grouped by ?focus (GROUP BY ?focus HAVING COUNT(...) < n) reports a row with count 0 "
        "for every touched subject, even one its pattern does not match: binding $focus must restrict, not add, rows"
    )
    BNODE_HASH = (
        "SPEC GAP: the shard skolemizes blank nodes (urn:dk:genid:) and stamps no content_sha256; the proto allows "
        "an absent hash ('when computed'), hashes.jsonl requires the rdfc10-xsd one"
    )
    LOCAL: ClassVar[dict[str, dict[str, str]]] = {}
    LIVE: ClassVar[dict[str, dict[str, str]]] = {
        "queries": {
            "syntax-unknown-prefix": (
                "SPEC GAP: an undeclared prefix in a query is QUERY_SYNTAX in queries.jsonl, UNKNOWN_PREFIX on the "
                "shard, QueryRejectedError in plan C-6"
            ),
            "service-after-compact-comparison": (
                "CORPUS: SPARQL tokenizes by longest match, so '<1&&?o>' is an IRIREF and the query does not parse "
                "(QUERY_SYNTAX on the shard); pyoxigraph parses it as a comparison"
            ),
            "guard-a-values-filter-minus-connect-nothing": (
                "BUG(back): the cost guard counts VALUES / MINUS as a disconnected group and refuses the query as a "
                "cartesian product; tests/shared/README.md cost guard (a) accepts it"
            ),
        },
        "verdicts": dict.fromkeys(
            (
                "empty-gate-pass",
                "empty-gate-fail",
                "empty-gate-fail-keeps-graph",
                "empty-gate-two-rows",
                "warning-gate-does-not-block",
                "ask-false-pass",
                "ask-false-fail",
                "ask-true-pass",
                "ask-true-fail",
                "global-gate-sees-old-violation",
                "removal-heals-global-gate",
                "two-gates-one-fails",
                "warning-and-blocking",
                "sparql-update-gated",
                "now-in-subquery-after",
                "now-in-subquery-before",
            ),
            CALL_GATE,
        ),
        "generated_verdicts": dict.fromkeys(
            (
                "gen-ONT-CARD-MIN:6f0ffb85924c-grid-1-break",
                "gen-ONT-CARD-MIN:6f0ffb85924c-grid-1-pass",
                *(
                    f"gen-valid-{c}-{n}"
                    for c in ("Agent", "Employee", "Organization", "Person", "Task", "Thing")
                    for n in (1, 3)
                ),
            ),
            HAVING,
        ),
        "literals": {
            "byte-300": (
                "BUG(back): the shard stores '300'^^xsd:byte; XSD bounds xsd:byte to -128..127, so it is an out-of-range "
                "literal (LITERAL_FORMAT, graph_enums.proto)"
            ),
        },
        "hashes": {
            **dict.fromkeys(("bnode-cycle-1", "bnode-cycle-2", "bnode-symmetric-1", "bnode-symmetric-2"), BNODE_HASH),
            **dict.fromkeys(
                ("decimal-1.0", "decimal-1.00", "decimal-1"),
                "BUG(back): the shard hashes a whole xsd:decimal as '1' (XSD 1.1 form); rdfc10-xsd writes '1.0' "
                "(tests/shared/README.md)",
            ),
            "escapes": (
                "BUG(back): the shard hash escapes TAB; rdfc10-xsd escapes only backslash, quote, LF and CR "
                "(tests/shared/README.md)"
            ),
            "sort-bmp-high": (
                "BUG(back): the shard sorts the hashed lines by UTF-16 units; rdfc10-xsd sorts by code point "
                "(tests/shared/README.md)"
            ),
        },
    }

    @classmethod
    def mark(cls, harness: Harness, name: str, case: dict[str, Any]) -> None:
        """Mark the test a strict xfail when its backend is known to get the case wrong."""
        reason = (cls.LIVE if harness.live else cls.LOCAL).get(name, {}).get(case["id"], "")
        if reason and harness.request is not None:
            harness.request.applymarker(pytest.mark.xfail(strict=True, reason=reason))


class AclCase:
    """One ``acl.jsonl`` case: its graph, built for the backend, and the call that needs the action."""

    FIRST = "setup_versions:sv-0000000001"
    CURRENT = "setup_versions:sv-0000000002"
    SETUP = "setups:s1"

    def __init__(self, case: dict[str, Any], harness: Harness) -> None:
        self.case = case
        self.harness = harness
        self.graph: dict[str, Any] = case["graph"]
        self.ref = Corpus.ref(self.graph["scope"], self.FIRST if self.graph["scope"] == "SETUP_VERSIONS" else "")
        self.version = 0
        self.acl_version = 0

    def live_skip(self) -> str:
        """Why the live shard cannot hold the state of the case (empty when it can)."""
        g = self.graph
        if g["scope"] == "SETUP_VERSIONS":
            return "a setup graph needs a setup the shard knows; a forged principal carries none"
        if g["status"] == "READ_ONLY":
            return "READ_ONLY is set by the admin side, GraphService cannot reach it"
        if any(e["subject"].startswith("user:") for e in g["entries"]):
            return "the shard checks with Clerk that a person named in an ACL entry is a member"
        allowed = {"USERS": {"role:VIEW", "org:VIEW"}, "ORGANIZATIONS": {"role:EDIT", "role:VIEW"}}[g["scope"]]
        kinds = {f"{e['subject'].partition(':')[0]}:{e['action']}" for e in g["entries"]}
        if kinds - allowed or (g["entries"] and g["visibility"] == "PRIVATE"):
            return f"the API refuses these entries (ACL_SUBJECT_REJECTED): {sorted(kinds)} on {g['visibility']}"
        return ""

    def entry(self, spec: dict[str, str], org: str) -> graph_messages_pb2.AclEntry:
        """An ACL entry as the case writes it (``org``, ``role:<OrgRole>`` or ``user:<name>``)."""
        kind, _, value = spec["subject"].partition(":")
        out = graph_messages_pb2.AclEntry(action=graph_enums_pb2.GraphAction.Value(spec["action"]))
        if kind == "org":
            out.org_id = org
        elif kind == "role":
            out.role = common_enums_pb2.OrgRole.Value(value)
        else:
            out.user_id = f"users:{value}"
        return out

    async def caller(self) -> GraphStrategy:
        """The case's caller, of the store the graph was built in."""
        c = self.case["caller"]
        if self.harness.live:
            return await self.harness.caller(c["user"], c["org"], common_enums_pb2.OrgRole.Value(c["org_role"]))
        return await self.harness.wrap(self.local(c["user"], c["org"], c["org_role"]))

    def local(self, user: str, org: str, role: str = "ORG_MEMBER", setup_version: str = "") -> DefaultGraph:
        return DefaultGraph(
            "missions:m1",
            self.SETUP if setup_version else "",
            setup_version,
            user_id=f"users:{user}",
            organization_id=f"organizations:{org}",
            org_role=common_enums_pb2.OrgRole.Value(role),
            db=self.harness.db,
        )

    def create_request(self) -> graph_dto_pb2.CreateGraphRequest:
        request = graph_dto_pb2.CreateGraphRequest(
            ref=Corpus.ref(self.graph["scope"]), schema_mode=graph_enums_pb2.OPEN
        )
        if self.graph["scope"] == "USERS":
            request.visibility = common_enums_pb2.Visibility.Value(self.graph["visibility"])
        return request

    async def build(self) -> None:
        """Create the graph the way its responsible user would, then give it the state the case describes."""
        if self.harness.live:
            await self.build_live()
            return
        g, db = self.graph, self.harness.db
        setup = g["scope"] == "SETUP_VERSIONS"
        creator = self.local(g["responsible"], g["organization"], setup_version=self.FIRST if setup else "")
        await creator.create_graph(self.create_request())
        await creator.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Corpus.ref(g["scope"]), patch=Corpus.add()))
        rec = next(iter(db.graphs.values()))
        if not setup:
            org = f"organizations:{g['organization']}"
            rec.entries = [self.entry(e, org) for e in g["entries"]]
            for stored, spec in zip(rec.entries, g["entries"], strict=True):
                stored.entry_id = f"e-{len(spec['subject'])}-{spec['action']}"
                stored.state = (
                    graph_enums_pb2.ENTRY_ACTIVE if spec["state"] == "ACTIVE" else graph_enums_pb2.ENTRY_REVOKED
                )
        if g["status"] == "READ_ONLY":
            rec.status = graph_enums_pb2.READ_ONLY
        if setup:
            if g["setup"]["version"] == "past":
                self.local(g["responsible"], g["organization"], setup_version=self.CURRENT)
            db.setups[self.SETUP].public = g["setup"]["public"]
            if self.case["caller"]["producer_grant"]:
                db.setups[self.SETUP].shared_with.add(f"organizations:{self.case['caller']['org']}")
        self.version, self.acl_version = rec.version, rec.acl_version

    async def build_live(self) -> None:
        """Build the graph through the API: create, write, then grant and revoke what the case lists."""
        if reason := self.live_skip():
            pytest.skip(f"live: {reason}")
        g, h = self.graph, self.harness
        owner = await h.caller(g["responsible"], g["organization"])
        await owner.create_graph(self.create_request())
        await owner.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=self.ref, patch=Corpus.add(), expected_version=1))
        org = h.org(g["organization"])
        active = [self.entry(e, org) for e in g["entries"] if e["state"] == "ACTIVE"]
        revoked = [self.entry(e, org) for e in g["entries"] if e["state"] != "ACTIVE"]
        acl = await owner.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=self.ref))
        version = acl.acl_version
        for entries in ([*active, *revoked], active) if revoked else ([active] if active or acl.entries else []):
            request = graph_dto_pb2.SetGraphAclRequest(ref=self.ref, entries=entries, expected_acl_version=version)
            version = (await owner.set_graph_acl(request)).acl_version
        self.version = (await owner.get_graph(graph_dto_pb2.GetGraphRequest(ref=self.ref))).graph.version
        self.acl_version = version

    async def held(self, caller: GraphStrategy) -> set[str] | None:
        """The actions ``ListGraphs`` reports for the caller on the graph (``None`` = not listed, so not readable)."""
        request = graph_dto_pb2.ListGraphsRequest(scopes=[self.ref.scope])
        if self.graph["scope"] == "SETUP_VERSIONS":
            request.setup_version_id = self.FIRST
        page = await caller.list_graphs(request)
        if not page.graphs:
            return None
        return {graph_enums_pb2.GraphAction.Name(a) for a in page.graphs[0].caller_actions}

    async def call(self, caller: GraphStrategy) -> None:
        """Call the RPC that needs the case's action."""
        ref, key = self.ref, "k" * 16
        match self.case["action"]:
            case "VIEW":
                await caller.list_versions(graph_dto_pb2.ListVersionsRequest(ref=ref))
            case "VIEW_CURRENT":
                await caller.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))
            case "EDIT":
                await caller.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=ref, patch=Corpus.add("b", "2")))
            case "SET_CURRENT_VERSION":
                await caller.restore_version(
                    graph_dto_pb2.RestoreVersionRequest(
                        ref=ref, target_version=1, expected_version=self.version, idempotency_key=key
                    )
                )
            case "ARCHIVE":
                await caller.drop_graph(
                    graph_dto_pb2.DropGraphRequest(ref=ref, expected_version=self.version, idempotency_key=key)
                )
            case "GRANT":
                await caller.set_graph_acl(
                    graph_dto_pb2.SetGraphAclRequest(
                        ref=ref, expected_acl_version=self.acl_version, idempotency_key=key
                    )
                )
            case "SET_RULES":
                await caller.set_graph_rules(
                    graph_dto_pb2.SetGraphRulesRequest(
                        ref=ref, expected_version=self.version, idempotency_key=key, clear_gate_set=True
                    )
                )

    def nameable(self) -> bool:
        """Whether the caller can name the graph (its own personal graph, its organization's, a setup's)."""
        c, g = self.case["caller"], self.graph
        return (
            (g["scope"] == "USERS" and c["user"] == g["responsible"] and c["org"] == g["organization"])
            or (g["scope"] == "ORGANIZATIONS" and c["org"] == g["organization"])
            or g["scope"] == "SETUP_VERSIONS"
        )


@pytest.mark.parity
@pytest.mark.security
class TestAcl:
    """One (graph, caller, action) per case: the map (``ListGraphs``) and the call decide alike on every backend."""

    @pytest.mark.parametrize("case", Corpus.load("acl"))
    async def test_decision(self, case: dict[str, Any], harness: Harness) -> None:
        Gaps.mark(harness, "acl", case)
        acl = AclCase(case, harness)
        await acl.build()
        caller = await acl.caller()
        expect, g = case["expect"], case["graph"]
        state_refusal = g["status"] == "READ_ONLY" and expect.get("reason") == "READ_ONLY_SCOPE"
        held = await acl.held(caller)
        assert (held is not None) == (expect.get("reason") != "GRAPH_NOT_FOUND"), "graph visibility"
        if held is not None and not state_refusal:
            assert (case["action"] in held) == expect["allowed"], f"actions held {sorted(held)}"
        if not acl.nameable():
            return
        if expect["allowed"]:
            await acl.call(caller)
            return
        with pytest.raises(GraphServiceError) as refused:
            await acl.call(caller)
        assert refused.value.reason_name == expect["reason"]


@pytest.mark.parity
class TestQueries:
    """The query guard: accepted with its form, or refused with its reason."""

    @pytest.mark.parametrize("case", Corpus.load("queries"))
    async def test_guard(self, case: dict[str, Any], harness: Harness) -> None:
        Gaps.mark(harness, "queries", case)
        alice = await harness.caller("alice", "org-a")
        await Corpus.seed(alice, Corpus.add())
        request = graph_dto_pb2.QueryRequest(
            sparql=case["sparql"],
            check_only=True,
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Corpus.ref("USERS"))]),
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
    def operations(text: str, key: str) -> list[graph_messages_pb2.PatchOperation]:
        triples = (GraphTerms.triple_from_ox(q.triple) for q in ox.parse(text, format=ox.RdfFormat.N_TRIPLES))
        return [graph_messages_pb2.PatchOperation(**{key: t}) for t in triples]

    @staticmethod
    def gate(spec: dict[str, Any]) -> graph_messages_pb2.GateDefinition:
        gate = graph_messages_pb2.GateDefinition(
            gate_id=spec["gate_id"],
            sparql=spec["sparql"],
            pass_when=graph_enums_pb2.GatePassRule.Value(spec["pass_when"]),
        )
        if "severity" in spec:
            gate.severity = graph_enums_pb2.GateSeverity.Value(spec["severity"])
        if "scope_class" in spec:
            gate.scope_class = graph_enums_pb2.GateScopeClass.Value(spec["scope_class"])
        return gate

    @classmethod
    async def replay(cls, name: str, case: dict[str, Any], harness: Harness) -> None:
        Gaps.mark(harness, name, case)
        alice = await harness.caller("alice", "org-a")
        ref = Corpus.ref("USERS")
        await Corpus.seed(alice, graph_messages_pb2.PatchBody(operations=cls.operations(case["graph"], "add")))
        patch = case["patch"]
        body = graph_messages_pb2.PatchBody(
            operations=[
                *cls.operations(patch.get("remove", ""), "remove"),
                *cls.operations(patch.get("add", ""), "add"),
            ],
            sparql_update=patch.get("sparql_update", ""),
        )
        request = graph_dto_pb2.ApplyPatchRequest(
            ref=ref, patch=body, call_gates=[cls.gate(g) for g in case["call_gates"]]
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
            assert report is not None
            got = [(v.gate_id, graph_enums_pb2.GateStatus.Name(v.status), v.row_count) for v in report.verdicts]
            want = [(v["gate_id"], v["status"], v.get("row_count")) for v in expect["verdicts"]]
            assert [
                (i, s, r if w is not None else None) for (i, s, r), (_, _, w) in zip(got, want, strict=True)
            ] == want
        details = await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))
        assert details.graph.triple_count == expect["triples_after"]


@pytest.mark.parity
class TestVerdicts:
    """Patch outcome and gate verdicts (hand-written and generated files)."""

    @pytest.mark.parametrize("case", Corpus.load("verdicts"))
    async def test_outcome(self, case: dict[str, Any], harness: Harness) -> None:
        await Verdicts.replay("verdicts", case, harness)

    @pytest.mark.parametrize("case", Corpus.load("generated_verdicts"))
    async def test_generated_outcome(self, case: dict[str, Any], harness: Harness) -> None:
        await Verdicts.replay("generated_verdicts", case, harness)


@pytest.mark.parity
class TestLiterals:
    """A literal and its canonical form are one term in the store; ``distinct_from`` values stay apart."""

    @pytest.mark.parametrize("case", Corpus.load("literals"))
    async def test_store_holds_one_term(self, case: dict[str, Any], harness: Harness) -> None:
        Gaps.mark(harness, "literals", case)
        alice = await harness.caller("alice", "org-a")
        await Corpus.seed(alice)
        datatype = Corpus.datatype(case["datatype"])

        async def put(lexical: str) -> graph_messages_pb2.WriteResult:
            term = graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=lexical, datatype=datatype))
            triple = graph_messages_pb2.Triple(
                subject=graph_messages_pb2.Term(iri="http://example.org/a"),
                predicate=graph_messages_pb2.Term(iri="http://example.org/p"),
                object=term,
            )
            body = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=triple)])
            return await alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Corpus.ref("USERS"), patch=body))

        if "refused" in case:
            with pytest.raises(GraphServiceError) as refused:
                await put(case["lexical"])
            assert refused.value.reason_name == "LITERAL_FORMAT"
            assert (await alice.get_graph(graph_dto_pb2.GetGraphRequest(ref=Corpus.ref("USERS")))).graph.version == 1
            return
        first = await put(case["lexical"])
        assert (first.unchanged, first.triples_added) == (False, 1)
        again = await put(case["canonical"])
        assert (again.unchanged, again.triples_added, again.operations_skipped) == (True, 0, 1), (
            "canonical is a second term"
        )
        for other in case.get("distinct_from", []):
            assert (await put(other)).triples_added == 1, f"{other} collapsed into {case['lexical']}"


@pytest.mark.parity
class TestHashes:
    """The content hash stamped on a version (hand-written and generated files)."""

    @staticmethod
    async def stamp(name: str, case: dict[str, Any], harness: Harness) -> None:
        Gaps.mark(harness, name, case)
        fmt = ox.RdfFormat.TURTLE if case.get("format", "nt") == "ttl" else ox.RdfFormat.N_TRIPLES
        triples = [GraphTerms.triple_from_ox(q.triple) for q in ox.parse(case["graph"], format=fmt)]
        alice = await harness.caller("alice", "org-a")
        if not triples:
            created = await alice.create_graph(
                graph_dto_pb2.CreateGraphRequest(ref=Corpus.ref("USERS"), schema_mode=graph_enums_pb2.OPEN)
            )
            versions = await alice.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Corpus.ref("USERS")))
            assert (created.graph.triple_count, [v.content_sha256 for v in versions.versions]) == (0, [case["sha256"]])
            return
        await Corpus.seed(alice)
        body = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=t) for t in triples])
        result = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(ref=Corpus.ref("USERS"), patch=body, expected_version=1)
        )
        assert (result.version.version, result.version.content_sha256) == (2, case["sha256"])

    @pytest.mark.parametrize("case", Corpus.load("hashes"))
    async def test_version_hash(self, case: dict[str, Any], harness: Harness) -> None:
        await self.stamp("hashes", case, harness)

    @pytest.mark.parametrize("case", Corpus.load("generated_hashes"))
    async def test_generated_version_hash(self, case: dict[str, Any], harness: Harness) -> None:
        await self.stamp("generated_hashes", case, harness)
