"""Replay of the shared corpus (``tests/shared/*.jsonl``) against DefaultGraph and ``canonical.py``.

The corpus is the single source of cases for the Python SDK and the TypeScript graph back (see
``tests/shared/README.md``). Any mismatch fails here. A case DefaultGraph is known to get wrong is listed in
``Gaps`` with the proto comment it contradicts: it is an expected failure (strict, so fixing DefaultGraph
turns the xfail into a failure that asks for the entry to be removed).
"""

import importlib.util
import json
from pathlib import Path
from typing import Any, ClassVar

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphServiceError
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.rdf import GraphTerms

pytestmark = pytest.mark.contract

XSD = "http://www.w3.org/2001/XMLSchema#"
CORPUS = Path(__file__).parents[2] / "shared"


class Corpus:
    """Read the shared files."""

    @staticmethod
    def load(name: str, gaps: dict[str, str] | None = None) -> list[Any]:
        """Parametrize-ready cases of one file (one JSON object per line).

        Args:
            name: File stem, e.g. ``acl``.
            gaps: Case ids DefaultGraph is known to get wrong, with the reason.

        Returns:
            One ``pytest.param`` per case, identified by the case id (marked xfail when listed in ``gaps``).
        """
        out = []
        for line in (CORPUS / f"{name}.jsonl").read_text(encoding="utf-8").splitlines():
            case = json.loads(line)
            gap = (gaps or {}).get(case["id"], "")
            marks = [pytest.mark.xfail(reason=gap, strict=True)] if gap else []
            out.append(pytest.param(case, id=case["id"], marks=marks))
        return out

    @staticmethod
    def datatype(short: str) -> str:
        """Expand ``xsd:name``; a full IRI is returned as is."""
        return XSD + short[4:] if short.startswith("xsd:") else short


class Gaps:
    """Cases where DefaultGraph disagrees with the proto comments, with the contradicted comment.

    Each dict maps a case id to the reason; an empty dict means DefaultGraph agrees on the whole file.
    """

    ACL: ClassVar[dict[str, str]] = {}
    VERDICTS: ClassVar[dict[str, str]] = {}
    QUERIES: ClassVar[dict[str, str]] = {}
    LITERALS: ClassVar[dict[str, str]] = {
        "integer-huge": (
            "no proto comment: pyoxigraph keeps an integer beyond int64 as an opaque lexical form, so "
            "'+000123456789012345678901234567890' and '123456789012345678901234567890' are two terms"
        ),
    }


class World:
    """Build DefaultGraph callers over one in-memory database, from the identifiers of a case."""

    @staticmethod
    def user(name: str) -> str:
        return f"users:{name}"

    @staticmethod
    def org(name: str) -> str:
        return f"organizations:{name}"

    @classmethod
    def graph(
        cls, db: EmbeddedGraphDb, user: str, org: str, role: str = "ORG_MEMBER", *, setup_version: str = ""
    ) -> DefaultGraph:
        """A DefaultGraph acting as ``user`` of ``org``; ``setup_version`` makes it the setup's current version."""
        return DefaultGraph(
            "missions:m1",
            "setups:s1" if setup_version else "",
            setup_version,
            user_id=cls.user(user),
            organization_id=cls.org(org),
            org_role=common_enums_pb2.OrgRole.Value(role),
            db=db,
        )

    @staticmethod
    def ref(scope: str, graph_id: str = "g", setup_version: str = "") -> graph_messages_pb2.GraphRef:
        ref = graph_messages_pb2.GraphRef(scope=graph_enums_pb2.GraphScope.Value(scope), graph_id=graph_id)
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


class AclReplay:
    """Replay one ``acl.jsonl`` case."""

    SETUP = "setups:s1"
    CURRENT = "setup_versions:sv-0000000002"
    FIRST = "setup_versions:sv-0000000001"

    @classmethod
    def entry(cls, graph: dict[str, Any], spec: dict[str, str]) -> graph_messages_pb2.AclEntry:
        """An ACL entry as the case writes it (``org``, ``role:<OrgRole>`` or ``user:<name>``)."""
        kind, _, value = spec["subject"].partition(":")
        out = graph_messages_pb2.AclEntry(
            action=graph_enums_pb2.GraphAction.Value(spec["action"]),
            state=graph_enums_pb2.ENTRY_ACTIVE if spec["state"] == "ACTIVE" else graph_enums_pb2.ENTRY_REVOKED,
            entry_id=f"e-{len(spec['subject'])}-{spec['action']}",
        )
        if kind == "org":
            out.org_id = World.org(graph["organization"])
        elif kind == "role":
            out.role = common_enums_pb2.OrgRole.Value(value)
        else:
            out.user_id = World.user(value)
        return out

    @classmethod
    async def build(cls, case: dict[str, Any]) -> tuple[EmbeddedGraphDb, graph_messages_pb2.GraphRef]:
        """Create the graph the way its responsible user would, then set the state the case describes.

        Args:
            case: The case.

        Returns:
            The database and the reference the caller names the graph by when it can.
        """
        g = case["graph"]
        db = EmbeddedGraphDb()
        scope = g["scope"]
        setup = scope == "SETUP_VERSIONS"
        creator = World.graph(db, g["responsible"], g["organization"], setup_version=cls.FIRST if setup else "")
        request = graph_dto_pb2.CreateGraphRequest(ref=World.ref(scope), schema_mode=graph_enums_pb2.OPEN)
        if scope == "USERS":
            request.visibility = common_enums_pb2.Visibility.Value(g["visibility"])
        await creator.create_graph(request)
        await creator.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=World.ref(scope), patch=World.add()))
        rec = next(iter(db.graphs.values()))
        if scope != "SETUP_VERSIONS":
            rec.entries = [cls.entry(g, e) for e in g["entries"]]
        if g["status"] == "READ_ONLY":
            rec.status = graph_enums_pb2.READ_ONLY
        if setup:
            if g["setup"]["version"] == "past":
                World.graph(db, g["responsible"], g["organization"], setup_version=cls.CURRENT)
            db.setups[cls.SETUP].public = g["setup"]["public"]
            if case["caller"]["producer_grant"]:
                db.setups[cls.SETUP].shared_with.add(World.org(case["caller"]["org"]))
            return db, World.ref(scope, setup_version=cls.FIRST)
        return db, World.ref(scope)

    @classmethod
    async def call(cls, caller: DefaultGraph, db: EmbeddedGraphDb, ref: graph_messages_pb2.GraphRef, action: str) -> None:
        """Call the RPC that needs ``action``."""
        rec = next(iter(db.graphs.values()))
        key = "k" * 16
        match action:
            case "VIEW":
                await caller.list_versions(graph_dto_pb2.ListVersionsRequest(ref=ref))
            case "VIEW_CURRENT":
                await caller.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))
            case "EDIT":
                await caller.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=ref, patch=World.add("b", "2")))
            case "SET_CURRENT_VERSION":
                await caller.restore_version(
                    graph_dto_pb2.RestoreVersionRequest(
                        ref=ref, target_version=1, expected_version=rec.version, idempotency_key=key
                    )
                )
            case "ARCHIVE":
                await caller.drop_graph(
                    graph_dto_pb2.DropGraphRequest(ref=ref, expected_version=rec.version, idempotency_key=key)
                )
            case "GRANT":
                await caller.set_graph_acl(
                    graph_dto_pb2.SetGraphAclRequest(ref=ref, expected_acl_version=rec.acl_version, idempotency_key=key)
                )
            case "SET_RULES":
                await caller.set_graph_rules(
                    graph_dto_pb2.SetGraphRulesRequest(
                        ref=ref, expected_version=rec.version, idempotency_key=key, clear_gate_set=True
                    )
                )

    @classmethod
    async def held(cls, caller: DefaultGraph, case: dict[str, Any]) -> set[str] | None:
        """The actions ``ListGraphs`` reports for the caller on the graph (``None`` = not listed, so not readable)."""
        scope = case["graph"]["scope"]
        request = graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.GraphScope.Value(scope)])
        if scope == "SETUP_VERSIONS":
            request.setup_version_id = cls.FIRST
        page = await caller.list_graphs(request)
        if not page.graphs:
            return None
        return {graph_enums_pb2.GraphAction.Name(a) for a in page.graphs[0].caller_actions}


class VerdictReplay:
    """Replay one ``verdicts.jsonl`` case."""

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


class TestAcl:
    """One (graph, caller, action) per case: the decision of the matrix, per action."""

    @pytest.mark.parametrize("case", Corpus.load("acl", Gaps.ACL))
    async def test_decision(self, case: dict[str, Any]) -> None:
        db, ref = await AclReplay.build(case)
        c, g, expect = case["caller"], case["graph"], case["expect"]
        caller = World.graph(db, c["user"], c["org"], c["org_role"])
        nameable = (
            (g["scope"] == "USERS" and c["user"] == g["responsible"] and c["org"] == g["organization"])
            or (g["scope"] == "ORGANIZATIONS" and c["org"] == g["organization"])
            or g["scope"] == "SETUP_VERSIONS"
        )
        state_refusal = expect.get("reason") in {"SETUP_VERSION_READ_ONLY", "READ_ONLY_SCOPE"} and (
            g["status"] == "READ_ONLY" or (g["setup"] or {}).get("version") == "past"
        )

        held = await AclReplay.held(caller, case)  # the map: visibility and the actions held
        assert (held is not None) == (expect.get("reason") != "GRAPH_NOT_FOUND"), "graph visibility"
        if held is not None and not state_refusal:
            holds = (
                bool(held & {"VIEW", "VIEW_CURRENT"}) if case["action"] == "VIEW_CURRENT" else case["action"] in held
            )
            assert holds == expect["allowed"], f"actions held {sorted(held)}"

        if not nameable:
            return
        if expect["allowed"]:
            await AclReplay.call(caller, db, ref, case["action"])
            return
        with pytest.raises(GraphServiceError) as refused:
            await AclReplay.call(caller, db, ref, case["action"])
        assert refused.value.reason_name == expect["reason"]


class TestQueries:
    """The query guard: accepted with its form, or refused with its reason."""

    @pytest.mark.parametrize("case", Corpus.load("queries", Gaps.QUERIES))
    async def test_guard(self, case: dict[str, Any]) -> None:
        db = EmbeddedGraphDb()
        alice = World.graph(db, "alice", "org-a")
        await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=World.ref("USERS"), patch=World.add(), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN
            )
        )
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


class TestVerdicts:
    """Patch outcome and gate verdicts, replayed on a fresh personal graph."""

    @pytest.mark.parametrize("case", Corpus.load("verdicts", Gaps.VERDICTS))
    async def test_outcome(self, case: dict[str, Any]) -> None:
        db = EmbeddedGraphDb()
        alice = World.graph(db, "alice", "org-a")
        ref = World.ref("USERS")
        seed = VerdictReplay.operations(case["graph"], "add")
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


class TestLiterals:
    """Canonical lexical forms, and what DefaultGraph makes of a literal and its canonical form."""

    @pytest.mark.parametrize("case", Corpus.load("literals"))
    def test_canonical_form(self, case: dict[str, Any]) -> None:
        assert GraphCanonicalizer.literal(case["lexical"], Corpus.datatype(case["datatype"])) == case["canonical"]

    @pytest.mark.parametrize("case", Corpus.load("literals", Gaps.LITERALS))
    async def test_default_graph_holds_one_term(self, case: dict[str, Any]) -> None:
        """A literal and its canonical form are one value in the graph; ``distinct_from`` values stay apart."""
        alice = World.graph(EmbeddedGraphDb(), "alice", "org-a")
        datatype = Corpus.datatype(case["datatype"])
        ref = World.ref("USERS")

        async def put(lexical: str) -> graph_messages_pb2.WriteResult:
            term = graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=lexical, datatype=datatype))
            triple = graph_messages_pb2.Triple(
                subject=graph_messages_pb2.Term(iri="http://example.org/a"),
                predicate=graph_messages_pb2.Term(iri="http://example.org/p"),
                object=term,
            )
            patch = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=triple)])
            return await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(ref=ref, patch=patch, create_if_missing=True, schema_mode=graph_enums_pb2.OPEN)
            )

        await put(case["lexical"])
        assert (await put(case["canonical"])).unchanged, "the canonical form is a second term"
        for other in case.get("distinct_from", []):
            assert not (await put(other)).unchanged, f"{other} collapsed into {case['lexical']}"


class TestHashes:
    """``rdfc10-xsd`` digests."""

    @pytest.mark.parametrize("case", Corpus.load("hashes"))
    def test_digest(self, case: dict[str, Any]) -> None:
        fmt = ox.RdfFormat.TURTLE if case["format"] == "ttl" else ox.RdfFormat.N_TRIPLES
        assert GraphCanonicalizer.digest_document(case["graph"], fmt) == case["sha256"]

    @pytest.mark.parametrize("case", Corpus.load("hashes"))
    async def test_default_graph_version_hash(self, case: dict[str, Any]) -> None:
        """DefaultGraph stamps each version with the content hash: it should be the same digest."""
        fmt = ox.RdfFormat.TURTLE if case["format"] == "ttl" else ox.RdfFormat.N_TRIPLES
        triples = [GraphTerms.triple_from_ox(q.triple) for q in ox.parse(case["graph"], format=fmt)]
        if not triples:
            pytest.skip("an empty graph commits no version")
        alice = World.graph(EmbeddedGraphDb(), "alice", "org-a")
        patch = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=t) for t in triples])
        result = await alice.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=World.ref("USERS"), patch=patch, create_if_missing=True, schema_mode=graph_enums_pb2.OPEN
            )
        )
        assert result.version.content_sha256 == case["sha256"]


class TestCorpusInSync:
    """The generated files are what the generator writes."""

    @pytest.mark.parametrize("name", ["acl", "hashes"])
    def test_generated_file_is_current(self, name: str) -> None:
        spec = importlib.util.spec_from_file_location("generate_corpus", CORPUS / "generate_corpus.py")
        assert spec is not None
        assert spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        cases = {"acl": module.AclMatrix.cases, "hashes": module.HashCases.cases}[name]()
        on_disk = [json.loads(line) for line in (CORPUS / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()]
        assert on_disk == json.loads(json.dumps(cases)), (
            f"re-run tests/shared/generate_corpus.py ({name}.jsonl is stale)"
        )

    @pytest.mark.parametrize("name", ["acl", "hashes", "literals", "queries", "verdicts"])
    def test_ids_are_unique(self, name: str) -> None:
        ids = [json.loads(line)["id"] for line in (CORPUS / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()]
        assert len(ids) == len(set(ids))
