"""Refusals: the same request is refused the same way on every backend, as the proto comments define it.

``TestRefusals`` runs each scenario on the engine, through the gRPC path and on the live shard, and asserts the
exception class, the ``GraphErrorReason`` and the fields the proto attaches to that reason (``expected_version`` and
``actual_version`` for a CAS refusal, ``batch_item_index`` for a batch, the failing verdict for a gate), then that
nothing was written. ``TestWireLosesNothing`` compares the whole ``GraphError`` of the engine and of the gRPC path.
"""

import logging
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.services.graph import (
    DefinitionInvalidError,
    GateViolationError,
    GraphAlreadyExistsError,
    GraphNotFoundError,
    GraphPermissionError,
    GraphServiceError,
    GraphStrategy,
    GraphUnsupportedError,
    IdempotencyKeyReusedError,
    KnowledgeGraphError,
    OntologyError,
    QueryRefusedError,
    QuotaExceededError,
    RdfDocumentError,
    VersionConflictError,
)

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.timeout(60)]


class Refusal:
    """A call that must be refused, and what the refusal must carry."""

    def __init__(
        self,
        call: Callable[[], Awaitable[Any]],
        cls: type[GraphServiceError],
        reason: str,
        *,
        versions: tuple[int, int] | None = None,
        item: int | None = None,
        failing: list[str] | None = None,
        head: tuple[GraphStrategy, graph_messages_pb2.GraphRef, int | None] | None = None,
        head_bug: str = "",
        log: str = "",
    ) -> None:
        """Describe the refusal.

        Args:
            call: The refused call (a stream is drained).
            cls: The exception class the reason maps to.
            reason: The ``GraphErrorReason`` name.
            versions: ``(expected_version, actual_version)`` of a CAS refusal.
            item: ``batch_item_index`` of a batch refusal.
            failing: The gate ids whose verdict is ``FAIL`` in the receipt of a gate refusal.
            head: ``(caller, ref, version)``: the head the graph keeps after the refusal (``None``: still absent).
            head_bug: ``BUG(back): ...`` when the live shard writes something anyway.
            log: The ``[VALIDATE ...]`` line the in-process engine logs once for the refusal.
        """
        self.call = call
        self.cls = cls
        self.reason = reason
        self.versions = versions
        self.item = item
        self.failing = failing
        self.head = head
        self.head_bug = head_bug
        self.log = log

    async def check(self, h: Harness, caplog: pytest.LogCaptureFixture) -> None:
        """Make the call and assert the refusal, its ``[VALIDATE]`` line, then that nothing was written.

        Args:
            h: The harness (marks the live run when the shard leaves a write behind).
            caplog: The log capture, ``digitalkin`` at INFO.
        """
        with pytest.raises(KnowledgeGraphError) as info:
            await self.call()
        error = info.value
        assert type(error) is self.cls, error
        assert isinstance(error, GraphServiceError)
        assert error.reason_name == self.reason, error
        if self.versions is not None:
            assert (error.expected_version, error.actual_version) == self.versions
        if self.item is not None:
            assert error.batch_item_index == self.item
        if self.failing is not None:
            assert error.gate_report is not None
            got = [v.gate_id for v in error.gate_report.verdicts if v.status == graph_enums_pb2.FAIL]
            assert (got, error.gate_report.passed) == (self.failing, False)
        if self.log and not h.live:
            assert caplog.messages.count(self.log) == 1, [m for m in caplog.messages if m.startswith("[VALIDATE")]
        if self.head is not None:
            if self.head_bug:
                h.diverges(self.head_bug)
            caller, ref, version = self.head
            if version is None:
                with pytest.raises(GraphNotFoundError):
                    await caller.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))
            else:
                assert (await caller.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref))).graph.version == version


class Scenarios:  # ruff: ignore[too-many-public-methods]
    """One refusal each; ``alice`` and ``bob`` are members of one organization, ``mallory`` of another."""

    ORGS = graph_enums_pb2.ORGANIZATIONS
    IMPORT_LEFTOVER = (
        "BUG(back): a refused Import with create_if_missing leaves behind the empty graph it created; the proto "
        "says nothing was written"
    )

    @staticmethod
    async def drain(stream: Any) -> list[Any]:
        return [f async for f in stream]

    @staticmethod
    async def graph_not_found(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        return Refusal(lambda: alice.get_graph(Req.get("nope")), GraphNotFoundError, "GRAPH_NOT_FOUND")

    @staticmethod
    async def graph_already_exists(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        await alice.apply_patch(Req.patch("g", ("a", "p", "1"), expected_version=1))
        return Refusal(
            lambda: alice.create_graph(Req.create()),
            GraphAlreadyExistsError,
            "GRAPH_ALREADY_EXISTS",
            head=(alice, Build.ref("g"), 2),
        )

    @staticmethod
    async def version_conflict(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        return Refusal(
            lambda: alice.apply_patch(Req.patch("g", ("a", "p", "1"), expected_version=9)),
            VersionConflictError,
            "VERSION_CONFLICT",
            versions=(9, 1),
            head=(alice, Build.ref("g"), 1),
        )

    @staticmethod
    async def expected_version_required(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        sha = (await alice.pin_ontology(Req.pin(Req.ONTOLOGY))).ontology.sha256
        await alice.create_graph(Req.create(schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha))
        thing = f"<{EX}x> <{Req.RDF_TYPE}> <{EX}Thing> ."
        body = graph_messages_pb2.PatchBody(sparql_update=f"INSERT DATA {{ {thing} }}")
        return Refusal(
            lambda: alice.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref("g"), patch=body)),
            VersionConflictError,
            "EXPECTED_VERSION_REQUIRED",
            head=(alice, Build.ref("g"), 1),
        )

    @staticmethod
    async def idempotency_key_reused(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        first = Req.patch(
            "g", ("a", "p", "1"), create_if_missing=True, schema_mode=graph_enums_pb2.OPEN, idempotency_key="k" * 20
        )
        version = (await alice.apply_patch(first)).graph.version
        return Refusal(
            lambda: alice.apply_patch(Req.patch("g", ("a", "p", "OTHER"), idempotency_key="k" * 20)),
            IdempotencyKeyReusedError,
            "IDEMPOTENCY_KEY_REUSED",
            head=(alice, Build.ref("g"), version),
        )

    @staticmethod
    async def gate_violation(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        never = graph_messages_pb2.GateDefinition(
            gate_id="NO-NEVER",
            sparql=f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{EX}never> ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        gates = [never, Req.gate()]
        return Refusal(
            lambda: alice.apply_patch(
                Req.patch("g", ("a", "ok", "x"), ("b", "bad", "x"), expected_version=1, call_gates=gates)
            ),
            GateViolationError,
            "GATE_VIOLATION",
            failing=["NO-BAD"],
            head=(alice, Build.ref("g"), 1),
        )

    @staticmethod
    async def gate_definition_invalid(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        bad = graph_messages_pb2.GateDefinition(gate_id="SYNTAX", sparql="SELEC nope", pass_when=graph_enums_pb2.EMPTY)
        return Refusal(
            lambda: alice.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[Req.gate(), bad])),
            DefinitionInvalidError,
            "GATE_DEFINITION_INVALID",
        )

    @staticmethod
    async def ontology_mismatch(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        request = Req.pin(Req.ONTOLOGY)
        request.expected_sha256 = "0" * 64
        return Refusal(lambda: alice.pin_ontology(request), OntologyError, "ONTOLOGY_MISMATCH")

    @staticmethod
    async def ontology_not_pinned(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        return Refusal(
            lambda: alice.create_graph(
                Req.create(schema_mode=graph_enums_pb2.STRICT, ontology_sha256=Req.sha(Req.ONTOLOGY))
            ),
            OntologyError,
            "ONTOLOGY_NOT_PINNED",
            head=(alice, Build.ref("g"), None),
        )

    @staticmethod
    async def schema_mode_mismatch(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        sha = (await alice.pin_ontology(Req.pin(Req.ONTOLOGY))).ontology.sha256
        await alice.create_graph(Req.create())
        return Refusal(
            lambda: alice.set_graph_rules(
                graph_dto_pb2.SetGraphRulesRequest(ref=Build.ref("g"), ontology_sha256=sha, expected_version=1)
            ),
            OntologyError,
            "SCHEMA_MODE_MISMATCH",
            head=(alice, Build.ref("g"), 1),
        )

    @staticmethod
    async def query_syntax(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        return Refusal(
            lambda: Scenarios.drain(alice.query(Req.select("g", sparql="SELEC ?s"))), QueryRefusedError, "QUERY_SYNTAX"
        )

    @staticmethod
    async def query_rejected(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        sparql = "SELECT ?s WHERE { SERVICE <http://x/> { ?s ?p ?o } }"
        return Refusal(
            lambda: Scenarios.drain(alice.query(Req.select("g", sparql=sparql))), QueryRefusedError, "QUERY_REJECTED"
        )

    @staticmethod
    async def query_on_missing_graph(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        return Refusal(
            lambda: Scenarios.drain(alice.query(Req.select("g", "nope"))), GraphNotFoundError, "GRAPH_NOT_FOUND"
        )

    @staticmethod
    async def named_query_not_found(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        query = graph_messages_pb2.NamedQuery(query_id="q", sparql="SELECT ?s WHERE { ?s ?p ?o }")
        sha = (await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))).query_set_sha256
        request = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id="missing",
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
        )
        return Refusal(
            lambda: Scenarios.drain(alice.run_named_query(request)), GraphNotFoundError, "NAMED_QUERY_NOT_FOUND"
        )

    @staticmethod
    async def query_parameter_missing(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create())
        query = graph_messages_pb2.NamedQuery(
            query_id="q",
            sparql="SELECT ?o WHERE { ?s ?p ?o }",
            parameters=[graph_messages_pb2.QueryParameter(name="s", kind=graph_enums_pb2.PARAMETER_IRI, required=True)],
        )
        sha = (await alice.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[query]))).query_set_sha256
        request = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=sha,
            query_id="q",
            graphs=graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=Build.ref("g"))]),
        )
        return Refusal(
            lambda: Scenarios.drain(alice.run_named_query(request)), QueryRefusedError, "QUERY_PARAMETER_INVALID"
        )

    @staticmethod
    async def patch_over_max_operations(h: Harness) -> Refusal:
        limits = graph_messages_pb2.GraphLimits(max_operations_per_patch=2)
        alice = await h.caller("alice", limits=limits)
        await alice.create_graph(Req.create())
        await alice.apply_patch(Req.patch("g", ("a", "p", "1"), ("a", "p", "2"), expected_version=1))
        return Refusal(
            lambda: alice.apply_patch(
                Req.patch("g", ("b", "p", "1"), ("b", "p", "2"), ("b", "p", "3"), expected_version=2)
            ),
            QuotaExceededError,
            "PATCH_TOO_LARGE",
            head=(alice, Build.ref("g"), 2),
        )

    @staticmethod
    async def batch_over_1000_operations(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create("a"))
        await alice.create_graph(Req.create("b"))
        request = graph_dto_pb2.ApplyBatchRequest()
        for graph_id in ("a", "b"):
            request.items.add(ref=Build.ref(graph_id), patch=Build.add(*((f"s{i}", "p", "o") for i in range(501))))
        return Refusal(
            lambda: alice.apply_batch(request), QuotaExceededError, "PATCH_TOO_LARGE", head=(alice, Build.ref("b"), 1)
        )

    @staticmethod
    async def triple_quota(h: Harness) -> Refusal:
        limits = graph_messages_pb2.GraphLimits(max_triples_per_graph=1)
        alice = await h.caller("alice", limits=limits)
        await alice.create_graph(Req.create())
        return Refusal(
            lambda: alice.apply_patch(Req.patch("g", ("a", "p", "1"), ("a", "p", "2"), expected_version=1)),
            QuotaExceededError,
            "QUOTA_TRIPLES",
            head=(alice, Build.ref("g"), 1),
        )

    @staticmethod
    async def request_over_the_size_cap(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        big = graph_dto_pb2.PinOntologyRequest(  # content within its own cap, request over the 3.5 MiB cap
            expected_sha256="a" * 64, format=graph_enums_pb2.N_TRIPLES, content=b"a" * 3_670_000
        )
        return Refusal(
            lambda: alice.pin_ontology(big),
            QuotaExceededError,
            "REQUEST_TOO_LARGE",
            log=f"[VALIDATE GRAPH-REQUEST-SIZE] PinOntologyRequest of {big.ByteSize()} bytes refused (limit 3670016)",
        )

    @staticmethod
    async def member_edit_on_organization_graph(h: Harness) -> Refusal:
        alice, bob = await h.caller("alice"), await h.caller("bob")
        await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref("org", Scenarios.ORGS), schema_mode=graph_enums_pb2.OPEN)
        )
        return Refusal(
            lambda: bob.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref("org", Scenarios.ORGS), patch=Build.add(("a", "p", "1")), expected_version=1
                )
            ),
            GraphPermissionError,
            "ROLE_DENIED",
            head=(alice, Build.ref("org", Scenarios.ORGS), 1),
            log="[VALIDATE GRAPH-ACL-MATRIX] EDIT refused on graph org",
        )

    @staticmethod
    async def member_drop_on_organization_graph(h: Harness) -> Refusal:
        alice, bob = await h.caller("alice"), await h.caller("bob")
        await alice.create_graph(
            graph_dto_pb2.CreateGraphRequest(ref=Build.ref("org", Scenarios.ORGS), schema_mode=graph_enums_pb2.OPEN)
        )
        return Refusal(
            lambda: bob.drop_graph(
                graph_dto_pb2.DropGraphRequest(ref=Build.ref("org", Scenarios.ORGS), expected_version=1)
            ),
            GraphPermissionError,
            "NOT_RESPONSIBLE",
            head=(alice, Build.ref("org", Scenarios.ORGS), 1),
            log="[VALIDATE GRAPH-ACL-MATRIX] ARCHIVE refused on graph org",
        )

    @staticmethod
    async def org_entry_on_organization_graph(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        ref = Build.ref("org", Scenarios.ORGS)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, schema_mode=graph_enums_pb2.OPEN))
        entry = graph_messages_pb2.AclEntry(org_id=h.org("acme"), action=graph_enums_pb2.EDIT)
        return Refusal(
            lambda: alice.set_graph_acl(
                graph_dto_pb2.SetGraphAclRequest(ref=ref, entries=[entry], expected_acl_version=1)
            ),
            GraphPermissionError,
            "ACL_SUBJECT_REJECTED",
        )

    @staticmethod
    async def grant_entry_on_organization_graph(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        ref = Build.ref("org", Scenarios.ORGS)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, schema_mode=graph_enums_pb2.OPEN))
        entry = graph_messages_pb2.AclEntry(role=common_enums_pb2.ORG_MEMBER, action=graph_enums_pb2.GRANT)
        return Refusal(
            lambda: alice.set_graph_acl(
                graph_dto_pb2.SetGraphAclRequest(ref=ref, entries=[entry], expected_acl_version=1)
            ),
            GraphPermissionError,
            "ACL_SUBJECT_REJECTED",
        )

    @staticmethod
    async def other_organization_cannot_see(h: Harness) -> Refusal:
        alice, mallory = await h.caller("alice"), await h.caller("mallory", org="evil")
        ref = Build.ref("org", Scenarios.ORGS)
        await alice.create_graph(graph_dto_pb2.CreateGraphRequest(ref=ref, schema_mode=graph_enums_pb2.OPEN))
        return Refusal(
            lambda: mallory.get_graph(graph_dto_pb2.GetGraphRequest(ref=ref)), GraphNotFoundError, "GRAPH_NOT_FOUND"
        )

    @staticmethod
    async def rdf_parse(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        return Refusal(
            lambda: alice.import_graph(Req.header(), [b"this is ((( not turtle"]),
            RdfDocumentError,
            "RDF_PARSE",
            head=(alice, Build.ref("g"), None),
            head_bug=Scenarios.IMPORT_LEFTOVER,
        )

    @staticmethod
    async def empty_import(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        return Refusal(
            lambda: alice.import_graph(Req.header(), [b"@prefix ex: <http://example.org/> ."]),
            RdfDocumentError,
            "EMPTY_IMPORT",
            head=(alice, Build.ref("g"), None),
            head_bug=Scenarios.IMPORT_LEFTOVER,
        )

    @staticmethod
    async def batch_item_missing_graph(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create("a"))
        return Refusal(
            lambda: alice.apply_batch(Req.batch(("a", ("x", "p", "1"), 1), ("zzz", ("x", "p", "2"), 1))),
            GraphNotFoundError,
            "GRAPH_NOT_FOUND",
            item=1,
            head=(alice, Build.ref("a"), 1),
        )

    @staticmethod
    async def batch_cas_conflict_names_the_item(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await alice.create_graph(Req.create("a"))
        await alice.create_graph(Req.create("b"))
        return Refusal(
            lambda: alice.apply_batch(Req.batch(("a", ("x", "p", "1"), 1), ("b", ("x", "p", "2"), 5))),
            VersionConflictError,
            "VERSION_CONFLICT",
            versions=(5, 1),
            item=1,
            head=(alice, Build.ref("a"), 1),
        )

    @staticmethod
    async def restore_to_a_version_not_reached_yet(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await Req.history(alice)
        request = graph_dto_pb2.RestoreVersionRequest(ref=Build.ref("g"), target_version=99, expected_version=3)
        return Refusal(
            lambda: alice.restore_version(request),
            VersionConflictError,
            "VERSION_CONFLICT",
            head=(alice, Build.ref("g"), 3),
            log="[VALIDATE GRAPH-VERSION-AHEAD-CONFLICT] version 99 asked, head is 3",
        )

    @staticmethod
    async def diff_to_a_version_not_reached_yet(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        await Req.history(alice)
        request = graph_dto_pb2.DiffVersionsRequest(ref=Build.ref("g"), from_version=1, to_version=4)
        return Refusal(
            lambda: Scenarios.drain(alice.diff_versions(request)),
            VersionConflictError,
            "VERSION_CONFLICT",
            log="[VALIDATE GRAPH-VERSION-AHEAD-CONFLICT] version 4 asked, head is 3",
        )

    @staticmethod
    async def diff_on_missing_graph(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        request = graph_dto_pb2.DiffVersionsRequest(ref=Build.ref("nope"), from_version=1, to_version=2)
        return Refusal(lambda: Scenarios.drain(alice.diff_versions(request)), GraphNotFoundError, "GRAPH_NOT_FOUND")

    @staticmethod
    async def export_on_missing_graph(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        request = graph_dto_pb2.ExportRequest(ref=Build.ref("nope"), format=graph_enums_pb2.N_TRIPLES)
        return Refusal(lambda: Scenarios.drain(alice.export_graph(request)), GraphNotFoundError, "GRAPH_NOT_FOUND")

    @staticmethod
    async def ontology_without_property(h: Harness) -> Refusal:
        alice = await h.caller("alice")
        return Refusal(
            lambda: alice.pin_ontology(Req.pin(Req.CLASS_ONLY)),
            DefinitionInvalidError,
            "ONTOLOGY_PROFILE_VIOLATION",
            log=f"[VALIDATE GRAPH-ONTOLOGY-CLASS-AND-PROPERTY] ontology {Req.sha(Req.CLASS_ONLY)} refused: "
            "no property is declared (owl:ObjectProperty / owl:DatatypeProperty)",
        )

    @classmethod
    def names(cls) -> list[str]:
        return [n for n, v in vars(cls).items() if isinstance(v, staticmethod) and n != "drain"]


@pytest.mark.parity
class TestRefusals:
    @pytest.mark.parametrize("name", Scenarios.names())
    async def test_refused_as_the_proto_says(
        self, name: str, harness: Harness, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        refusal = await vars(Scenarios)[name].__func__(harness)
        await refusal.check(harness, caplog)


class Outcome:
    """Reduce a call to what the engine and the gRPC path must agree on, field for field."""

    @staticmethod
    async def of(call: Callable[[], Awaitable[Any]]) -> tuple[Any, ...]:
        try:
            await call()
        except GraphServiceError as e:
            wire = e.to_proto()
            verdicts = [(v.gate_id, v.status, v.row_count) for v in wire.gate_report.verdicts]
            wire.ClearField("gate_report")  # receipts carry timestamps and durations: compare the verdicts
            return (type(e).__name__, wire.SerializeToString(deterministic=True), verdicts, e.partial)
        except KnowledgeGraphError as e:
            return (type(e).__name__, str(e), e.partial)
        return ("ok",)


@pytest.fixture
async def pair() -> Any:
    CircuitBreaker.clear_all()
    local, remote = Harness("default"), Harness("grpc")
    yield local, remote
    await local.close()
    await remote.close()


@pytest.mark.wire
@pytest.mark.grpc
class TestWireLosesNothing:
    """The ``GraphError`` of the engine reaches the gRPC client whole: same class, every field, same verdicts."""

    @pytest.mark.parametrize("name", Scenarios.names())
    async def test_same_error_through_the_wire(self, name: str, pair: tuple[Harness, Harness]) -> None:
        scenario = vars(Scenarios)[name].__func__
        local, remote = pair
        expected = await Outcome.of((await scenario(local)).call)
        got = await Outcome.of((await scenario(remote)).call)
        assert expected[0] != "ok"
        assert got == expected

    async def test_an_unsupported_feature_is_unimplemented(
        self, pair: tuple[Harness, Harness], caplog: pytest.LogCaptureFixture
    ) -> None:
        """DefaultGraph has no Filesystem: ``UNIMPLEMENTED`` on the wire, ``GraphUnsupportedError`` on both sides."""
        caplog.set_level(logging.INFO, logger="digitalkin")
        for h in pair:
            alice = await h.caller("alice")
            with pytest.raises(GraphUnsupportedError):
                await alice.import_graph(Req.header(file_id="files:x"), [])
            with pytest.raises(GraphNotFoundError):
                await alice.get_graph(Req.get())
        assert [m for m in caplog.messages if m.startswith("[VALIDATE GRAPH-")] == [
            "[VALIDATE GRAPH-UNSUPPORTED-TYPED] DefaultGraph has no Filesystem: send the document as chunks",
            "[VALIDATE GRAPH-UNSUPPORTED-TYPED] DefaultGraph has no Filesystem: send the document as chunks",
            "[VALIDATE GRAPH-ERROR-MAP] UNIMPLEMENTED -> GraphUnsupportedError",
        ]
