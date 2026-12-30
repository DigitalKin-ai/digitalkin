"""How the graph toolkit reports each failure to the agent: transport statuses, in-band reasons, cuts, bugs, logs."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any, ClassVar

import grpc
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2, graph_service_pb2

from digitalkin.community.agno.toolkits.graph import ClassDef, GraphTools, TripleIn
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.graph.testing import GraphFault, GraphFaults
from tests.community.agno.toolkits.graph_support import Broken, KitLog, Look, Out, Refusals, Setup, Wire

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_community, pytest.mark.timeout(60)]


@pytest.fixture(autouse=True)
def _fresh(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    Setup.reset()
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "0")
    get_client_settings.cache_clear()
    yield
    get_client_settings.cache_clear()
    Setup.reset()


class Peer:
    """An open toolkit with a session, over ``GrpcGraph`` to the local engine, ``GraphFaults`` first in the server."""

    DOC: ClassVar[str] = "@prefix kg: <kin://kg/> .\n" + "".join(f"kg:s{i} kg:p kg:o{i} .\n" for i in range(5))
    NT: ClassVar[list[str]] = [f"<kin://kg/s{i}> <kin://kg/p> <kin://kg/o{i}> ." for i in range(5)]
    RPCS: ClassVar[list[str]] = [m.name for m in graph_service_pb2.DESCRIPTOR.services_by_name["GraphService"].methods]

    def __init__(self, wire: Wire, faults: GraphFaults, kit: GraphTools) -> None:
        """Hold the pieces.

        Args:
            wire: The server and client owner.
            faults: The fault interceptor.
            kit: The toolkit.
        """
        self.wire = wire
        self.faults = faults
        self.kit = kit

    def handled(self, rpc: str) -> list[bool]:
        """Whether each call of an RPC reached the engine's answer, in order.

        Args:
            rpc: The RPC name.

        Returns:
            One flag per attempt.
        """
        return [a.handled for a in self.faults.of(rpc)]

    def deny_all(self, code: grpc.StatusCode | None, message: str) -> None:
        """End every later call of every RPC with a status (``None``: stop).

        Args:
            code: The status, or ``None`` to let calls through again.
            message: Its details.
        """
        for rpc in self.RPCS:
            self.faults.always(rpc, GraphFault(code, message=message) if code is not None else None)


@pytest.fixture
async def peer() -> AsyncIterator[Peer]:
    wire = Wire()
    faults = GraphFaults()
    kit = GraphTools(await wire.client(Setup.graph(), faults), Setup.context())
    Out.ok(await kit.import_graph("g", content=Peer.DOC))
    faults.attempts.clear()
    try:
        yield Peer(wire, faults, kit)
    finally:
        await wire.close()


class Calls:
    """One call per protocol, with arguments the toolkit accepts, and the first RPC it sends."""

    ONTOLOGY: ClassVar[str] = (
        "@prefix kg: <kin://kg/> .\n@prefix owl: <http://www.w3.org/2002/07/owl#> .\nkg:T a owl:Class .\n"
    )
    ALL: ClassVar[list[tuple[str, str, Callable[[GraphTools], Awaitable[str]]]]] = [
        ("describe", "GetGraph", lambda k: k.describe(graph_id="g")),
        ("describe", "ListGraphs", lambda k: k.describe()),
        ("search", "ListGraphs", lambda k: k.search(["g"], sparql="SELECT ?s WHERE { ?s ?p ?o }")),
        ("edit", "GetGraph", lambda k: k.edit("g", add_triples=[TripleIn(subject="a", predicate="p", object="c")])),
        (
            "validate",
            "GetGraph",
            lambda k: k.validate("g", add_triples=[{"subject": "a", "predicate": "p", "object": "c"}]),
        ),
        ("inspect", "GetGraph", lambda k: k.inspect("g", uris=["a"])),
        ("import", "Import", lambda k: k.import_graph("g", content="@prefix kg: <kin://kg/> .\nkg:x kg:p kg:y .\n")),
        ("export", "Export", lambda k: k.export_graph("g")),
        ("schema", "GetGraph", lambda k: k.schema("g", classes=[ClassDef(uri="Paper")])),
        ("define_rules", "GetGraph", lambda k: k.define_rules("r", Calls.ONTOLOGY)),
        ("drop", "DropGraph", lambda k: k.drop_graph("g", expected_version=1)),
    ]


@pytest.mark.grpc
@pytest.mark.wire
class TestTransportStatuses:
    """Every status a peer can end a call with reaches the agent as one family telling it what to do next."""

    RETRY: ClassVar[str] = "The graph service is temporarily unavailable; retry later."
    ACCESS: ClassVar[str] = "The caller has no access to the graph service for this call; do not retry it."
    FINAL: ClassVar[str] = "The graph service could not complete the call; retrying the same call will not help."

    @pytest.mark.parametrize(
        ("code", "reason", "family", "reason_out", "message", "detail", "hints", "attempts"),
        [
            (
                "UNAVAILABLE",
                "GRAPH_SUSPECT",
                "unavailable",
                "GRAPH_SUSPECT",
                RETRY,
                "UNAVAILABLE [GRAPH_SUSPECT]: x",
                ["status: UNAVAILABLE"],
                3,
            ),
            (
                "UNAVAILABLE",
                "SHARD_UNAVAILABLE",
                "unavailable",
                "SHARD_UNAVAILABLE",
                RETRY,
                "UNAVAILABLE [SHARD_UNAVAILABLE]: x",
                ["status: UNAVAILABLE"],
                3,
            ),
            ("UNAVAILABLE", "", "unavailable", "UNAVAILABLE", RETRY, "UNAVAILABLE: x", ["status: UNAVAILABLE"], 3),
            (
                "RESOURCE_EXHAUSTED",
                "",
                "unavailable",
                "RESOURCE_EXHAUSTED",
                RETRY,
                "RESOURCE_EXHAUSTED: x",
                ["status: RESOURCE_EXHAUSTED"],
                1,
            ),
            ("ABORTED", "", "unavailable", "ABORTED", RETRY, "ABORTED: x", ["status: ABORTED"], 1),
            (
                "PERMISSION_DENIED",
                "",
                "permission",
                "PERMISSION_DENIED",
                ACCESS,
                "PERMISSION_DENIED: [/agentic_mesh_protocol.graph.v1.GraphService/GetGraph] x",
                ["the operator must grant access"],
                1,
            ),
            (
                "UNAUTHENTICATED",
                "",
                "permission",
                "UNAUTHENTICATED",
                ACCESS,
                "UNAUTHENTICATED: x",
                ["the operator must grant access"],
                1,
            ),
            ("INTERNAL", "", "service_failure", "INTERNAL", FINAL, "INTERNAL: x", ["status: INTERNAL"], 1),
            ("UNKNOWN", "", "service_failure", "UNKNOWN", FINAL, "UNKNOWN: x", ["status: UNKNOWN"], 1),
            (
                "DEADLINE_EXCEEDED",
                "",
                "service_failure",
                "DEADLINE_EXCEEDED",
                FINAL,
                "DEADLINE_EXCEEDED: x",
                ["status: DEADLINE_EXCEEDED"],
                1,
            ),
            (
                "FAILED_PRECONDITION",
                "",
                "service_failure",
                "FAILED_PRECONDITION",
                FINAL,
                "FAILED_PRECONDITION: x",
                ["status: FAILED_PRECONDITION"],
                1,
            ),
            (
                "NOT_FOUND",
                "",
                "not_found",
                "NOT_FOUND",
                "The graph service did not find what the call names; retrying the same call will not help.",
                "NOT_FOUND: x",
                ["check the file_id with the Filesystem service, or call describe to list your graphs"],
                1,
            ),
            ("CANCELLED", "", "service_failure", "CANCELLED", FINAL, "CANCELLED: x", ["status: CANCELLED"], 1),
            ("DATA_LOSS", "", "service_failure", "DATA_LOSS", FINAL, "DATA_LOSS: x", ["status: DATA_LOSS"], 1),
            (
                "INVALID_ARGUMENT",
                "",
                "invalid_input",
                "INVALID_REQUEST",
                "The request breaks a rule of the graph service; nothing was written. Fix the input before resending.",
                "x",
                ["the rule is in `detail`; change the arguments it names"],
                1,
            ),
            (
                "UNIMPLEMENTED",
                "",
                "unsupported",
                "UNSUPPORTED",
                "This service configuration does not support this call; do not retry it.",
                "x",
                ["use another protocol, or ask the operator to enable the feature"],
                1,
            ),
        ],
    )
    async def test_a_status_maps_to_one_family(
        self,
        peer: Peer,
        code: str,
        reason: str,
        family: str,
        reason_out: str,
        message: str,
        detail: str,
        hints: list[str],
        attempts: int,
    ) -> None:
        peer.faults.always("GetGraph", GraphFault(grpc.StatusCode[code], reason, message="x"))
        assert Out.of(await peer.kit.describe(graph_id="g")) == {
            "error": message,
            "metadata": {
                "success": False,
                "tool": "describe",
                "refusal": {
                    "family": family,
                    "reason": reason_out,
                    "message": message,
                    "detail": detail,
                    "hints": hints,
                    "patch": [],
                },
                "summary": {"operation": "describe", "graph": "g", "scope": "user"},
            },
        }
        assert peer.handled("GetGraph") == [False] * attempts

    async def test_an_outage_that_ends_before_the_last_attempt_is_invisible(self, peer: Peer) -> None:
        peer.faults.add("GetGraph", GraphFault.unavailable("SHARD_UNAVAILABLE"), GraphFault.unavailable())
        out = Out.ok(await peer.kit.describe(graph_id="g", budget_tokens=50))
        assert (out["graph"]["version"], out["graph"]["triples"]) == (1, 5)
        assert peer.handled("GetGraph") == [False, False, True]

    async def test_a_long_detail_is_clipped(self, peer: Peer) -> None:
        peer.faults.always("GetGraph", GraphFault(grpc.StatusCode.INTERNAL, message="é" * 600))
        refusal = Out.refused(await peer.kit.describe(graph_id="g"))
        assert refusal["detail"] == "INTERNAL: " + "é" * 490 + "…(+110)"


@pytest.mark.grpc
@pytest.mark.contract
class TestServiceReasons:
    """Every in-band ``GraphErrorReason`` reaches the agent with its family, the service text, closest terms, a patch."""

    FAMILY: ClassVar[dict[str, str]] = {
        "GRAPH_ALREADY_EXISTS": "already_exists",
        "VERSION_CONFLICT": "version_conflict",
        "EXPECTED_VERSION_REQUIRED": "version_conflict",
        "GATE_VIOLATION": "gate_violation",
        "GATE_DEFINITION_INVALID": "definition_invalid",
        "QUERY_REJECTED": "query_refused",
        "QUERY_SYNTAX": "query_refused",
        "QUERY_TIMEOUT": "query_refused",
        "QUERY_RESULT_TOO_LARGE": "query_refused",
        "QUOTA_TRIPLES": "quota",
        "QUOTA_GRAPHS": "quota",
        "QUOTA_BYTES": "quota",
        "PATCH_TOO_LARGE": "quota",
        "READ_ONLY_SCOPE": "permission",
        "ROLE_DENIED": "permission",
        "NOT_RESPONSIBLE": "permission",
        "SCHEMA_LOCKED": "gate_violation",
        "ONTOLOGY_NOT_PINNED": "ontology",
        "ONTOLOGY_MISMATCH": "ontology",
        "ONTOLOGY_PROFILE_VIOLATION": "definition_invalid",
        "LITERAL_FORMAT": "gate_violation",
        "IRI_CONVENTION": "gate_violation",
        "UNKNOWN_PREFIX": "query_refused",
        "FUNCTIONAL_PROPERTY": "gate_violation",
        "RDF_PARSE": "document",
        "EMPTY_IMPORT": "document",
        "IDEMPOTENCY_KEY_REUSED": "idempotency",
        "GRAPH_PURGING": "not_found",
        "VERSION_NOT_RESTORABLE": "version_not_restorable",
        "ACL_SUBJECT_REJECTED": "permission",
        "BATCH_DUPLICATE_GRAPH": "batch",
        "SETUP_VERSION_READ_ONLY": "permission",
        "AT_VERSION_TOO_LARGE": "dataset_too_large",
        "NAMED_QUERY_NOT_FOUND": "not_found",
        "QUERY_PARAMETER_INVALID": "query_refused",
        "QUERY_FUNCTION_UNSUPPORTED": "definition_invalid",
        "SCHEMA_MODE_MISMATCH": "ontology",
        "ACTION_DENIED": "permission",
        "DATASET_TOO_LARGE": "dataset_too_large",
        "REQUEST_TOO_LARGE": "quota",
        "SHARD_UNAVAILABLE": "refused",
        "GRAPH_SUSPECT": "refused",
    }
    EXTRA_PATCH: ClassVar[dict[str, dict[str, str]]] = {
        "version_conflict": {"action": "read_version_first", "how": "call validate or describe to get graph_version"},
        "quota": {
            "action": "split_or_import",
            "how": "send fewer operations per edit, or load bulk data with import_graph",
        },
        "dataset_too_large": {"action": "narrow_read", "how": "query fewer graphs, add a LIMIT, or use a named query"},
        "QUERY_RESULT_TOO_LARGE": {
            "action": "add_limit",
            "how": "add LIMIT to the query or pass limit and page with page_token",
        },
    }

    @staticmethod
    def answer(reason: str, **fields: Any) -> GraphFault:
        """A ``GetGraph`` answered with an in-band refusal in place of the engine's answer.

        Args:
            reason: The ``GraphErrorReason`` name.
            **fields: Other ``GraphError`` fields.

        Returns:
            The fault.
        """
        error = graph_messages_pb2.GraphError(reason=graph_enums_pb2.GraphErrorReason.Value(reason), **fields)
        return GraphFault(answer=graph_dto_pb2.GetGraphResponse(error=error))

    def test_the_table_names_every_reason_but_the_unspecified_one_and_graph_not_found(self) -> None:
        assert sorted([*self.FAMILY, "GRAPH_NOT_FOUND"]) == sorted(
            v.name for v in graph_enums_pb2.GraphErrorReason.DESCRIPTOR.values if v.number != 0
        )

    @pytest.mark.parametrize("reason", sorted(FAMILY))
    async def test_a_reason_keeps_its_text_hints_and_closest_terms(self, peer: Peer, reason: str) -> None:
        suggestion = graph_messages_pb2.Suggestion(term="mian", candidates=["main", "maine"])
        peer.faults.add(
            "GetGraph", self.answer(reason, message="graph g said no", hints=["try x"], did_you_mean=[suggestion])
        )
        family = self.FAMILY[reason]
        extra = self.EXTRA_PATCH.get(reason) or self.EXTRA_PATCH.get(family)
        assert Out.of(await peer.kit.describe(graph_id="g")) == {
            "error": Refusals.MESSAGES[family],
            "metadata": {
                "success": False,
                "tool": "describe",
                "refusal": Refusals.service(
                    family,
                    reason,
                    "graph g said no",
                    hints=["try x"],
                    closest={"mian": ["main", "maine"]},
                    patch=[
                        {"action": "replace_term", "term": "mian", "with": "main", "alternatives": ["maine"]},
                        *([extra] if extra else []),
                    ],
                ),
                "summary": {"operation": "describe", "graph": "g", "scope": "user"},
            },
        }
        assert peer.handled("GetGraph") == [False]

    async def test_a_version_conflict_gives_the_head_to_retry_with(self, peer: Peer) -> None:
        peer.faults.add(
            "GetGraph", self.answer("VERSION_CONFLICT", message="stale", expected_version=3, actual_version=5)
        )
        env = Out.of(await peer.kit.describe(graph_id="g"))
        assert env["metadata"]["refusal"] == Refusals.service(
            "version_conflict",
            "VERSION_CONFLICT",
            "stale",
            versions={"expected": 3, "actual": 5},
            patch=[{"action": "set_expected_version", "value": 5, "then": "describe or validate, then retry"}],
        )
        assert env["metadata"]["summary"] == {"operation": "describe", "graph": "g", "scope": "user", "version": 5}

    async def test_graph_not_found_is_rebuilt_by_the_toolkit_without_the_service_hints(self, peer: Peer) -> None:
        peer.faults.add("GetGraph", self.answer("GRAPH_NOT_FOUND", message="nope", hints=["try x"]))
        assert Out.refused(await peer.kit.describe(graph_id="g")) == Refusals.service(
            "not_found", "GRAPH_NOT_FOUND", "graph g not found"
        )

    async def test_a_text_over_the_tool_limit_is_clipped_per_field(self, peer: Peer) -> None:
        long = "ü" * 1024
        peer.faults.add(
            "GetGraph",
            self.answer(
                "ROLE_DENIED",
                message="ß" * 4096,
                hints=[long],
                did_you_mean=[graph_messages_pb2.Suggestion(term=long, candidates=[long])],
            ),
        )
        clipped = "ü" * 500 + "…(+524)"
        assert Out.refused(await peer.kit.describe(graph_id="g")) == Refusals.service(
            "permission",
            "ROLE_DENIED",
            "ß" * 500 + "…(+3596)",
            hints=[clipped],
            closest={clipped: [clipped]},
            patch=[{"action": "replace_term", "term": clipped, "with": clipped, "alternatives": []}],
        )


@pytest.mark.grpc
@pytest.mark.wire
class TestEveryProtocol:
    """Each of the ten tools turns the same peer failure into the same refusal, naming the RPC that failed."""

    @pytest.mark.parametrize(("tool", "rpc", "call"), Calls.ALL)
    async def test_a_denied_call_is_a_permission_refusal(
        self, peer: Peer, tool: str, rpc: str, call: Callable[[GraphTools], Awaitable[str]]
    ) -> None:
        peer.deny_all(grpc.StatusCode.PERMISSION_DENIED, "no grant")
        env = Out.of(await call(peer.kit))
        path = "" if rpc == "Import" else f"[/agentic_mesh_protocol.graph.v1.GraphService/{rpc}] "
        assert (env["metadata"]["tool"], env["metadata"]["refusal"]) == (
            tool,
            {
                "family": "permission",
                "reason": "PERMISSION_DENIED",
                "message": TestTransportStatuses.ACCESS,
                "detail": f"PERMISSION_DENIED: {path}no grant",
                "hints": ["the operator must grant access"],
                "patch": [],
            },
        )
        assert [a.rpc for a in peer.faults.attempts] == [rpc]

    @pytest.mark.parametrize(("tool", "rpc", "call"), Calls.ALL)
    async def test_an_outage_is_retried_then_refused(
        self, peer: Peer, tool: str, rpc: str, call: Callable[[GraphTools], Awaitable[str]]
    ) -> None:
        peer.deny_all(grpc.StatusCode.UNAVAILABLE, "down")
        refusal = Out.refused(await call(peer.kit))
        assert refusal == {
            "family": "unavailable",
            "reason": "UNAVAILABLE",
            "message": TestTransportStatuses.RETRY,
            "detail": "UNAVAILABLE: down",
            "hints": ["status: UNAVAILABLE"],
            "patch": [],
        }
        assert [a.rpc for a in peer.faults.attempts] == [rpc] * (1 if rpc == "Import" else 3)
        peer.deny_all(None, "")
        assert await Look.ntriples(peer.kit, "g") == Peer.NT


@pytest.mark.grpc
@pytest.mark.lifecycle
class TestStreamCuts:
    """A stream cut before its first frame is retried; after it, the call is refused and never half-answered."""

    SPARQL: ClassVar[str] = "SELECT ?s WHERE { ?s kg:p ?o } ORDER BY ?s"

    async def test_a_query_cut_before_its_first_frame_is_retried(self, peer: Peer) -> None:
        peer.faults.add("Query", GraphFault(), GraphFault.cut(0))
        out = Out.ok(await peer.kit.search(["g"], sparql=self.SPARQL))
        assert out["rows"] == [{"s": f"s{i}"} for i in range(5)]
        assert peer.handled("Query") == [True, False, True]

    @pytest.mark.parametrize(
        ("code", "reason", "family", "reason_out"),
        [
            (grpc.StatusCode.UNAVAILABLE, "GRAPH_SUSPECT", "unavailable", "GRAPH_SUSPECT"),
            (grpc.StatusCode.INTERNAL, "", "service_failure", "INTERNAL"),
        ],
    )
    async def test_a_query_cut_after_a_frame_is_refused_not_retried(
        self, peer: Peer, code: grpc.StatusCode, reason: str, family: str, reason_out: str
    ) -> None:
        peer.faults.add("Query", GraphFault(), GraphFault.cut(1, code, reason))
        env = Out.of(await peer.kit.search(["g"], sparql=self.SPARQL))
        assert "output" not in env
        assert (env["metadata"]["refusal"]["family"], env["metadata"]["refusal"]["reason"]) == (family, reason_out)
        assert env["metadata"]["refusal"]["detail"] == f"{code.name}{f' [{reason}]' if reason else ''}: injected fault"
        assert peer.handled("Query") == [True, False]

    async def test_an_export_cut_before_its_first_frame_is_retried(self, peer: Peer) -> None:
        peer.faults.add("Export", GraphFault.cut(0))
        out = Out.ok(await peer.kit.export_graph("g", format="ntriples"))
        assert out["text"].splitlines() == Peer.NT
        assert peer.handled("Export") == [False, True]

    async def test_an_export_cut_after_a_frame_is_refused_not_retried(self, peer: Peer) -> None:
        peer.faults.add("Export", GraphFault.cut(1))
        assert Out.refused(await peer.kit.export_graph("g", format="ntriples")) == {
            "family": "unavailable",
            "reason": "UNAVAILABLE",
            "message": TestTransportStatuses.RETRY,
            "detail": "UNAVAILABLE: injected fault",
            "hints": ["status: UNAVAILABLE"],
            "patch": [],
        }
        assert peer.handled("Export") == [False]

    async def test_a_query_stream_without_its_trailer_is_not_an_answer(self, peer: Peer) -> None:
        peer.faults.add("Query", GraphFault(), GraphFault.cut(1, grpc.StatusCode.OK))
        env = Out.of(await peer.kit.search(["g"], sparql=self.SPARQL))
        assert (env["metadata"]["success"], "output" in env) == (False, False)
        refusal = env["metadata"]["refusal"]
        assert (refusal["family"], refusal["reason"]) == ("service_failure", "INTERNAL")

    async def test_an_export_stream_without_its_trailer_is_not_an_answer(self, peer: Peer) -> None:
        peer.faults.add("Export", GraphFault.cut(1, grpc.StatusCode.OK))
        env = Out.of(await peer.kit.export_graph("g", format="ntriples"))
        assert (env["metadata"]["success"], "output" in env) == (False, False)
        refusal = env["metadata"]["refusal"]
        assert (refusal["family"], refusal["reason"]) == ("service_failure", "INTERNAL")


@pytest.mark.grpc
@pytest.mark.idempotency
class TestLostAnswers:
    """A write applied whose answer is lost: the retry must not write it twice."""

    async def test_an_edit_whose_answer_is_lost_is_replayed_once(self, peer: Peer) -> None:
        peer.faults.add("ApplyPatch", GraphFault.lost())
        out = Out.ok(await peer.kit.edit("g", add_triples=[TripleIn(subject="a", predicate="p", object="z")]))
        assert (out["graph_version"], out["triples"], out["triples_added"]) == (2, 6, 1)
        attempts = peer.faults.of("ApplyPatch")
        assert [a.handled for a in attempts] == [True, True]
        assert (attempts[0].key == attempts[1].key, len(attempts[0].key) >= 16) == (True, True)
        assert await Look.head(peer.kit, "g") == (2, 6)

    async def test_a_drop_whose_answer_is_lost_is_replayed_once_with_its_key(self, peer: Peer) -> None:
        peer.faults.add("DropGraph", GraphFault.lost())
        out = Out.ok(await peer.kit.drop_graph("g", expected_version=1))
        assert out == {"graph": "g", "scope": "user", "dropped_version": 2, "purge_pending": True}
        attempts = peer.faults.of("DropGraph")
        assert [a.handled for a in attempts] == [True, True]
        assert (attempts[0].key == attempts[1].key, len(attempts[0].key) >= 16) == (True, True)
        assert Out.ok(await peer.kit.describe())["graphs"] == []

    async def test_an_import_whose_answer_is_lost_is_refused_and_safe_to_resend(self, peer: Peer) -> None:
        doc = "@prefix kg: <kin://kg/> .\nkg:a kg:p kg:b .\n"
        peer.faults.add("Import", GraphFault.lost())
        refusal = Out.refused(await peer.kit.import_graph("h", content=doc))
        assert (refusal["family"], refusal["reason"]) == ("unavailable", "UNAVAILABLE")
        assert peer.handled("Import") == [True]
        again = Out.ok(await peer.kit.import_graph("h", content=doc))
        assert (again["graph_version"], again["triples"], again["unchanged"], again["created"]) == (1, 1, True, False)


@pytest.mark.security
class TestUnexpectedErrors:
    """A failure the toolkit does not know is refused as 'retry later' and its text never reaches the agent."""

    SECRET: ClassVar[str] = "SECRET-HOST-10.0.0.1"

    @pytest.mark.parametrize(("tool", "rpc", "call"), Calls.ALL)
    async def test_its_text_stays_out_of_the_envelope(
        self, tool: str, rpc: str, call: Callable[[GraphTools], Awaitable[str]]
    ) -> None:
        graph = Setup.graph(engine=Broken, error=RuntimeError(self.SECRET))
        raw = await call(GraphTools(graph))
        assert self.SECRET not in raw
        env = Out.of(raw)
        assert (env["metadata"]["tool"], env["metadata"]["refusal"]) == (
            tool,
            {
                "family": "unavailable",
                "reason": "UNAVAILABLE",
                "message": "The graph service failed; retry later.",
                "hints": ["error type: RuntimeError"],
                "patch": [],
            },
        )
        assert graph.calls == [f"{rpc}Request" if rpc != "Import" else "ImportHeader"]


@pytest.mark.lifecycle
class TestCancellation:
    @pytest.mark.parametrize(("tool", "rpc", "call"), Calls.ALL)
    async def test_a_cancel_propagates_and_is_not_logged_as_a_failure(
        self, caplog: pytest.LogCaptureFixture, tool: str, rpc: str, call: Callable[[GraphTools], Awaitable[str]]
    ) -> None:
        kit = GraphTools(Setup.graph(engine=Broken, error=asyncio.CancelledError()))
        with KitLog.captured(caplog), pytest.raises(asyncio.CancelledError):
            await call(kit)
        assert KitLog.lines(caplog, "GraphTools.") == []
        assert KitLog.lines(caplog, "[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY]") == []


@pytest.mark.grpc
@pytest.mark.contract
class TestFailureLogs:
    """A failure is logged once with the session ids; a refusal of the graph or of the input is not a failure."""

    IDS: ClassVar[dict[str, str]] = {
        "job_id": "jobs:j1",
        "mission_id": "missions:m1",
        "setup_id": "setups:s1",
        "setup_version_id": "setup_versions:sv-0000000001",
    }

    @staticmethod
    def ids(caplog: pytest.LogCaptureFixture, prefix: str) -> list[dict[str, Any]]:
        """Session ids attached to the lines starting with ``prefix``.

        Args:
            caplog: The pytest fixture.
            prefix: Message prefix.

        Returns:
            One dict per line, ``None`` for an id absent from the record.
        """
        return [
            {k: vars(r).get(k) for k in TestFailureLogs.IDS}
            for r in caplog.records
            if r.getMessage().startswith(prefix)
        ]

    @pytest.mark.parametrize(
        ("code", "logged", "error_type", "family"),
        [
            (grpc.StatusCode.UNAVAILABLE, "UNAVAILABLE [GRAPH_SUSPECT]: x", "GraphTransportError", "unavailable"),
            (
                grpc.StatusCode.UNAUTHENTICATED,
                "UNAUTHENTICATED [GRAPH_SUSPECT]: x",
                "GraphTransportError",
                "permission",
            ),
            (grpc.StatusCode.INTERNAL, "INTERNAL [GRAPH_SUSPECT]: x", "GraphTransportError", "service_failure"),
            (grpc.StatusCode.INVALID_ARGUMENT, "x", "GraphInvalidRequestError", "invalid_input"),
            (grpc.StatusCode.UNIMPLEMENTED, "x", "GraphUnsupportedError", "unsupported"),
        ],
    )
    async def test_a_known_failure_warns_once_with_the_session_ids(
        self,
        peer: Peer,
        caplog: pytest.LogCaptureFixture,
        code: grpc.StatusCode,
        logged: str,
        error_type: str,
        family: str,
    ) -> None:
        peer.faults.always("GetGraph", GraphFault(code, "GRAPH_SUSPECT", message="x"))
        with KitLog.captured(caplog):
            Out.refused(await peer.kit.describe(graph_id="g"))
        assert KitLog.lines(caplog, "GraphTools.") == [("WARNING", f"GraphTools.describe refused: {logged}")]
        assert self.ids(caplog, "GraphTools.") == [self.IDS]
        assert KitLog.lines(caplog, "[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY]") == [
            ("INFO", f"[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY] {error_type} -> {family}")
        ]

    async def test_an_unexpected_failure_logs_its_traceback_with_the_session_ids(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        error = RuntimeError("boom")
        kit = GraphTools(Setup.graph(engine=Broken, error=error), Setup.context())
        with KitLog.captured(caplog):
            Out.refused(await kit.edit("g", add_triples=[TripleIn(subject="a", predicate="p", object="c")]))
        assert KitLog.lines(caplog, "GraphTools.") == [("ERROR", "GraphTools.edit failed")]
        (record,) = [r for r in caplog.records if r.getMessage() == "GraphTools.edit failed"]
        assert record.exc_info is not None
        assert record.exc_info[1] is error
        assert self.ids(caplog, "GraphTools.") == [self.IDS]
        assert KitLog.lines(caplog, "[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY]") == [
            ("INFO", "[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY] RuntimeError -> unavailable")
        ]

    async def test_without_a_context_no_session_id_is_attached(self, caplog: pytest.LogCaptureFixture) -> None:
        kit = GraphTools(Setup.graph(engine=Broken, error=RuntimeError("boom")))
        with KitLog.captured(caplog):
            Out.refused(await kit.edit("g", add_triples=[TripleIn(subject="a", predicate="p", object="c")]))
        assert self.ids(caplog, "GraphTools.") == [dict.fromkeys(self.IDS)]

    async def test_a_graph_refusal_is_not_logged_as_a_failure(
        self, peer: Peer, caplog: pytest.LogCaptureFixture
    ) -> None:
        peer.faults.add("GetGraph", TestServiceReasons.answer("ROLE_DENIED", message="no"))
        with KitLog.captured(caplog):
            assert Out.refused(await peer.kit.describe(graph_id="g"))["family"] == "permission"
        ((level, line),) = KitLog.lines(caplog, "GraphTools.")
        assert level == "INFO"
        assert line.startswith("GraphTools.describe refused in ")
        assert "'reason': 'ROLE_DENIED'" in line
        assert self.ids(caplog, "GraphTools.") == [self.IDS]
        assert KitLog.lines(caplog, "[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY]") == []

    async def test_a_success_is_logged_at_info_with_the_session_ids(
        self, peer: Peer, caplog: pytest.LogCaptureFixture
    ) -> None:
        with KitLog.captured(caplog):
            await peer.kit.describe()
        ((level, line),) = KitLog.lines(caplog, "GraphTools.")
        assert level == "INFO"
        assert line.startswith("GraphTools.describe ok in ")
        assert self.ids(caplog, "GraphTools.") == [self.IDS]

    @pytest.mark.parametrize(("graph_id", "reason"), [("a/b", "GRAPH_ID_INVALID"), ("g\ud800", "LONE_SURROGATE")])
    async def test_an_input_refusal_is_logged_at_info_and_sends_nothing(
        self, peer: Peer, caplog: pytest.LogCaptureFixture, graph_id: str, reason: str
    ) -> None:
        change = [TripleIn(subject="a", predicate="p", object="c")]
        with KitLog.captured(caplog):
            assert Out.refused(await peer.kit.edit(graph_id, add_triples=change))["reason"] == reason
        ((level, line),) = KitLog.lines(caplog, "GraphTools.")
        assert level == "INFO"
        assert line.startswith("GraphTools.edit refused in ")
        assert f"'reason': '{reason}'" in line
        assert peer.faults.attempts == []
