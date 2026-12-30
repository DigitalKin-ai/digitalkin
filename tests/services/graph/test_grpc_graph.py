"""GrpcGraph against GraphServicer over a real DefaultGraph, behind GraphFaults.

Outcomes, status mapping, retries, circuit breaker, deadlines, streams, imports and idempotent writes. The clock of
the client (backoff, shared deadline) and of the circuit breaker is a ``ManualClock``: nothing waits.
"""

import asyncio
import contextlib
import logging
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from typing import Any, ClassVar

import grpc
import grpc.aio
import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2, graph_service_pb2_grpc
from google.protobuf.message import Message
from google.rpc import error_details_pb2, status_pb2

from digitalkin.grpc_servers.exceptions import CircuitOpenError, PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils import circuit_breaker, grpc_client_wrapper
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.logger import logger as digitalkin_logger
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.graph import (
    DefaultGraph,
    GateViolationError,
    GraphAlreadyExistsError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    GrpcGraph,
    KnowledgeGraphError,
    QueryRefusedError,
    QuotaExceededError,
    RdfDocumentError,
    VersionConflictError,
)
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.testing import GraphAttempt, GraphFault, GraphFaults, GraphServicer, ManualClock

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(60)]


class Kg:
    """Builders and probes of these tests."""

    EX: ClassVar[str] = "http://example.org/"

    @staticmethod
    def engine(
        kind: type[DefaultGraph] = DefaultGraph, limits: graph_messages_pb2.GraphLimits | None = None
    ) -> DefaultGraph:
        return kind(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id="users:alice",
            organization_id="organizations:acme",
            org_role=common_enums_pb2.ORG_ADMIN,
            limits=limits,
        )

    @staticmethod
    def ref(graph_id: str = "g", scope: int = graph_enums_pb2.USERS) -> graph_messages_pb2.GraphRef:
        return graph_messages_pb2.GraphRef(scope=scope, graph_id=graph_id)

    @classmethod
    def triple(cls, subject: str, obj: str) -> graph_messages_pb2.Triple:
        return graph_messages_pb2.Triple(
            subject=graph_messages_pb2.Term(iri=cls.EX + subject),
            predicate=graph_messages_pb2.Term(iri=cls.EX + "p"),
            object=graph_messages_pb2.Term(iri=cls.EX + obj),
        )

    @classmethod
    def create(cls, graph_id: str = "g", scope: int = graph_enums_pb2.USERS) -> graph_dto_pb2.CreateGraphRequest:
        return graph_dto_pb2.CreateGraphRequest(ref=cls.ref(graph_id, scope), schema_mode=graph_enums_pb2.OPEN)

    @classmethod
    def body(cls, *objects: str) -> graph_messages_pb2.PatchBody:
        return graph_messages_pb2.PatchBody(
            operations=[graph_messages_pb2.PatchOperation(add=cls.triple("s", o)) for o in objects]
        )

    @classmethod
    def patch(cls, graph_id: str = "g", *objects: str, expected: int | None = None) -> graph_dto_pb2.ApplyPatchRequest:
        request = graph_dto_pb2.ApplyPatchRequest(ref=cls.ref(graph_id), patch=cls.body(*objects))
        if expected is not None:
            request.expected_version = expected
        return request

    @classmethod
    def get(cls, graph_id: str = "g") -> graph_dto_pb2.GetGraphRequest:
        return graph_dto_pb2.GetGraphRequest(ref=cls.ref(graph_id))

    @classmethod
    def dataset(cls, graph_id: str = "g") -> graph_dto_pb2.DatasetGraphs:
        return graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=cls.ref(graph_id))])

    @classmethod
    def query(cls, sparql: str = "SELECT ?o WHERE { ?s ?p ?o } ORDER BY ?o") -> graph_dto_pb2.QueryRequest:
        return graph_dto_pb2.QueryRequest(sparql=sparql, graphs=cls.dataset())

    @classmethod
    def header(cls, graph_id: str = "g", *, expected: int | None = None) -> graph_dto_pb2.ImportHeader:
        header = graph_dto_pb2.ImportHeader(
            ref=cls.ref(graph_id),
            mode=graph_enums_pb2.MERGE,
            format=graph_enums_pb2.N_TRIPLES,
            schema_mode=graph_enums_pb2.OPEN,
            create_if_missing=True,
        )
        if expected is not None:
            header.expected_version = expected
        return header

    @classmethod
    def nt(cls, *objects: str) -> bytes:
        return "".join(f"<{cls.EX}s> <{cls.EX}p> <{cls.EX}{o}> .\n" for o in objects).encode()

    @classmethod
    async def seeded(cls, engine: DefaultGraph, *objects: str) -> DefaultGraph:
        await engine.create_graph(cls.create())
        if objects:
            await engine.apply_patch(cls.patch("g", *objects))
        return engine

    @staticmethod
    async def journal(engine: DefaultGraph, ref: graph_messages_pb2.GraphRef) -> list[tuple[int, int]]:
        try:
            page = await engine.list_versions(graph_dto_pb2.ListVersionsRequest(ref=ref))
        except GraphNotFoundError:
            return []
        return [(v.version, v.kind) for v in page.versions]

    @staticmethod
    def success(response: Message | None) -> Message:
        assert response is not None
        which = response.WhichOneof("outcome")
        return next(v for f, v in response.ListFields() if f.name == which)

    @staticmethod
    async def drain(stream: AsyncIterator[Any], into: list[Any]) -> None:
        """Append the frames of ``stream`` to ``into`` as they come, so a failing stream keeps what it sent."""
        async for frame in stream:
            into.append(frame)  # ruff: ignore[manual-list-comprehension]

    @staticmethod
    def untimed(frames: list[Any]) -> list[Any]:
        """Copies of ``frames`` without their server timings, which differ from one run to the next."""
        out = []
        for frame in frames:
            copy = type(frame)()
            copy.CopyFrom(frame)
            for _, part in copy.ListFields():
                if isinstance(part, Message):
                    for name in ("timing", "billed_cpu_ms"):
                        if name in part.DESCRIPTOR.fields_by_name:
                            part.ClearField(name)
            out.append(copy)
        return out

    @staticmethod
    def replayed(result: Message) -> Message:
        out = type(result)()
        out.CopyFrom(result)
        if "idempotent_replay" in out.DESCRIPTOR.fields_by_name:
            out.idempotent_replay = True  # type: ignore[attr-defined]  # checked on the descriptor
        return out

    @staticmethod
    def copy(message: Message) -> Message:
        out = type(message)()
        out.CopyFrom(message)
        return out

    @staticmethod
    def uuid4(key: str) -> bool:
        try:
            parsed = uuid.UUID(key)
        except ValueError:
            return False
        return parsed.version == 4 and key in {str(parsed), parsed.hex}


class LogLines(logging.Handler):
    """The messages of the ``digitalkin`` logger, which does not propagate to the root logger."""

    def __init__(self) -> None:
        super().__init__(logging.INFO)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep the message."""
        self.lines.append(record.getMessage())

    def validated(self, tag: str) -> list[str]:
        return [line for line in self.lines if line.startswith(f"[VALIDATE {tag}]")]


class Peer:
    """A ``GrpcGraph`` and the server it calls: a ``DefaultGraph`` served by ``GraphServicer`` behind faults."""

    def __init__(
        self, engine: DefaultGraph, faults: GraphFaults, client: GrpcGraph, port: int, clock: ManualClock
    ) -> None:
        self.engine = engine
        self.faults = faults
        self.client = client
        self.port = port
        self.clock = clock

    @property
    def breaker(self) -> CircuitBreaker:
        return CircuitBreaker.get_or_create("GraphService")

    @property
    def failures(self) -> int:
        return self.breaker._failure_count


class Stack:
    """The servers, clients and raw channels of one test."""

    def __init__(self, clock: ManualClock) -> None:
        self.clock = clock
        self.servers: list[grpc.aio.Server] = []
        self.clients: list[GrpcGraph] = []
        self.channels: list[grpc.aio.Channel] = []

    async def serve(
        self, engine: DefaultGraph | None = None, client_cls: type[GrpcGraph] = GrpcGraph, **client_kw: Any
    ) -> Peer:
        engine = engine or Kg.engine()
        faults = GraphFaults(self.clock)
        server, port = await GraphServicer.start(engine, faults)
        self.servers.append(server)
        client = client_cls(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE),
            **client_kw,
        )
        self.clients.append(client)
        return Peer(engine, faults, client, port, self.clock)

    def stub(self, peer: Peer) -> graph_service_pb2_grpc.GraphServiceStub:
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{peer.port}")
        self.channels.append(channel)
        return graph_service_pb2_grpc.GraphServiceStub(channel)

    async def close(self) -> None:
        for client in self.clients:
            await client.close()
        for channel in self.channels:
            await channel.close()
        for server in self.servers:
            await server.stop(None)
        await GrpcClientWrapper.close_all_cached_channels()
        CircuitBreaker.clear_all()


class UncheckedGraph(GrpcGraph):
    """A client that sends its requests as given, to reach the server's own validation."""

    def prepare(self, request: Any) -> Any:
        return request


class RefusingGraph(DefaultGraph):
    """The real engine, whose ``GetGraph`` is refused with ``refusal``."""

    refusal: KnowledgeGraphError | None = None

    async def get_graph(self, request: graph_dto_pb2.GetGraphRequest) -> graph_dto_pb2.GraphDetails:
        if self.refusal is not None:
            raise self.refusal
        return await super().get_graph(request)


class TimingOutGraph(DefaultGraph):
    """The real engine, whose queries run out of time once their data frames are sent (``QUERY_TIMEOUT``)."""

    async def query(self, request: graph_dto_pb2.QueryRequest) -> AsyncIterator[graph_dto_pb2.QueryResponse]:  # type: ignore[override]
        async for frame in super().query(request):
            if frame.WhichOneof("frame") == "trailer":
                raise GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "the query exceeded 5000 ms")
            yield frame


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> ManualClock:
    clock = ManualClock()
    monkeypatch.setattr(grpc_client_wrapper, "time", clock)
    monkeypatch.setattr(grpc_client_wrapper, "asyncio", clock)
    monkeypatch.setattr(circuit_breaker, "time", clock)
    return clock


@pytest.fixture
async def stack(clock: ManualClock, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Stack]:
    for name, value in (
        ("CLIENT_MAX_RETRIES", "2"),
        ("CLIENT_BACKOFF_BASE_MS", "50"),
        ("CLIENT_TIMEOUT", "30"),
        ("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "5"),
        ("CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT", "30"),
    ):
        monkeypatch.setenv(name, value)
    get_client_settings.cache_clear()
    CircuitBreaker.clear_all()
    stack = Stack(clock)
    yield stack
    await stack.close()


@pytest.fixture
async def peer(stack: Stack) -> Peer:
    return await stack.serve()


@pytest.fixture
def logs() -> Iterator[LogLines]:
    lines = LogLines()
    level = digitalkin_logger.level
    digitalkin_logger.addHandler(lines)
    digitalkin_logger.setLevel(logging.INFO)
    try:
        yield lines
    finally:
        digitalkin_logger.removeHandler(lines)
        digitalkin_logger.setLevel(level)


@pytest.mark.wire
@pytest.mark.parity
class TestOutcomes:
    """The success branch is the engine's answer; an in-band refusal is the engine's exception, never retried."""

    async def test_the_success_branch_is_the_engines_answer(self, peer: Peer) -> None:
        await peer.engine.create_graph(Kg.create("a"))
        await Kg.seeded(peer.engine, "o1", "o2")
        details = await peer.client.get_graph(Kg.get("g"))
        assert details == await peer.engine.get_graph(Kg.get("g"))
        assert details.graph.version == 2
        assert [(a.rpc, a.handled) for a in peer.faults.attempts] == [("GetGraph", True)]

    @pytest.mark.parametrize(
        ("reason", "exc"),
        [
            (graph_enums_pb2.GRAPH_NOT_FOUND, GraphNotFoundError),
            (graph_enums_pb2.VERSION_CONFLICT, VersionConflictError),
            (graph_enums_pb2.GATE_VIOLATION, GateViolationError),
            (graph_enums_pb2.PATCH_TOO_LARGE, QuotaExceededError),
        ],
        ids=lambda v: graph_enums_pb2.GraphErrorReason.Name(v) if isinstance(v, int) else v.__name__,
    )
    async def test_a_refusal_is_the_engines_exception_never_retried_nor_counted(
        self, stack: Stack, reason: int, exc: type[GraphServiceError]
    ) -> None:
        peer = await stack.serve(Kg.engine(limits=graph_messages_pb2.GraphLimits(max_operations_per_patch=2)))
        await Kg.seeded(peer.engine, "o1")
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-O2",
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s ?p <{Kg.EX}o2> }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        requests = {
            graph_enums_pb2.GRAPH_NOT_FOUND: Kg.patch("missing", "o2", expected=1),
            graph_enums_pb2.VERSION_CONFLICT: Kg.patch("g", "o2", expected=1),
            graph_enums_pb2.GATE_VIOLATION: Kg.patch("g", "o2"),
            graph_enums_pb2.PATCH_TOO_LARGE: Kg.patch("g", "o2", "o3", "o4"),
        }
        request = requests[reason]
        if reason == graph_enums_pb2.GATE_VIOLATION:
            request.call_gates.append(gate)
        with pytest.raises(exc) as direct:
            await peer.engine.apply_patch(request)
        assert direct.value.reason == reason
        for attempt in range(8):
            with pytest.raises(exc) as info:
                await peer.client.apply_patch(request)
            assert type(info.value) is exc
            assert info.value.to_proto() == peer.faults.attempts[attempt].response.error  # type: ignore[union-attr]
            assert info.value.partial is False
        assert [(a.rpc, a.handled) for a in peer.faults.attempts] == [("ApplyPatch", True)] * 8
        assert (peer.breaker.state, peer.failures) == (CBState.CLOSED, 0)

    async def test_every_graph_error_field_survives_the_wire(self, stack: Stack) -> None:
        engine = Kg.engine(RefusingGraph)
        assert isinstance(engine, RefusingGraph)
        error = VersionConflictError(
            graph_enums_pb2.VERSION_CONFLICT,
            "version 2 attendue, tête à 5 : relisez-la",
            hints=["relisez la tête", "h" * 1024],
            did_you_mean={"foaf:nme": ["foaf:name", "foaf:nick"], "ex:âge": ["ex:age"]},
            ref=Kg.ref("équipe", graph_enums_pb2.ORGANIZATIONS),
            gate_report=graph_messages_pb2.GateReport(passed=False, gate_set_sha256="a" * 64),
            operation_problems=[
                graph_messages_pb2.OperationProblem(reason=graph_enums_pb2.LITERAL_FORMAT, message="bad literal"),
                graph_messages_pb2.OperationProblem(reason=graph_enums_pb2.IRI_CONVENTION, message="slash"),
            ],
            expected_version=2,
            actual_version=5,
            batch_item_index=15,
        )
        engine.refusal = error
        peer = await stack.serve(engine)
        with pytest.raises(VersionConflictError) as info:
            await peer.client.get_graph(Kg.get())
        assert type(info.value) is VersionConflictError
        assert info.value.to_proto() == error.to_proto()
        assert str(info.value) == str(error)
        assert info.value.partial is False

    async def test_a_reason_this_client_does_not_know_is_the_base_class(self, peer: Peer) -> None:
        refusal = graph_messages_pb2.GraphError(reason=44, message="motif ajouté par un serveur plus récent")
        peer.faults.add("GetGraph", GraphFault(answer=graph_dto_pb2.GetGraphResponse(error=refusal)))
        with pytest.raises(GraphServiceError) as info:
            await peer.client.get_graph(Kg.get())
        assert type(info.value) is GraphServiceError
        assert (info.value.reason, info.value.message) == (44, "motif ajouté par un serveur plus récent")

    async def test_an_unset_outcome_is_an_internal_transport_error(self, peer: Peer) -> None:
        peer.faults.add("GetGraph", GraphFault(answer=graph_dto_pb2.GetGraphResponse()))
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert str(info.value) == "INTERNAL: GetGraph: response outcome is None, expected a GraphDetails"
        assert (info.value.code, info.value.reason, info.value.retryable) == ("INTERNAL", "", False)
        assert len(peer.faults.attempts) == 1

    async def test_an_outcome_of_another_type_is_an_internal_transport_error(
        self, peer: Peer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def wrong(*_: Any, **__: Any) -> graph_dto_pb2.GetGraphResponse:  # ruff: ignore[unused-async]
            return graph_dto_pb2.GetGraphResponse(details=graph_dto_pb2.GraphDetails())

        monkeypatch.setattr(peer.client, "exec_grpc_query", wrong)
        with pytest.raises(GraphTransportError) as info:
            await peer.client.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        assert str(info.value) == "INTERNAL: ListGraphs: response outcome is 'details', expected a GraphPage"
        assert (info.value.code, info.value.retryable) == ("INTERNAL", False)


class Shapes:
    """The three call shapes of the client, each on one RPC."""

    RPC: ClassVar[dict[str, str]] = {"unary": "GetGraph", "stream": "Query", "upload": "Import"}
    RETRYABLE: ClassVar[set[grpc.StatusCode]] = {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.RESOURCE_EXHAUSTED,
        grpc.StatusCode.ABORTED,
    }
    COUNTED: ClassVar[set[grpc.StatusCode]] = {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.UNKNOWN,
        grpc.StatusCode.INTERNAL,
    }

    @staticmethod
    async def call(client: GrpcGraph, shape: str) -> None:
        if shape == "unary":
            await client.get_graph(Kg.get())
        elif shape == "stream":
            _ = [f async for f in client.query(Kg.query())]
        else:
            await client.import_graph(Kg.header(), [Kg.nt("o1")])

    @classmethod
    def expected(cls, code: grpc.StatusCode, shape: str) -> tuple[type[KnowledgeGraphError], str, str]:
        """The exception, its text and the ``GRAPH-ERROR-MAP`` line of a status ending a call."""
        if code == grpc.StatusCode.INVALID_ARGUMENT:
            line = "INVALID_ARGUMENT -> GraphInvalidRequestError"
            return GraphInvalidRequestError, "injected fault", f"[VALIDATE GRAPH-ERROR-MAP] {line}"
        if code == grpc.StatusCode.UNIMPLEMENTED:
            line = "UNIMPLEMENTED -> GraphUnsupportedError"
            return GraphUnsupportedError, "injected fault", f"[VALIDATE GRAPH-ERROR-MAP] {line}"
        if code == grpc.StatusCode.PERMISSION_DENIED and shape != "upload":
            method = f"/agentic_mesh_protocol.graph.v1.GraphService/{cls.RPC[shape]}"
            text = f"PERMISSION_DENIED: [{method}] injected fault"
            return GraphTransportError, text, "[VALIDATE GRAPH-ERROR-MAP] PERMISSION_DENIED -> GraphTransportError"
        line = f"{code.name} -> GraphTransportError reason='' retryable={code in cls.RETRYABLE}"
        return GraphTransportError, f"{code.name}: injected fault", f"[VALIDATE GRAPH-ERROR-MAP] {line}"


@pytest.mark.wire
class TestStatusMapping:
    """Every gRPC status maps to its graph exception; only ``UNAVAILABLE`` is retried, by unary and stream calls."""

    @pytest.mark.parametrize("shape", ["unary", "stream", "upload"])
    @pytest.mark.parametrize("code", [c for c in grpc.StatusCode if c != grpc.StatusCode.OK], ids=lambda c: c.name)
    async def test_a_status_maps_to_its_exception(
        self, peer: Peer, logs: LogLines, code: grpc.StatusCode, shape: str
    ) -> None:
        await Kg.seeded(peer.engine)
        rpc = Shapes.RPC[shape]
        peer.faults.always(rpc, GraphFault(code))
        exc, text, line = Shapes.expected(code, shape)
        with pytest.raises(KnowledgeGraphError) as info:
            await Shapes.call(peer.client, shape)
        error = info.value
        assert type(error) is exc
        assert str(error) == text
        assert error.partial is False
        assert isinstance(error.__cause__, ServerError)
        if isinstance(error, GraphTransportError):
            assert (error.code, error.reason, error.retryable) == (code.name, "", code in Shapes.RETRYABLE)
        retried = code == grpc.StatusCode.UNAVAILABLE and shape != "upload"
        assert len(peer.faults.of(rpc)) == (3 if retried else 1)
        assert not any(a.handled for a in peer.faults.attempts)
        assert peer.clock.sleeps == ([0.05, 0.1] if retried else [])
        assert peer.failures == (1 if code in Shapes.COUNTED else 0)
        assert logs.validated("GRAPH-ERROR-MAP") == [line]

    @pytest.mark.parametrize("shape", ["unary", "stream", "upload"])
    @pytest.mark.parametrize("reason", ["SHARD_UNAVAILABLE", "GRAPH_SUSPECT"])
    async def test_a_transport_reason_is_read_from_the_error_info(
        self, peer: Peer, logs: LogLines, reason: str, shape: str
    ) -> None:
        await Kg.seeded(peer.engine)
        rpc = Shapes.RPC[shape]
        peer.faults.always(rpc, GraphFault.unavailable(reason))
        with pytest.raises(GraphTransportError) as info:
            await Shapes.call(peer.client, shape)
        assert str(info.value) == f"UNAVAILABLE [{reason}]: injected fault"
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", reason, True)
        assert len(peer.faults.of(rpc)) == (1 if shape == "upload" else 3)
        assert peer.failures == 1
        line = f"[VALIDATE GRAPH-ERROR-MAP] UNAVAILABLE -> GraphTransportError reason='{reason}' retryable=True"
        assert logs.validated("GRAPH-ERROR-MAP") == [line]

    async def test_the_error_info_is_found_after_other_details(self, peer: Peer) -> None:
        extra = [error_details_pb2.DebugInfo(detail="shard-3 down"), error_details_pb2.RetryInfo()]
        peer.faults.always("GetGraph", GraphFault(grpc.StatusCode.UNAVAILABLE, "GRAPH_SUSPECT", extra=extra))
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert (info.value.code, info.value.reason) == ("UNAVAILABLE", "GRAPH_SUSPECT")

    async def test_details_without_error_info_leave_the_reason_empty(self, peer: Peer) -> None:
        extra = [error_details_pb2.DebugInfo(detail="no reason")]
        peer.faults.always("GetGraph", GraphFault(grpc.StatusCode.UNAVAILABLE, extra=extra))
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "", True)

    async def test_an_engine_shard_outage_reaches_the_client_with_its_reason(self, stack: Stack) -> None:
        engine = Kg.engine(RefusingGraph)
        assert isinstance(engine, RefusingGraph)
        engine.refusal = GraphTransportError("UNAVAILABLE", "8 queries run", reason="SHARD_UNAVAILABLE", retryable=True)
        peer = await stack.serve(engine)
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "SHARD_UNAVAILABLE", True)
        assert [a.handled for a in peer.faults.attempts] == [False, False, False]

    def test_malformed_status_details_leave_the_reason_empty(self, logs: LogLines) -> None:
        cause = grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            grpc.aio.Metadata(),
            grpc.aio.Metadata(("grpc-status-details-bin", b"\xff\xff not a Status")),
            "boom",
        )
        error = ServerError("x")
        error.__cause__ = cause
        mapped = GrpcGraph._transport_error(error)
        assert type(mapped) is GraphTransportError
        assert str(mapped) == "UNAVAILABLE: boom"
        assert (mapped.code, mapped.reason, mapped.retryable) == ("UNAVAILABLE", "", True)
        line = "[VALIDATE GRAPH-ERROR-MAP] UNAVAILABLE -> GraphTransportError reason='' retryable=True"
        assert logs.validated("GRAPH-ERROR-MAP") == [line]

    def test_a_failure_without_a_grpc_status_is_internal(self, logs: LogLines) -> None:
        message = "[gRPC-client:GraphService] RPC method 'X' not found on stub"
        mapped = GrpcGraph._transport_error(ServerError(message))
        assert type(mapped) is GraphTransportError
        assert str(mapped) == f"INTERNAL: {message}"
        assert (mapped.code, mapped.reason, mapped.retryable) == ("INTERNAL", "", False)
        line = "[VALIDATE GRAPH-ERROR-MAP] <class 'NoneType'> without a gRPC status -> GraphTransportError INTERNAL"
        assert logs.validated("GRAPH-ERROR-MAP") == [line]

    async def test_the_server_validation_is_an_invalid_request(self, stack: Stack, logs: LogLines) -> None:
        peer = await stack.serve(client_cls=UncheckedGraph)
        request = graph_dto_pb2.CreateGraphRequest(ref=Kg.ref(), idempotency_key="k" * 16)
        with pytest.raises(GraphInvalidRequestError) as info:
            await peer.client.create_graph(request)
        assert str(info.value) == "invalid CreateGraphRequest: schema_mode: value is required"
        assert [(a.rpc, a.handled) for a in peer.faults.attempts] == [("CreateGraph", False)]
        assert peer.failures == 0
        assert logs.validated("GRAPH-ERROR-MAP") == [
            "[VALIDATE GRAPH-ERROR-MAP] INVALID_ARGUMENT -> GraphInvalidRequestError"
        ]

    async def test_an_unsupported_engine_feature_is_unimplemented(self, peer: Peer, logs: LogLines) -> None:
        await Kg.seeded(peer.engine)
        with pytest.raises(GraphUnsupportedError) as info:
            await peer.client.snapshot(graph_dto_pb2.SnapshotRequest(ref=Kg.ref(), export_to_filesystem=True))
        assert str(info.value) == "DefaultGraph has no Filesystem"
        assert len(peer.faults.attempts) == 1
        assert logs.validated("GRAPH-ERROR-MAP") == [
            "[VALIDATE GRAPH-ERROR-MAP] UNIMPLEMENTED -> GraphUnsupportedError"
        ]


@pytest.mark.wire
@pytest.mark.security
class TestPermissionDenied:
    """The channel interceptors raise ``PermissionDeniedError`` from unary and server-stream calls alike."""

    async def test_a_denied_stream_raises_the_typed_error_from_its_iterator(self, peer: Peer, logs: LogLines) -> None:
        peer.faults.always("Query", GraphFault(grpc.StatusCode.PERMISSION_DENIED, message="not your graph"))
        stream = peer.client.exec_grpc_stream("Query", peer.client.stub.Query, Kg.query())
        with pytest.raises(PermissionDeniedError) as info:
            _ = [f async for f in stream]
        assert str(info.value) == "[/agentic_mesh_protocol.graph.v1.GraphService/Query] not your graph"
        assert len(peer.faults.attempts) == 1
        assert (peer.breaker.state, peer.failures) == (CBState.CLOSED, 0)
        assert logs.validated("PERM-STREAM") == [
            (
                "[VALIDATE PERM-STREAM] /agentic_mesh_protocol.graph.v1.GraphService/Query stream denied "
                "-> PermissionDeniedError"
            )
        ]

    async def test_other_stream_statuses_stay_server_errors(self, peer: Peer) -> None:
        peer.faults.always("Query", GraphFault(grpc.StatusCode.NOT_FOUND))
        with pytest.raises(ServerError) as info:
            _ = [f async for f in peer.client.exec_grpc_stream("Query", peer.client.stub.Query, Kg.query())]
        assert type(info.value) is ServerError
        assert str(info.value) == "[gRPC-client:GraphService.Query] [NOT_FOUND] injected fault"


@pytest.mark.lifecycle
@pytest.mark.concurrency
class TestCircuitBreaker:
    """``UNAVAILABLE``, ``UNKNOWN`` and ``INTERNAL`` count; an open circuit fails fast; one probe when half-open."""

    async def _open(self, peer: Peer) -> None:
        peer.faults.always("ListGraphs", GraphFault(grpc.StatusCode.UNKNOWN))
        for _ in range(5):
            with pytest.raises(GraphTransportError):
                await peer.client.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))
        peer.faults.always("ListGraphs", None)
        assert peer.breaker.state == CBState.OPEN

    @pytest.mark.parametrize(
        "code", [grpc.StatusCode.RESOURCE_EXHAUSTED, grpc.StatusCode.DEADLINE_EXCEEDED], ids=lambda c: c.name
    )
    async def test_ten_quota_or_deadline_failures_never_open_the_circuit(
        self, peer: Peer, code: grpc.StatusCode
    ) -> None:
        await Kg.seeded(peer.engine)
        peer.faults.add("GetGraph", *[GraphFault(code)] * 10)
        for _ in range(10):
            with pytest.raises(GraphTransportError) as info:
                await peer.client.get_graph(Kg.get())
            assert info.value.code == code.name
        assert (peer.breaker.state, peer.failures) == (CBState.CLOSED, 0)
        assert (await peer.client.get_graph(Kg.get())).graph.version == 1
        assert [a.handled for a in peer.faults.attempts] == [False] * 10 + [True]

    async def test_an_in_band_refusal_resets_the_failure_count(self, peer: Peer) -> None:
        peer.faults.add("GetGraph", *[GraphFault(grpc.StatusCode.UNKNOWN)] * 4)
        for _ in range(4):
            with pytest.raises(GraphTransportError):
                await peer.client.get_graph(Kg.get())
        assert peer.failures == 4
        with pytest.raises(GraphNotFoundError):
            await peer.client.get_graph(Kg.get())
        assert (peer.breaker.state, peer.failures) == (CBState.CLOSED, 0)

    async def test_fail_max_failures_open_the_circuit_and_every_shape_fails_fast(
        self, peer: Peer, logs: LogLines
    ) -> None:
        await self._open(peer)
        arrived = len(peer.faults.attempts)
        for shape in ("unary", "stream", "upload"):
            with pytest.raises(GraphTransportError) as info:
                await Shapes.call(peer.client, shape)
            assert str(info.value) == "UNAVAILABLE [CIRCUIT_OPEN]: Circuit open for GraphService, retry after 30.0s"
            assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "CIRCUIT_OPEN", True)
        assert len(peer.faults.attempts) == arrived == 5
        assert (
            logs.validated("GRAPH-ERROR-MAP")[-3:]
            == ["[VALIDATE GRAPH-ERROR-MAP] open circuit -> GraphTransportError UNAVAILABLE/CIRCUIT_OPEN"] * 3
        )

    async def test_the_circuit_half_opens_after_the_reset_timeout_and_a_probe_closes_it(
        self, peer: Peer, logs: LogLines
    ) -> None:
        await Kg.seeded(peer.engine)
        await self._open(peer)
        peer.clock.now += 29.9
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert info.value.reason == "CIRCUIT_OPEN"
        peer.clock.now += 0.1
        assert peer.breaker.state == CBState.HALF_OPEN
        assert (await peer.client.get_graph(Kg.get())).graph.version == 1
        assert (peer.breaker.state, peer.failures) == (CBState.CLOSED, 0)
        assert logs.validated("CB-PROBE-OWNER") == [
            "[VALIDATE CB-PROBE-OWNER] GraphService: release by a non-owner (epoch 2 != 3) ignored"
        ]

    async def test_a_call_admitted_before_the_circuit_opened_neither_closes_it_nor_frees_the_probe(
        self, peer: Peer
    ) -> None:
        await Kg.seeded(peer.engine)
        stale, probe = asyncio.Event(), asyncio.Event()
        peer.faults.add("GetGraph", GraphFault.hold(stale), GraphFault.hold(probe))
        stale_call = asyncio.create_task(peer.client.get_graph(Kg.get()))
        await peer.faults.until(lambda: len(peer.faults.of("GetGraph")) == 1)
        await self._open(peer)
        peer.clock.now += 30
        probe_call = asyncio.create_task(peer.client.get_graph(Kg.get()))
        await peer.faults.until(lambda: len(peer.faults.of("GetGraph")) == 2)
        assert peer.breaker.state == CBState.HALF_OPEN
        stale.set()
        assert (await stale_call).graph.version == 1
        assert peer.breaker.state == CBState.HALF_OPEN
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert str(info.value) == ("UNAVAILABLE [CIRCUIT_OPEN]: Circuit half-open for GraphService, probe in progress")
        assert len(peer.faults.of("GetGraph")) == 2
        probe.set()
        assert (await probe_call).graph.version == 1
        assert (peer.breaker.state, peer.failures) == (CBState.CLOSED, 0)

    async def test_a_stale_success_does_not_close_an_open_circuit(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        stale = asyncio.Event()
        peer.faults.add("GetGraph", GraphFault.hold(stale))
        call = asyncio.create_task(peer.client.get_graph(Kg.get()))
        await peer.faults.until(lambda: len(peer.faults.of("GetGraph")) == 1)
        await self._open(peer)
        stale.set()
        assert (await call).graph.version == 1
        assert (peer.breaker.state, peer.failures) == (CBState.OPEN, 5)

    async def test_half_open_admits_one_probe_among_concurrent_callers(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        await self._open(peer)
        peer.clock.now += 30
        gate = asyncio.Event()
        peer.faults.add("GetGraph", GraphFault.hold(gate))
        calls = [asyncio.create_task(peer.client.get_graph(Kg.get())) for _ in range(6)]
        await peer.faults.until(lambda: len(peer.faults.of("GetGraph")) == 1)
        rejected = [c for c in calls if c.done()]
        assert len(rejected) == 5
        for call in rejected:
            error = call.exception()
            assert isinstance(error, GraphTransportError)
            assert str(error) == "UNAVAILABLE [CIRCUIT_OPEN]: Circuit half-open for GraphService, probe in progress"
        gate.set()
        (probe,) = [c for c in calls if c not in rejected]
        assert (await probe).graph.version == 1
        assert peer.breaker.state == CBState.CLOSED

    async def test_a_cancelled_probe_frees_the_slot(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        await self._open(peer)
        peer.clock.now += 30
        peer.faults.add("GetGraph", GraphFault.hold(asyncio.Event()))
        call = asyncio.create_task(peer.client.get_graph(Kg.get()))
        await peer.faults.until(lambda: len(peer.faults.of("GetGraph")) == 1)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        held = peer.faults.of("GetGraph")[0]
        await peer.faults.until(lambda: held.cancelled)
        assert peer.breaker.state == CBState.HALF_OPEN
        assert (await peer.client.get_graph(Kg.get())).graph.version == 1
        assert [(a.handled, a.cancelled) for a in peer.faults.of("GetGraph")] == [(False, True), (True, False)]
        assert peer.breaker.state == CBState.CLOSED


@pytest.mark.lifecycle
class TestBreakerEpochs:
    """The breaker's own clock-driven state machine."""

    def test_check_says_who_owns_the_probe(self, clock: ManualClock) -> None:
        breaker = CircuitBreaker("x", 1, 10.0)
        assert breaker.check() is False
        breaker.record_failure()
        clock.now += 9.5
        with pytest.raises(CircuitOpenError) as info:
            breaker.check()
        assert str(info.value) == "Circuit open for x, retry after 0.5s"
        clock.now += 0.5
        assert breaker.check() is True
        with pytest.raises(CircuitOpenError) as info:
            breaker.check()
        assert str(info.value) == "Circuit half-open for x, probe in progress"

    def test_release_by_another_epoch_is_ignored(self, clock: ManualClock, logs: LogLines) -> None:
        breaker = CircuitBreaker("x", 1, 10.0)
        old = breaker.epoch
        breaker.record_failure()
        clock.now += 10.0
        assert breaker.check() is True
        assert (old, breaker.epoch) == (0, 2)
        assert breaker.release_probe(old) is False
        assert logs.validated("CB-PROBE-OWNER") == [
            "[VALIDATE CB-PROBE-OWNER] x: release by a non-owner (epoch 0 != 2) ignored"
        ]
        assert breaker.release_probe(breaker.epoch) is True
        assert breaker.check() is True

    def test_stale_outcomes_are_ignored_and_current_ones_count(self, clock: ManualClock) -> None:
        breaker = CircuitBreaker("x", 2, 60.0)
        epoch = breaker.epoch
        breaker.record_failure()
        breaker.record_failure()
        assert (breaker.state, breaker._failure_count) == (CBState.OPEN, 2)
        breaker.record_success(epoch)
        assert breaker.state == CBState.OPEN
        breaker.record_failure(epoch)
        assert breaker._failure_count == 2
        breaker.record_failure()
        assert breaker._failure_count == 3
        clock.now += 60.0
        assert breaker.state == CBState.HALF_OPEN
        breaker.reset()
        assert (breaker.state, breaker._failure_count) == (CBState.CLOSED, 0)


@pytest.mark.contract
class TestRetriesAndDeadlines:
    """Only ``UNAVAILABLE`` is retried, with backoff, inside one deadline budget per call."""

    async def test_an_outage_is_retried_into_the_engines_answer(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine, "o1")
        peer.faults.add("GetGraph", GraphFault.unavailable("SHARD_UNAVAILABLE"))
        assert await peer.client.get_graph(Kg.get()) == await peer.engine.get_graph(Kg.get())
        assert [a.handled for a in peer.faults.attempts] == [False, True]
        assert peer.clock.sleeps == [0.05]
        assert peer.failures == 0

    @pytest.mark.parametrize("rpc", ["Query", "RunNamedQuery"])
    async def test_a_deadline_is_never_retried_by_a_query(self, peer: Peer, rpc: str) -> None:
        await Kg.seeded(peer.engine, "o1")
        named = graph_messages_pb2.NamedQuery(query_id="all", sparql="SELECT ?o WHERE { ?s ?p ?o }")
        sha = (
            await peer.engine.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[named]))
        ).query_set_sha256
        peer.faults.always(rpc, GraphFault(grpc.StatusCode.DEADLINE_EXCEEDED, message="Deadline Exceeded"))
        stream: AsyncIterator[Message] = (
            peer.client.query(Kg.query())
            if rpc == "Query"
            else peer.client.run_named_query(
                graph_dto_pb2.RunNamedQueryRequest(query_set_sha256=sha, query_id="all", graphs=Kg.dataset())
            )
        )
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in stream]
        assert (info.value.code, info.value.retryable, info.value.partial) == ("DEADLINE_EXCEEDED", False, False)
        assert len(peer.faults.of(rpc)) == 1

    async def test_every_attempt_carries_the_budget_left_and_a_spent_budget_stops_the_retries(
        self, peer: Peer, logs: LogLines, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "5000")
        get_client_settings.cache_clear()
        peer.client.timeout = 12.0
        peer.faults.always("GetGraph", GraphFault.unavailable())
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert str(info.value) == "UNAVAILABLE: injected fault"
        assert [a.deadline for a in peer.faults.attempts] == [pytest.approx(12, abs=0.2), pytest.approx(7, abs=0.2)]
        assert peer.clock.sleeps == [5.0, 10.0]
        assert logs.validated("SHARED-DEADLINE") == [
            "[VALIDATE SHARED-DEADLINE] GraphService.GetGraph budget spent before attempt 3"
        ]

    async def test_a_call_out_of_budget_counts_once_in_the_breaker(
        self, peer: Peer, logs: LogLines, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "5000")
        get_client_settings.cache_clear()
        peer.client.timeout = 12.0
        peer.faults.always("GetGraph", GraphFault.unavailable())
        with pytest.raises(GraphTransportError):
            await peer.client.get_graph(Kg.get())
        assert peer.failures == 1
        assert logs.validated("BREAKER-BUDGET-FAILURE") == [
            (
                "[VALIDATE BREAKER-BUDGET-FAILURE] GraphService.GetGraph out of budget after UNAVAILABLE, "
                "counted in the breaker"
            )
        ]

    async def test_a_stream_out_of_budget_surfaces_its_last_transport_error(
        self, peer: Peer, logs: LogLines, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "5000")
        get_client_settings.cache_clear()
        peer.client.stream_timeout = 12.0
        peer.faults.always("Query", GraphFault.unavailable("SHARD_UNAVAILABLE"))
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in peer.client.query(Kg.query())]
        assert [a.deadline for a in peer.faults.attempts] == [pytest.approx(12, abs=0.2), pytest.approx(7, abs=0.2)]
        assert logs.validated("SHARED-DEADLINE") == [
            "[VALIDATE SHARED-DEADLINE] GraphService.Query stream budget spent, no retry"
        ]
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "SHARD_UNAVAILABLE", True)
        assert peer.failures == 1
        assert logs.validated("BREAKER-BUDGET-STREAM") == [
            (
                "[VALIDATE BREAKER-BUDGET-STREAM] GraphService.Query out of budget after UNAVAILABLE, "
                "counted in the breaker"
            )
        ]

    async def test_the_deadlines_default_to_the_client_setting_and_to_stream_timeout(
        self, peer: Peer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_TIMEOUT", "7")
        get_client_settings.cache_clear()
        await Kg.seeded(peer.engine)
        await peer.client.get_graph(Kg.get())
        _ = [f async for f in peer.client.query(Kg.query())]
        await peer.client.import_graph(Kg.header(), [Kg.nt("o1")])
        assert [(a.rpc, a.deadline) for a in peer.faults.attempts] == [
            ("GetGraph", pytest.approx(7, abs=0.2)),
            ("Query", pytest.approx(300, abs=1)),
            ("Import", pytest.approx(300, abs=1)),
        ]

    async def test_a_slow_call_ends_at_its_deadline_once(self, peer: Peer, logs: LogLines) -> None:
        await Kg.seeded(peer.engine)
        peer.client.timeout = 12.0
        peer.faults.add("GetGraph", GraphFault.slow(12.5))
        started = peer.clock.now
        with pytest.raises(GraphTransportError) as info:
            await peer.client.get_graph(Kg.get())
        assert str(info.value) == "DEADLINE_EXCEEDED: Deadline Exceeded"
        assert (info.value.code, info.value.retryable) == ("DEADLINE_EXCEEDED", False)
        assert peer.clock.now - started == pytest.approx(12.5)
        assert [a.handled for a in peer.faults.attempts] == [False]
        assert peer.failures == 0

    async def test_a_slow_call_within_its_deadline_answers(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        peer.client.timeout = 12.0
        peer.faults.add("GetGraph", GraphFault.slow(11.0))
        assert (await peer.client.get_graph(Kg.get())).graph.version == 1
        assert [a.handled for a in peer.faults.attempts] == [True]


@pytest.mark.contract
class TestRequests:
    """A request is checked locally before it is sent; the caller's object is never modified."""

    async def test_an_oversized_request_is_refused_locally(self, peer: Peer, logs: LogLines) -> None:
        big = graph_dto_pb2.PinOntologyRequest(
            expected_sha256="a" * 64, format=graph_enums_pb2.N_TRIPLES, content=b"a" * 3_670_000
        )
        with pytest.raises(QuotaExceededError) as info:
            await peer.client.pin_ontology(big)
        size = big.ByteSize()
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert info.value.message == (
            f"PinOntologyRequest is {size} bytes, over the 3670016 byte limit; "
            "split the write or send bulk data through import_graph"
        )
        assert info.value.hints == ["split the patch into several writes", "load large documents through import_graph"]
        assert peer.faults.attempts == []
        assert logs.validated("GRAPH-REQUEST-SIZE") == [
            f"[VALIDATE GRAPH-REQUEST-SIZE] PinOntologyRequest of {size} bytes refused (limit 3670016)"
        ]

    async def test_a_lower_limit_is_enforced_at_its_boundary(self, stack: Stack) -> None:
        request = graph_dto_pb2.PinOntologyRequest(expected_sha256="a" * 64, format=graph_enums_pb2.N_TRIPLES)
        request.content = b"a" * (1024 - request.ByteSize() - 3)
        assert request.ByteSize() == 1024
        peer = await stack.serve(max_request_bytes=1024)
        with pytest.raises(RdfDocumentError):
            await peer.client.pin_ontology(request)
        assert len(peer.faults.attempts) == 1
        request.content += b"a"
        with pytest.raises(QuotaExceededError) as info:
            await peer.client.pin_ontology(request)
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert len(peer.faults.attempts) == 1

    async def test_an_invalid_request_is_refused_before_it_is_sent(self, peer: Peer) -> None:
        request = graph_dto_pb2.CreateGraphRequest(ref=Kg.ref())
        for _ in range(8):
            with pytest.raises(GraphInvalidRequestError) as info:
                await peer.client.create_graph(request)
            assert str(info.value) == "invalid CreateGraphRequest: schema_mode: value is required"
        assert request == graph_dto_pb2.CreateGraphRequest(ref=Kg.ref())
        assert peer.faults.attempts == []
        assert peer.failures == 0

    async def test_an_invalid_stream_request_is_refused_on_first_iteration(self, peer: Peer) -> None:
        stream = peer.client.diff_versions(
            graph_dto_pb2.DiffVersionsRequest(ref=Kg.ref(), from_version=5, to_version=2)
        )
        with pytest.raises(GraphInvalidRequestError) as info:
            await anext(stream)
        assert str(info.value) == (
            "invalid DiffVersionsRequest: diff_versions.order: from_version must be lower than to_version"
        )
        assert peer.faults.attempts == []

    async def test_an_invalid_import_header_is_refused_before_sending(self, peer: Peer) -> None:
        header = Kg.header()
        header.ClearField("schema_mode")
        with pytest.raises(GraphInvalidRequestError) as info:
            await peer.client.import_graph(header, [Kg.nt("o1")])
        assert str(info.value) == (
            "invalid ImportHeader: import_header.create_needs_mode: create_if_missing needs schema_mode"
        )
        assert peer.faults.attempts == []

    UNARY: ClassVar[tuple[tuple[str, Callable[[GrpcGraph, Any], Any], type[Message]], ...]] = (
        ("CreateGraph", lambda c, r: c.create_graph(r), graph_dto_pb2.CreateGraphRequest),
        ("GetGraph", lambda c, r: c.get_graph(r), graph_dto_pb2.GetGraphRequest),
        ("ListGraphs", lambda c, r: c.list_graphs(r), graph_dto_pb2.ListGraphsRequest),
        ("DropGraph", lambda c, r: c.drop_graph(r), graph_dto_pb2.DropGraphRequest),
        ("ApplyPatch", lambda c, r: c.apply_patch(r), graph_dto_pb2.ApplyPatchRequest),
        ("ApplyBatch", lambda c, r: c.apply_batch(r), graph_dto_pb2.ApplyBatchRequest),
        ("Validate", lambda c, r: c.validate(r), graph_dto_pb2.ValidateRequest),
        ("RegisterQueries", lambda c, r: c.register_queries(r), graph_dto_pb2.RegisterQueriesRequest),
        ("Snapshot", lambda c, r: c.snapshot(r), graph_dto_pb2.SnapshotRequest),
        ("ListVersions", lambda c, r: c.list_versions(r), graph_dto_pb2.ListVersionsRequest),
        ("RestoreVersion", lambda c, r: c.restore_version(r), graph_dto_pb2.RestoreVersionRequest),
        ("PinOntology", lambda c, r: c.pin_ontology(r), graph_dto_pb2.PinOntologyRequest),
        ("GetOntology", lambda c, r: c.get_ontology(r), graph_dto_pb2.GetOntologyRequest),
        ("RegisterGates", lambda c, r: c.register_gates(r), graph_dto_pb2.RegisterGatesRequest),
        ("ListGates", lambda c, r: c.list_gates(r), graph_dto_pb2.ListGatesRequest),
        ("GetQuerySet", lambda c, r: c.get_query_set(r), graph_dto_pb2.GetQuerySetRequest),
        ("SetGraphRules", lambda c, r: c.set_graph_rules(r), graph_dto_pb2.SetGraphRulesRequest),
        ("GetGraphAcl", lambda c, r: c.get_graph_acl(r), graph_dto_pb2.GetGraphAclRequest),
        ("SetGraphAcl", lambda c, r: c.set_graph_acl(r), graph_dto_pb2.SetGraphAclRequest),
        ("SetGraphResponsible", lambda c, r: c.set_graph_responsible(r), graph_dto_pb2.SetGraphResponsibleRequest),
        ("ListAclHistory", lambda c, r: c.list_acl_history(r), graph_dto_pb2.ListAclHistoryRequest),
    )
    STREAMS: ClassVar[tuple[tuple[str, Callable[[GrpcGraph, Any], AsyncIterator[Any]], type[Message]], ...]] = (
        ("Query", lambda c, r: c.query(r), graph_dto_pb2.QueryRequest),
        ("RunNamedQuery", lambda c, r: c.run_named_query(r), graph_dto_pb2.RunNamedQueryRequest),
        ("DiffVersions", lambda c, r: c.diff_versions(r), graph_dto_pb2.DiffVersionsRequest),
        ("Export", lambda c, r: c.export_graph(r), graph_dto_pb2.ExportRequest),
    )

    @pytest.mark.parametrize(("rpc", "call", "request_type"), UNARY, ids=[u[0] for u in UNARY])
    async def test_each_unary_wrapper_sends_its_request_on_its_rpc(
        self, stack: Stack, rpc: str, call: Callable[[GrpcGraph, Any], Any], request_type: type[Message]
    ) -> None:
        peer = await stack.serve(client_cls=UncheckedGraph)
        with contextlib.suppress(KnowledgeGraphError):
            await call(peer.client, request_type())
        assert [(a.rpc, a.request) for a in peer.faults.attempts] == [(rpc, request_type())]

    @pytest.mark.parametrize(("rpc", "call", "request_type"), STREAMS, ids=[u[0] for u in STREAMS])
    async def test_each_stream_wrapper_sends_its_request_on_its_rpc(
        self,
        stack: Stack,
        rpc: str,
        call: Callable[[GrpcGraph, Any], AsyncIterator[Any]],
        request_type: type[Message],
    ) -> None:
        peer = await stack.serve(client_cls=UncheckedGraph)
        with contextlib.suppress(KnowledgeGraphError):
            _ = [f async for f in call(peer.client, request_type())]
        assert [(a.rpc, a.request) for a in peer.faults.attempts] == [(rpc, request_type())]


@pytest.mark.contract
class TestPeerFidelity:
    """The fake service validates and fails exactly as the proto and the plan (§5.12) say the real one does."""

    async def test_a_unary_request_breaking_a_rule_is_invalid_argument(self, stack: Stack, peer: Peer) -> None:
        stub = stack.stub(peer)
        with pytest.raises(grpc.aio.AioRpcError) as info:
            await stub.CreateGraph(graph_dto_pb2.CreateGraphRequest(ref=Kg.ref(), idempotency_key="k" * 16))
        assert (info.value.code(), info.value.details()) == (
            grpc.StatusCode.INVALID_ARGUMENT,
            "invalid CreateGraphRequest: schema_mode: value is required",
        )
        assert [(a.rpc, a.handled) for a in peer.faults.attempts] == [("CreateGraph", False)]

    async def test_a_message_rule_is_named_by_its_rule_id(self, stack: Stack, peer: Peer, logs: LogLines) -> None:
        stub = stack.stub(peer)
        with pytest.raises(grpc.aio.AioRpcError) as info:
            _ = [
                f
                async for f in stub.DiffVersions(
                    graph_dto_pb2.DiffVersionsRequest(ref=Kg.ref(), from_version=5, to_version=2)
                )
            ]
        assert (info.value.code(), info.value.details()) == (
            grpc.StatusCode.INVALID_ARGUMENT,
            "invalid DiffVersionsRequest: diff_versions.order: from_version must be lower than to_version",
        )
        assert logs.validated("VALIDATION-MSG-RULE") == [
            (
                "[VALIDATE VALIDATION-MSG-RULE] DiffVersionsRequest refused by message-level rule "
                "'diff_versions.order': from_version must be lower than to_version"
            )
        ]

    @pytest.mark.parametrize("frame", ["header", "chunk"])
    async def test_every_import_frame_is_validated(self, stack: Stack, peer: Peer, frame: str) -> None:
        header = Kg.header()
        header.idempotency_key = "" if frame == "header" else "k" * 16
        chunk = graph_messages_pb2.DataChunk(seq=0, data=b"a" * (1_048_576 + (frame == "chunk")))

        async def frames() -> AsyncIterator[graph_dto_pb2.ImportRequest]:  # ruff: ignore[unused-async]
            yield graph_dto_pb2.ImportRequest(header=header)
            yield graph_dto_pb2.ImportRequest(chunk=chunk)
            yield graph_dto_pb2.ImportRequest(commit=graph_dto_pb2.ImportCommit(total_chunks=1))

        with pytest.raises(grpc.aio.AioRpcError) as info:
            await stack.stub(peer).Import(frames())
        details = {
            "header": "invalid ImportRequest: header.idempotency_key: value is required",
            "chunk": "invalid ImportRequest: chunk.data: must be at most 1048576 bytes",
        }
        assert (info.value.code(), info.value.details()) == (grpc.StatusCode.INVALID_ARGUMENT, details[frame])
        assert await Kg.journal(peer.engine, Kg.ref()) == []

    @pytest.mark.parametrize("reason", ["SHARD_UNAVAILABLE", "GRAPH_SUSPECT"])
    async def test_a_transport_reason_is_unavailable_with_error_info_never_a_graph_error(
        self, stack: Stack, peer: Peer, reason: str
    ) -> None:
        peer.faults.add("GetGraph", GraphFault.unavailable(reason))
        call = stack.stub(peer).GetGraph(Kg.get())
        with pytest.raises(grpc.aio.AioRpcError) as info:
            await call
        details = dict(info.value.trailing_metadata() or ())["grpc-status-details-bin"]
        expected = status_pb2.Status(code=grpc.StatusCode.UNAVAILABLE.value[0], message="injected fault")
        expected.details.add().Pack(error_details_pb2.ErrorInfo(reason=reason, domain="graph.digitalkin.ai"))
        assert info.value.code() == grpc.StatusCode.UNAVAILABLE
        assert status_pb2.Status.FromString(details) == expected

    async def test_a_status_without_reason_carries_no_details(self, stack: Stack, peer: Peer) -> None:
        peer.faults.add("GetGraph", GraphFault(grpc.StatusCode.INTERNAL))
        with pytest.raises(grpc.aio.AioRpcError) as info:
            await stack.stub(peer).GetGraph(Kg.get())
        assert (info.value.code(), info.value.details()) == (grpc.StatusCode.INTERNAL, "injected fault")
        assert "grpc-status-details-bin" not in dict(info.value.trailing_metadata() or ())

    async def test_a_lost_answer_was_applied_and_is_replayed_for_its_key(self, stack: Stack, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        request = Kg.patch("g", "o1", expected=1)
        request.idempotency_key = "k" * 16
        peer.faults.add("ApplyPatch", GraphFault.lost())
        stub = stack.stub(peer)
        with pytest.raises(grpc.aio.AioRpcError) as info:
            await stub.ApplyPatch(request)
        assert info.value.code() == grpc.StatusCode.UNAVAILABLE
        replay = await stub.ApplyPatch(request)
        first = peer.faults.attempts[0].response
        assert replay.result == Kg.replayed(Kg.success(first))
        assert await Kg.journal(peer.engine, Kg.ref()) == [(2, graph_enums_pb2.PATCH), (1, graph_enums_pb2.CREATE)]


@pytest.mark.wire
class TestStreams:
    """A stream yields the engine's frames; an error frame raises, ``partial`` after the first frame."""

    async def test_every_stream_wrapper_yields_the_engines_frames(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine, "o1", "o2")
        await peer.engine.apply_patch(Kg.patch("g", "o3"))
        named = graph_messages_pb2.NamedQuery(query_id="all", sparql="SELECT ?o WHERE { ?s ?p ?o } ORDER BY ?o")
        sha = (
            await peer.engine.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[named]))
        ).query_set_sha256
        run = graph_dto_pb2.RunNamedQueryRequest(query_set_sha256=sha, query_id="all", graphs=Kg.dataset())
        diff = graph_dto_pb2.DiffVersionsRequest(ref=Kg.ref(), from_version=1, to_version=3)
        export = graph_dto_pb2.ExportRequest(ref=Kg.ref(), format=graph_enums_pb2.N_TRIPLES)
        for remote, local in (
            (peer.client.query(Kg.query()), peer.engine.query(Kg.query())),
            (peer.client.run_named_query(run), peer.engine.run_named_query(run)),
            (peer.client.diff_versions(diff), peer.engine.diff_versions(diff)),
            (peer.client.export_graph(export), peer.engine.export_graph(export)),
        ):
            frames = [f async for f in remote]
            assert Kg.untimed(frames) == Kg.untimed([f async for f in local])
            assert len(frames) >= 2
            assert frames[-1].WhichOneof("frame") == "trailer"
        assert [a.rpc for a in peer.faults.attempts] == ["Query", "RunNamedQuery", "DiffVersions", "Export"]

    async def test_an_error_frame_first_is_the_engines_refusal_not_partial(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        request = Kg.query("SELECT ?o WHERE { ?s ?p ?o")
        with pytest.raises(QueryRefusedError) as direct:
            _ = [f async for f in peer.engine.query(request)]
        with pytest.raises(QueryRefusedError) as info:
            _ = [f async for f in peer.client.query(request)]
        assert info.value.to_proto() == direct.value.to_proto()
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX
        assert info.value.partial is False
        assert (len(peer.faults.attempts), peer.failures) == (1, 0)

    async def test_an_error_frame_after_frames_is_partial(self, stack: Stack) -> None:
        peer = await stack.serve(Kg.engine(TimingOutGraph))
        await Kg.seeded(peer.engine, "o1", "o2")
        expected = [f async for f in DefaultGraph.query(peer.engine, Kg.query())][:-1]
        got: list[graph_dto_pb2.QueryResponse] = []
        with pytest.raises(QueryRefusedError) as info:
            await Kg.drain(peer.client.query(Kg.query()), got)
        assert got == expected
        assert [f.WhichOneof("frame") for f in got] == ["header", "solutions"]
        assert (info.value.reason, info.value.message, info.value.partial) == (
            graph_enums_pb2.QUERY_TIMEOUT,
            "the query exceeded 5000 ms",
            True,
        )
        assert (len(peer.faults.attempts), peer.breaker.state, peer.failures) == (1, CBState.CLOSED, 0)

    async def test_an_outage_before_the_first_frame_is_retried(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine, "o1", "o2")
        peer.faults.add("Query", GraphFault.unavailable("SHARD_UNAVAILABLE"))
        got = [f async for f in peer.client.query(Kg.query())]
        assert Kg.untimed(got) == Kg.untimed([f async for f in peer.engine.query(Kg.query())])
        assert [a.handled for a in peer.faults.attempts] == [False, True]
        assert peer.clock.sleeps == [0.05]

    async def test_a_stream_cut_after_its_first_frame_is_not_retried_and_is_partial(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine, "o1", "o2")
        expected = [f async for f in peer.engine.query(Kg.query())]
        peer.faults.add("Query", GraphFault.cut(1, reason="GRAPH_SUSPECT"))
        got: list[graph_dto_pb2.QueryResponse] = []
        with pytest.raises(GraphTransportError) as info:
            await Kg.drain(peer.client.query(Kg.query()), got)
        assert got == expected[:1]
        assert (info.value.code, info.value.reason, info.value.retryable, info.value.partial) == (
            "UNAVAILABLE",
            "GRAPH_SUSPECT",
            True,
            True,
        )
        assert len(peer.faults.attempts) == 1
        assert peer.failures == 1

    @pytest.mark.parametrize(
        ("frames", "partial"),
        [(2, True), (0, False)],
        ids=["cut-after-frames", "empty"],
    )
    async def test_a_stream_ended_without_its_trailer_is_malformed_and_one_breaker_failure(
        self, peer: Peer, logs: LogLines, frames: int, partial: bool
    ) -> None:
        await Kg.seeded(peer.engine, "o1")
        expected = [f async for f in peer.engine.query(Kg.query())]
        peer.faults.add("Query", GraphFault.cut(frames, grpc.StatusCode.OK))
        got: list[graph_dto_pb2.QueryResponse] = []

        async def consume() -> None:
            async for frame in peer.client.query(Kg.query()):
                got.append(frame)  # ruff: ignore[manual-list-comprehension]  # frames must survive the raise

        with pytest.raises(GraphTransportError) as cut:
            await consume()
        assert (got, cut.value.code, cut.value.partial, cut.value.retryable) == (
            expected[:frames],
            "INTERNAL",
            partial,
            not partial,
        )
        assert peer.failures == 1
        assert logs.validated("GRPC-GRAPH-STREAM-CUT-BREAKER") == [
            "[VALIDATE GRPC-GRAPH-STREAM-CUT-BREAKER] Query counted in the breaker"
        ]

    async def test_closing_the_iterator_cancels_the_call_at_once(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine, "o1")
        expected = [f async for f in peer.engine.query(Kg.query())]
        peer.faults.add("Query", GraphFault.hold(asyncio.Event(), after_frames=1))
        stream = peer.client.query(Kg.query())
        assert await anext(stream) == expected[0]
        await stream.aclose()  # type: ignore[attr-defined]
        held = peer.faults.attempts[0]
        await asyncio.wait_for(peer.faults.until(lambda: held.cancelled), 5)
        assert (held.cancelled, held.handled) == (True, False)

    async def test_cancelling_the_consumer_midway_cancels_the_call(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine, "o1")
        peer.faults.add("Query", GraphFault.hold(asyncio.Event(), after_frames=1))
        got: list[graph_dto_pb2.QueryResponse] = []
        first = asyncio.Event()

        async def consume() -> None:
            async for frame in peer.client.query(Kg.query()):
                got.append(frame)
                first.set()

        task = asyncio.create_task(consume())
        await first.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        held = peer.faults.attempts[0]
        await asyncio.wait_for(peer.faults.until(lambda: held.cancelled), 5)
        assert [f.WhichOneof("frame") for f in got] == ["header"]
        assert (len(peer.faults.attempts), held.handled) == (1, False)
        assert (peer.breaker.state, peer.failures) == (CBState.CLOSED, 0)

    async def test_a_frame_of_another_type_is_an_internal_error(
        self, peer: Peer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def wrong(*_: Any, **__: Any) -> AsyncIterator[Any]:  # ruff: ignore[unused-async]
            yield graph_dto_pb2.GetGraphResponse()

        monkeypatch.setattr(peer.client, "exec_grpc_stream", wrong)
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in peer.client.query(Kg.query())]
        assert str(info.value) == "INTERNAL: Query: frame of type GetGraphResponse, expected QueryResponse"
        assert (info.value.code, info.value.partial) == ("INTERNAL", False)


class Chunks:
    """An async iterable that is not an iterator (``__aiter__`` returns a fresh generator)."""

    def __init__(self, *data: bytes) -> None:
        self.data = data

    def __aiter__(self) -> AsyncIterator[bytes]:
        """Return a fresh iterator on each use."""
        return self._gen()

    async def _gen(self) -> AsyncIterator[bytes]:
        for d in self.data:
            yield d

    @staticmethod
    async def agen(*data: bytes) -> AsyncIterator[bytes]:
        for d in data:
            yield d


@pytest.mark.wire
class TestImport:
    """Header, chunks numbered from 0 and split at 1 MiB, commit with the total; the caller's header is left alone."""

    async def test_the_upload_is_framed_and_the_header_left_alone(self, peer: Peer) -> None:
        line = f'<{Kg.EX}s{{}}> <{Kg.EX}p> "{"x" * 100}" .\n'
        lines = 0
        document = b""
        while len(document) <= 1_048_576:
            document += line.format(lines).encode()
            lines += 1
        header = Kg.header()
        original = Kg.copy(header)
        result = await peer.client.import_graph(header, [document, Kg.nt("o1")])
        assert header == original
        (attempt,) = peer.faults.attempts
        assert Kg.uuid4(attempt.key)
        sent = Kg.copy(header)
        sent.idempotency_key = attempt.key  # type: ignore[attr-defined]
        assert attempt.frames == [
            graph_dto_pb2.ImportRequest(header=sent),
            graph_dto_pb2.ImportRequest(chunk=graph_messages_pb2.DataChunk(seq=0, data=document[:1_048_576])),
            graph_dto_pb2.ImportRequest(chunk=graph_messages_pb2.DataChunk(seq=1, data=document[1_048_576:])),
            graph_dto_pb2.ImportRequest(chunk=graph_messages_pb2.DataChunk(seq=2, data=Kg.nt("o1"))),
            graph_dto_pb2.ImportRequest(commit=graph_dto_pb2.ImportCommit(total_chunks=3)),
        ]
        assert result == Kg.success(attempt.response)
        assert result.triples_added == lines + 1

    @pytest.mark.parametrize(
        "make",
        [
            lambda: Chunks(Kg.nt("o1"), Kg.nt("o2")),
            lambda: Chunks.agen(Kg.nt("o1"), Kg.nt("o2")),
            lambda: [Kg.nt("o1"), Kg.nt("o2")],
            lambda: iter([Kg.nt("o1"), Kg.nt("o2")]),
            lambda: (b for b in (Kg.nt("o1"), Kg.nt("o2"))),
        ],
        ids=["async-iterable", "async-generator", "list", "iterator", "generator"],
    )
    async def test_chunks_may_be_any_iterable_sync_or_async(self, peer: Peer, make: Callable[[], Any]) -> None:
        result = await peer.client.import_graph(Kg.header(), make())
        frames = peer.faults.attempts[0].frames
        assert [f.WhichOneof("frame") for f in frames] == ["header", "chunk", "chunk", "commit"]
        assert [(f.chunk.seq, f.chunk.data) for f in frames[1:3]] == [(0, Kg.nt("o1")), (1, Kg.nt("o2"))]
        assert frames[-1].commit.total_chunks == 2
        assert result.triples_added == 2

    async def test_a_single_bytes_is_one_chunk(self, peer: Peer) -> None:
        await peer.client.import_graph(Kg.header(), Kg.nt("o1", "o2"))
        frames = peer.faults.attempts[0].frames
        assert [(f.chunk.seq, f.chunk.data) for f in frames[1:-1]] == [(0, Kg.nt("o1", "o2"))]
        assert frames[-1].commit.total_chunks == 1

    async def test_a_refusal_is_the_engines(self, peer: Peer) -> None:
        with pytest.raises(RdfDocumentError) as direct:
            await peer.engine.import_graph(Kg.header(), [b"<not rdf"])
        with pytest.raises(RdfDocumentError) as info:
            await peer.client.import_graph(Kg.header(), [b"<not rdf"])
        assert info.value.to_proto() == direct.value.to_proto()
        assert info.value.reason == graph_enums_pb2.RDF_PARSE
        assert await Kg.journal(peer.engine, Kg.ref()) == []

    async def test_an_unset_outcome_is_internal(self, peer: Peer) -> None:
        peer.faults.add("Import", GraphFault(answer=graph_dto_pb2.ImportResponse()))
        with pytest.raises(GraphTransportError) as info:
            await peer.client.import_graph(Kg.header(), [Kg.nt("o1")])
        assert str(info.value) == "INTERNAL: Import: response outcome is unset"
        assert (info.value.code, info.value.retryable) == ("INTERNAL", False)


class WriteCase:
    """A keyed mutating RPC: its prerequisites, its request, the call and the state it writes."""

    rpc: ClassVar[str] = ""
    again: ClassVar[type[GraphServiceError] | None] = VersionConflictError

    async def setup(self, engine: DefaultGraph) -> None:
        await engine.create_graph(Kg.create())

    def request(self) -> Any:
        raise NotImplementedError

    async def send(self, client: Any, request: Any) -> Any:
        raise NotImplementedError

    async def state(self, engine: DefaultGraph) -> Any:
        return await Kg.journal(engine, Kg.ref())


class CreateGraphWrite(WriteCase):
    rpc = "CreateGraph"
    again = GraphAlreadyExistsError

    async def setup(self, engine: DefaultGraph) -> None:
        pass

    def request(self) -> Any:
        return Kg.create()

    async def send(self, client: Any, request: Any) -> Any:
        return await client.create_graph(request)


class ApplyPatchWrite(WriteCase):
    rpc = "ApplyPatch"

    def request(self) -> Any:
        return Kg.patch("g", "o1", expected=1)

    async def send(self, client: Any, request: Any) -> Any:
        return await client.apply_patch(request)


class ApplyBatchWrite(WriteCase):
    rpc = "ApplyBatch"

    async def setup(self, engine: DefaultGraph) -> None:
        await engine.create_graph(Kg.create("a"))
        await engine.create_graph(Kg.create("b"))

    def request(self) -> Any:
        return graph_dto_pb2.ApplyBatchRequest(
            items=[
                graph_dto_pb2.BatchItem(ref=Kg.ref("a"), patch=Kg.body("o1"), expected_version=1),
                graph_dto_pb2.BatchItem(ref=Kg.ref("b"), patch=Kg.body("o2"), expected_version=1),
            ]
        )

    async def send(self, client: Any, request: Any) -> Any:
        return await client.apply_batch(request)

    async def state(self, engine: DefaultGraph) -> Any:
        return [await Kg.journal(engine, Kg.ref("a")), await Kg.journal(engine, Kg.ref("b"))]


class DropGraphWrite(WriteCase):
    rpc = "DropGraph"
    again = GraphNotFoundError

    def request(self) -> Any:
        return graph_dto_pb2.DropGraphRequest(ref=Kg.ref(), expected_version=1)

    async def send(self, client: Any, request: Any) -> Any:
        return await client.drop_graph(request)


class SnapshotWrite(WriteCase):
    rpc = "Snapshot"
    again = None

    async def setup(self, engine: DefaultGraph) -> None:
        await Kg.seeded(engine, "o1")

    def request(self) -> Any:
        return graph_dto_pb2.SnapshotRequest(ref=Kg.ref(), label="tête")

    async def send(self, client: Any, request: Any) -> Any:
        return await client.snapshot(request)

    async def state(self, engine: DefaultGraph) -> Any:
        page = await engine.list_versions(graph_dto_pb2.ListVersionsRequest(ref=Kg.ref(), snapshots_only=True))
        return [(v.version, v.label) for v in page.versions]


class RestoreVersionWrite(WriteCase):
    rpc = "RestoreVersion"

    async def setup(self, engine: DefaultGraph) -> None:
        await Kg.seeded(engine, "o1")
        await engine.apply_patch(Kg.patch("g", "o2"))

    def request(self) -> Any:
        return graph_dto_pb2.RestoreVersionRequest(ref=Kg.ref(), target_version=1, expected_version=3)

    async def send(self, client: Any, request: Any) -> Any:
        return await client.restore_version(request)


class SetGraphRulesWrite(WriteCase):
    rpc = "SetGraphRules"

    def __init__(self) -> None:
        self.sha = ""

    async def setup(self, engine: DefaultGraph) -> None:
        await engine.create_graph(Kg.create())
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-BAD",
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{Kg.EX}bad> ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        self.sha = (await engine.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))).gate_set_sha256

    def request(self) -> Any:
        return graph_dto_pb2.SetGraphRulesRequest(ref=Kg.ref(), gate_set_sha256=self.sha, expected_version=1)

    async def send(self, client: Any, request: Any) -> Any:
        return await client.set_graph_rules(request)


class SetGraphAclWrite(WriteCase):
    rpc = "SetGraphAcl"

    async def setup(self, engine: DefaultGraph) -> None:
        await engine.create_graph(Kg.create("team", graph_enums_pb2.ORGANIZATIONS))

    def request(self) -> Any:
        return graph_dto_pb2.SetGraphAclRequest(
            ref=Kg.ref("team", graph_enums_pb2.ORGANIZATIONS),
            entries=[graph_messages_pb2.AclEntry(user_id="users:bob", action=graph_enums_pb2.VIEW)],
            expected_acl_version=1,
        )

    async def send(self, client: Any, request: Any) -> Any:
        return await client.set_graph_acl(request)

    async def state(self, engine: DefaultGraph) -> Any:
        ref = Kg.ref("team", graph_enums_pb2.ORGANIZATIONS)
        acl = await engine.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref))
        history = await engine.list_acl_history(graph_dto_pb2.ListAclHistoryRequest(ref=ref))
        return acl.acl_version, [(e.user_id, e.action, e.state) for e in acl.entries], len(history.events)


class SetGraphResponsibleWrite(SetGraphAclWrite):
    rpc = "SetGraphResponsible"

    def request(self) -> Any:
        return graph_dto_pb2.SetGraphResponsibleRequest(
            ref=Kg.ref("team", graph_enums_pb2.ORGANIZATIONS), responsible_user_id="users:bob", expected_acl_version=1
        )

    async def send(self, client: Any, request: Any) -> Any:
        return await client.set_graph_responsible(request)

    async def state(self, engine: DefaultGraph) -> Any:
        ref = Kg.ref("team", graph_enums_pb2.ORGANIZATIONS)
        acl = await engine.get_graph_acl(graph_dto_pb2.GetGraphAclRequest(ref=ref))
        return acl.acl_version, acl.responsible_user_id


class Writes:
    """The keyed mutating RPCs of ``GraphService`` (``Import`` aside: the client never replays it)."""

    CASES: ClassVar[list[type[WriteCase]]] = [
        CreateGraphWrite,
        ApplyPatchWrite,
        ApplyBatchWrite,
        DropGraphWrite,
        SnapshotWrite,
        RestoreVersionWrite,
        SetGraphRulesWrite,
        SetGraphAclWrite,
        SetGraphResponsibleWrite,
    ]

    @staticmethod
    async def once(case: WriteCase) -> Any:
        """The state one direct write of the case leaves on a fresh engine."""
        twin = Kg.engine()
        await case.setup(twin)
        await case.send(twin, case.request())
        return await case.state(twin)


@pytest.mark.idempotency
class TestIdempotentWrites:
    """Phase 5: a keyed write retried after an outage or a lost answer is applied once, under one key."""

    @pytest.mark.parametrize("case_type", Writes.CASES, ids=lambda c: c.rpc)
    async def test_an_outage_before_the_write_is_one_write_under_one_key(
        self, peer: Peer, case_type: type[WriteCase]
    ) -> None:
        case = case_type()
        await case.setup(peer.engine)
        request = case.request()
        original = Kg.copy(request)
        peer.faults.add(case.rpc, GraphFault.unavailable("SHARD_UNAVAILABLE"), GraphFault.unavailable())
        result = await case.send(peer.client, request)
        attempts = peer.faults.of(case.rpc)
        assert [a.handled for a in attempts] == [False, False, True]
        assert len({a.key for a in attempts}) == 1
        assert Kg.uuid4(attempts[0].key)
        assert result == Kg.success(attempts[2].response)
        assert request == original
        assert await case.state(peer.engine) == await Writes.once(case_type())

    @pytest.mark.parametrize("case_type", Writes.CASES, ids=lambda c: c.rpc)
    async def test_a_lost_answer_is_one_write_in_two_attempts_answered_with_the_first_result(
        self, peer: Peer, case_type: type[WriteCase]
    ) -> None:
        case = case_type()
        await case.setup(peer.engine)
        request = case.request()
        original = Kg.copy(request)
        peer.faults.add(case.rpc, GraphFault.lost())
        result = await case.send(peer.client, request)
        attempts = peer.faults.of(case.rpc)
        assert [a.handled for a in attempts] == [True, True]
        assert attempts[0].key == attempts[1].key
        assert Kg.uuid4(attempts[0].key)
        assert result == Kg.replayed(Kg.success(attempts[0].response))
        assert request == original
        assert await case.state(peer.engine) == await Writes.once(case_type())

    @pytest.mark.parametrize("case_type", Writes.CASES, ids=lambda c: c.rpc)
    async def test_two_identical_writes_are_two_writes_under_two_keys(
        self, peer: Peer, case_type: type[WriteCase]
    ) -> None:
        case = case_type()
        await case.setup(peer.engine)
        request = case.request()
        first = await case.send(peer.client, request)
        if case.again is None:
            second = await case.send(peer.client, request)
            assert second.snapshot_id != first.snapshot_id
        else:
            with pytest.raises(case.again):
                await case.send(peer.client, request)
        keys = [a.key for a in peer.faults.of(case.rpc)]
        assert len(keys) == 2
        assert keys[0] != keys[1]
        assert all(Kg.uuid4(k) for k in keys)
        assert first == Kg.success(peer.faults.attempts[0].response)

    @pytest.mark.parametrize("case_type", Writes.CASES, ids=lambda c: c.rpc)
    async def test_a_callers_key_is_sent_as_is_and_a_resend_is_the_first_result(
        self, peer: Peer, case_type: type[WriteCase]
    ) -> None:
        case = case_type()
        await case.setup(peer.engine)
        request = case.request()
        request.idempotency_key = "clé-" + "é" * 124
        first = await case.send(peer.client, request)
        again = await case.send(peer.client, request)
        assert [a.key for a in peer.faults.of(case.rpc)] == [request.idempotency_key] * 2
        assert again == Kg.replayed(first)
        assert await case.state(peer.engine) == await Writes.once(case_type())

    @pytest.mark.parametrize("case_type", Writes.CASES, ids=lambda c: c.rpc)
    @pytest.mark.parametrize(
        "code",
        [
            grpc.StatusCode.INVALID_ARGUMENT,
            grpc.StatusCode.FAILED_PRECONDITION,
            grpc.StatusCode.ABORTED,
            grpc.StatusCode.RESOURCE_EXHAUSTED,
            grpc.StatusCode.DEADLINE_EXCEEDED,
            grpc.StatusCode.INTERNAL,
        ],
        ids=lambda c: c.name,
    )
    async def test_a_final_status_is_never_resent(
        self, peer: Peer, case_type: type[WriteCase], code: grpc.StatusCode
    ) -> None:
        case = case_type()
        await case.setup(peer.engine)
        before = await case.state(peer.engine)
        peer.faults.add(case.rpc, GraphFault(code))
        with pytest.raises(KnowledgeGraphError):
            await case.send(peer.client, case.request())
        assert [a.handled for a in peer.faults.of(case.rpc)] == [False]
        assert await case.state(peer.engine) == before

    @pytest.mark.parametrize("case_type", Writes.CASES, ids=lambda c: c.rpc)
    @pytest.mark.parametrize(
        "code", [grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.INTERNAL], ids=lambda c: c.name
    )
    async def test_an_answer_lost_on_a_final_status_is_recovered_under_the_callers_key(
        self, peer: Peer, case_type: type[WriteCase], code: grpc.StatusCode
    ) -> None:
        case = case_type()
        await case.setup(peer.engine)
        request = case.request()
        request.idempotency_key = "k" * 16
        peer.faults.add(case.rpc, GraphFault.lost(code))
        with pytest.raises(GraphTransportError) as info:
            await case.send(peer.client, request)
        assert (info.value.code, info.value.retryable) == (code.name, False)
        assert [a.handled for a in peer.faults.of(case.rpc)] == [True]
        result = await case.send(peer.client, request)
        assert result == Kg.replayed(Kg.success(peer.faults.attempts[0].response))
        assert await case.state(peer.engine) == await Writes.once(case_type())


@pytest.mark.idempotency
class TestIdempotentImport:
    """An import is never replayed by the client: its caller resends it, under its own key for a replay."""

    async def test_an_outage_is_raised_and_a_resend_is_a_new_write(self, peer: Peer) -> None:
        header = Kg.header()
        original = Kg.copy(header)
        peer.faults.add("Import", GraphFault.unavailable("SHARD_UNAVAILABLE"))
        with pytest.raises(GraphTransportError) as info:
            await peer.client.import_graph(header, [Kg.nt("o1")])
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "SHARD_UNAVAILABLE", True)
        assert [a.handled for a in peer.faults.attempts] == [False]
        assert await Kg.journal(peer.engine, Kg.ref()) == []
        result = await peer.client.import_graph(header, [Kg.nt("o1")])
        keys = [a.key for a in peer.faults.attempts]
        assert keys[0] != keys[1]
        assert all(Kg.uuid4(k) for k in keys)
        assert header == original
        assert (result.triples_added, result.idempotent_replay) == (1, False)
        assert await Kg.journal(peer.engine, Kg.ref()) == [(1, graph_enums_pb2.CREATE)]

    async def test_a_lost_answer_is_raised_once_and_the_callers_resend_is_the_first_result(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        header = Kg.header(expected=1)
        header.idempotency_key = "clé-" + "é" * 124
        peer.faults.add("Import", GraphFault.lost())
        with pytest.raises(GraphTransportError) as info:
            await peer.client.import_graph(header, [Kg.nt("o1")])
        assert (info.value.code, info.value.retryable) == ("UNAVAILABLE", True)
        assert [a.handled for a in peer.faults.attempts] == [True]
        result = await peer.client.import_graph(header, Chunks(Kg.nt("o1")))
        assert [a.key for a in peer.faults.attempts] == [header.idempotency_key] * 2
        assert result == Kg.replayed(Kg.success(peer.faults.attempts[0].response))
        assert await Kg.journal(peer.engine, Kg.ref()) == [
            (2, graph_enums_pb2.IMPORT_MERGE),
            (1, graph_enums_pb2.CREATE),
        ]

    async def test_two_identical_imports_are_two_writes(self, peer: Peer) -> None:
        await Kg.seeded(peer.engine)
        header = Kg.header(expected=1)
        await peer.client.import_graph(header, [Kg.nt("o1")])
        with pytest.raises(VersionConflictError) as info:
            await peer.client.import_graph(header, [Kg.nt("o1")])
        assert (info.value.expected_version, info.value.actual_version) == (1, 2)
        keys = [a.key for a in peer.faults.attempts]
        assert keys[0] != keys[1]
        assert not header.idempotency_key


@pytest.mark.idempotency
class TestContentAddressedWrites:
    """``PinOntology``, ``RegisterGates`` and ``RegisterQueries`` carry no key: a resend stores the same content."""

    async def test_a_lost_pin_is_retried_into_the_same_ontology(self, peer: Peer) -> None:
        rdf_type, owl = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type", "http://www.w3.org/2002/07/owl#"
        document = f"<{Kg.EX}Thing> <{rdf_type}> <{owl}Class> .\n<{Kg.EX}knows> <{rdf_type}> <{owl}ObjectProperty> .\n"
        document = document.encode()
        sha = GraphCanonicalizer.digest({q.triple for q in ox.parse(document, format=ox.RdfFormat.N_TRIPLES)})
        request = graph_dto_pb2.PinOntologyRequest(
            expected_sha256=sha, format=graph_enums_pb2.N_TRIPLES, content=document
        )
        peer.faults.add("PinOntology", GraphFault.lost())
        result = await peer.client.pin_ontology(request)
        attempts = peer.faults.of("PinOntology")
        assert [(a.handled, a.key) for a in attempts] == [(True, ""), (True, "")]
        first = Kg.success(attempts[0].response)
        assert (first.already_pinned, result.already_pinned) == (False, True)
        assert result.ontology == first.ontology

    async def test_a_lost_gate_registration_is_retried_into_the_same_set(self, peer: Peer) -> None:
        gate = graph_messages_pb2.GateDefinition(
            gate_id="NO-BAD",
            sparql=f"SELECT ?s WHERE {{ GRAPH {{{{data}}}} {{ ?s <{Kg.EX}bad> ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        peer.faults.add("RegisterGates", GraphFault.lost())
        result = await peer.client.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate]))
        attempts = peer.faults.of("RegisterGates")
        assert [(a.handled, a.key) for a in attempts] == [(True, ""), (True, "")]
        assert result == Kg.success(attempts[0].response)

    async def test_a_lost_query_registration_is_retried_into_the_same_set(self, peer: Peer) -> None:
        named = graph_messages_pb2.NamedQuery(query_id="all", sparql="SELECT ?o WHERE { ?s ?p ?o }")
        peer.faults.add("RegisterQueries", GraphFault.lost())
        result = await peer.client.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=[named]))
        attempts = peer.faults.of("RegisterQueries")
        assert [(a.handled, a.key) for a in attempts] == [(True, ""), (True, "")]
        assert result == Kg.success(attempts[0].response)
