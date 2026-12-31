"""What the graph service logs: each lost write once, by its graph and its code, and never what a graph holds."""

import asyncio
import gc
import logging
import threading
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from typing import Any

import grpc
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build, make
from tests.services.graph.live import LiveGraph

from digitalkin.grpc_servers.exceptions import CircuitOpenError, PermissionDeniedError, ServerError
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.graph import (
    DefaultGraph,
    EmbeddedGraphDb,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphServiceError,
    GraphStrategy,
    GraphTransportError,
    GraphUnsupportedError,
    GrpcGraph,
    KnowledgeGraphError,
)
from digitalkin.services.graph.client import KnowledgeGraph, RdfFormat
from tests.written_log import WrittenLog

pytestmark = [
    pytest.mark.service_knowledge_graph,
    pytest.mark.comp_services,
    pytest.mark.security,
    pytest.mark.timeout(60),
]

Call = Callable[[GraphStrategy], Awaitable[Any]]


class Private:
    """Calls that carry a word a user wrote, one per place it can come from."""

    WORD = "pr1vate"
    INTEGER = "http://www.w3.org/2001/XMLSchema#integer"

    @staticmethod
    def query(sparql: str, **kw: Any) -> Call:
        """Read graph ``g`` with a query."""
        request = graph_dto_pb2.QueryRequest(sparql=sparql, graphs=Build.named("g"), **kw)
        return lambda g: Build.frames(g.query(request))

    @staticmethod
    def update(sparql: str) -> graph_dto_pb2.ApplyPatchRequest:
        """Write graph ``g`` with an update."""
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref(), patch=graph_messages_pb2.PatchBody(sparql_update=sparql)
        )

    @staticmethod
    def imported(document: str) -> Call:
        """Import a Turtle document into graph ``g``."""
        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE)
        return lambda g: g.import_graph(header, [document.encode()])

    @classmethod
    def bad_literal(cls) -> graph_messages_pb2.PatchBody:
        """A patch refused for its literal, which the refusal quotes."""
        return Build.add(("a", "p", Build.literal(cls.WORD, cls.INTEGER)))

    @classmethod
    def reads(cls) -> dict[str, tuple[Call, str]]:
        """Refused reads, with the start of the code each is told by."""
        blank = graph_messages_pb2.Binding(name=cls.WORD, value=graph_messages_pb2.Term(blank_node=cls.WORD))
        return {
            "syntax": (cls.query(f"SELECT {cls.WORD}"), "QUERY_SYNTAX, SyntaxError at line 1, column "),
            "prefix": (cls.query(f"SELECT * WHERE {{ ?s {cls.WORD}:p ?o }}"), "UNKNOWN_PREFIX"),
            "function": (
                cls.query(f"SELECT * WHERE {{ ?s ?p ?o FILTER(<urn:{cls.WORD}>(?o)) }}"),
                "QUERY_FUNCTION_UNSUPPORTED",
            ),
            "binding": (
                cls.query(
                    f"SELECT * WHERE {{ ?{cls.WORD} ?p ?o }}",
                    bindings=[blank],
                ),
                "QUERY_PARAMETER_INVALID",
            ),
        }

    @classmethod
    def writes(cls) -> dict[str, tuple[Call, str]]:
        """Refused writes, with the start of the line each is told by."""
        gate = Build.gate("CUSTOM", f'SELECT ?s WHERE {{ ?s ?p "{cls.WORD}" ')
        batch = graph_dto_pb2.ApplyBatchRequest(
            items=[
                graph_dto_pb2.BatchItem(ref=Build.ref("g"), patch=Build.add(("a", "p", cls.WORD))),
                graph_dto_pb2.BatchItem(ref=Build.ref("h"), patch=cls.bad_literal()),
            ]
        )
        patch = graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=cls.bad_literal())
        gated = Build.patch("g", graph_enums_pb2.USERS, ("a", "bad", cls.WORD))
        gated.call_gates.append(Build.gate(description=cls.WORD))
        return {
            "literal": (lambda g: g.apply_patch(patch), "ApplyPatch of graph g refused: [LITERAL_FORMAT]"),
            "update": (
                lambda g: g.apply_patch(cls.update(f'INSERT DATA {{ <urn:a> <urn:p> "{cls.WORD}" ')),
                "ApplyPatch of graph g refused: [QUERY_SYNTAX",
            ),
            "gate": (lambda g: g.apply_patch(gated), "ApplyPatch of graph g refused: [GATE_VIOLATION]"),
            "batch": (lambda g: g.apply_batch(batch), "ApplyBatch of graph g, h refused: [LITERAL_FORMAT at item 1]"),
            "import": (
                cls.imported(f'<urn:a> <urn:p> "ok" .\n<urn:a> <urn:p> {cls.WORD} .'),
                "Import of graph g refused: [RDF_PARSE, SyntaxError at line 2, column ",
            ),
            "definition": (
                lambda g: g.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=[gate])),
                "RegisterGates of 1 gates refused: [",
            ),
        }


class Log(logging.Handler):
    """What the ``digitalkin`` logger received."""

    def __init__(self) -> None:
        """Start with no record."""
        super().__init__(logging.DEBUG)
        self.addFilter(WrittenLog.hides_content)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        """Keep a record."""
        self.records.append(record)

    @property
    def lines(self) -> list[tuple[int, str]]:
        """Every line, level and message."""
        return [(r.levelno, r.getMessage()) for r in self.records]

    @property
    def visible(self) -> list[tuple[int, str]]:
        """The lines above debug, level and message."""
        return [line for line in self.lines if line[0] > logging.DEBUG]

    @property
    def text(self) -> str:
        """All that was written, tracebacks and fields included."""
        return "\n".join(f"{self.format(r)} { {**vars(r), 'exc_info': None} }" for r in self.records)


@pytest.fixture
def debug() -> Iterator[Log]:
    log, logger = Log(), logging.getLogger("digitalkin")
    level = logger.level
    logger.addHandler(log)
    logger.setLevel(logging.DEBUG)
    yield log
    logger.setLevel(level)
    logger.removeHandler(log)


@pytest.fixture
async def seeded(alice: DefaultGraph, debug: Log) -> DefaultGraph:
    for name in ("g", "h"):
        await Build.create(alice, name)
    debug.records.clear()
    return alice


class TestEmbeddedLeaksNothing:
    """The word reaches the caller in the error, never the log."""

    @pytest.mark.parametrize("name", Private.reads())
    async def test_a_refused_read(self, seeded: DefaultGraph, debug: Log, name: str) -> None:
        call, code = Private.reads()[name]
        with pytest.raises(GraphServiceError):
            await call(seeded)
        ((level, message),) = debug.visible
        assert level == logging.WARNING
        assert message.startswith(f"Query of graph g refused: [{code}")
        assert Private.WORD not in debug.text

    @pytest.mark.parametrize("name", Private.writes())
    async def test_a_refused_write_has_one_line(self, seeded: DefaultGraph, debug: Log, name: str) -> None:
        call, line = Private.writes()[name]
        with pytest.raises(GraphServiceError):
            await call(seeded)
        ((level, message),) = debug.visible
        assert level == logging.WARNING
        assert message.startswith(line)
        assert Private.WORD not in debug.text

    async def test_an_unexpected_error_keeps_the_frames_of_its_trace_and_not_its_text(
        self, seeded: DefaultGraph, debug: Log, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fail(_: Any) -> None:
            raise KeyError(Private.WORD)

        monkeypatch.setattr(seeded, "_apply_patch", fail)
        with pytest.raises(GraphTransportError):
            await seeded.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("a", "p", Private.WORD)))
        assert debug.visible == [
            (logging.ERROR, "ApplyPatch of graph g failed: unexpected error in the local graph engine")
        ]
        assert "in fail" in debug.text
        assert "Exception: KeyError" in debug.text
        assert Private.WORD not in debug.text

    async def test_a_gate_that_cannot_be_evaluated(
        self, seeded: DefaultGraph, debug: Log, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def fail(*_: Any, **__: Any) -> None:
            raise ValueError(Private.WORD)

        monkeypatch.setattr("digitalkin.services.graph.embedded.gates.EmbeddedGates._query", fail)
        request = Build.patch("g", graph_enums_pb2.USERS, ("a", "p", "b"))
        request.call_gates.append(Build.gate(f"NO:{Private.WORD}"))
        with pytest.raises(GraphServiceError, match="GATE_VIOLATION"):
            await seeded.apply_patch(request)
        gate, write = debug.visible
        assert gate[1].startswith("Gate with sparql_sha256 ")
        assert gate[1].endswith(" failed closed on graph g at STAGE_EDIT: it could not be evaluated, ValueError")
        assert write[1].startswith("ApplyPatch of graph g refused: [GATE_VIOLATION] (")
        assert Private.WORD not in debug.text

    @pytest.mark.parametrize(
        ("field", "value", "told"),
        [
            ("compression", graph_enums_pb2.ZSTD, "refused: [UNIMPLEMENTED]"),
            ("destination", graph_enums_pb2.FILESYSTEM, "refused: [UNIMPLEMENTED]"),
            ("format", graph_enums_pb2.JSON_LD, "refused: [QUERY_REJECTED]"),
        ],
    )
    async def test_a_refused_export_is_visible(
        self, seeded: DefaultGraph, debug: Log, field: str, value: int, told: str
    ) -> None:
        asked = {"format": graph_enums_pb2.N_TRIPLES, "destination": graph_enums_pb2.STREAM, field: value}
        with pytest.raises(KnowledgeGraphError):
            await Build.frames(seeded.export_graph(graph_dto_pb2.ExportRequest(ref=Build.ref(), **asked)))
        ((level, message),) = debug.visible
        assert (level, message.split(" (")[0]) == (logging.WARNING, f"Export of graph g {told}")

    async def test_a_malformed_query_is_visible(self, seeded: DefaultGraph, debug: Log) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await Private.query("")(seeded)
        ((level, message),) = debug.visible
        assert (level, message.split(" (")[0]) == (logging.WARNING, "Query of graph g refused: [INVALID_ARGUMENT]")

    async def test_a_query_refused_by_a_full_engine_names_its_graph(self, debug: Log) -> None:
        db = EmbeddedGraphDb(engine_slots=1, engine_queue=0)
        alice = make(db)
        await Build.create(alice, "g")
        db.running = 1
        with pytest.raises(GraphTransportError):
            await Private.query("ASK {}")(alice)
        ((level, message),) = debug.visible
        assert (level, message.split(" (")[0]) == (
            logging.WARNING,
            "Query of graph g not completed: [UNAVAILABLE SHARD_UNAVAILABLE]",
        )
        assert vars(debug.records[-1])["mission_id"] == "missions:m1"

    async def test_a_query_late_for_the_lock_then_failing_has_one_line(
        self, db: EmbeddedGraphDb, seeded: DefaultGraph, debug: Log, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ended = threading.Event()
        guarded = seeded._guarded

        def watched(*args: Any) -> Any:
            try:
                return guarded(*args)
            finally:
                ended.set()

        monkeypatch.setattr(seeded, "_guarded", watched)
        with db.lock, pytest.raises(GraphServiceError, match="QUERY_TIMEOUT"):
            await Private.query(f"SELECT {Private.WORD}", timeout_ms=100)(seeded)
        assert await asyncio.to_thread(ended.wait, 10)
        ((level, message),) = debug.visible
        assert (level, message.split(" (")[0]) == (logging.WARNING, "Query of graph g not completed: [QUERY_TIMEOUT]")

    async def test_nothing_above_debug_and_no_content_when_all_goes_well(
        self, seeded: DefaultGraph, debug: Log
    ) -> None:
        word = Private.WORD
        blank = graph_messages_pb2.Triple(
            subject=graph_messages_pb2.Term(blank_node=word), predicate=Build.term(word), object=Build.literal(word)
        )
        body = graph_messages_pb2.PatchBody(operations=[graph_messages_pb2.PatchOperation(add=blank)])
        await seeded.apply_patch(graph_dto_pb2.ApplyPatchRequest(ref=Build.ref(), patch=body))
        await seeded.apply_patch(Private.update(f'PREFIX {word}: <{EX}> INSERT DATA {{ {word}:a {word}:p "{word}" }}'))
        await Private.imported(f'<urn:{word}> <urn:p> "{word}" .')(seeded)
        await Private.query(f'SELECT ?{word} WHERE {{ ?s rdf:type ?{word} FILTER(?{word} != "{word}") }}')(seeded)
        await Build.pin(seeded)
        assert debug.visible == []
        assert (logging.DEBUG, "Graph g written: version 2, 1 triples added, 0 removed") in debug.lines
        assert word not in debug.text


class Silent(DefaultGraph):
    """The engine of a served graph, which logs no failure.

    The server shares the process and the logger of the client, and ends a cut upload in its own time: its line could
    come before or after an assertion on those of the client.
    """

    @classmethod
    def engine(cls) -> DefaultGraph:
        """An engine without any graph: the uploads of these tests never reach their commit."""
        return cls(
            "missions:server",
            "setups:server",
            "setup_versions:sv-0000000002",
            user_id="users:alice",
            organization_id="organizations:acme-00000000",
            org_role=common_enums_pb2.ORG_MEMBER,
            db=EmbeddedGraphDb(),
        )

    def _log_failure(self, *_: Any, **__: Any) -> None:
        """Log nothing."""


class Scripted(GrpcGraph):
    """A ``GrpcGraph`` whose calls end as told: a response, or a failure of the wrapper."""

    def __init__(self, outcome: Any) -> None:
        """Set the outcome of every call.

        Args:
            outcome: The response, the frames of a stream, or the exception to raise.
        """
        super().__init__("missions:m1", "setups:s1", "setup_versions:v1", ClientConfig(host="127.0.0.1", port=1))
        self.outcome = outcome

    async def exec_grpc_query(self, *_: Any, **__: Any) -> Any:
        """End a unary call."""
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome

    async def exec_grpc_client_stream(self, _: str, __: Any, requests: AsyncIterator[Any], **___: Any) -> Any:
        """Read an upload to its end, then end the call."""
        async for _request in requests:
            pass
        return await self.exec_grpc_query()

    async def exec_grpc_stream(self, *_: Any, **__: Any) -> AsyncIterator[Any]:
        """Send the frames of a stream."""
        for frame in await self.exec_grpc_query():
            yield frame


class Outcomes:
    """How a remote call can end."""

    SAID = f"The literal {Private.WORD} is refused"

    @classmethod
    def error(cls, reason: int = graph_enums_pb2.LITERAL_FORMAT) -> graph_messages_pb2.GraphError:
        """An in-band refusal quoting the word."""
        return graph_messages_pb2.GraphError(reason=reason, message=cls.SAID)  # type: ignore[arg-type]

    @classmethod
    def status(cls, code: grpc.StatusCode = grpc.StatusCode.UNAVAILABLE) -> ServerError:
        """A failed gRPC call, as the wrapper raises it."""
        error = ServerError(cls.SAID)
        error.__cause__ = grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), cls.SAID)
        return error

    @staticmethod
    def circuit_open() -> ServerError:
        """A call the circuit breaker kept from being sent, as the wrapper raises it."""
        error = ServerError("circuit open")
        error.__cause__ = CircuitOpenError("circuit open")
        return error


class TestGrpcTellsWhatWasLost:
    """The wrapper names the RPC and the status; the strategy names the graph, once."""

    PATCH = Build.patch("g", graph_enums_pb2.USERS, ("a", "p", Private.WORD), idempotency_key="k" * 20)
    SIZE = PATCH.ByteSize()

    async def test_a_write_refused_in_band(self, debug: Log) -> None:
        graph = Scripted(graph_dto_pb2.ApplyPatchResponse(error=Outcomes.error()))
        with pytest.raises(GraphServiceError, match=Outcomes.SAID) as refused:
            await graph.apply_patch(self.PATCH)
        assert debug.visible == [
            (logging.WARNING, f"ApplyPatch of graph g refused: [LITERAL_FORMAT] ({self.SIZE} bytes)")
        ]
        assert vars(debug.records[-1])["mission_id"] == "missions:m1"
        assert Private.WORD not in debug.text
        assert Private.WORD not in str(ToolError.redact_exception(refused.value))

    @pytest.mark.parametrize(
        ("outcome", "error", "line"),
        [
            (Outcomes.status(), GraphTransportError, "not confirmed: [UNAVAILABLE]"),
            (
                Outcomes.status(grpc.StatusCode.INVALID_ARGUMENT),
                GraphInvalidRequestError,
                "refused: [INVALID_ARGUMENT]",
            ),
            (graph_dto_pb2.ApplyPatchResponse(), GraphTransportError, "not confirmed: [INTERNAL]"),
            (RuntimeError(Private.WORD), RuntimeError, "not confirmed: [RuntimeError]"),
        ],
        ids=["status", "invalid", "malformed", "unexpected"],
    )
    async def test_a_write_that_failed(self, debug: Log, outcome: Any, error: type[Exception], line: str) -> None:
        with pytest.raises(error):
            await Scripted(outcome).apply_patch(self.PATCH)
        assert debug.visible == [(logging.WARNING, f"ApplyPatch of graph g {line} ({self.SIZE} bytes)")]
        assert Private.WORD not in debug.text

    @pytest.mark.parametrize(
        ("outcome", "told"),
        [
            *[
                (Outcomes.status(c), f"refused: [{c.name}]")
                for c in (
                    grpc.StatusCode.UNAUTHENTICATED,
                    grpc.StatusCode.FAILED_PRECONDITION,
                    grpc.StatusCode.NOT_FOUND,
                    grpc.StatusCode.ABORTED,
                )
            ],
            (PermissionDeniedError(Outcomes.SAID), "refused: [PERMISSION_DENIED]"),
            *[
                (Outcomes.status(c), f"not confirmed: [{c.name}]")
                for c in (
                    grpc.StatusCode.INTERNAL,
                    grpc.StatusCode.DEADLINE_EXCEEDED,
                    grpc.StatusCode.UNKNOWN,
                    grpc.StatusCode.CANCELLED,
                    grpc.StatusCode.DATA_LOSS,
                    # Also the code of an answer over the receive limit of the client: the write was applied.
                    grpc.StatusCode.RESOURCE_EXHAUSTED,
                )
            ],
            (Outcomes.circuit_open(), "not sent: [UNAVAILABLE CIRCUIT_OPEN]"),
            (
                graph_dto_pb2.ApplyPatchResponse(error=Outcomes.error(graph_enums_pb2.QUERY_TIMEOUT)),
                "not completed: [QUERY_TIMEOUT]",
            ),
        ],
        ids=lambda v: v.split("[")[-1].rstrip("]") if isinstance(v, str) else "",
    )
    async def test_the_outcome_of_a_write_is_what_is_known_of_it(self, debug: Log, outcome: Any, told: str) -> None:
        with pytest.raises(KnowledgeGraphError):
            await Scripted(outcome).apply_patch(self.PATCH)
        assert debug.visible == [(logging.WARNING, f"ApplyPatch of graph g {told} ({self.SIZE} bytes)")]

    async def test_a_malformed_read_never_sent_is_visible(self, debug: Log) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await Private.query("")(Scripted(None))
        ((level, message),) = debug.visible
        assert (level, message.split(" (")[0]) == (logging.WARNING, "Query of graph g refused: [INVALID_ARGUMENT]")

    @pytest.mark.wire
    @pytest.mark.parametrize("remote", [False, True], ids=["local", "grpc"])
    @pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
    @pytest.mark.parametrize(
        ("error", "code"),
        [
            (OSError(Private.WORD), "OSError"),
            (GraphTransportError("UNAVAILABLE", Private.WORD), "UNAVAILABLE"),
            (GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, Private.WORD), "QUERY_TIMEOUT"),
            (GraphServiceError.of(graph_enums_pb2.PATCH_TOO_LARGE, Private.WORD), "PATCH_TOO_LARGE"),
        ],
        ids=lambda v: v if isinstance(v, str) else "",
    )
    async def test_an_import_whose_source_breaks_blames_the_source(
        self, seeded: DefaultGraph, debug: Log, remote: bool, asynchronous: bool, error: Exception, code: str
    ) -> None:
        def chunks() -> Iterator[bytes]:
            yield b"x" * 10
            raise error

        async def achunks() -> AsyncIterator[bytes]:
            for chunk in chunks():
                yield chunk

        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE)
        async with LiveGraph.served(Silent.engine()) as client:
            # gRPC cancels a call whose request iterator raises, and the caller gets that.
            with pytest.raises(asyncio.CancelledError if remote else type(error)):
                await (client if remote else seeded).import_graph(header, achunks() if asynchronous else chunks())
        assert debug.visible == [
            (logging.WARNING, f"Import of graph g not completed: [source failed: {code}] (10 bytes)")
        ]
        assert Private.WORD not in debug.text

    @pytest.mark.wire
    @pytest.mark.parametrize("dry_run", [False, True], ids=["write", "dry run"])
    @pytest.mark.parametrize("remote", [False, True], ids=["local", "grpc"])
    async def test_a_load_fed_by_the_export_of_an_absent_graph_blames_the_source(
        self, seeded: DefaultGraph, debug: Log, remote: bool, dry_run: bool
    ) -> None:
        async def exported() -> AsyncIterator[bytes]:
            async with KnowledgeGraph(seeded).personal("absent").export(format=RdfFormat.TURTLE) as chunks:
                async for chunk in chunks:
                    yield chunk

        async with LiveGraph.served(Silent.engine()) as client:
            target = KnowledgeGraph(client if remote else seeded).personal("g")
            with pytest.raises(asyncio.CancelledError if remote else GraphNotFoundError):
                await target.load(exported(), format=RdfFormat.TURTLE, dry_run=dry_run)
        assert debug.visible == [
            (logging.WARNING, "Import of graph g not completed: [source failed: GRAPH_NOT_FOUND] (0 bytes)")
        ]

    async def test_a_document_over_the_limit_is_refused_not_a_broken_source(self, debug: Log) -> None:
        small = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_import_bytes=9))
        with pytest.raises(GraphServiceError, match="PATCH_TOO_LARGE"):
            await Private.imported("x" * 10)(small)
        assert debug.visible == [(logging.WARNING, "Import of graph g refused: [PATCH_TOO_LARGE] (10 bytes)")]

    @pytest.mark.wire
    async def test_an_import_its_caller_cancels_is_not_a_broken_source(self, debug: Log) -> None:
        reading = asyncio.Event()

        async def source() -> AsyncIterator[bytes]:
            yield b"x" * 10
            reading.set()
            await asyncio.Event().wait()

        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE)
        async with LiveGraph.served(Silent.engine()) as client:
            task = asyncio.create_task(client.import_graph(header, source()))
            await reading.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert debug.visible == []

    async def test_a_write_never_sent(self, debug: Log) -> None:
        graph = Scripted(None)
        graph.max_request_bytes = self.SIZE - 1
        with pytest.raises(GraphServiceError):
            await graph.apply_patch(self.PATCH)
        assert debug.visible == [
            (logging.WARNING, f"ApplyPatch of graph g refused: [REQUEST_TOO_LARGE] ({self.SIZE} bytes)")
        ]

    async def test_an_import_tells_the_bytes_it_sent(self, debug: Log) -> None:
        with pytest.raises(GraphTransportError):
            await Private.imported("x" * 1000)(Scripted(Outcomes.status()))
        assert debug.visible == [(logging.WARNING, "Import of graph g not confirmed: [UNAVAILABLE] (1000 bytes)")]

    @pytest.mark.parametrize(
        ("outcome", "level", "line"),
        [
            (Outcomes.status(), logging.DEBUG, "not completed: [UNAVAILABLE]"),
            (Outcomes.status(grpc.StatusCode.INVALID_ARGUMENT), logging.DEBUG, "refused: [INVALID_ARGUMENT]"),
            (Outcomes.status(grpc.StatusCode.RESOURCE_EXHAUSTED), logging.DEBUG, "not completed: [RESOURCE_EXHAUSTED]"),
            (PermissionDeniedError(Outcomes.SAID), logging.DEBUG, "refused: [PERMISSION_DENIED]"),
            (Outcomes.circuit_open(), logging.WARNING, "not sent: [UNAVAILABLE CIRCUIT_OPEN]"),
            (
                graph_dto_pb2.GetGraphResponse(error=Outcomes.error(graph_enums_pb2.GRAPH_NOT_FOUND)),
                logging.DEBUG,
                "refused: [GRAPH_NOT_FOUND]",
            ),
            (
                graph_dto_pb2.GetGraphResponse(error=Outcomes.error(graph_enums_pb2.ROLE_DENIED)),
                logging.WARNING,
                "refused: [ROLE_DENIED]",
            ),
            (graph_dto_pb2.GetGraphResponse(), logging.WARNING, "not completed: [INTERNAL]"),
        ],
        ids=[
            "told by the wrapper",
            "invalid",
            "exhausted",
            "permission",
            "circuit open",
            "not found",
            "refused",
            "malformed",
        ],
    )
    async def test_a_read_is_visible_when_nothing_else_tells_it(
        self, debug: Log, outcome: Any, level: int, line: str
    ) -> None:
        request = graph_dto_pb2.GetGraphRequest(ref=Build.ref())
        graph = Scripted(outcome)
        debug.records.clear()
        with pytest.raises(KnowledgeGraphError):
            await graph.get_graph(request)
        assert debug.lines == [(level, f"GetGraph of graph g {line} ({request.ByteSize()} bytes)")]
        assert Private.WORD not in debug.text

    async def test_a_cut_stream(self, debug: Log) -> None:
        with pytest.raises(GraphTransportError):
            await Private.query("SELECT * WHERE { ?s ?p ?o }")(Scripted([]))
        ((level, message),) = debug.visible
        assert (level, message.split(" (")[0]) == (logging.WARNING, "Query of graph g not completed: [INTERNAL]")

    async def test_a_dry_run_loses_nothing(self, debug: Log) -> None:
        dry = Build.patch("g", graph_enums_pb2.USERS, ("a", "p", "b"), dry_run=True)
        with pytest.raises(GraphTransportError):
            await Scripted(Outcomes.status()).apply_patch(dry)
        assert debug.visible == []
        assert debug.lines[-1][1].startswith("ApplyPatch of graph g not completed: [UNAVAILABLE] (")


class TestCallName:
    """A line stays short, and an id that breaks the proto rule is any text: it is left out."""

    def test_ten_graphs_are_named(self) -> None:
        items = [graph_dto_pb2.BatchItem(ref=Build.ref(f"g{i}")) for i in range(12)]
        assert GraphStrategy._call_of(graph_dto_pb2.ApplyBatchRequest(items=items)) == (
            "ApplyBatch of graph g0, g1, g2, g3, g4, g5, g6, g7, g8, g9 and 2 more"
        )

    @pytest.mark.parametrize("graph_id", ["", "a/b", "a\nb", "x" * 256])
    async def test_an_id_the_proto_refuses_is_left_out(self, debug: Log, graph_id: str) -> None:
        with pytest.raises(GraphInvalidRequestError):
            await Build.create(make(EmbeddedGraphDb()), graph_id)
        ((level, message),) = debug.visible
        assert (level, message.split(" (")[0]) == (logging.WARNING, "CreateGraph refused: [INVALID_ARGUMENT]")

    def test_an_ontology_is_named_by_its_digest_only(self) -> None:
        sha = "a" * 64
        assert GraphStrategy._call_of(graph_dto_pb2.PinOntologyRequest(expected_sha256=sha)) == (
            f"PinOntology of ontology {sha}"
        )
        assert GraphStrategy._call_of(graph_dto_pb2.PinOntologyRequest(expected_sha256=Private.WORD)) == "PinOntology"

    @pytest.mark.parametrize(
        ("request_", "name"),
        [
            (graph_dto_pb2.ListGatesRequest(graph=Build.ref()), "ListGates of graph g"),
            (graph_dto_pb2.ListGatesRequest(), "ListGates"),
            (graph_dto_pb2.GetOntologyRequest(sha256="a" * 64), "GetOntology of ontology " + "a" * 64),
            (graph_dto_pb2.GetQuerySetRequest(query_set_sha256="a" * 64), "GetQuerySet of query set " + "a" * 64),
            (
                graph_dto_pb2.RunNamedQueryRequest(query_set_sha256="a" * 64, graphs=Build.named("g")),
                "RunNamedQuery of query set " + "a" * 64 + " on graph g",
            ),
            (graph_dto_pb2.GetOntologyRequest(sha256=Private.WORD), "GetOntology"),
        ],
        ids=["gates of a graph", "gates", "ontology", "query set", "named query", "not a digest"],
    )
    def test_what_a_read_is_about(self, request_: Any, name: str) -> None:
        assert GraphStrategy._call_of(request_) == name


@pytest.mark.regression
class TestALoggedErrorIsReleased:
    """An error kept in a local of a frame its traceback holds is a cycle: the document lives until the cyclic GC."""

    @pytest.fixture(autouse=True)
    def _no_gc(self) -> Iterator[None]:
        gc.collect()
        gc.disable()
        yield
        gc.enable()

    @staticmethod
    async def dropped(call: Awaitable[Any], error: type[BaseException]) -> weakref.ref[BaseException]:
        """Await a call that raises ``error``, then keep only a weak reference to what it raised."""
        try:
            await call
        except error as e:
            return weakref.ref(e)
        pytest.fail("nothing was raised")

    async def test_the_source_of_an_import_over_the_limit_is_closed(self) -> None:
        closed = []

        async def source() -> AsyncIterator[bytes]:
            try:
                while True:
                    yield b"x" * 10
            finally:
                closed.append(True)

        small = make(EmbeddedGraphDb(), limits=graph_messages_pb2.GraphLimits(max_import_bytes=15))
        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE)
        raised = await self.dropped(small.import_graph(header, source()), GraphServiceError)
        for _ in range(5):  # the loop closes a dropped generator in a task of its own
            await asyncio.sleep(0)
        assert (raised(), closed) == (None, [True])

    @pytest.mark.parametrize("field", [{"file_id": "files:f1"}, {"compression": graph_enums_pb2.ZSTD}], ids=str)
    async def test_an_unsupported_import(self, field: dict[str, Any]) -> None:
        header = graph_dto_pb2.ImportHeader(
            ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE, **field
        )
        graph = make(EmbeddedGraphDb())
        assert (await self.dropped(graph.import_graph(header, [b"x"]), GraphUnsupportedError))() is None

    async def test_a_query_past_its_deadline(self, db: EmbeddedGraphDb, seeded: DefaultGraph) -> None:
        with db.lock:
            raised = await self.dropped(Private.query("ASK {}", timeout_ms=100)(seeded), GraphServiceError)
        assert raised() is None

    @pytest.mark.wire
    async def test_the_error_of_a_source_over_grpc(self) -> None:
        errors: list[weakref.ref[BaseException]] = []

        async def source() -> AsyncIterator[bytes]:
            yield b"x"
            error = GraphInvalidRequestError(Private.WORD)
            errors.append(weakref.ref(error))
            try:
                raise error
            finally:
                del error

        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE)
        async with LiveGraph.served(Silent.engine()) as client:
            await self.dropped(client.import_graph(header, source()), asyncio.CancelledError)
        assert [e() for e in errors] == [None]

    async def test_the_error_of_a_source_raised_after_the_call_has_ended(self) -> None:
        errors: list[weakref.ref[BaseException]] = []

        class Ended(Scripted):
            """A call that ends before its source does: the request iterator is still being read."""

            async def exec_grpc_client_stream(self, _: str, __: Any, requests: AsyncIterator[Any], **___: Any) -> Any:
                """Read the header and a chunk, start the next read, then fail the call."""
                await anext(requests)
                await anext(requests)
                self.late = asyncio.ensure_future(anext(requests))
                await asyncio.sleep(0)
                return await self.exec_grpc_query()

        ended = asyncio.Event()

        async def source() -> AsyncIterator[bytes]:
            yield b"x"
            await ended.wait()
            error = GraphInvalidRequestError(Private.WORD)
            errors.append(weakref.ref(error))
            try:
                raise error
            finally:
                del error

        header = graph_dto_pb2.ImportHeader(ref=Build.ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE)
        graph = Ended(Outcomes.status())
        await self.dropped(graph.import_graph(header, source()), GraphTransportError)
        ended.set()
        await asyncio.wait([graph.late])  # not awaited: the frame of an awaiting call would hold the task
        assert isinstance(graph.late.exception(), GraphInvalidRequestError)
        del graph.late
        await asyncio.sleep(0)
        assert [e() for e in errors] == [None]
