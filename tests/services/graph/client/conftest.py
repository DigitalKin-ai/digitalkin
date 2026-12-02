"""Client fixtures: a ``KnowledgeGraph`` per caller over ``DefaultGraph`` and over ``GrpcGraph`` (in-process server).

Every caller runs on a ``RecordingGraph``: a real ``DefaultGraph`` that records each request it receives before
running it, and counts the streams it opens and closes. Over gRPC it is the engine behind the server, so it records
what the peer received. A stream test can hold or fail a stream after its first frame (the outer boundary), never
the client method under test.
"""

import asyncio
import contextlib
import hashlib
import logging
from collections.abc import AsyncIterator, Generator, Iterable, Iterator
from typing import TYPE_CHECKING, Any, ClassVar

import protovalidate
import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_messages_pb2
from google.protobuf.message import Message

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.logger import logger as digitalkin_logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphStrategy, GrpcGraph, KnowledgeGraphError
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.client import IRI, KnowledgeGraph
from digitalkin.services.graph.testing import GraphServicer

if TYPE_CHECKING:
    import grpc.aio


class Ex:
    """Terms and documents of the example namespace."""

    NS: ClassVar[str] = "http://example.org/"
    XSD: ClassVar[str] = "http://www.w3.org/2001/XMLSchema#"
    TTL: ClassVar[bytes] = b'@prefix ex: <http://example.org/> .\nex:a ex:p "1" , "2" .\nex:b ex:p ex:a .\n'
    ONTOLOGY: ClassVar[bytes] = (
        b"<http://example.org/Thing> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
        b"<http://www.w3.org/2002/07/owl#Class> .\n"
        b"<http://example.org/knows> <http://www.w3.org/1999/02/22-rdf-syntax-ns#type> "
        b"<http://www.w3.org/2002/07/owl#ObjectProperty> .\n"
    )

    @classmethod
    def iri(cls, name: str) -> IRI:
        """Return an IRI of the example namespace.

        Args:
            name: The local name.

        Returns:
            The IRI.
        """
        return IRI(cls.NS + name)

    @staticmethod
    def sha(document: bytes, fmt: ox.RdfFormat = ox.RdfFormat.N_TRIPLES) -> str:
        """Return the canonical hash of a document, computed independently of the client.

        Args:
            document: The serialized triples.
            fmt: Their format.

        Returns:
            The canonical sha256.
        """
        return GraphCanonicalizer.digest({q.triple for q in ox.parse(document, format=fmt)})

    @staticmethod
    def digest(data: bytes) -> str:
        """Return the sha256 of bytes.

        Args:
            data: The bytes.

        Returns:
            The hex digest.
        """
        return hashlib.sha256(data).hexdigest()


class Logs:
    """Capture the digitalkin logger, which does not propagate."""

    @staticmethod
    @contextlib.contextmanager
    def capture(caplog: pytest.LogCaptureFixture) -> Generator[pytest.LogCaptureFixture, None, None]:
        """Route the digitalkin logger to ``caplog`` at INFO for the block.

        Args:
            caplog: The pytest fixture.

        Yields:
            The fixture.
        """
        digitalkin_logger.addHandler(caplog.handler)
        try:
            with caplog.at_level(logging.INFO, logger=digitalkin_logger.name):
                yield caplog
        finally:
            digitalkin_logger.removeHandler(caplog.handler)

    @staticmethod
    def validated(caplog: pytest.LogCaptureFixture, marker: str) -> list[str]:
        """The captured messages of one ``[VALIDATE <marker>]`` log.

        Args:
            caplog: The pytest fixture.
            marker: The validation id.

        Returns:
            The messages, in order.
        """
        return [r.getMessage() for r in caplog.records if r.getMessage().startswith(f"[VALIDATE {marker}]")]


class RecordingGraph(DefaultGraph):  # ruff: ignore[too-many-public-methods]  # one method per GraphService RPC
    """A real ``DefaultGraph`` that records every request, counts its streams and can hold or fail one.

    Attributes:
        requests: ``(rpc, request)`` in arrival order (the import header for ``import_graph``).
        opened: Streams opened.
        closed: Streams closed (exhausted, failed or closed by the consumer).
        hold_after: Hold a stream after this many frames until the consumer goes away.
        held: Set once a stream is held.
        fail: Raised by a stream after ``fail_after`` frames, marked ``partial`` as a strategy marks a failure
            that follows frames.
        fail_after: Frames yielded before ``fail``.
    """

    def __init__(self, *args: Any, **kw: Any) -> None:
        """Build the engine.

        Args:
            *args: ``DefaultGraph`` arguments.
            **kw: ``DefaultGraph`` keyword arguments.
        """
        super().__init__(*args, **kw)
        self.requests: list[tuple[str, Message]] = []
        self.opened = 0
        self.closed = 0
        self.hold_after: int | None = None
        self.held = asyncio.Event()
        self.fail: KnowledgeGraphError | None = None
        self.fail_after = 1
        self._changed = asyncio.Event()

    def sent(self, rpc: str) -> list[Any]:
        """Return the requests of one RPC, in arrival order.

        Args:
            rpc: The strategy method name.

        Returns:
            The requests.
        """
        return [request for name, request in self.requests if name == rpc]

    async def settled(self, closed: int) -> None:
        """Wait until ``closed`` streams were closed (a remote close reaches the engine after the client returns).

        Args:
            closed: The count to reach.
        """
        async with asyncio.timeout(5):
            while self.closed < closed:
                self._changed.clear()
                await self._changed.wait()

    async def _watch(self, frames: AsyncIterator[Any]) -> AsyncIterator[Any]:
        """Relay the frames of a stream, counting its opening and closing.

        Args:
            frames: The engine stream.

        Yields:
            The frames.

        Raises:
            KnowledgeGraphError: ``fail``, after ``fail_after`` frames.
        """
        self.opened += 1
        try:
            count = 0
            async for frame in frames:
                yield frame
                count += 1
                if count == self.hold_after:
                    self.held.set()
                    await asyncio.Event().wait()
                if self.fail is not None and count == self.fail_after:
                    self.fail.partial = True
                    raise self.fail
        finally:
            await frames.aclose()  # type: ignore[attr-defined]
            self.closed += 1
            self._changed.set()

    async def create_graph(self, request: graph_dto_pb2.CreateGraphRequest) -> graph_dto_pb2.CreateGraphResult:
        """Record, then run."""
        self.requests.append(("create_graph", request))
        return await super().create_graph(request)

    async def get_graph(self, request: graph_dto_pb2.GetGraphRequest) -> graph_dto_pb2.GraphDetails:
        """Record, then run."""
        self.requests.append(("get_graph", request))
        return await super().get_graph(request)

    async def list_graphs(self, request: graph_dto_pb2.ListGraphsRequest) -> graph_dto_pb2.GraphPage:
        """Record, then run."""
        self.requests.append(("list_graphs", request))
        return await super().list_graphs(request)

    async def drop_graph(self, request: graph_dto_pb2.DropGraphRequest) -> graph_dto_pb2.DropResult:
        """Record, then run."""
        self.requests.append(("drop_graph", request))
        return await super().drop_graph(request)

    async def apply_patch(self, request: graph_dto_pb2.ApplyPatchRequest) -> graph_messages_pb2.WriteResult:
        """Record, then run."""
        self.requests.append(("apply_patch", request))
        return await super().apply_patch(request)

    async def apply_batch(self, request: graph_dto_pb2.ApplyBatchRequest) -> graph_dto_pb2.BatchResult:
        """Record, then run."""
        self.requests.append(("apply_batch", request))
        return await super().apply_batch(request)

    async def validate(self, request: graph_dto_pb2.ValidateRequest) -> graph_dto_pb2.ValidationResult:
        """Record, then run."""
        self.requests.append(("validate", request))
        return await super().validate(request)

    async def import_graph(
        self, header: graph_dto_pb2.ImportHeader, chunks: AsyncIterator[bytes] | Iterable[bytes]
    ) -> graph_messages_pb2.WriteResult:
        """Record the header, then run."""
        self.requests.append(("import_graph", header))
        return await super().import_graph(header, chunks)

    async def snapshot(self, request: graph_dto_pb2.SnapshotRequest) -> graph_dto_pb2.SnapshotResult:
        """Record, then run."""
        self.requests.append(("snapshot", request))
        return await super().snapshot(request)

    async def list_versions(self, request: graph_dto_pb2.ListVersionsRequest) -> graph_dto_pb2.VersionPage:
        """Record, then run."""
        self.requests.append(("list_versions", request))
        return await super().list_versions(request)

    async def restore_version(self, request: graph_dto_pb2.RestoreVersionRequest) -> graph_messages_pb2.WriteResult:
        """Record, then run."""
        self.requests.append(("restore_version", request))
        return await super().restore_version(request)

    async def pin_ontology(self, request: graph_dto_pb2.PinOntologyRequest) -> graph_dto_pb2.PinOntologyResult:
        """Record, then run."""
        self.requests.append(("pin_ontology", request))
        return await super().pin_ontology(request)

    async def get_ontology(self, request: graph_dto_pb2.GetOntologyRequest) -> graph_dto_pb2.OntologyDocument:
        """Record, then run."""
        self.requests.append(("get_ontology", request))
        return await super().get_ontology(request)

    async def register_gates(self, request: graph_dto_pb2.RegisterGatesRequest) -> graph_dto_pb2.GateSet:
        """Record, then run."""
        self.requests.append(("register_gates", request))
        return await super().register_gates(request)

    async def list_gates(self, request: graph_dto_pb2.ListGatesRequest) -> graph_dto_pb2.GateSet:
        """Record, then run."""
        self.requests.append(("list_gates", request))
        return await super().list_gates(request)

    async def register_queries(self, request: graph_dto_pb2.RegisterQueriesRequest) -> graph_dto_pb2.QuerySet:
        """Record, then run."""
        self.requests.append(("register_queries", request))
        return await super().register_queries(request)

    async def get_query_set(self, request: graph_dto_pb2.GetQuerySetRequest) -> graph_dto_pb2.QuerySet:
        """Record, then run."""
        self.requests.append(("get_query_set", request))
        return await super().get_query_set(request)

    async def set_graph_rules(self, request: graph_dto_pb2.SetGraphRulesRequest) -> graph_messages_pb2.WriteResult:
        """Record, then run."""
        self.requests.append(("set_graph_rules", request))
        return await super().set_graph_rules(request)

    async def get_graph_acl(self, request: graph_dto_pb2.GetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Record, then run."""
        self.requests.append(("get_graph_acl", request))
        return await super().get_graph_acl(request)

    async def set_graph_acl(self, request: graph_dto_pb2.SetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Record, then run."""
        self.requests.append(("set_graph_acl", request))
        return await super().set_graph_acl(request)

    async def set_graph_responsible(
        self, request: graph_dto_pb2.SetGraphResponsibleRequest
    ) -> graph_messages_pb2.GraphAcl:
        """Record, then run."""
        self.requests.append(("set_graph_responsible", request))
        return await super().set_graph_responsible(request)

    async def list_acl_history(self, request: graph_dto_pb2.ListAclHistoryRequest) -> graph_dto_pb2.AclHistoryPage:
        """Record, then run."""
        self.requests.append(("list_acl_history", request))
        return await super().list_acl_history(request)

    def query(self, request: graph_dto_pb2.QueryRequest) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
        """Record, then run under watch."""
        self.requests.append(("query", request))
        return self._watch(super().query(request))

    def run_named_query(
        self, request: graph_dto_pb2.RunNamedQueryRequest
    ) -> AsyncIterator[graph_dto_pb2.RunNamedQueryResponse]:
        """Record, then run under watch."""
        self.requests.append(("run_named_query", request))
        return self._watch(super().run_named_query(request))

    def diff_versions(
        self, request: graph_dto_pb2.DiffVersionsRequest
    ) -> AsyncIterator[graph_dto_pb2.DiffVersionsResponse]:
        """Record, then run under watch."""
        self.requests.append(("diff_versions", request))
        return self._watch(super().diff_versions(request))

    def export_graph(self, request: graph_dto_pb2.ExportRequest) -> AsyncIterator[graph_dto_pb2.ExportResponse]:
        """Record, then run under watch."""
        self.requests.append(("export_graph", request))
        return self._watch(super().export_graph(request))


class ScriptedFrames:
    """Pages of proto-valid frames for a stream whose source is the test (the outer boundary of a stream).

    Each frame is checked against its ``buf.validate`` rules before it is handed out, as the real peer sends it;
    an exception in a page is raised at its place, as a call cut midway.

    Attributes:
        calls: ``(page_token, limit)`` of each page opened (``QueryStream``), ``(None, None)`` otherwise.
        closed: Pages closed (exhausted, failed or closed by the consumer).
    """

    def __init__(self, *pages: list[Message | BaseException]) -> None:
        """Script the pages, in the order they are opened.

        Args:
            *pages: The frames of each page.
        """
        self._pages = list(pages)
        self.calls: list[tuple[str | None, int | None]] = []
        self.closed = 0

    def open_page(self, token: str | None, limit: int | None) -> AsyncIterator[Any]:
        """Open the next page (``QueryStream`` source).

        Args:
            token: The continuation token sent.
            limit: The row limit sent.

        Returns:
            The frames of the page.
        """
        self.calls.append((token, limit))
        return self._frames(self._pages.pop(0))

    def open_call(self) -> AsyncIterator[Any]:
        """Open the next page (``DiffStream`` and ``ExportStream`` source).

        Returns:
            The frames of the page.
        """
        return self.open_page(None, None)

    async def _frames(self, frames: list[Message | BaseException]) -> AsyncIterator[Any]:
        """Hand out the frames of one page.

        Args:
            frames: The frames.

        Yields:
            The frames.

        Raises:
            BaseException: A scripted failure.
        """
        try:
            for frame in frames:
                if isinstance(frame, BaseException):
                    raise frame
                protovalidate.validate(frame)
                yield frame
        finally:
            self.closed += 1


class ClientHarness:
    """Callers of one in-memory database, each a ``KnowledgeGraph`` over the strategy kind under test.

    Attributes:
        kind: ``default`` (the engine itself) or ``grpc`` (a ``GrpcGraph`` of a server running the engine).
        db: The shared state.
        engines: The engine of each caller, by user name.
    """

    def __init__(self, kind: str) -> None:
        """Build an empty harness.

        Args:
            kind: The strategy kind.
        """
        self.kind = kind
        self.db = EmbeddedGraphDb()
        self.engines: dict[str, RecordingGraph] = {}
        self.servers: list[grpc.aio.Server] = []
        self.clients: list[GrpcGraph] = []

    async def wrap(self, engine: DefaultGraph) -> GraphStrategy:
        """Return the strategy under test for an engine: itself, or a client of a server running it.

        Args:
            engine: The engine of one caller.

        Returns:
            ``engine`` or a ``GrpcGraph``.
        """
        if self.kind == "default":
            return engine
        server, port = await GraphServicer.start(engine)
        self.servers.append(server)
        client = GrpcGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE),
            timeout=15,
            stream_timeout=15,
        )
        self.clients.append(client)
        return client

    async def client(
        self, user: str = "alice", org: str = "acme", role: int = common_enums_pb2.ORG_MEMBER, **kw: Any
    ) -> KnowledgeGraph:
        """Return a ``KnowledgeGraph`` acting as one caller of the shared database.

        Args:
            user: User name.
            org: Organization name.
            role: ``OrgRole`` of the caller.
            **kw: Other ``DefaultGraph`` arguments (``limits``).

        Returns:
            The client.
        """
        engine = RecordingGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id=f"users:{user}",
            organization_id=f"organizations:{org}-00000000",
            org_role=role,
            db=self.db,
            **kw,
        )
        self.engines[user] = engine
        return KnowledgeGraph(await self.wrap(engine))

    async def close(self) -> None:
        """Stop every client and server."""
        for client in self.clients:
            await client.close()
        for server in self.servers:
            await server.stop(None)
        await GrpcClientWrapper.close_all_cached_channels()
        CircuitBreaker.clear_all()


@pytest.fixture(params=["default", pytest.param("grpc", marks=pytest.mark.grpc)])
def kind(request: pytest.FixtureRequest) -> str:
    """The strategy kind under the client."""
    return str(request.param)


@pytest.fixture
async def harness(kind: str) -> AsyncIterator[ClientHarness]:
    """The callers of one database.

    Yields:
        The harness, closed afterwards.
    """
    CircuitBreaker.clear_all()
    h = ClientHarness(kind)
    yield h
    await h.close()


@pytest.fixture
async def kg(harness: ClientHarness) -> KnowledgeGraph:
    """Alice, member of acme."""
    return await harness.client("alice")


@pytest.fixture
def engine(kg: KnowledgeGraph, harness: ClientHarness) -> RecordingGraph:
    """The engine that executes alice's calls."""
    return harness.engines["alice"]


@pytest.fixture
async def kg_bob(harness: ClientHarness) -> KnowledgeGraph:
    """Bob, member of acme."""
    return await harness.client("bob")


@pytest.fixture
async def kg_admin(harness: ClientHarness) -> KnowledgeGraph:
    """Root, admin of acme."""
    return await harness.client("root", role=common_enums_pb2.ORG_ADMIN)


@pytest.fixture
async def kg_mallory(harness: ClientHarness) -> KnowledgeGraph:
    """Mallory, member of another organization."""
    return await harness.client("mallory", org="evil")
