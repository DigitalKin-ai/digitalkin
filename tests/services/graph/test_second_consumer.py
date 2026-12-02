"""T-N3-1: the graph toolkit and a second module read and write one organization graph through ``context.graph``.

Both consumers run on one shared engine (``DefaultGraph`` on a shared ``EmbeddedGraphDb``), directly and through a
``GraphServicer`` wire. On the wire each consumer runs under its own ``x-task-id``, the identity the service bills.
"""

import json
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from types import SimpleNamespace
from typing import Any

import grpc
import grpc.aio
import pytest
import pytest_asyncio
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from tests.services.graph.second_consumer import NoteInputPayload, NoteOutput, NoteSetup, NoteTrigger

from digitalkin.community.agno.toolkits.graph import GraphTools, TripleIn
from digitalkin.community.agno.toolkits.graph.refusal import Refusal
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphStrategy, GrpcGraph, VersionConflictError
from digitalkin.services.graph.client import KnowledgeGraph
from digitalkin.services.graph.testing import GraphServicer

pytestmark = [
    pytest.mark.service_knowledge_graph,
    pytest.mark.comp_services,
    pytest.mark.integration,
    pytest.mark.timeout(60),
]


class Billing(grpc.aio.ServerInterceptor):
    """Records the ``x-task-id`` of every call the server receives: one billing line per task."""

    def __init__(self) -> None:
        """Start with no call."""
        self.tasks: Counter[str] = Counter()

    async def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Awaitable[grpc.RpcMethodHandler]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> grpc.RpcMethodHandler:
        """Count the call under its task id, then serve it.

        Args:
            continuation: The next handler.
            handler_call_details: The call, with its invocation metadata.

        Returns:
            The handler of the call.
        """
        self.tasks[dict(handler_call_details.invocation_metadata or ()).get("x-task-id", "")] += 1
        return await continuation(handler_call_details)


class Consumers:
    """The two consumers of one graph service, each with its own billing identity."""

    def __init__(self, strategy: GraphStrategy, billing: Billing | None) -> None:
        """Build both consumers over one strategy.

        Args:
            strategy: ``context.graph`` of both consumers.
            billing: The server-side recorder (``None`` without a wire).
        """
        self.billing = billing
        self.notes_ctx = SimpleNamespace(
            graph=KnowledgeGraph(strategy),
            callbacks=SimpleNamespace(send_message=self.sent),
        )
        self.sent_outputs: list[NoteOutput] = []
        self.kit = GraphTools(strategy, base_iri="kin://notes/")

    async def sent(self, output: NoteOutput) -> None:
        """Collect what the module streams.

        Args:
            output: The module output.
        """
        self.sent_outputs.append(output)

    async def note(self, **fields: Any) -> list[str]:
        """Run the notes module once, as the task ``tasks:notes``.

        Args:
            **fields: The ``NoteInputPayload`` fields.

        Returns:
            The notes the module sent back.
        """
        token = RequestContext.bind(task_id="tasks:notes")
        try:
            await NoteTrigger(self.notes_ctx).handle(NoteInputPayload(**fields), NoteSetup(), self.notes_ctx)
        finally:
            RequestContext.reset(token)
        return self.sent_outputs[-1].root.notes

    async def tool(self, call: Awaitable[str]) -> dict[str, Any]:
        """Await one toolkit call as the task ``tasks:toolkit``.

        Args:
            call: The toolkit coroutine.

        Returns:
            Its envelope.
        """
        token = RequestContext.bind(task_id="tasks:toolkit")
        try:
            return json.loads(await call)
        finally:
            RequestContext.reset(token)


class Wire:
    """A ``GrpcGraph`` over an in-process ``GraphServicer`` serving one strategy."""

    def __init__(self) -> None:
        """Start with no server."""
        self.server: grpc.aio.Server | None = None
        self.client: GrpcGraph | None = None

    async def open(self, strategy: GraphStrategy, billing: Billing) -> GrpcGraph:
        """Serve a strategy and connect to it.

        Args:
            strategy: What the server runs.
            billing: The recorder, first in the server chain.

        Returns:
            The client.
        """
        self.server, port = await GraphServicer.start(strategy, billing)
        self.client = GrpcGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE),
            timeout=10,
            stream_timeout=10,
        )
        return self.client

    async def close(self) -> None:
        """Close the client and the server and reset the shared circuit breakers."""
        if self.client is not None:
            await self.client.close()
        if self.server is not None:
            await self.server.stop(None)
        await GrpcClientWrapper.close_all_cached_channels()
        CircuitBreaker.clear_all()


@pytest_asyncio.fixture(params=["default", "grpc"])
async def consumers(request: pytest.FixtureRequest) -> AsyncIterator[Consumers]:
    """Both consumers on one org graph engine, direct (``default``) or through the service (``grpc``).

    Yields:
        The consumers.
    """
    engine = DefaultGraph(
        "missions:m1",
        "setups:s1",
        "setup_versions:sv-0000000001",
        user_id="users:alice",
        organization_id="organizations:acme-00000000",
        org_role=common_enums_pb2.ORG_MEMBER,
        db=EmbeddedGraphDb(),
    )
    if request.param == "default":
        yield Consumers(engine, None)
        return
    wire, billing = Wire(), Billing()
    try:
        yield Consumers(await wire.open(engine, billing), billing)
    finally:
        await wire.close()


class TestSecondConsumer:
    """One org graph, two consumers."""

    async def test_t_n3_1(self, consumers: Consumers) -> None:
        """Each consumer reads the other's writes, a stale write is refused alike, two billing lines."""
        assert await consumers.note(graph_id="shared", note_id="n1", text="from the module", expected_version=0) == [
            "n1: from the module"
        ]
        written = await consumers.tool(
            consumers.kit.edit(
                "shared",
                scope="organization",
                add_triples=[
                    TripleIn(subject="n2", predicate="text", object="from the toolkit", object_is_literal=True)
                ],
                expected_version=1,
            )
        )
        assert written["metadata"]["success"] is True, written
        assert await consumers.note(graph_id="shared") == ["n1: from the module", "n2: from the toolkit"]
        exported = await consumers.tool(consumers.kit.export_graph("shared", scope="organization", format="ntriples"))
        assert sorted(exported["output"]["text"].splitlines()) == [
            '<kin://notes/n1> <kin://notes/text> "from the module" .',
            '<kin://notes/n2> <kin://notes/text> "from the toolkit" .',
        ]

        with pytest.raises(VersionConflictError) as module_refusal:
            await consumers.note(graph_id="shared", note_id="n3", text="stale", expected_version=1)
        refused = await consumers.tool(
            consumers.kit.edit(
                "shared",
                scope="organization",
                add_triples=[TripleIn(subject="n3", predicate="text", object="stale", object_is_literal=True)],
                expected_version=1,
            )
        )
        family, message = Refusal.family(module_refusal.value)
        assert (family, message) == (
            "version_conflict",
            "The graph version is not the one expected; nothing was written.",
        )
        assert refused["metadata"]["success"] is False
        assert refused["error"] == message
        assert await consumers.note(graph_id="shared") == ["n1: from the module", "n2: from the toolkit"]
        if consumers.billing is not None:
            assert sorted(consumers.billing.tasks) == ["tasks:notes", "tasks:toolkit"]
            assert consumers.billing.tasks["tasks:notes"] == 5
