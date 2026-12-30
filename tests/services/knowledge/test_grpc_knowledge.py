"""Tests for GrpcKnowledge, the client onto the Service Provider's ContextService.

What matters here is the request that reaches the wire and the citation that comes back:
the clamping the protocol expects, the enum and Struct mapping, and the way a failure is
reported. The search carries no identity by construction, which these tests pin too.
"""

import asyncio
import types
from typing import Any
from concurrent import futures

import grpc
import grpc_testing
import pytest
from google.protobuf import json_format
from agentic_mesh_protocol.context.v1 import (
    context_enums_pb2,
    context_service_pb2,
    context_service_pb2_grpc,
)

from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.knowledge import Modality
from digitalkin.models.settings.utils.channel import ControlFlow, SecurityMode
from digitalkin.models.settings.knowledge import get_knowledge_settings
from digitalkin.services.knowledge.exceptions import ConnectionToolError, KnowledgeServiceError
from digitalkin.services.knowledge.grpc_knowledge import GrpcKnowledge
from tests.fixtures.grpc_fixtures import AsyncStubWrapper, FakeContext
from tests.services.knowledge.mock_context_servicer import (
    MockContextServicer,
    call_error_response,
    output_response,
    tools_error_response,
    toolset_response,
)

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(20)]

MISSION_ID = "missions:test_mission"
SETUP_ID = "setups:test_setup"
SETUP_VERSION_ID = "setup_versions:test_version"
_METHODS = context_service_pb2.DESCRIPTOR.services_by_name["ContextService"].methods_by_name
SEARCH = _METHODS["SearchDocuments"]
GET_TOOLS = _METHODS["GetConnectionTools"]
CALL_TOOL = _METHODS["CallConnectionTool"]


@pytest.fixture
def thread_pool():
    """Create a thread pool and ensure cleanup.

    Returns:
        ThreadPoolExecutor instance.
    """
    pool = futures.ThreadPoolExecutor(max_workers=1)
    yield pool
    pool.shutdown(wait=True, cancel_futures=True)


@pytest.fixture
def test_channel() -> grpc_testing.Channel:
    """Create a test gRPC channel.

    Returns:
        A testing channel intercepting ContextService calls.
    """
    return grpc_testing.channel(
        service_descriptors=[context_service_pb2.DESCRIPTOR.services_by_name["ContextService"]],
        time=grpc_testing.strict_real_time(),
    )


@pytest.fixture
def mock_servicer() -> MockContextServicer:
    """Create a mock ContextService servicer.

    Returns:
        Mock servicer instance.
    """
    return MockContextServicer()


@pytest.fixture
def dummy_client_config() -> ClientConfig:
    """Create a dummy ClientConfig.

    Returns:
        ClientConfig with test values.
    """
    return ClientConfig(
        host="localhost",
        port=50053,
        mode=ControlFlow.ASYNC,
        security=SecurityMode.INSECURE,
        credentials=None,
    )


@pytest.fixture
def client(test_channel: grpc_testing.Channel, dummy_client_config: ClientConfig) -> GrpcKnowledge:
    """Create a GrpcKnowledge client wired onto the test channel.

    Args:
        test_channel: Test gRPC channel.
        dummy_client_config: Dummy client configuration.

    Returns:
        GrpcKnowledge configured for testing.
    """
    knowledge = GrpcKnowledge(MISSION_ID, SETUP_ID, SETUP_VERSION_ID, dummy_client_config)
    knowledge.stub = AsyncStubWrapper(context_service_pb2_grpc.ContextServiceStub(test_channel))

    async def _test_exec_grpc_query(self, query_endpoint, request, timeout=None, metadata=None, retry=True):
        response = getattr(self.stub, query_endpoint)(request)
        return await response if asyncio.iscoroutine(response) else response

    knowledge.exec_grpc_query = types.MethodType(_test_exec_grpc_query, knowledge)
    return knowledge


def _answer(
    client: GrpcKnowledge,
    test_channel: grpc_testing.Channel,
    mock_servicer: MockContextServicer,
    thread_pool: futures.ThreadPoolExecutor,
    **kwargs,
):
    """Run one search against the mock servicer.

    Args:
        client: The knowledge client under test.
        test_channel: The intercepting channel.
        mock_servicer: The servicer answering the call.
        thread_pool: Pool the client call runs in.
        kwargs: Arguments forwarded to ``search``.

    Returns:
        The citations the client produced, and the request that reached the wire.
    """
    future = thread_pool.submit(asyncio.run, client.search(**kwargs))
    _, request, rpc = test_channel.take_unary_unary(SEARCH)
    try:
        response = mock_servicer.SearchDocuments(request, FakeContext())
        rpc.send_initial_metadata(())
        rpc.terminate(response, (), grpc.StatusCode.OK, "")
    except BaseException:
        # The client thread is blocked on this RPC, and the pool fixture shuts down with
        # `wait=True`: leaving the call unterminated turns any failure here into a hang that
        # only the CI job timeout ends, 30 minutes later.
        rpc.terminate(None, (), grpc.StatusCode.INTERNAL, "the test failed before answering")
        raise
    return future.result(timeout=2.0), request


class TestSearch:
    @pytest.mark.grpc
    @pytest.mark.integration
    def test_a_citation_is_mapped_whole(
        self,
        client: GrpcKnowledge,
        test_channel: grpc_testing.Channel,
        mock_servicer: MockContextServicer,
        thread_pool: futures.ThreadPoolExecutor,
    ) -> None:
        mock_servicer.add_document(
            document_id="doc_pricing",
            title="Apollo pricing",
            snippet="Apollo moved to a per-seat model.",
            score=0.032,
            source="google_drive",
            source_url="https://docs.google.com/document/d/pricing",
            modality=context_enums_pb2.PAGE,
            locator={"index": 1.0, "heading_path": ["Pricing"]},
            metadata={"revision": 4.0},
        )

        citations, _ = _answer(client, test_channel, mock_servicer, thread_pool, query="apollo pricing")

        assert len(citations) == 1
        citation = citations[0]
        assert citation.document_id == "doc_pricing"
        assert citation.title == "Apollo pricing"
        assert citation.snippet == "Apollo moved to a per-seat model."
        assert citation.score == pytest.approx(0.032)
        assert citation.source == "google_drive"
        assert citation.source_url == "https://docs.google.com/document/d/pricing"
        assert citation.modality is Modality.PAGE
        assert citation.heading_path == ["Pricing"]
        assert citation.metadata == {"revision": 4.0}

    @pytest.mark.grpc
    @pytest.mark.integration
    def test_the_request_carries_no_identity(
        self,
        client: GrpcKnowledge,
        test_channel: grpc_testing.Channel,
        mock_servicer: MockContextServicer,
        thread_pool: futures.ThreadPoolExecutor,
    ) -> None:
        _, request = _answer(client, test_channel, mock_servicer, thread_pool, query="apollo")

        # The mission travels as ambient metadata; a field here would let a module choose
        # whose documents it searches.
        assert {field.name for field in request.DESCRIPTOR.fields} == {"query", "sources", "limit"}

    @pytest.mark.grpc
    @pytest.mark.integration
    def test_sources_and_limit_reach_the_wire(
        self,
        client: GrpcKnowledge,
        test_channel: grpc_testing.Channel,
        mock_servicer: MockContextServicer,
        thread_pool: futures.ThreadPoolExecutor,
    ) -> None:
        _, request = _answer(
            client,
            test_channel,
            mock_servicer,
            thread_pool,
            query="  apollo pricing  ",
            sources=["google_drive", "notion"],
            limit=3,
        )

        assert request.query == "apollo pricing"
        assert list(request.sources) == ["google_drive", "notion"]
        assert request.limit == 3

    @pytest.mark.grpc
    @pytest.mark.integration
    def test_a_limit_over_the_protocol_bound_is_clamped_before_sending(
        self,
        client: GrpcKnowledge,
        test_channel: grpc_testing.Channel,
        mock_servicer: MockContextServicer,
        thread_pool: futures.ThreadPoolExecutor,
    ) -> None:
        _, request = _answer(client, test_channel, mock_servicer, thread_pool, query="apollo", limit=500)

        # protovalidate would reject 500 with INVALID_ARGUMENT; clamping spends no round-trip.
        assert request.limit == 50

    @pytest.mark.grpc
    @pytest.mark.integration
    def test_nothing_found_is_an_empty_list_not_an_error(
        self,
        client: GrpcKnowledge,
        test_channel: grpc_testing.Channel,
        mock_servicer: MockContextServicer,
        thread_pool: futures.ThreadPoolExecutor,
    ) -> None:
        citations, _ = _answer(client, test_channel, mock_servicer, thread_pool, query="nothing here")

        assert citations == []

    @pytest.mark.grpc
    @pytest.mark.integration
    def test_an_unknown_modality_maps_to_unspecified(
        self,
        client: GrpcKnowledge,
        test_channel: grpc_testing.Channel,
        mock_servicer: MockContextServicer,
        thread_pool: futures.ThreadPoolExecutor,
    ) -> None:
        mock_servicer.add_document(document_id="doc_1", modality=context_enums_pb2.MODALITY_UNSPECIFIED)

        citations, _ = _answer(client, test_channel, mock_servicer, thread_pool, query="apollo")

        assert citations[0].modality is Modality.UNSPECIFIED


class TestWhatItRefuses:
    @pytest.mark.unit
    async def test_an_empty_query_never_reaches_the_server(self, client: GrpcKnowledge) -> None:
        # A permanent condition: raised as-is, not wrapped as a (retryable) service error.
        with pytest.raises(ValueError, match="query must not be empty"):
            await client.search("  ")

    @pytest.mark.grpc
    @pytest.mark.integration
    def test_a_server_failure_becomes_a_knowledge_error(
        self,
        client: GrpcKnowledge,
        test_channel: grpc_testing.Channel,
        thread_pool: futures.ThreadPoolExecutor,
    ) -> None:
        future = thread_pool.submit(asyncio.run, client.search("apollo"))

        _, _, rpc = test_channel.take_unary_unary(SEARCH)
        rpc.send_initial_metadata(())
        rpc.terminate(None, (), grpc.StatusCode.INTERNAL, "index unreachable")

        with pytest.raises(KnowledgeServiceError):
            future.result(timeout=2.0)


def _rpc(test_channel, thread_pool, method, coroutine, respond):
    """Run one client coroutine against a single answer from the test.

    Args:
        test_channel: The intercepting channel.
        thread_pool: Pool the client call runs in.
        method: The method descriptor the client must call.
        coroutine: The client call.
        respond: Builds the response from the request that reached the wire.

    Returns:
        What the client returned, and the request that reached the wire.
    """
    future = thread_pool.submit(asyncio.run, coroutine)
    _, request, rpc = test_channel.take_unary_unary(method)
    try:
        response = respond(request)
        rpc.send_initial_metadata(())
        rpc.terminate(response, (), grpc.StatusCode.OK, "")
    except BaseException:
        rpc.terminate(None, (), grpc.StatusCode.INTERNAL, "the test failed before answering")
        raise
    return future.result(timeout=2.0), request


@pytest.mark.grpc
@pytest.mark.integration
class TestConnectionTools:
    def test_get_returns_the_toolset_with_its_schemas(self, client, test_channel, thread_pool) -> None:
        schema = {"type": "object", "properties": {"team": {"type": "string"}}}
        toolset, request = _rpc(
            test_channel,
            thread_pool,
            GET_TOOLS,
            client.get_connection_tools("conn_1"),
            lambda _: toolset_response("conn_1", [("list_issues", schema), ("get_issue", {"type": "object"})]),
        )

        assert request.connection_id == "conn_1"
        assert toolset.connection_id == "conn_1"
        assert toolset.provider == "linear_mcp"
        assert toolset.title == "Linear"
        assert toolset.instructions == "Use team keys."
        assert [tool.name for tool in toolset.tools] == ["list_issues", "get_issue"]
        assert toolset.tools[0].input_schema == schema
        assert toolset.tools[0].title == "List_Issues"
        assert toolset.tools[0].description == "list_issues tool"

    def test_whole_numbers_in_a_schema_come_back_as_integers(self, client, test_channel, thread_pool) -> None:
        # A Struct holds every number as a double; a schema sent as 255.0 / 10.0 is refused by some model APIs.
        schema = {"type": "object", "properties": {"title": {"type": "string", "maxLength": 255, "minLength": 1}}}
        toolset, _ = _rpc(
            test_channel,
            thread_pool,
            GET_TOOLS,
            client.get_connection_tools("conn_1"),
            lambda _: toolset_response("conn_1", [("create_issue", schema)]),
        )

        bound = toolset.tools[0].input_schema["properties"]["title"]["maxLength"]
        assert bound == 255
        assert type(bound) is int

    def test_the_get_request_carries_no_identity(self, client, test_channel, thread_pool) -> None:
        _, request = _rpc(
            test_channel,
            thread_pool,
            GET_TOOLS,
            client.get_connection_tools("conn_1"),
            lambda _: toolset_response("conn_1", []),
        )

        assert {field.name for field in request.DESCRIPTOR.fields} == {"connection_id"}

    def test_a_refused_toolset_raises_with_its_code(self, client, test_channel, thread_pool) -> None:
        with pytest.raises(ConnectionToolError) as refused:
            _rpc(
                test_channel,
                thread_pool,
                GET_TOOLS,
                client.get_connection_tools("conn_1"),
                lambda _: tools_error_response("conn_1", "CONNECTION_DISABLED"),
            )

        assert refused.value.code == "CONNECTION_DISABLED"
        assert "CONNECTION_DISABLED message" in str(refused.value)

    def test_a_call_sends_its_arguments_as_a_struct(self, client, test_channel, thread_pool) -> None:
        arguments = {"team": "ENG", "limit": 5, "labels": ["bug"], "filter": {"open": True}}
        output, request = _rpc(
            test_channel,
            thread_pool,
            CALL_TOOL,
            client.call_connection_tool("conn_1", "list_issues", arguments),
            lambda _: output_response("list_issues", "3 issues", structured={"count": 3.0}, truncated=True),
        )

        assert request.connection_id == "conn_1"
        assert request.tool_name == "list_issues"
        assert json_format.MessageToDict(request.arguments) == {
            "team": "ENG",
            "limit": 5.0,
            "labels": ["bug"],
            "filter": {"open": True},
        }
        assert output.is_error is False
        assert output.text == "3 issues"
        # The text repeats it: decoding it would only cost time.
        assert output.structured_content is None
        assert output.truncated is True

    @pytest.mark.parametrize("rows", [1, 20_000], ids=["inline", "off-the-loop"])
    def test_a_structured_result_stands_in_for_an_empty_text(self, client, test_channel, thread_pool, rows) -> None:
        output, _ = _rpc(
            test_channel,
            thread_pool,
            CALL_TOOL,
            client.call_connection_tool("conn_1", "list_issues", {}),
            lambda _: output_response("list_issues", "", structured={"count": 3.0, "rows": [1.0] * rows}),
        )

        assert output.structured_content == {"count": 3, "rows": [1] * rows}
        assert type(output.structured_content["count"]) is int

    def test_an_output_without_structured_content_reads_none(self, client, test_channel, thread_pool) -> None:
        output, _ = _rpc(
            test_channel,
            thread_pool,
            CALL_TOOL,
            client.call_connection_tool("conn_1", "list_issues", {}),
            lambda _: output_response("list_issues", "done"),
        )

        assert output.structured_content is None

    def test_a_tool_error_is_returned_not_raised(self, client, test_channel, thread_pool) -> None:
        # The tool ran and said no: the agent reads it and may retry differently.
        output, _ = _rpc(
            test_channel,
            thread_pool,
            CALL_TOOL,
            client.call_connection_tool("conn_1", "get_issue", {"id": "X"}),
            lambda _: output_response("get_issue", "Issue X not found", is_error=True),
        )

        assert output.is_error is True
        assert output.text == "Issue X not found"

    def test_a_refused_call_raises_with_its_code(self, client, test_channel, thread_pool) -> None:
        with pytest.raises(ConnectionToolError) as refused:
            _rpc(
                test_channel,
                thread_pool,
                CALL_TOOL,
                client.call_connection_tool("conn_1", "list_issues", {}),
                lambda _: call_error_response("list_issues", "PROVIDER_UNAVAILABLE"),
            )

        assert refused.value.code == "PROVIDER_UNAVAILABLE"

    def test_a_server_failure_is_a_knowledge_error_without_a_code(self, client, test_channel, thread_pool) -> None:
        future = thread_pool.submit(asyncio.run, client.call_connection_tool("conn_1", "list_issues", {}))
        _, _, rpc = test_channel.take_unary_unary(CALL_TOOL)
        rpc.send_initial_metadata(())
        rpc.terminate(None, (), grpc.StatusCode.INTERNAL, "boom")

        with pytest.raises(KnowledgeServiceError) as failed:
            future.result(timeout=2.0)
        assert not isinstance(failed.value, ConnectionToolError)


@pytest.mark.unit
class TestConnectionToolDeadlines:
    @pytest.fixture
    def recorded(self, client):
        calls: list[tuple[str, float | None]] = []

        async def _record(self, query_endpoint, request, timeout=None, metadata=None, retry=True):
            calls.append((query_endpoint, timeout))
            if query_endpoint == "GetConnectionTools":
                return toolset_response("conn_1", [])
            return output_response("t", "ok")

        client.exec_grpc_query = types.MethodType(_record, client)
        return calls

    async def test_each_rpc_has_its_own_deadline(self, client, recorded, monkeypatch) -> None:
        monkeypatch.setenv("DIGITALKIN_KNOWLEDGE_CALL_TIMEOUT_S", "42")
        monkeypatch.setenv("DIGITALKIN_KNOWLEDGE_TOOLS_TIMEOUT_S", "3")
        get_knowledge_settings.cache_clear()
        try:
            await client.get_connection_tools("conn_1")
            await client.call_connection_tool("conn_1", "t", {})
        finally:
            get_knowledge_settings.cache_clear()

        assert recorded == [("GetConnectionTools", 3.0), ("CallConnectionTool", 42.0)]

    def test_the_default_call_deadline_outlasts_the_back_s_60_seconds(self) -> None:
        get_knowledge_settings.cache_clear()
        assert get_knowledge_settings().call_timeout_s == 90.0
        assert get_knowledge_settings().tools_timeout_s == 10.0

    @pytest.mark.parametrize(
        ("connection_id", "tool_name"),
        [("", "list_issues"), ("conn 1", "list_issues"), ("conn_1", ""), ("conn_1", "list issues"), ("conn_1", "x" * 129)],
    )
    async def test_an_unusable_id_or_name_never_reaches_the_server(
        self, client, recorded, connection_id, tool_name
    ) -> None:
        with pytest.raises(ValueError, match="connection_id|tool_name"):
            await client.call_connection_tool(connection_id, tool_name, {})
        assert recorded == []


@pytest.mark.unit
class TestConnectionToolRetries:
    """A tool call may have run before the transport failed: it is sent once, never retried."""

    @pytest.fixture(autouse=True)
    def _fresh_breaker(self) -> Any:
        from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker

        CircuitBreaker._instances.clear()
        yield
        CircuitBreaker._instances.clear()

    @staticmethod
    def _failing(dummy_client_config: ClientConfig, code: grpc.StatusCode) -> tuple[GrpcKnowledge, list[str]]:
        """A client on the real ``exec_grpc_query``, whose stub fails every call with ``code``."""
        sent: list[str] = []

        def failing(name: str) -> Any:
            async def rpc(request: Any, timeout: float | None = None, metadata: Any = None) -> Any:
                sent.append(name)
                raise grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), details="reset")

            return rpc

        knowledge = GrpcKnowledge(MISSION_ID, SETUP_ID, SETUP_VERSION_ID, dummy_client_config)
        knowledge.stub = types.SimpleNamespace(
            CallConnectionTool=failing("CallConnectionTool"), GetConnectionTools=failing("GetConnectionTools")
        )
        return knowledge, sent

    @pytest.mark.parametrize(
        "code",
        [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.INTERNAL, grpc.StatusCode.DEADLINE_EXCEEDED],
        ids=["unavailable", "internal", "deadline"],
    )
    async def test_a_tool_call_is_sent_once(self, dummy_client_config: ClientConfig, code: grpc.StatusCode) -> None:
        knowledge, sent = self._failing(dummy_client_config, code)

        with pytest.raises(KnowledgeServiceError):
            await knowledge.call_connection_tool("conn_1", "create_issue", {"title": "t"})

        assert sent == ["CallConnectionTool"]

    async def test_listing_the_tools_is_still_retried(self, dummy_client_config: ClientConfig) -> None:
        knowledge, sent = self._failing(dummy_client_config, grpc.StatusCode.UNAVAILABLE)

        with pytest.raises(KnowledgeServiceError):
            await knowledge.get_connection_tools("conn_1")

        assert len(sent) > 1

    async def test_the_deadline_covers_every_attempt_of_a_toolset_read(
        self, dummy_client_config: ClientConfig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """It runs before every message of a mission with a connection: a silent service costs one deadline, not three."""
        monkeypatch.setenv("DIGITALKIN_KNOWLEDGE_TOOLS_TIMEOUT_S", "0.2")
        get_knowledge_settings.cache_clear()
        given: list[float] = []

        async def silent(request: Any, timeout: float, metadata: Any = None) -> Any:
            given.append(timeout)
            await asyncio.sleep(timeout)
            raise grpc.aio.AioRpcError(
                grpc.StatusCode.DEADLINE_EXCEEDED, grpc.aio.Metadata(), grpc.aio.Metadata(), details="silent"
            )

        knowledge = GrpcKnowledge(MISSION_ID, SETUP_ID, SETUP_VERSION_ID, dummy_client_config)
        knowledge.stub = types.SimpleNamespace(GetConnectionTools=silent)
        try:
            with pytest.raises(KnowledgeServiceError):
                await knowledge.get_connection_tools("conn_1")
        finally:
            get_knowledge_settings.cache_clear()

        assert sum(given) <= 0.25
