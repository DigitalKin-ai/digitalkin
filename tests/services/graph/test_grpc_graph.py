"""GrpcGraph against a scripted in-process GraphService: errors, breaker, retries, deadlines, streams, interceptors."""

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import grpc
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2, graph_service_pb2_grpc

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.interceptors.validation import ValidationServerInterceptor
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.graph import (
    GateViolationError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    GrpcGraph,
    KnowledgeGraphError,
    QuotaExceededError,
    VersionConflictError,
)
from digitalkin.services.graph.testing import GraphServicer

pytestmark = [pytest.mark.grpc, pytest.mark.timeout(30)]


class ScriptedGraphService(graph_service_pb2_grpc.GraphServiceServicer):
    """GraphService whose behaviour each test scripts."""

    def __init__(self) -> None:
        self.calls = 0
        self.seen: list[Any] = []
        self.fail: list[tuple[grpc.StatusCode, str]] = []
        self.always: tuple[grpc.StatusCode, str] | None = None
        self.error: graph_messages_pb2.GraphError | None = None
        self.empty_outcome = False
        self.stream_frames: list[graph_dto_pb2.QueryResponse] = []
        self.fail_after_frames: tuple[grpc.StatusCode, str] | None = None
        self.holds: list[asyncio.Event] = []
        self.delay = 0.0
        self.cancelled = asyncio.Event()
        self.arrival = asyncio.Event()

    async def wait_calls(self, count: int) -> None:
        while self.calls < count:
            self.arrival.clear()
            await self.arrival.wait()

    async def _scripted_failure(self, context: grpc.aio.ServicerContext) -> None:
        self.calls += 1
        self.arrival.set()
        if self.delay:
            await asyncio.sleep(self.delay)
        failure = self.fail.pop(0) if self.fail else self.always
        if failure is not None:
            await GraphServicer.abort(context, GraphTransportError(failure[0].name, "scripted", reason=failure[1]))

    async def GetGraph(self, request, context):
        await self._scripted_failure(context)
        if self.holds:
            await self.holds.pop(0).wait()
        if self.empty_outcome:
            return graph_dto_pb2.GetGraphResponse()
        if self.error is not None:
            return graph_dto_pb2.GetGraphResponse(error=self.error)
        return graph_dto_pb2.GetGraphResponse(
            details=graph_dto_pb2.GraphDetails(graph=graph_messages_pb2.GraphInfo(graph_uid="graph:x", version=3))
        )

    async def CreateGraph(self, request, context):
        self.seen.append(request.idempotency_key)
        await self._scripted_failure(context)
        return graph_dto_pb2.CreateGraphResponse(result=graph_dto_pb2.CreateGraphResult(idempotent_replay=False))

    async def Query(self, request, context):
        await self._scripted_failure(context)
        try:
            for frame in self.stream_frames:
                yield frame
            if self.fail_after_frames is not None:
                await GraphServicer.abort(
                    context,
                    GraphTransportError(self.fail_after_frames[0].name, "mid-stream", reason=self.fail_after_frames[1]),
                )
            if self.holds:
                await self.holds.pop(0).wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise

    async def DiffVersions(self, request, context):
        self.calls += 1
        return
        yield

    async def Export(self, request, context):
        await self._scripted_failure(context)
        yield graph_dto_pb2.ExportResponse(trailer=graph_dto_pb2.ExportTrailer(total_chunks=0))

    async def Import(self, request_iterator, context):
        self.calls += 1
        if self.always is not None:
            # read the upload first: a refusal sent while the client is still writing races in grpc core, which then
            # reports INTERNAL "Internal error from Core" in ~2% of runs instead of the server's status
            _ = [f async for f in request_iterator]
            await GraphServicer.abort(
                context, GraphTransportError(self.always[0].name, "scripted", reason=self.always[1])
            )
        frames = [f async for f in request_iterator]
        self.seen = frames
        if self.empty_outcome:
            return graph_dto_pb2.ImportResponse()
        if self.error is not None:
            return graph_dto_pb2.ImportResponse(error=self.error)
        return graph_dto_pb2.ImportResponse(result=graph_messages_pb2.WriteResult(triples_added=len(frames)))


@pytest.fixture
async def served():
    CircuitBreaker.clear_all()
    servicer = ScriptedGraphService()
    server = grpc.aio.server(interceptors=[ValidationServerInterceptor()])
    graph_service_pb2_grpc.add_GraphServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    client = GrpcGraph(
        "missions:m",
        "setups:s",
        "setup_versions:sv",
        ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE),
    )
    yield client, servicer
    await client.close()
    await server.stop(None)
    await GrpcClientWrapper.close_all_cached_channels()
    CircuitBreaker.clear_all()


def _ref() -> graph_messages_pb2.GraphRef:
    return graph_messages_pb2.GraphRef(scope=graph_enums_pb2.USERS, graph_id="g")


def _get() -> graph_dto_pb2.GetGraphRequest:
    return graph_dto_pb2.GetGraphRequest(ref=_ref())


def _query() -> graph_dto_pb2.QueryRequest:
    graphs = graph_dto_pb2.DatasetGraphs(graphs=[graph_messages_pb2.DatasetGraph(ref=_ref())])
    return graph_dto_pb2.QueryRequest(sparql="SELECT * WHERE { ?s ?p ?o }", graphs=graphs)


def _breaker() -> CircuitBreaker:
    return CircuitBreaker.get_or_create("GraphService")


class TestOutcomes:
    async def test_success_branch_is_unwrapped(self, served) -> None:
        client, _ = served
        details = await client.get_graph(_get())
        assert details.graph.version == 3

    @pytest.mark.parametrize(
        ("reason", "exc"),
        [
            (graph_enums_pb2.GRAPH_NOT_FOUND, GraphNotFoundError),
            (graph_enums_pb2.VERSION_CONFLICT, VersionConflictError),
            (graph_enums_pb2.GATE_VIOLATION, GateViolationError),
            (graph_enums_pb2.PATCH_TOO_LARGE, QuotaExceededError),
        ],
    )
    async def test_graph_error_maps_to_exception_without_retry_or_breaker(self, served, reason, exc) -> None:
        client, servicer = served
        servicer.error = graph_messages_pb2.GraphError(reason=reason, message="no", hints=["h"])
        for _ in range(8):  # more than fail_max: an in-band refusal never opens the circuit
            with pytest.raises(exc) as info:
                await client.get_graph(_get())
            assert info.value.reason == reason
            assert info.value.hints == ["h"]
        assert servicer.calls == 8
        assert _breaker().state == CBState.CLOSED

    async def test_error_carries_versions_report_and_batch_index(self, served) -> None:
        client, servicer = served
        report = graph_messages_pb2.GateReport(passed=False, gate_set_sha256="a" * 64)
        servicer.error = graph_messages_pb2.GraphError(
            reason=graph_enums_pb2.VERSION_CONFLICT,
            message="stale",
            expected_version=2,
            actual_version=5,
            batch_item_index=1,
            gate_report=report,
            did_you_mean=[graph_messages_pb2.Suggestion(term="foaf:nme", candidates=["foaf:name"])],
            operation_problems=[
                graph_messages_pb2.OperationProblem(reason=graph_enums_pb2.LITERAL_FORMAT, message="x")
            ],
        )
        with pytest.raises(VersionConflictError) as info:
            await client.get_graph(_get())
        e = info.value
        assert (e.expected_version, e.actual_version, e.batch_item_index) == (2, 5, 1)
        assert e.gate_report.gate_set_sha256 == "a" * 64
        assert e.did_you_mean == {"foaf:nme": ["foaf:name"]}
        assert e.operation_problems[0].reason == graph_enums_pb2.LITERAL_FORMAT
        assert e.to_proto().reason == graph_enums_pb2.VERSION_CONFLICT
        assert e.partial is False

    async def test_unknown_reason_falls_back_to_base_class(self, served) -> None:
        client, servicer = served
        servicer.error = graph_messages_pb2.GraphError(reason=graph_enums_pb2.QUERY_TIMEOUT)
        with pytest.raises(GraphServiceError) as info:
            await client.get_graph(_get())
        assert info.value.reason_name == "QUERY_TIMEOUT"

    async def test_unset_outcome_is_an_internal_transport_error_not_an_index_error(self, served) -> None:
        client, servicer = served
        servicer.empty_outcome = True
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        assert info.value.code == "INTERNAL"
        assert "GetGraph" in str(info.value)

    async def test_outcome_of_another_type_is_an_internal_transport_error(self, served, monkeypatch) -> None:
        client, _ = served

        async def wrong(*_: Any, **__: Any) -> graph_dto_pb2.GetGraphResponse:  # ruff: ignore[unused-async]
            return graph_dto_pb2.GetGraphResponse(details=graph_dto_pb2.GraphDetails())

        monkeypatch.setattr(client, "exec_grpc_query", wrong)
        with pytest.raises(GraphTransportError, match="expected a GraphPage"):
            await client.list_graphs(graph_dto_pb2.ListGraphsRequest(scopes=[graph_enums_pb2.USERS]))


class TestTransportMapping:
    @pytest.mark.parametrize(
        ("code", "exc"),
        [
            (grpc.StatusCode.INVALID_ARGUMENT, GraphInvalidRequestError),
            (grpc.StatusCode.UNIMPLEMENTED, GraphUnsupportedError),
        ],
    )
    async def test_refusal_statuses_become_their_graph_exception(self, served, code, exc) -> None:
        client, servicer = served
        servicer.always = (code, "")
        with pytest.raises(exc) as info:
            await client.get_graph(_get())
        assert isinstance(info.value.__cause__, ServerError)
        assert servicer.calls == 1

    @pytest.mark.parametrize(
        ("code", "retryable"),
        [
            (grpc.StatusCode.UNAVAILABLE, True),
            (grpc.StatusCode.RESOURCE_EXHAUSTED, True),
            (grpc.StatusCode.ABORTED, True),
            (grpc.StatusCode.DEADLINE_EXCEEDED, False),
            (grpc.StatusCode.NOT_FOUND, False),
            (grpc.StatusCode.FAILED_PRECONDITION, False),
            (grpc.StatusCode.UNKNOWN, False),
            (grpc.StatusCode.INTERNAL, False),
            (grpc.StatusCode.UNAUTHENTICATED, False),
        ],
    )
    async def test_every_other_status_is_a_transport_error_never_a_raw_one(self, served, code, retryable) -> None:
        client, servicer = served
        servicer.always = (code, "")
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        e = info.value
        assert isinstance(e, KnowledgeGraphError)
        assert not isinstance(e, ServerError | grpc.RpcError)
        assert (e.code, e.retryable, e.reason) == (code.name, retryable, "")

    @pytest.mark.parametrize("reason", ["SHARD_UNAVAILABLE", "GRAPH_SUSPECT"])
    async def test_error_info_reason_is_parsed_from_the_status_details(self, served, reason) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.UNAVAILABLE, reason)
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", reason, True)
        assert servicer.calls == 3  # retried (max_retries + 1): both reasons arrive as UNAVAILABLE

    async def test_malformed_status_details_are_ignored(self, served) -> None:
        _client, _ = served
        cause = grpc.aio.AioRpcError(
            grpc.StatusCode.UNAVAILABLE,
            grpc.aio.Metadata(),
            grpc.aio.Metadata(("grpc-status-details-bin", b"\xff\xff not a Status")),
            "boom",
        )
        error = ServerError("x")
        error.__cause__ = cause
        mapped = GrpcGraph._transport_error(error)
        assert isinstance(mapped, GraphTransportError)
        assert (mapped.code, mapped.reason, mapped.retryable) == ("UNAVAILABLE", "", True)

    async def test_error_without_a_grpc_cause_is_internal(self, served) -> None:
        mapped = GrpcGraph._transport_error(ServerError("[gRPC-client:GraphService] RPC method 'X' not found"))
        assert isinstance(mapped, GraphTransportError)
        assert mapped.code == "INTERNAL"

    async def test_permission_denied_unary_is_a_transport_error(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.PERMISSION_DENIED, "")
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        assert (info.value.code, info.value.retryable) == ("PERMISSION_DENIED", False)
        assert servicer.calls == 1


class TestPermissionOnStreams:
    """The channel interceptor covers every call shape: stream calls no longer surface a bare gRPC error."""

    async def test_server_stream(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.PERMISSION_DENIED, "")
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in client.query(_query())]
        assert info.value.code == "PERMISSION_DENIED"
        assert servicer.calls == 1  # not retried
        assert _breaker().state == CBState.CLOSED

    async def test_the_interceptor_raises_the_typed_error_from_the_stream(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.PERMISSION_DENIED, "")
        stream = client.exec_grpc_stream("Query", client.stub.Query, _query())
        with pytest.raises(PermissionDeniedError, match="Query"):
            _ = [f async for f in stream]
        assert _breaker().state == CBState.CLOSED

    async def test_the_interceptor_leaves_other_stream_errors_alone(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.NOT_FOUND, "")
        with pytest.raises(ServerError) as info:
            _ = [f async for f in client.exec_grpc_stream("Query", client.stub.Query, _query())]
        assert not isinstance(info.value, PermissionDeniedError)

    async def test_export_stream(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.PERMISSION_DENIED, "")
        request = graph_dto_pb2.ExportRequest(ref=_ref(), format=graph_enums_pb2.N_TRIPLES)
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in client.export_graph(request)]
        assert info.value.code == "PERMISSION_DENIED"

    async def test_import_client_stream(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.PERMISSION_DENIED, "")
        with pytest.raises(GraphTransportError) as info:
            await client.import_graph(_header(), [b"x"])
        assert info.value.code == "PERMISSION_DENIED"

    async def test_other_stream_statuses_pass_through_unchanged(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.NOT_FOUND, "")
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in client.query(_query())]
        assert info.value.code == "NOT_FOUND"


class TestCircuitBreaker:
    @pytest.mark.parametrize(
        ("code", "counted"),
        [
            (grpc.StatusCode.UNAVAILABLE, True),
            (grpc.StatusCode.UNKNOWN, True),
            (grpc.StatusCode.INTERNAL, True),
            (grpc.StatusCode.RESOURCE_EXHAUSTED, False),
            (grpc.StatusCode.DEADLINE_EXCEEDED, False),
            (grpc.StatusCode.NOT_FOUND, False),
            (grpc.StatusCode.PERMISSION_DENIED, False),
        ],
    )
    async def test_only_unavailable_unknown_internal_open_the_circuit(self, served, code, counted) -> None:
        client, servicer = served
        servicer.always = (code, "")
        with pytest.raises(GraphTransportError):
            await client.get_graph(_get())
        assert _breaker()._failure_count == (1 if counted else 0)

    async def test_circuit_opens_after_fail_max_and_fails_fast_as_retryable_transport_error(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.UNKNOWN, "")
        for _ in range(5):
            with pytest.raises(GraphTransportError):
                await client.get_graph(_get())
        calls = servicer.calls
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "CIRCUIT_OPEN", True)
        assert servicer.calls == calls
        with pytest.raises(GraphTransportError) as info:  # a stream fails fast too
            _ = [f async for f in client.query(_query())]
        assert info.value.reason == "CIRCUIT_OPEN"

    def test_codes_are_explicit_on_the_graph_client(self) -> None:
        assert grpc.StatusCode.RESOURCE_EXHAUSTED in GrpcClientWrapper._CIRCUIT_FAILURE_CODES
        assert {
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.UNKNOWN,
            grpc.StatusCode.INTERNAL,
        } == GrpcGraph._CIRCUIT_FAILURE_CODES
        assert {grpc.StatusCode.UNAVAILABLE} == GrpcGraph._RETRYABLE_CODES
        assert GrpcGraph._SHARED_DEADLINE is True

    async def _open_then_half_open(self) -> CircuitBreaker:
        breaker = CircuitBreaker("GraphService", 2, 0.05)
        CircuitBreaker._instances["GraphService"] = breaker
        return breaker

    async def test_a_call_started_before_the_circuit_opened_does_not_free_the_probe_of_another(self, served) -> None:
        client, servicer = served
        breaker = await self._open_then_half_open()
        stale, probe = asyncio.Event(), asyncio.Event()
        servicer.holds = [stale, probe]
        stale_call = asyncio.create_task(client.get_graph(_get()))  # admitted while CLOSED
        await servicer.wait_calls(1)
        breaker.record_failure()
        breaker.record_failure()  # the circuit opens under it
        assert breaker.state == CBState.OPEN
        await asyncio.sleep(0.06)
        probe_call = asyncio.create_task(client.get_graph(_get()))  # the half-open probe
        await servicer.wait_calls(2)
        assert breaker.state == CBState.HALF_OPEN
        stale.set()
        await stale_call  # its finally must not free the probe slot
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        assert info.value.reason == "CIRCUIT_OPEN"
        assert servicer.calls == 2  # the second caller never reached the server
        probe.set()
        await probe_call
        assert breaker.state == CBState.CLOSED

    async def test_a_stale_success_does_not_close_the_circuit(self, served) -> None:
        client, servicer = served
        breaker = await self._open_then_half_open()
        stale = asyncio.Event()
        servicer.holds = [stale]
        call = asyncio.create_task(client.get_graph(_get()))
        await servicer.wait_calls(1)
        breaker.record_failure()
        breaker.record_failure()
        assert breaker.state == CBState.OPEN
        stale.set()
        await call
        assert breaker.state == CBState.OPEN
        assert breaker._failure_count == 2

    async def test_half_open_admits_one_probe_among_concurrent_callers(self, served) -> None:
        client, servicer = served
        breaker = await self._open_then_half_open()
        breaker.record_failure()
        breaker.record_failure()
        await asyncio.sleep(0.06)
        gate = asyncio.Event()
        servicer.holds = [gate]
        results = []
        rejected = asyncio.Event()

        async def call() -> None:
            try:
                await client.get_graph(_get())
                results.append("ok")
            except GraphTransportError as e:
                results.append(e.reason)
                if len(results) == 5:
                    rejected.set()

        tasks = [asyncio.create_task(call()) for _ in range(6)]
        await asyncio.wait_for(rejected.wait(), 5)
        assert results == ["CIRCUIT_OPEN"] * 5
        gate.set()
        await asyncio.gather(*tasks)
        assert sorted(results) == ["CIRCUIT_OPEN"] * 5 + ["ok"]
        assert breaker.state == CBState.CLOSED

    async def test_a_cancelled_probe_frees_the_slot(self, served) -> None:
        client, servicer = served
        breaker = await self._open_then_half_open()
        breaker.record_failure()
        breaker.record_failure()
        await asyncio.sleep(0.06)
        servicer.holds = [asyncio.Event()]
        task = asyncio.create_task(client.get_graph(_get()))
        await servicer.wait_calls(1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await client.get_graph(_get())  # the slot was free: a new probe goes through
        assert breaker.state == CBState.CLOSED


class TestBreakerEpochs:
    def test_check_says_who_owns_the_probe(self) -> None:
        breaker = CircuitBreaker("x", 1, 0.01)
        assert breaker.check() is False  # closed: nobody owns anything
        breaker.record_failure()
        time.sleep(0.02)
        assert breaker.check() is True  # the probe
        with pytest.raises(Exception, match="probe in progress"):
            breaker.check()

    def test_release_of_another_epoch_is_ignored(self) -> None:
        breaker = CircuitBreaker("x", 1, 0.01)
        old = breaker.epoch
        breaker.record_failure()
        time.sleep(0.02)
        assert breaker.check() is True
        assert breaker.release_probe(old) is False
        assert breaker.release_probe(breaker.epoch) is True

    def test_stale_outcomes_are_ignored_and_current_ones_count(self) -> None:
        breaker = CircuitBreaker("x", 2, 60)
        epoch = breaker.epoch
        breaker.record_failure()
        breaker.record_failure()
        assert breaker.state == CBState.OPEN
        breaker.record_success(epoch)
        assert breaker.state == CBState.OPEN
        failures = breaker._failure_count
        breaker.record_failure(epoch)
        assert breaker._failure_count == failures
        breaker.record_failure()
        assert breaker._failure_count == failures + 1
        breaker.reset()
        assert breaker.state == CBState.CLOSED


class TestRetriesAndDeadline:
    async def test_unavailable_is_retried_then_succeeds_with_the_same_key(self, served) -> None:
        client, servicer = served
        servicer.fail = [(grpc.StatusCode.UNAVAILABLE, "SHARD_UNAVAILABLE")]
        assert (await client.get_graph(_get())).graph.version == 3
        assert servicer.calls == 2
        assert _breaker()._failure_count == 0

    async def test_a_keyed_write_is_retried_with_one_key(self, served) -> None:
        client, servicer = served
        servicer.fail = [(grpc.StatusCode.UNAVAILABLE, "")]
        await client.create_graph(graph_dto_pb2.CreateGraphRequest(ref=_ref(), schema_mode=graph_enums_pb2.OPEN))
        assert len(servicer.seen) == 2
        assert servicer.seen[0] == servicer.seen[1]
        assert len(servicer.seen[0]) == 36

    async def test_unavailable_exhausted_counts_once_in_the_breaker(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.UNAVAILABLE, "")
        with pytest.raises(GraphTransportError, match="UNAVAILABLE"):
            await client.get_graph(_get())
        assert servicer.calls == 3
        assert _breaker()._failure_count == 1

    @pytest.mark.parametrize("code", [grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.INTERNAL])
    async def test_deadline_and_internal_are_not_retried(self, served, code) -> None:
        client, servicer = served
        servicer.always = (code, "")
        with pytest.raises(GraphTransportError):
            await client.get_graph(_get())
        assert servicer.calls == 1

    async def test_deadline_exceeded_is_not_retried_on_a_query_stream(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.DEADLINE_EXCEEDED, "")
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in client.query(_query())]
        assert info.value.code == "DEADLINE_EXCEEDED"
        assert servicer.calls == 1

    async def test_the_deadline_is_one_budget_for_all_attempts(self, served) -> None:
        client, servicer = served
        client.timeout = 0.12  # attempt 1 fails at once, backoff 50 ms, attempt 2, backoff 100 ms: over budget
        servicer.always = (grpc.StatusCode.UNAVAILABLE, "")
        started = time.monotonic()
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        assert servicer.calls == 2  # the third attempt (max_retries=2) is not made: the budget is spent
        assert info.value.code == "UNAVAILABLE"
        assert time.monotonic() - started < 0.5

    async def test_a_slow_call_hits_its_deadline_once(self, served) -> None:
        client, servicer = served
        client.timeout = 0.2
        servicer.delay = 5.0
        started = time.monotonic()
        with pytest.raises(GraphTransportError) as info:
            await client.get_graph(_get())
        assert info.value.code == "DEADLINE_EXCEEDED"
        assert servicer.calls == 1
        assert time.monotonic() - started < 1.5

    async def test_stream_budget_is_shared_by_the_retries_before_the_first_frame(self, served) -> None:
        client, servicer = served
        client.stream_timeout = 0.12
        servicer.always = (grpc.StatusCode.UNAVAILABLE, "")
        with pytest.raises(GraphTransportError) as info:
            _ = [f async for f in client.query(_query())]
        assert info.value.code in {"UNAVAILABLE", "DEADLINE_EXCEEDED"}
        assert servicer.calls <= 3


class TestRequests:
    async def test_caller_object_is_never_modified_and_two_sends_are_two_writes(self, served) -> None:
        client, servicer = served
        request = graph_dto_pb2.CreateGraphRequest(ref=_ref(), schema_mode=graph_enums_pb2.OPEN)
        await client.create_graph(request)
        await client.create_graph(request)
        assert not request.idempotency_key
        first, second = servicer.seen
        assert len(first) == len(second) == 36
        assert first != second

    async def test_an_explicit_key_is_sent_as_is_so_a_resend_is_a_replay(self, served) -> None:
        client, servicer = served
        request = graph_dto_pb2.CreateGraphRequest(
            ref=_ref(), schema_mode=graph_enums_pb2.OPEN, idempotency_key="k" * 16
        )
        await client.create_graph(request)
        await client.create_graph(request)
        assert servicer.seen == ["k" * 16, "k" * 16]

    async def test_oversized_request_is_refused_locally(self, served) -> None:
        client, servicer = served
        big = graph_dto_pb2.PinOntologyRequest(
            expected_sha256="a" * 64, format=graph_enums_pb2.N_TRIPLES, content=b"a" * 3_670_000
        )
        with pytest.raises(QuotaExceededError) as info:
            await client.pin_ontology(big)
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert servicer.calls == 0

    async def test_a_lower_configured_limit_is_enforced_before_sending(self, served) -> None:
        client, servicer = served
        client.max_request_bytes = 1024
        small = graph_dto_pb2.PinOntologyRequest(
            expected_sha256="a" * 64, format=graph_enums_pb2.N_TRIPLES, content=b"a" * 2048
        )
        try:
            with pytest.raises(QuotaExceededError) as info:
                await client.pin_ontology(small)
        finally:
            client.max_request_bytes = client.HARD_REQUEST_BYTES
        assert info.value.reason == graph_enums_pb2.REQUEST_TOO_LARGE
        assert servicer.calls == 0

    async def test_invalid_request_is_refused_before_it_is_sent_and_never_touches_the_breaker(self, served) -> None:
        client, servicer = served
        for _ in range(8):
            with pytest.raises(GraphInvalidRequestError, match="schema_mode"):
                await client.create_graph(graph_dto_pb2.CreateGraphRequest(ref=_ref()))
        assert servicer.calls == 0
        assert _breaker()._failure_count == 0

    async def test_invalid_stream_request_is_refused_on_first_iteration(self, served) -> None:
        client, servicer = served
        stream = client.diff_versions(graph_dto_pb2.DiffVersionsRequest(ref=_ref(), from_version=5, to_version=2))
        with pytest.raises(GraphInvalidRequestError, match=r"diff_versions\.order"):
            await anext(stream)
        assert servicer.calls == 0


class TestServerValidationInterceptor:
    """Message-level CEL rules have no field path: they used to crash the interceptor (UNKNOWN, breaker tick)."""

    async def test_cel_violation_is_invalid_argument_with_the_rule_id(self, served) -> None:
        _, servicer = served
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{served[0]._channel_cache_key.split(':')[1]}")
        stub = graph_service_pb2_grpc.GraphServiceStub(channel)
        request = graph_dto_pb2.DiffVersionsRequest(ref=_ref(), from_version=5, to_version=2)
        with pytest.raises(grpc.aio.AioRpcError) as info:
            async for _ in stub.DiffVersions(request):
                pass
        await channel.close()
        assert info.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert "diff_versions.order" in info.value.details()
        assert servicer.calls == 0

    async def test_field_violation_keeps_its_path(self, served) -> None:
        channel = grpc.aio.insecure_channel(f"127.0.0.1:{served[0]._channel_cache_key.split(':')[1]}")
        stub = graph_service_pb2_grpc.GraphServiceStub(channel)
        with pytest.raises(grpc.aio.AioRpcError) as info:
            await stub.CreateGraph(graph_dto_pb2.CreateGraphRequest(ref=_ref()))
        await channel.close()
        assert info.value.code() == grpc.StatusCode.INVALID_ARGUMENT
        assert "schema_mode" in info.value.details()


class TestStreams:
    async def test_frames_are_yielded_and_error_frame_raises_partial(self, served) -> None:
        client, servicer = served
        servicer.stream_frames = [
            graph_dto_pb2.QueryResponse(header=graph_dto_pb2.QueryHeader(variables=["s"])),
            graph_dto_pb2.QueryResponse(boolean=True),
            graph_dto_pb2.QueryResponse(error=graph_messages_pb2.GraphError(reason=graph_enums_pb2.QUERY_SYNTAX)),
        ]
        seen = []
        with pytest.raises(GraphServiceError) as info:  # ruff: ignore[pytest-raises-with-multiple-statements]
            async for frame in client.query(_query()):
                seen.append(frame.WhichOneof("frame"))
                assert frame is not None
        assert seen == ["header", "boolean"]
        assert info.value.reason == graph_enums_pb2.QUERY_SYNTAX
        assert info.value.partial is True
        assert _breaker().state == CBState.CLOSED

    async def test_error_frame_first_is_not_partial(self, served) -> None:
        client, servicer = served
        servicer.stream_frames = [
            graph_dto_pb2.QueryResponse(error=graph_messages_pb2.GraphError(reason=graph_enums_pb2.QUERY_SYNTAX))
        ]
        with pytest.raises(GraphServiceError) as info:
            _ = [f async for f in client.query(_query())]
        assert info.value.partial is False

    async def test_empty_stream(self, served) -> None:
        client, _ = served
        assert [f async for f in client.query(_query())] == []

    async def test_retry_before_first_frame(self, served) -> None:
        client, servicer = served
        servicer.fail = [(grpc.StatusCode.UNAVAILABLE, "")]
        servicer.stream_frames = [graph_dto_pb2.QueryResponse(boolean=True)]
        assert len([f async for f in client.query(_query())]) == 1
        assert servicer.calls == 2

    async def test_no_retry_after_first_frame_and_the_failure_is_partial(self, served) -> None:
        client, servicer = served
        servicer.stream_frames = [graph_dto_pb2.QueryResponse(boolean=True)]
        servicer.fail_after_frames = (grpc.StatusCode.UNAVAILABLE, "GRAPH_SUSPECT")
        got = []
        with pytest.raises(GraphTransportError) as info:  # ruff: ignore[pytest-raises-with-multiple-statements]
            async for frame in client.query(_query()):
                got.append(frame)
                assert frame.boolean
        assert len(got) == 1
        assert servicer.calls == 1
        assert (info.value.code, info.value.reason, info.value.partial) == ("UNAVAILABLE", "GRAPH_SUSPECT", True)
        assert _breaker()._failure_count == 1

    async def test_a_frame_of_another_type_is_an_internal_error(self, served, monkeypatch) -> None:
        client, _ = served

        async def wrong(*_: Any, **__: Any) -> AsyncIterator[Any]:  # ruff: ignore[unused-async]
            yield graph_dto_pb2.GetGraphResponse()

        monkeypatch.setattr(client, "exec_grpc_stream", wrong)
        with pytest.raises(GraphTransportError, match="expected QueryResponse"):
            _ = [f async for f in client.query(_query())]

    async def test_closing_the_iterator_cancels_the_call_at_once(self, served) -> None:
        client, servicer = served
        servicer.stream_frames = [graph_dto_pb2.QueryResponse(boolean=True)]
        servicer.holds = [asyncio.Event()]
        stream = client.query(_query())
        assert (await anext(stream)).boolean is True
        await stream.aclose()  # type: ignore[attr-defined]
        await asyncio.wait_for(servicer.cancelled.wait(), 2)

    async def test_every_stream_rpc_has_a_wrapper(self, served) -> None:
        client, servicer = served
        servicer.stream_frames = [graph_dto_pb2.QueryResponse(boolean=True)]
        assert len([f async for f in client.query(_query())]) == 1
        request = graph_dto_pb2.ExportRequest(ref=_ref(), format=graph_enums_pb2.N_TRIPLES)
        assert [f.WhichOneof("frame") async for f in client.export_graph(request)] == ["trailer"]


def _header() -> graph_dto_pb2.ImportHeader:
    return graph_dto_pb2.ImportHeader(
        ref=_ref(), mode=graph_enums_pb2.MERGE, format=graph_enums_pb2.TURTLE, schema_mode=graph_enums_pb2.OPEN,
        create_if_missing=True,
    )  # fmt: skip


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


class TestImport:
    async def test_frames_header_numbered_chunks_commit_and_the_header_is_left_alone(self, served) -> None:
        client, servicer = served
        header = _header()
        result = await client.import_graph(header, [b"a" * 1_048_576 + b"b", b"c"])
        assert not header.idempotency_key
        assert len(servicer.seen[0].header.idempotency_key) == 36
        kinds = [f.WhichOneof("frame") for f in servicer.seen]
        assert kinds == ["header", "chunk", "chunk", "chunk", "commit"]
        assert [f.chunk.seq for f in servicer.seen if f.WhichOneof("frame") == "chunk"] == [0, 1, 2]
        assert servicer.seen[-1].commit.total_chunks == 3
        assert result.triples_added == 5

    @pytest.mark.parametrize(
        "make",
        [
            lambda: Chunks(b"ab", b"cd"),
            lambda: [b"ab", b"cd"],
            lambda: iter([b"ab", b"cd"]),
            lambda: (b for b in (b"ab", b"cd")),
        ],
        ids=["async-iterable", "list", "iterator", "generator"],
    )
    async def test_chunks_may_be_any_iterable_sync_or_async(self, served, make: Callable[[], Any]) -> None:
        client, servicer = served
        await client.import_graph(_header(), make())
        assert [f.chunk.data for f in servicer.seen if f.WhichOneof("frame") == "chunk"] == [b"ab", b"cd"]

    async def test_async_generator_chunks(self, served) -> None:
        client, servicer = served

        async def gen() -> AsyncIterator[bytes]:  # ruff: ignore[unused-async]
            yield b"x"
            yield b"y"

        await client.import_graph(_header(), gen())
        assert servicer.seen[-1].commit.total_chunks == 2

    async def test_a_single_bytes_is_one_chunk(self, served) -> None:
        client, servicer = served
        await client.import_graph(_header(), b"abc")
        assert [f.chunk.data for f in servicer.seen if f.WhichOneof("frame") == "chunk"] == [b"abc"]

    async def test_refusal_is_raised(self, served) -> None:
        client, servicer = served
        servicer.error = graph_messages_pb2.GraphError(reason=graph_enums_pb2.RDF_PARSE, message="bad")
        with pytest.raises(GraphServiceError) as info:
            await client.import_graph(_header(), [b"x"])
        assert info.value.reason == graph_enums_pb2.RDF_PARSE

    async def test_unset_outcome_is_internal(self, served) -> None:
        client, servicer = served
        servicer.empty_outcome = True
        with pytest.raises(GraphTransportError) as info:
            await client.import_graph(_header(), [b"x"])
        assert info.value.code == "INTERNAL"

    async def test_transport_failure_is_mapped_and_never_replayed(self, served) -> None:
        client, servicer = served
        servicer.always = (grpc.StatusCode.UNAVAILABLE, "SHARD_UNAVAILABLE")
        with pytest.raises(GraphTransportError) as info:
            await client.import_graph(_header(), [b"x"])
        assert (info.value.code, info.value.reason, info.value.retryable) == ("UNAVAILABLE", "SHARD_UNAVAILABLE", True)
        assert servicer.calls == 1

    async def test_invalid_header_is_refused_before_sending(self, served) -> None:
        client, servicer = served
        header = _header()
        header.ClearField("schema_mode")
        with pytest.raises(GraphInvalidRequestError, match="schema_mode"):
            await client.import_graph(header, [b"x"])
        assert servicer.calls == 0


class TestEveryWrapperIsWired:
    """Each of the 26 wrappers sends its own RPC (checked end to end in ``contract/test_rpcs.py``)."""

    UNARY = (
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
    STREAMS = (
        ("Query", lambda c, r: c.query(r), graph_dto_pb2.QueryRequest),
        ("RunNamedQuery", lambda c, r: c.run_named_query(r), graph_dto_pb2.RunNamedQueryRequest),
        ("DiffVersions", lambda c, r: c.diff_versions(r), graph_dto_pb2.DiffVersionsRequest),
        ("Export", lambda c, r: c.export_graph(r), graph_dto_pb2.ExportRequest),
    )

    @pytest.mark.parametrize(("rpc", "call", "request_type"), UNARY, ids=[u[0] for u in UNARY])
    async def test_unary_wrapper_sends_its_rpc(self, served, monkeypatch, rpc, call, request_type) -> None:
        client, _ = served
        sent: list[str] = []

        async def fake(endpoint: str, request: Any, **_: Any) -> Any:  # ruff: ignore[unused-async]
            sent.append(endpoint)
            msg = "stop here"
            raise ServerError(msg)

        monkeypatch.setattr(client, "exec_grpc_query", fake)
        monkeypatch.setattr(GrpcGraph, "prepare", classmethod(lambda _cls, request: request))  # an empty request
        with pytest.raises(GraphTransportError):
            await call(client, request_type())
        assert sent == [rpc]

    @pytest.mark.parametrize(("rpc", "call", "request_type"), STREAMS, ids=[u[0] for u in STREAMS])
    async def test_stream_wrapper_sends_its_rpc(self, served, monkeypatch, rpc, call, request_type) -> None:
        client, _ = served
        sent: list[str] = []

        async def fake(endpoint: str, rpc_method: Any, request: Any, **_: Any) -> AsyncIterator[Any]:  # ruff: ignore[unused-async]
            sent.append(endpoint)
            msg = "stop here"
            raise ServerError(msg)
            yield  # pragma: no cover

        monkeypatch.setattr(client, "exec_grpc_stream", fake)
        monkeypatch.setattr(GrpcGraph, "prepare", classmethod(lambda _cls, request: request))
        with pytest.raises(GraphTransportError):
            _ = [f async for f in call(client, request_type())]
        assert sent == [rpc]
