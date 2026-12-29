"""Every failure of the run path reaches the consumer in-band: ``stream.error(fatal)`` then ``stream.end``.

The pipeline under test is the production one: ``StartStream`` seeds the stream, ``ModuleRunner.run`` fails
(or finds a cancel tombstone), its ``on_fatal`` is the gateway's ``_emit_fatal_to_redis`` exactly as
``_run_dial_attempt`` wires it, and a consumer reads the result through ``Stream``. Only the
``ModuleServicer`` behind the runner is a stub: it serves a real module class (real setup and input
validation) and raises what the services raise.
"""

from __future__ import annotations

import asyncio
import logging.handlers
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import grpc
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_messages_pb2, gateway_service_pb2_grpc
from pydantic import BaseModel
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.task_manager.module_runner import ModuleRunner
from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.logger import RequestIdLogFilter, logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.ag_ui import AgUiOutput
from digitalkin.models.module.base_types import DataModel, DataTrigger
from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.module.utility import EndOfStreamOutput
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.communication.grpc_communication import GrpcCommunication
from tests.gateway.gateway_stream_support import FakeServicerContext, Harness, RequestStream
from tests.mocks.modules import SimpleMockModule

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient
    from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(30)]

ADDRESS = (("x-client-address", "10.0.0.5:50080"),)
IDS = {"setup_id": "setups:alpha", "mission_id": "missions:owner"}


@pytest.fixture
async def redis() -> AsyncIterator[RedisClient]:
    client = Harness.redis()
    yield client
    await client.close()


class _Llm(BaseModel):
    model: str


class _Setup(SetupModel):
    api_base: str
    llm: _Llm
    retries: int = 3


class _Ask(DataTrigger):
    protocol: Literal["ask"] = "ask"
    question: str


class _Input(DataModel[_Ask]):
    pass


class _PlainModule(SimpleMockModule):
    setup_format = _Setup
    input_format = _Input


class _AgUiModule(_PlainModule):
    output_format = AgUiOutput


class _SetupVersion:
    id = "setup_versions:v7"
    setup_id = "setups:alpha"

    def __init__(self, content: dict[str, Any]) -> None:
        self.content = content


class _JobManager:
    """Records what the runner asked for; ``run_instance`` plays a module that answers and ends."""

    def __init__(self) -> None:
        self.preloaded: list[str] = []
        self.ran: list[str] = []
        self.tasks: dict[str, Any] = {}
        self.tasks_sessions: dict[str, Any] = {}

    async def preload_instance(self, setup_data: Any, *, job_id: str, callback: Any, **_kwargs: Any) -> Any:
        self.preloaded.append(job_id)
        return None, job_id, callback

    async def run_instance(self, *, job_id: str, callback: Any, **_kwargs: Any) -> None:
        self.ran.append(job_id)
        await callback(_Answer())
        await callback(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))


class _Answer(BaseModel):
    root: dict[str, str] = {"protocol": "text_chunk", "text": "answer"}


class _Servicer:
    """The ``ModuleServicer`` surface ``ModuleRunner`` uses."""

    VALID_SETUP: ClassVar[dict[str, Any]] = {"api_base": "https://llm.internal", "llm": {"model": "m-1"}}
    setup = None

    def __init__(
        self,
        module_class: type = _PlainModule,
        *,
        content: dict[str, Any] | None = None,
        resolve_error: BaseException | None = None,
    ) -> None:
        self.module_class = module_class
        self.job_manager = _JobManager()
        self._content = self.VALID_SETUP if content is None else content
        self._resolve_error = resolve_error

    async def resolve_setup(self, setup_id: str, mission_id: str) -> _SetupVersion:
        if self._resolve_error is not None:
            raise self._resolve_error
        return _SetupVersion(self._content)

    def get_tool_cache(self, setup_id: str) -> None:
        return None

    def _get_registry(self) -> None:
        return None

    def _get_communication(self) -> None:
        return None

    def invalidate_setup_cache(self) -> None:
        return None


class _Pipeline:
    @staticmethod
    async def run(
        gateway: GatewayServicer, redis: RedisClient, servicer: _Servicer, task_id: str, query: dict[str, Any]
    ) -> None:
        """StartStream, then the runner with the gateway's fatal writer as ``on_fatal``."""
        accepted = await gateway.StartStream(Harness.start_request(task_id, **IDS), FakeServicerContext(ADDRESS))
        assert accepted.accepted is True

        async def _runner_fatal(code: StreamErrorCode, message: str) -> None:
            await gateway._emit_fatal_to_redis(task_id, code=code, message=message, log_extra={"task_id": task_id})

        await ModuleRunner(redis_client=redis, servicer=servicer).run(  # type: ignore[arg-type]
            Harness.struct(query), task_id=task_id, on_fatal=_runner_fatal, **IDS
        )

    @staticmethod
    async def consume(gateway: GatewayServicer, task_id: str) -> list[tuple[int, dict[str, Any]]]:
        """What a consumer pulling the task sees, without the ``stream.start`` timestamp."""
        frames = Harness.sentinels([
            r
            async for r in gateway.Stream(
                RequestStream([Harness.stream_request(task_id)], hold_open=True), FakeServicerContext()
            )
        ])
        frames[0][1].pop("started_at")
        return frames

    @staticmethod
    def start(task_id: str) -> tuple[int, dict[str, Any]]:
        return (1, {"protocol": "stream.start", "task_id": task_id, **IDS})

    @staticmethod
    def fatal(seq: int, code: str, message: str) -> list[tuple[int, dict[str, Any]]]:
        return [
            (seq, {"protocol": "stream.error", "code": code, "message": message, "fatal": True}),
            (seq + 1, {"protocol": "stream.end"}),
        ]


@pytest.mark.contract
class TestRunFailureReachesTheConsumer:
    """One table row per failure site: the code and the message the consumer switches on."""

    @pytest.mark.parametrize(
        ("servicer", "query", "code", "message"),
        [
            pytest.param(
                lambda: _Servicer(content={"llm": {}, "retries": "many"}),
                {"root": {"protocol": "ask", "question": "q"}},
                "SETUP_VALIDATION_ERROR",
                "setup validation failed for setups:alpha: missing_fields=['api_base', 'llm.model']",
                id="setup-missing-fields-nested-and-not-first",
            ),
            pytest.param(
                lambda: _Servicer(content={**_Servicer.VALID_SETUP, "retries": "many"}),
                {"root": {"protocol": "ask", "question": "q"}},
                "SETUP_VALIDATION_ERROR",
                "setup validation failed for setups:alpha: see logs",
                id="setup-wrong-type-only",
            ),
            pytest.param(
                _Servicer,
                {"root": {"protocol": "ask", "password": "hunter2"}},
                "INPUT_VALIDATION_ERROR",
                "input validation failed for _Input: top_keys=['root'] missing_fields=['root.question']",
                id="input-missing-field",
            ),
            pytest.param(
                _Servicer,
                {"root": {"protocol": "tell", "question": "hunter2"}},
                "INPUT_VALIDATION_ERROR",
                "input validation failed for _Input: top_keys=['root']",
                id="input-unknown-protocol",
            ),
            pytest.param(
                lambda: _Servicer(
                    resolve_error=PermissionDeniedError("mission missions:owner cannot read setups:alpha")
                ),
                {"root": {"protocol": "ask", "question": "q"}},
                "SETUP_ACCESS_DENIED",
                "mission missions:owner cannot read setups:alpha",
                id="setup-access-denied",
            ),
            pytest.param(
                lambda: _Servicer(resolve_error=RedisConnectionError("Connection reset by peer")),
                {"root": {"protocol": "ask", "question": "q"}},
                "REDIS_UNAVAILABLE",
                "redis unavailable: ConnectionError",
                id="redis-down",
            ),
            pytest.param(
                lambda: _Servicer(resolve_error=KeyError("setup_versions")),
                {"root": {"protocol": "ask", "question": "q"}},
                "MODULE_RUNTIME_ERROR",
                "module execution failed: KeyError: 'setup_versions'",
                id="any-other-exception",
            ),
        ],
    )
    async def test_consumer_sees_start_then_the_fatal_then_one_end(
        self, redis: RedisClient, servicer: Any, query: dict[str, Any], code: str, message: str
    ) -> None:
        gateway, _dial = Harness.gateway(redis)
        stub = servicer()

        await _Pipeline.run(gateway, redis, stub, "fail-1", query)
        frames = await _Pipeline.consume(gateway, "fail-1")

        assert frames == [_Pipeline.start("fail-1"), *_Pipeline.fatal(2, code, message)]
        # Nothing the client typed is echoed back in the error.
        assert "hunter2" not in repr(frames)
        assert stub.job_manager.preloaded == []
        assert stub.job_manager.ran == []

    async def test_a_runner_cancelled_before_the_task_exists_still_ends_the_stream_and_re_raises(
        self, redis: RedisClient
    ) -> None:
        gateway, _dial = Harness.gateway(redis)
        stub = _Servicer(resolve_error=asyncio.CancelledError())

        with pytest.raises(asyncio.CancelledError):
            await _Pipeline.run(gateway, redis, stub, "fail-cancel", {"root": {"protocol": "ask", "question": "q"}})

        assert await _Pipeline.consume(gateway, "fail-cancel") == [
            _Pipeline.start("fail-cancel"),
            *_Pipeline.fatal(2, "MODULE_RUNTIME_ERROR", "module runner cancelled before the task started"),
        ]

    async def test_the_runner_restores_the_request_ids_bound_before_it_after_a_failure(
        self, redis: RedisClient
    ) -> None:
        """The runner binds its task's IDs for its own calls; a failure must not leak them to its caller."""
        seen: list[dict[str, str]] = []

        async def _on_fatal(code: StreamErrorCode, message: str) -> None:
            await asyncio.sleep(0)
            seen.append(dict(RequestContext.current()))

        token = RequestContext.bind(task_id="caller-task", mission_id="missions:caller")
        try:
            await ModuleRunner(redis_client=redis, servicer=_Servicer(resolve_error=KeyError("x"))).run(  # type: ignore[arg-type]
                Harness.struct({}), task_id="fail-ids", on_fatal=_on_fatal, **IDS
            )
            after = dict(RequestContext.current())
        finally:
            RequestContext.reset(token)

        assert seen == [{"task_id": "fail-ids", **IDS}]
        assert after == {"task_id": "caller-task", "mission_id": "missions:caller"}

    async def test_a_successful_run_is_not_followed_by_any_error(self, redis: RedisClient) -> None:
        """The control row of the table: same pipeline, valid setup and input."""
        gateway, _dial = Harness.gateway(redis)
        stub = _Servicer()

        await _Pipeline.run(gateway, redis, stub, "ok-1", {"root": {"protocol": "ask", "question": "q"}})

        assert await _Pipeline.consume(gateway, "ok-1") == [
            _Pipeline.start("ok-1"),
            (2, {"protocol": "text_chunk", "text": "answer"}),
            (3, {"protocol": "stream.end"}),
        ]
        assert (stub.job_manager.preloaded, stub.job_manager.ran) == (["ok-1"], ["ok-1"])


@pytest.mark.wire
class TestInvalidInputOfAnAgUiModule:
    @pytest.mark.parametrize(
        ("module_class", "run_error"),
        [pytest.param(_AgUiModule, True, id="ag-ui-output"), pytest.param(_PlainModule, False, id="plain-output")],
    )
    async def test_ag_ui_clients_get_a_generic_run_error_before_the_fatal(
        self, redis: RedisClient, module_class: type, run_error: bool
    ) -> None:
        """The AG-UI frame carries the stable code and no detail; the ``stream.error`` follows either way."""
        gateway, _dial = Harness.gateway(redis)
        stub = _Servicer(module_class)

        await _Pipeline.run(gateway, redis, stub, "agui-1", {"root": {"protocol": "ask", "password": "hunter2"}})
        frames = await _Pipeline.consume(gateway, "agui-1")

        events = [(seq, root["event"]) for seq, root in frames if "event" in root]
        assert events == (
            [
                (
                    2,
                    {
                        "type": "RUN_ERROR",
                        "message": "invalid run input",
                        "code": "INPUT_INVALID",
                        "metadata": {"retryable": False},
                    },
                )
            ]
            if run_error
            else []
        )
        assert [root["protocol"] for _seq, root in frames if "event" not in root] == [
            "stream.start",
            "stream.error",
            "stream.end",
        ]
        assert frames[-2][1] == {
            "protocol": "stream.error",
            "code": "INPUT_VALIDATION_ERROR",
            "message": "input validation failed for _Input: top_keys=['root'] missing_fields=['root.question']",
            "fatal": True,
        }
        assert "hunter2" not in repr(frames)


@pytest.mark.lifecycle
class TestCancelSentBeforeTheTaskStarts:
    """A binding tombstone ends the run with ``stream.cancelled`` then ``stream.end``.

    Docs, Cancelling: the tombstone "binds a task started by the same mission (or any task, when the
    cancel carried no mission)".
    """

    @staticmethod
    async def _cancel(gateway: GatewayServicer, task_id: str, mission_id: str) -> None:
        token = RequestContext.bind(mission_id=mission_id)
        try:
            await gateway.SendSignal(Harness.cancel(task_id), FakeServicerContext())
        finally:
            RequestContext.reset(token)

    @pytest.mark.parametrize("canceller", ["missions:owner", ""], ids=["same-mission", "no-mission-header"])
    async def test_a_binding_cancel_ends_the_stream_as_cancelled_and_the_module_is_never_loaded(
        self, redis: RedisClient, canceller: str
    ) -> None:
        gateway, _dial = Harness.gateway(redis)
        stub = _Servicer()
        await self._cancel(gateway, "pre-1", canceller)

        await _Pipeline.run(gateway, redis, stub, "pre-1", {"root": {"protocol": "ask", "question": "q"}})
        frames = await _Pipeline.consume(gateway, "pre-1")

        assert [(seq, root["protocol"], root.get("reason")) for seq, root in frames] == [
            (1, "stream.start", None),
            (2, "stream.cancelled", "signal_service_cancel"),
            (3, "stream.end", None),
        ]
        assert (stub.job_manager.preloaded, stub.job_manager.ran) == ([], [])

    async def test_another_missions_cancel_does_not_stop_the_task(self, redis: RedisClient) -> None:
        gateway, _dial = Harness.gateway(redis)
        stub = _Servicer()
        await self._cancel(gateway, "pre-2", "missions:intruder")

        await _Pipeline.run(gateway, redis, stub, "pre-2", {"root": {"protocol": "ask", "question": "q"}})

        assert await _Pipeline.consume(gateway, "pre-2") == [
            _Pipeline.start("pre-2"),
            (2, {"protocol": "text_chunk", "text": "answer"}),
            (3, {"protocol": "stream.end"}),
        ]
        assert stub.job_manager.ran == ["pre-2"]


class _Consumer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """A consumer's dial-back endpoint that misbehaves in one scripted way after reading ``stream.init``."""

    def __init__(self, behaviour: str) -> None:
        self.behaviour = behaviour
        self.handshakes: list[str] = []
        self.pushed: list[Any] = []
        self.request_ids: list[dict[str, str]] = []

    async def Stream(self, request_iterator: Any, context: Any) -> Any:
        self.request_ids.append({
            key: value
            for key, value in context.invocation_metadata()
            if key in {"x-task-id", "x-setup-id", "x-mission-id"}
        })
        first = await anext(request_iterator)
        self.handshakes.append(first.data.fields["root"].struct_value.fields["protocol"].string_value)
        if self.behaviour == "abort":
            await context.abort(grpc.StatusCode.PERMISSION_DENIED, "consumer refuses this task")
        if self.behaviour == "empty-frames":
            # Frames without data are not a query: they must not start anything.
            for _ in range(3):
                yield gateway_messages_pb2.StreamResponse(seq=7, task_id=first.task_id)
        if self.behaviour == "query":
            yield gateway_messages_pb2.StreamResponse(
                task_id=first.task_id, data=Harness.struct({"root": {"protocol": "ask", "question": "q"}})
            )
            async for pushed in request_iterator:
                self.pushed.append(pushed)


@pytest.mark.grpc
class TestDialBackFailureReachesTheConsumer:
    """A dial-back that fails before the module starts: one in-band fatal, the claim released (docs, StartStream)."""

    @pytest.fixture
    async def consumer(self) -> AsyncIterator[tuple[_Consumer, str]]:
        consumer = _Consumer("close")
        server = grpc.aio.server()
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(consumer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            yield consumer, f"127.0.0.1:{port}"
        finally:
            await server.stop(grace=0.1)

    @pytest.mark.parametrize(
        ("behaviour", "code", "message"),
        [
            pytest.param(
                "close",
                "DIAL_BACK_NO_QUERY",
                "consumer never replied (dial-back BiDi closed without reply)",
                id="consumer-closes-without-a-query",
            ),
            pytest.param(
                "empty-frames",
                "DIAL_BACK_NO_QUERY",
                "consumer never replied (dial-back BiDi closed without reply)",
                id="consumer-sends-only-data-less-frames",
            ),
            pytest.param(
                "abort",
                "DIAL_BACK_RPC_ERROR",
                "dial-back BiDi failed: [PERMISSION_DENIED]",
                id="consumer-aborts-the-call",
            ),
            pytest.param(
                "query",
                "DIAL_BACK_INTERNAL",
                "gateway has no ModuleRunner configured",
                id="gateway-has-no-module-runner",
            ),
        ],
    )
    async def test_the_failure_is_written_once_and_the_task_can_be_started_again(
        self, redis: RedisClient, consumer: tuple[_Consumer, str], behaviour: str, code: str, message: str
    ) -> None:
        endpoint, address = consumer
        endpoint.behaviour = behaviour
        gateway = GatewayServicer(
            redis_client=redis, client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE)
        )

        accepted = await gateway.StartStream(
            Harness.start_request("dial-1", **IDS), FakeServicerContext([("x-client-address", address)])
        )
        await asyncio.wait_for(
            next(t for t in asyncio.all_tasks() if t.get_name() == "dial_consumer_dial-1"), timeout=10
        )
        frames = await _Pipeline.consume(gateway, "dial-1")

        assert accepted.accepted is True
        assert endpoint.handshakes == ["stream.init"]
        assert frames == [_Pipeline.start("dial-1"), *_Pipeline.fatal(2, code, message)]
        assert await redis.get("idem:dial-1") is None
        assert gateway._registry.active_count == 0
        replica, _dial = Harness.gateway(redis)
        retried = await replica.StartStream(Harness.start_request("dial-1", **IDS), FakeServicerContext(ADDRESS))
        assert retried.accepted is True
        assert [e["data"]["root"]["protocol"] for e in await Harness.entries(redis, "dial-1")] == ["stream.start"]


@pytest.mark.grpc
@pytest.mark.idempotency
class TestDialBackThatStartsTheModule:
    """The happy path of the push flow, with the production ``ModuleRunner``: once the module ran, the claim stays."""

    @pytest.fixture
    async def consumer(self) -> AsyncIterator[tuple[_Consumer, str]]:
        consumer = _Consumer("query")
        server = grpc.aio.server()
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(consumer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            yield consumer, f"127.0.0.1:{port}"
        finally:
            await server.stop(grace=0.1)

    async def test_the_consumer_gets_the_whole_run_pushed_and_the_task_cannot_be_started_twice(
        self, redis: RedisClient, consumer: tuple[_Consumer, str]
    ) -> None:
        endpoint, address = consumer
        stub = _Servicer()
        gateway = GatewayServicer(
            redis_client=redis,
            client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
            module_runner=ModuleRunner(redis_client=redis, servicer=stub),  # type: ignore[arg-type]
        )

        accepted = await gateway.StartStream(
            Harness.start_request("dial-ok", **IDS), FakeServicerContext([("x-client-address", address)])
        )
        await asyncio.wait_for(
            next(t for t in asyncio.all_tasks() if t.get_name() == "dial_consumer_dial-ok"), timeout=10
        )
        pushed = Harness.sentinels(endpoint.pushed)
        pushed[0][1].pop("started_at")
        replica, dial = Harness.gateway(redis)
        again = await replica.StartStream(Harness.start_request("dial-ok", **IDS), FakeServicerContext(ADDRESS))

        assert accepted.accepted is True
        assert endpoint.handshakes == ["stream.init"]
        assert pushed == [
            _Pipeline.start("dial-ok"),
            (2, {"protocol": "text_chunk", "text": "answer"}),
            (3, {"protocol": "stream.end"}),
        ]
        assert {msg.task_id for msg in endpoint.pushed} == {"dial-ok"}
        assert (stub.job_manager.preloaded, stub.job_manager.ran) == (["dial-ok"], ["dial-ok"])
        # At-most-once: the module ran, so the claim is kept and a second StartStream is refused.
        assert await redis.get("idem:dial-ok") is not None
        assert (again.accepted, dial.calls) == (False, [])
        assert gateway._registry.active_count == 0


@pytest.mark.grpc
@pytest.mark.contract
class TestDialBackRequestIds:
    """``_dial_consumer`` binds the task's IDs "so the dial-back BiDi + logs carry them" (CLAUDE.md: propagate IDs)."""

    @pytest.fixture
    async def consumer(self) -> AsyncIterator[tuple[_Consumer, str]]:
        consumer = _Consumer("query")
        server = grpc.aio.server()
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(consumer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        try:
            yield consumer, f"127.0.0.1:{port}"
        finally:
            await server.stop(grace=0.1)

    async def test_the_dial_backs_logs_carry_the_tasks_ids_not_those_of_the_call_that_started_it(
        self, redis: RedisClient, consumer: tuple[_Consumer, str]
    ) -> None:
        """A line of the dial-back that gives no setup or mission still names those of the task it serves."""
        _endpoint, address = consumer
        gateway = GatewayServicer(
            redis_client=redis,
            client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
            module_runner=ModuleRunner(redis_client=redis, servicer=_Servicer()),  # type: ignore[arg-type]
        )
        captured = logging.handlers.BufferingHandler(capacity=10_000)
        captured.addFilter(RequestIdLogFilter())
        level = logger.level
        logger.addHandler(captured)
        logger.setLevel(logging.DEBUG)
        try:
            token = RequestContext.bind(task_id="caller-task", setup_id="setups:caller", mission_id="missions:caller")
            try:
                accepted = await gateway.StartStream(
                    Harness.start_request("dial-logs", **IDS), FakeServicerContext([("x-client-address", address)])
                )
            finally:
                RequestContext.reset(token)
            await asyncio.wait_for(
                next(t for t in asyncio.all_tasks() if t.get_name() == "dial_consumer_dial-logs"), timeout=10
            )
        finally:
            logger.removeHandler(captured)
            logger.setLevel(level)

        assert accepted.accepted is True
        # The reader's first-frame timing line is logged with its task only: the other IDs come from the bound context.
        (first_frame,) = [r for r in captured.buffer if r.getMessage().startswith("First stream entry")]
        assert (first_frame.task_id, first_frame.setup_id, first_frame.mission_id) == (
            "dial-logs",
            "setups:alpha",
            "missions:owner",
        )

    async def test_the_dial_back_carries_the_tasks_ids_not_those_of_the_call_that_started_it(
        self, redis: RedisClient, consumer: tuple[_Consumer, str]
    ) -> None:
        endpoint, address = consumer
        gateway = GatewayServicer(
            redis_client=redis,
            client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
            module_runner=ModuleRunner(redis_client=redis, servicer=_Servicer()),  # type: ignore[arg-type]
        )

        # The caller's own IDs are bound around StartStream, as RequestIdServerInterceptor binds its x-* headers.
        token = RequestContext.bind(task_id="caller-task", setup_id="setups:caller", mission_id="missions:caller")
        try:
            accepted = await gateway.StartStream(
                Harness.start_request("dial-ids", **IDS), FakeServicerContext([("x-client-address", address)])
            )
        finally:
            RequestContext.reset(token)
        await asyncio.wait_for(
            next(t for t in asyncio.all_tasks() if t.get_name() == "dial_consumer_dial-ids"), timeout=10
        )

        assert accepted.accepted is True
        assert endpoint.request_ids == [
            {"x-task-id": "dial-ids", "x-setup-id": "setups:alpha", "x-mission-id": "missions:owner"}
        ]


class _PausingJobManager(_JobManager):
    """A module that writes one chunk, waits for ``resume_when``, then writes two more and ends."""

    def __init__(self, resume_when: asyncio.Event) -> None:
        super().__init__()
        self._resume_when = resume_when

    async def run_instance(self, *, job_id: str, callback: Any, **_kwargs: Any) -> None:
        self.ran.append(job_id)
        await callback(_Answer(root={"protocol": "text_chunk", "text": "part-1"}))
        await self._resume_when.wait()
        await callback(_Answer(root={"protocol": "text_chunk", "text": "part-2"}))
        await callback(_Answer(root={"protocol": "text_chunk", "text": "part-3"}))
        await callback(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))


class _ReconnectingConsumer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """A consumer that answers ``stream.init`` with its query and ``stream.resume`` with its highest seq."""

    def __init__(self, *, drop_after: int | None = None, abort_after_end: bool = False) -> None:
        self.handshakes: list[str] = []
        self.dials: list[list[Any]] = []
        self.dropped = asyncio.Event()
        self._drop_after = drop_after
        self._abort_after_end = abort_after_end

    async def Stream(self, request_iterator: Any, context: Any) -> Any:
        first = await anext(request_iterator)
        handshake = first.data.fields["root"].struct_value.fields["protocol"].string_value
        self.handshakes.append(handshake)
        cursor = max((msg.from_seq for dial in self.dials for msg in dial), default=0)
        received: list[Any] = []
        self.dials.append(received)
        if handshake == "stream.init":
            yield gateway_messages_pb2.StreamResponse(
                task_id=first.task_id, data=Harness.struct({"root": {"protocol": "ask", "question": "q"}})
            )
        else:
            yield gateway_messages_pb2.StreamResponse(task_id=first.task_id, seq=cursor)
        async for pushed in request_iterator:
            received.append(pushed)
            if handshake == "stream.init" and len(received) == self._drop_after:
                self.dropped.set()
                await context.abort(grpc.StatusCode.UNAVAILABLE, "consumer restarted")
            if Harness.sentinels([pushed])[0][1].get("protocol") == "stream.end":
                if self._abort_after_end:
                    await context.abort(grpc.StatusCode.CANCELLED, "consumer went away after the end")
                return


@pytest.mark.grpc
@pytest.mark.lifecycle
class TestDialBackReconnect:
    """Docs, Buffer and recovery: the producer keeps writing while the BiDi is down; the re-dial resumes, no re-run."""

    @staticmethod
    async def _serve(consumer: _ReconnectingConsumer) -> tuple[grpc.aio.Server, str]:
        server = grpc.aio.server()
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(consumer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        return server, f"127.0.0.1:{port}"

    @staticmethod
    async def _run(redis: RedisClient, stub: _Servicer, address: str, task_id: str) -> GatewayServicer:
        gateway = GatewayServicer(
            redis_client=redis,
            client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
            module_runner=ModuleRunner(redis_client=redis, servicer=stub),  # type: ignore[arg-type]
        )
        accepted = await gateway.StartStream(
            Harness.start_request(task_id, **IDS), FakeServicerContext([("x-client-address", address)])
        )
        assert accepted.accepted is True
        await asyncio.wait_for(
            next(t for t in asyncio.all_tasks() if t.get_name() == f"dial_consumer_{task_id}"), timeout=10
        )
        return gateway

    @staticmethod
    def _frames(messages: list[Any]) -> list[tuple[int, str]]:
        return [(seq, root.get("text", root["protocol"])) for seq, root in Harness.sentinels(messages)]

    @staticmethod
    async def _drop_seen(consumer: _ReconnectingConsumer, address: str, others: int = 0) -> None:
        """Return once the gateway let go of the dropped BiDi: only ``others`` refs remain on its channel.

        The module writes on only after this. Written while the gateway still holds the dead call, the tail
        would be handed to it and ``stream.end`` counted as delivered, so no re-dial would follow.
        """
        await consumer.dropped.wait()
        held = GrpcClientWrapper._ref_counts
        while sum(n for key, n in held.items() if key.startswith(f"{address}:")) != others:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.005)

    async def test_a_consumer_dropped_mid_stream_is_re_dialed_and_gets_only_what_follows_its_cursor(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.01")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.02")
        consumer = _ReconnectingConsumer(drop_after=2)
        stub = _Servicer()
        resume_when = asyncio.Event()
        stub.job_manager = _PausingJobManager(resume_when)
        server, address = await self._serve(consumer)

        async def _write_on_once_dropped() -> None:
            await self._drop_seen(consumer, address)
            resume_when.set()

        writer = asyncio.create_task(_write_on_once_dropped())
        try:
            gateway = await self._run(redis, stub, address, "dial-resume")
            await writer
        finally:
            await server.stop(grace=0.1)

        assert consumer.handshakes == ["stream.init", "stream.resume"]
        assert [self._frames(dial) for dial in consumer.dials] == [
            [(1, "stream.start"), (2, "part-1")],
            [(3, "part-2"), (4, "part-3"), (5, "stream.end")],
        ]
        # The module ran once, across the reconnect, and its claim is kept.
        assert stub.job_manager.ran == ["dial-resume"]
        assert await redis.get("idem:dial-resume") is not None
        assert gateway._registry.active_count == 0

    async def test_the_re_dial_opens_a_fresh_channel_when_the_shared_one_went_bad(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``evict_consumer_channel``: a resume never reuses a connection left broken; other holders keep theirs."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "1")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.2")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.25")
        consumer = _ReconnectingConsumer(drop_after=2)
        stub = _Servicer()
        resume_when = asyncio.Event()
        stub.job_manager = _PausingJobManager(resume_when)
        server, address = await self._serve(consumer)
        # Another task to the same consumer holds the shared channel; it goes bad when this task's BiDi drops.
        other = GrpcCommunication(
            mission_id="missions:owner",
            setup_id="setups:alpha",
            setup_version_id="",
            client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
        )
        _other_stub, release_other = other.dial_consumer_stream(address)
        shared = other._channel
        assert shared is not None

        async def _break_on_drop() -> None:
            await self._drop_seen(consumer, address, others=1)
            await shared.close()
            resume_when.set()

        breaker = asyncio.create_task(_break_on_drop())
        try:
            await self._run(redis, stub, address, "dial-fresh")
            await breaker
        finally:
            await release_other()
            await server.stop(grace=0.1)

        assert consumer.handshakes == ["stream.init", "stream.resume"]
        assert [self._frames(dial) for dial in consumer.dials][1] == [
            (3, "part-2"),
            (4, "part-3"),
            (5, "stream.end"),
        ]
        assert stub.job_manager.ran == ["dial-fresh"]

    async def test_a_consumer_that_aborts_after_stream_end_is_not_re_dialed(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only a BiDi that died *before* delivering ``stream.end`` is a re-dial candidate."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "1")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.01")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.02")
        consumer = _ReconnectingConsumer(abort_after_end=True)
        stub = _Servicer()
        server, address = await self._serve(consumer)
        try:
            await self._run(redis, stub, address, "dial-ended")
        finally:
            await server.stop(grace=0.1)

        assert consumer.handshakes == ["stream.init"]
        assert [self._frames(dial) for dial in consumer.dials] == [
            [(1, "stream.start"), (2, "answer"), (3, "stream.end")]
        ]
        assert stub.job_manager.ran == ["dial-ended"]
