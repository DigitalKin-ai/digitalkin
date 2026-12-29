"""R2 regression: a Redis failure on the gateway data path surfaces in-band, never as an opaque gRPC abort.

Stream reads end with ``stream.error(REDIS_UNAVAILABLE)`` + ``stream.end``; StartStream answers
``accepted=false`` and undoes what it had done; ``_emit_fatal_to_redis`` never raises.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any, NoReturn

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisError, ResponseError
from redis.exceptions import TimeoutError as RedisTimeoutError

from digitalkin.grpc_servers.stream_session import StreamSession
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.modules.tool_error import ToolError
from tests.gateway.gateway_stream_support import FakeServicerContext, Harness, Raising, RequestStream
from tests.written_log import WrittenLog

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15), pytest.mark.regression]

ADDRESS = (("x-client-address", "10.0.0.5:50080"),)


@pytest.fixture
async def redis() -> AsyncIterator[RedisClient]:
    client = Harness.redis()
    yield client
    await client.close()


class _Outage:
    """Redis faults injected at the ``RedisClient`` boundary."""

    @staticmethod
    def after_first_read(redis: RedisClient, monkeypatch: pytest.MonkeyPatch, error: RedisError) -> None:
        """The first XREAD is served, every later one fails: a cut in the middle of a stream."""
        real_xread = redis.xread
        reads: list[int] = []

        async def _xread(streams: Any, *, count: int = 50, block: int = 1000) -> list:
            reads.append(1)
            if len(reads) > 1:
                raise error
            return await real_xread(streams, count=count, block=block)

        monkeypatch.setattr(redis, "xread", _xread)

    @staticmethod
    def broken_pipeline(redis: RedisClient, monkeypatch: pytest.MonkeyPatch) -> None:
        """Commands queue fine; the round trip fails."""

        class _Pipeline:
            def delete(self, *names: str) -> _Pipeline:
                return self

            def xadd(self, name: str, fields: dict[str, Any]) -> _Pipeline:
                return self

            def expire(self, name: str, seconds: int) -> _Pipeline:
                return self

            def get(self, name: str) -> _Pipeline:
                return self

            execute = Raising(RedisConnectionError("connection lost mid-pipeline"))

        monkeypatch.setattr(redis, "pipeline", _Pipeline)


@pytest.mark.chaos
class TestStreamReadOutage:
    @pytest.mark.parametrize(
        ("error", "kind", "detail"),
        [
            pytest.param(
                RedisConnectionError("Connection reset by peer"),
                "ConnectionError",
                "ConnectionError: Connection reset by peer",
                id="conn",
            ),
            pytest.param(
                RedisTimeoutError("Timeout reading from cache:6379"),
                "TimeoutError",
                "TimeoutError: Timeout reading from cache:6379",
                id="timeout",
            ),
            pytest.param(
                ResponseError("OOM command not allowed when used memory > 'maxmemory'"),
                "ResponseError",
                "ResponseError: OOM command not allowed when used memory > 'maxmemory'",
                id="oom",
            ),
        ],
    )
    async def test_a_cut_mid_stream_delivers_what_was_read_then_names_the_concrete_error(
        self,
        redis: RedisClient,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        error: RedisError,
        kind: str,
        detail: str,
    ) -> None:
        """``RedisError`` spans many causes: the frame names its type, the log the whole error.

        redis-py's text can name the Redis host (``cache:6379``): it stays in the gateway log.
        """
        await Harness.write_output(redis, "cut-1", 0, {"root": {"protocol": "stream.start", "task_id": "cut-1"}})
        await Harness.write_output(redis, "cut-1", 1, {"root": {"protocol": "text_chunk", "text": "half an answer"}})
        servicer, _dial = Harness.gateway(redis)
        _Outage.after_first_read(redis, monkeypatch, error)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            responses = [
                r
                async for r in servicer.Stream(RequestStream([Harness.stream_request("cut-1")]), FakeServicerContext())
            ]

        assert Harness.sentinels(responses) == [
            (1, {"protocol": "stream.start", "task_id": "cut-1"}),
            (2, {"protocol": "text_chunk", "text": "half an answer"}),
            (
                0,
                {
                    "protocol": "stream.error",
                    "code": "REDIS_UNAVAILABLE",
                    "message": f"redis unavailable during stream read: {kind}",
                    "fatal": True,
                },
            ),
            (0, {"protocol": "stream.end"}),
        ]
        [record] = [r for r in caplog.records if r.getMessage().startswith("Stream read stopped")]
        assert record.getMessage() == f"Stream read stopped by a Redis error: {detail}"
        assert record.exc_info is not None
        assert record.exc_info[1] is error
        assert record.task_id == "cut-1"

    @pytest.mark.parametrize("cause", ["redis-cut", "idle"])
    async def test_an_attached_read_that_ends_on_an_error_leaves_the_dial_back_session_alone(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, cause: str
    ) -> None:
        """The error's ``stream.end`` is a seq-0 control frame, not the stream's end: the dial-back still pushes."""
        if cause == "idle":
            monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "0.2")
        await Harness.write_output(redis, "attach-1", 0, {"root": {"protocol": "stream.start", "task_id": "attach-1"}})
        await Harness.write_output(redis, "attach-1", 1, {"root": {"protocol": "text_chunk", "text": "half"}})
        servicer, _dial = Harness.gateway(redis)
        session = StreamSession(task_id="attach-1")
        assert await servicer._registry.register(session) is True
        if cause == "redis-cut":
            _Outage.after_first_read(redis, monkeypatch, RedisConnectionError("Connection reset by peer"))

        responses = [
            r async for r in servicer.Stream(RequestStream([Harness.stream_request("attach-1")]), FakeServicerContext())
        ]

        assert [(seq, root["protocol"]) for seq, root in Harness.sentinels(responses)] == [
            (1, "stream.start"),
            (2, "text_chunk"),
            (0, "stream.error"),
            (0, "stream.end"),
        ]
        assert servicer._registry.get("attach-1") is session
        assert session._stop_event.is_set() is False

    async def test_an_attached_read_that_reaches_the_streams_own_end_releases_the_session(
        self, redis: RedisClient
    ) -> None:
        await Harness.write_output(redis, "attach-2", 0, {"root": {"protocol": "stream.start", "task_id": "attach-2"}})
        await Harness.write_eos(redis, "attach-2")
        servicer, _dial = Harness.gateway(redis)
        session = StreamSession(task_id="attach-2")
        assert await servicer._registry.register(session) is True

        responses = [
            r async for r in servicer.Stream(RequestStream([Harness.stream_request("attach-2")]), FakeServicerContext())
        ]

        assert Harness.sentinels(responses)[-1] == (2, {"protocol": "stream.end"})
        assert servicer._registry.get("attach-2") is None
        assert session._stop_event.is_set() is True

    async def test_an_outage_on_the_existence_check_is_redis_unavailable_not_task_not_found(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Answering NOT_FOUND here would tell a client its running task never existed."""
        await Harness.write_output(redis, "cut-xlen", 1, {"root": {"protocol": "text_chunk", "text": "exists"}})
        servicer, _dial = Harness.gateway(redis)

        monkeypatch.setattr(redis, "xlen", Raising(RedisTimeoutError("Timeout reading from cache:6379")))

        responses = [
            r async for r in servicer.Stream(RequestStream([Harness.stream_request("cut-xlen")]), FakeServicerContext())
        ]

        assert Harness.sentinels(responses) == [
            (
                0,
                {
                    "protocol": "stream.error",
                    "code": "REDIS_UNAVAILABLE",
                    "message": "redis unavailable",
                    "fatal": True,
                },
            ),
            (0, {"protocol": "stream.end"}),
        ]


@pytest.mark.lifecycle
class TestStartStreamOutage:
    async def test_an_outage_on_the_claim_refuses_the_task_and_registers_nothing(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        servicer, dial = Harness.gateway(redis)

        monkeypatch.setattr(redis, "eval", Raising(RedisConnectionError("connection refused")))

        response = await servicer.StartStream(Harness.start_request("out-claim"), FakeServicerContext(ADDRESS))

        assert (response.accepted, response.task_id) == (False, "out-claim")
        assert servicer._registry.active_count == 0
        assert dial.calls == []
        assert await Harness.keys(redis) == set()

    async def test_an_outage_on_the_seed_undoes_the_claim_and_the_session_so_a_retry_runs(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        servicer, dial = Harness.gateway(redis)
        with monkeypatch.context() as outage:
            _Outage.broken_pipeline(redis, outage)
            refused = await servicer.StartStream(Harness.start_request("out-seed"), FakeServicerContext(ADDRESS))
            keys_after_refusal = await Harness.keys(redis)
            sessions_after_refusal = servicer._registry.active_count
            dials_after_refusal = list(dial.calls)

        retried = await servicer.StartStream(Harness.start_request("out-seed"), FakeServicerContext(ADDRESS))
        await dial.started.wait()

        assert (refused.accepted, refused.task_id) == (False, "out-seed")
        assert (keys_after_refusal, sessions_after_refusal, dials_after_refusal) == (set(), 0, [])
        assert retried.accepted is True
        assert [call["task_id"] for call in dial.calls] == ["out-seed"]

    async def test_a_seed_redis_refuses_is_told_without_the_refused_command(
        self, redis: RedisClient, caplog: pytest.LogCaptureFixture
    ) -> None:
        servicer, _ = Harness.gateway(redis)
        await redis._client.rpush("cancel:out-type", "not a string")

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            response = await servicer.StartStream(Harness.start_request("out-type"), FakeServicerContext(ADDRESS))

        assert response.accepted is False
        assert caplog.messages == [
            "Task refused, its stream could not be created in Redis: "
            "ResponseError: WRONGTYPE Operation against a key holding the wrong kind of value"
        ]

    async def test_a_release_that_fails_too_still_refuses_and_frees_the_session(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        servicer, dial = Harness.gateway(redis)
        _Outage.broken_pipeline(redis, monkeypatch)

        monkeypatch.setattr(redis, "delete", Raising(RedisConnectionError("connection refused")))

        response = await servicer.StartStream(Harness.start_request("out-both"), FakeServicerContext(ADDRESS))

        assert (response.accepted, response.task_id) == (False, "out-both")
        assert servicer._registry.active_count == 0
        assert dial.calls == []

    @pytest.mark.parametrize("cut", ["caller-cancels", "unexpected-error", "cancel-and-release-fails"])
    async def test_a_start_stream_cut_before_the_dial_back_releases_its_claim_and_session(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, cut: str
    ) -> None:
        """Nothing else frees them: the claim would refuse the task for the idem TTL, the session hold a slot."""
        servicer, dial = Harness.gateway(redis)
        reached = asyncio.Event()
        real_pipeline = redis.pipeline

        class _StalledPipeline:
            """The seed round trip: queued for real, never answered (or failing with a non-Redis error)."""

            def __init__(self) -> None:
                self._pipe = real_pipeline()

            def __getattr__(self, name: str) -> Any:
                return getattr(self._pipe, name)

            async def execute(self) -> NoReturn:
                reached.set()
                if cut == "unexpected-error":
                    msg = "bad reply"
                    raise ValueError(msg)
                await asyncio.Event().wait()
                raise AssertionError  # pragma: no cover

        monkeypatch.setattr(redis, "pipeline", _StalledPipeline)
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            call = asyncio.create_task(
                servicer.StartStream(Harness.start_request("cut-start"), FakeServicerContext(ADDRESS))
            )
            await reached.wait()
            if cut == "cancel-and-release-fails":
                monkeypatch.setattr(redis, "delete", Raising(RedisConnectionError("connection refused")))
            if cut != "unexpected-error":
                call.cancel()
            with pytest.raises(ValueError if cut == "unexpected-error" else asyncio.CancelledError):
                await call

        # A release Redis refuses leaves the claim to its TTL; the session is freed whatever happens.
        assert (await redis.get("idem:cut-start") is None) is (cut != "cancel-and-release-fails")
        assert servicer._registry.get("cut-start") is None
        assert servicer._registry.active_count == 0
        assert dial.calls == []
        # A caller that leaves is normal life; anything else that cuts the start is not.
        level, error = (
            (logging.WARNING, "ValueError('bad reply')")
            if cut == "unexpected-error"
            else (logging.DEBUG, "CancelledError()")
        )
        assert [(r.levelno, r.getMessage()) for r in caplog.records if "interrupted" in r.getMessage()] == [
            (level, f"Task start interrupted before the consumer was dialed: {error}")
        ]


@pytest.mark.chaos
class TestFatalEmitOutage:
    async def test_emit_fatal_never_raises_and_logs_the_error_it_could_not_write(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        servicer, _dial = Harness.gateway(redis)

        # The error, its EOS and both TTLs are one script: nothing of it lands when Redis refuses it.
        monkeypatch.setattr(redis, "eval", Raising(RedisConnectionError("connection refused")))

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            await servicer._emit_fatal_to_redis(
                "out-fatal",
                StreamErrorCode.DIAL_BACK_UNREACHABLE,
                "consumer 10.0.0.5:50080 unreachable",
                log_extra={"task_id": "out-fatal", "setup_id": "setups:alpha", "mission_id": "missions:owner"},
            )

        [record] = [r for r in caplog.records if r.getMessage().startswith("Task failed")]
        assert record.getMessage() == (
            "Task failed, and the error that ends its stream could not be written to Redis: "
            "[DIAL_BACK_UNREACHABLE] consumer 10.0.0.5:50080 unreachable"
        )
        assert (record.task_id, record.mission_id) == ("out-fatal", "missions:owner")
        assert await Harness.keys(redis) == set()

    @pytest.mark.security
    @pytest.mark.parametrize(
        ("state", "line"),
        [
            ("written", "Task failed: [MODULE_RUNTIME_ERROR]"),
            ("ended", "Error not sent, the stream already ended: [MODULE_RUNTIME_ERROR]"),
            (
                "outage",
                "Task failed, and the error that ends its stream could not be written to Redis: [MODULE_RUNTIME_ERROR]",
            ),
        ],
    )
    async def test_a_failure_the_runner_logged_is_told_by_its_code_only(
        self,
        redis: RedisClient,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        state: str,
        line: str,
    ) -> None:
        """Its text quotes the module, and so does the error the Redis failure is raised under."""
        servicer, _dial = Harness.gateway(redis)
        if state == "ended":
            await redis.xadd("task:out-quote:stream", {"eos": "true"})
        elif state == "outage":
            monkeypatch.setattr(redis, "eval", Raising(RedisConnectionError("connection refused")))

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            try:
                msg = "Server says: pr1vate"
                raise ToolError(msg)
            except ToolError as error:
                await servicer._emit_fatal_to_redis(
                    "out-quote", StreamErrorCode.MODULE_RUNTIME_ERROR, str(error), log_extra={}, logged=True
                )

        assert line in caplog.messages
        shown = [r for r in caplog.records if WrittenLog.hides_content(r)]
        assert "pr1vate" not in "".join(caplog.handler.format(r) for r in shown)
        assert ("pr1vate" in str(await Harness.entries(redis, "out-quote"))) == (state == "written")
