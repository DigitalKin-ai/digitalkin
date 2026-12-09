"""Gateway Redis key lifecycle: the ``idem:`` claim across a dial-back, TTLs after a fatal end (R3).

Contract (``docs/gateway_protocol.md``, StartStream): "If the dial-back fails before the module starts
[...], the gateway writes ``stream.error`` + ``stream.end`` and releases the claim, so the same
``task_id`` can be started again."
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.gateway.gateway_stream_support import FakeServicerContext, Harness, Raising

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15), pytest.mark.lifecycle]

ADDRESS = (("x-client-address", "10.0.0.5:50080"),)


@pytest.fixture
async def redis() -> AsyncIterator[RedisClient]:
    client = Harness.redis()
    yield client
    await client.close()


class _Runner:
    """Stand-in ``ModuleRunner``: hands out runner tasks and records the local cancels the dial-back asks for."""

    def __init__(self) -> None:
        self.tasks: list[asyncio.Task[Any]] = []
        self.cancels: list[tuple[str, CancellationReason]] = []

    def spawn(self) -> asyncio.Task[Any]:
        task = asyncio.create_task(asyncio.Event().wait())
        self.tasks.append(task)
        return task

    def cancel(self, task_id: str, reason: CancellationReason, *, stream_ended: bool = False) -> bool:
        self.cancels.append((task_id, reason))
        return True

    async def close(self) -> list[bool]:
        """Stop the runner tasks the dial-back left running.

        Returns:
            Whether each runner task had been cancelled by the dial-back.
        """
        await asyncio.sleep(0)
        cancelled = [task.cancelled() for task in self.tasks]
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        return cancelled


class _Dial:
    """Drives the real ``_dial_consumer`` of a StartStream to its end."""

    @staticmethod
    async def start_and_wait(servicer: GatewayServicer, task_id: str) -> bool:
        response = await servicer.StartStream(Harness.start_request(task_id), FakeServicerContext(ADDRESS))
        dial = next(t for t in asyncio.all_tasks() if t.get_name() == f"dial_consumer_{task_id}")
        await dial
        return response.accepted

    @staticmethod
    def scripted(servicer: GatewayServicer, script: list[tuple[bool, bool | None]], runner: _Runner) -> list[bool]:
        """Replace the network attempt by a script of ``(spawns_the_runner, verdict)`` outcomes.

        A verdict is ``_run_dial_attempt``'s: None once ``stream.end`` was delivered, True when the BiDi died
        before it (re-dial), False when the attempt ended for good.

        Returns:
            The ``resume`` flag of every attempt made, filled as the dial-back runs.
        """
        resumes: list[bool] = []
        remaining = list(script)

        async def _attempt(*, resume: bool, on_reply: Any, **_ids: str) -> bool | None:
            await asyncio.sleep(0)
            resumes.append(resume)
            spawns, verdict = remaining.pop(0)
            if spawns:
                on_reply(runner.spawn())
            return verdict

        servicer._run_dial_attempt = _attempt  # type: ignore[method-assign]
        return resumes


@pytest.mark.lifecycle
class TestFailedDialBeforeTheModuleStarts:
    async def test_the_failure_is_written_in_band_the_claim_released_and_the_retry_starts_clean(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", "33")
        # No client_config: the dial-back cannot even build its channel.
        servicer = GatewayServicer(redis_client=redis)

        accepted = await _Dial.start_and_wait(servicer, "dial-fail")
        session_count = servicer._registry.active_count
        failed = await Harness.entries(redis, "dial-fail")
        keys = await Harness.keys(redis)
        ttl = await redis._client.ttl("task:dial-fail:stream")

        # Any replica may take the retry.
        replica, dial = Harness.gateway(redis)
        retried = await replica.StartStream(Harness.start_request("dial-fail"), FakeServicerContext(ADDRESS))

        assert accepted is True
        # The error takes the seq after the seeded stream.start (seq 0), like the module's first output would.
        assert [e.get("seq") for e in failed] == ["0", "1", None]
        assert [e.get("data", {}).get("root") for e in failed[1:]] == [
            {
                "protocol": "stream.error",
                "code": "DIAL_BACK_INTERNAL",
                "message": "gateway has no client_config to dial back with",
                "fatal": True,
            },
            None,
        ]
        assert failed[0]["data"]["root"]["protocol"] == "stream.start"
        assert failed[-1] == {"eos": True}
        assert (keys, ttl, session_count) == ({"task:dial-fail:stream"}, 33, 0)
        assert retried.accepted is True
        assert [e["data"]["root"]["protocol"] for e in await Harness.entries(redis, "dial-fail")] == ["stream.start"]
        await dial.started.wait()

    async def test_a_release_that_fails_is_logged_and_the_session_is_still_freed(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        servicer = GatewayServicer(redis_client=redis)
        _Dial.scripted(servicer, [(False, False)], _Runner())
        response = await servicer.StartStream(Harness.start_request("dial-norelease"), FakeServicerContext(ADDRESS))
        session = servicer._registry.get("dial-norelease")

        monkeypatch.setattr(redis, "delete", Raising(RedisConnectionError("connection refused")))
        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            await next(t for t in asyncio.all_tasks() if t.get_name() == "dial_consumer_dial-norelease")

        assert response.accepted is True
        assert [r.getMessage() for r in caplog.records if "idem release" in r.getMessage()] == [
            "idem release after failed dial failed"
        ]
        assert servicer._registry.get("dial-norelease") is None
        assert session is not None
        assert session._stop_event.is_set()


@pytest.mark.idempotency
class TestClaimAcrossTheDialBack:
    """The claim is the at-most-once guard: it goes only when the module never started."""

    @pytest.mark.parametrize(
        ("script", "resumes", "claim_kept", "cancelled"),
        [
            pytest.param([(False, False)], [False], False, False, id="terminal-failure-before-the-runner"),
            pytest.param([(False, True)], [False], False, False, id="bidi-died-before-the-runner-is-not-re-dialed"),
            pytest.param([(True, None)], [False], True, False, id="runner-spawned-clean-end"),
            pytest.param(
                [(True, True), (False, True), (False, None)], [False, True, True], True, False, id="re-dials-resume"
            ),
            pytest.param([(True, False)], [False], True, True, id="runner-spawned-then-ended-for-good"),
            pytest.param([(True, True), (False, False)], [False, True], True, True, id="re-dial-ended-for-good"),
        ],
    )
    async def test_claim_is_released_only_when_no_attempt_spawned_the_runner(
        self,
        redis: RedisClient,
        monkeypatch: pytest.MonkeyPatch,
        script: list[tuple[bool, bool | None]],
        resumes: list[bool],
        claim_kept: bool,
        cancelled: bool,
    ) -> None:
        """A started module nobody reads any more (the dial-back gave up before ``stream.end``) is cancelled."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.01")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.02")
        runner = _Runner()
        servicer = GatewayServicer(redis_client=redis, module_runner=runner)  # type: ignore[arg-type]
        attempts = _Dial.scripted(servicer, script, runner)
        # Another task's claim must never be released by this dial-back.
        await redis.set("idem:dial-claim-2", "replica-7|missions:owner", ex=900)

        accepted = await _Dial.start_and_wait(servicer, "dial-claim")

        assert accepted is True
        assert attempts == resumes
        assert (await redis.get("idem:dial-claim") is not None) is claim_kept
        assert await redis.get("idem:dial-claim-2") == b"replica-7|missions:owner"
        assert servicer._registry.active_count == 0
        assert runner.cancels == ([("dial-claim", CancellationReason.GRPC_SERVICE_ERROR)] if cancelled else [])
        assert await runner.close() == ([cancelled] if claim_kept else [])
        # The output stream is left for replay either way.
        assert [e["data"]["root"]["protocol"] for e in await Harness.entries(redis, "dial-claim")] == ["stream.start"]

    async def test_a_kept_claim_refuses_the_same_task_again(self, redis: RedisClient) -> None:
        servicer = GatewayServicer(redis_client=redis)
        runner = _Runner()
        _Dial.scripted(servicer, [(True, None)], runner)
        await _Dial.start_and_wait(servicer, "dial-once")
        await runner.close()
        replica, dial = Harness.gateway(redis)

        again = await replica.StartStream(Harness.start_request("dial-once"), FakeServicerContext(ADDRESS))

        assert (again.accepted, again.task_id) == (False, "dial-once")
        assert dial.calls == []


@pytest.mark.lifecycle
class TestReDialDecision:
    """``_dial_consumer`` re-dials a dropped BiDi only while there is something to resume, and only within the window."""

    @pytest.mark.parametrize(
        ("after_the_drop", "cancelled"),
        [
            pytest.param("session-stopped", False, id="session-stopped"),
            pytest.param("session-gone", False, id="session-gone"),
            pytest.param("stream-expired", True, id="stream-expired"),
            pytest.param("stream-unreadable", True, id="stream-unreadable"),
        ],
    )
    async def test_a_dropped_bidi_is_not_re_dialed_once_there_is_nothing_left_to_resume(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, after_the_drop: str, cancelled: bool
    ) -> None:
        """Re-dial only while the session is live and its stream retained; the runner ran, so the claim stays.

        A stopped or gone session was ended by its owner; a stream the dial-back cannot resume leaves the module
        writing for nobody, so it is cancelled.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.01")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.02")
        runner = _Runner()
        servicer = GatewayServicer(redis_client=redis, module_runner=runner)  # type: ignore[arg-type]
        resumes: list[bool] = []

        async def _attempt(*, task_id: str, resume: bool, on_reply: Any, **_ids: str) -> bool:
            await asyncio.sleep(0)
            resumes.append(resume)
            if resume:
                return False
            on_reply(runner.spawn())
            if after_the_drop == "session-stopped":
                servicer._registry.get(task_id).stop()
            elif after_the_drop == "session-gone":
                await servicer._registry.unregister(task_id)
            elif after_the_drop == "stream-expired":
                await redis._client.delete(f"task:{task_id}:stream")
            else:
                monkeypatch.setattr(redis, "xlen", Raising(RedisConnectionError("Connection reset by peer")))
            return True

        servicer._run_dial_attempt = _attempt  # type: ignore[method-assign]

        accepted = await _Dial.start_and_wait(servicer, "dial-stop")

        assert accepted is True
        assert resumes == [False]
        assert await redis.get("idem:dial-stop") is not None
        assert servicer._registry.active_count == 0
        assert runner.cancels == ([("dial-stop", CancellationReason.GRPC_SERVICE_ERROR)] if cancelled else [])
        assert await runner.close() == [cancelled]

    @pytest.mark.parametrize(
        ("window", "backoff", "attempts"),
        [
            pytest.param(0.4, (0.02, 0.05), range(3, 30), id="short-backoffs-fill-the-window"),
            pytest.param(0.2, (1.0, 1.2), range(2, 3), id="a-backoff-longer-than-the-window-is-cut-at-its-end"),
        ],
    )
    async def test_re_dials_last_the_whole_reconnect_window_and_none_happens_after_it(
        self,
        redis: RedisClient,
        monkeypatch: pytest.MonkeyPatch,
        window: float,
        backoff: tuple[float, float],
        attempts: range,
    ) -> None:
        """The window is armed at the first drop, never re-armed by a later one, and no re-dial lands past it.

        Past the window the module is cancelled: nothing will read its output again.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", str(window))
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", str(backoff[0]))
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", str(backoff[1]))
        runner = _Runner()
        servicer = GatewayServicer(redis_client=redis, module_runner=runner)  # type: ignore[arg-type]
        drops: list[float] = []

        async def _attempt(*, resume: bool, on_reply: Any, **_ids: str) -> bool:
            await asyncio.sleep(0)
            drops.append(time.monotonic())
            if not resume:
                on_reply(runner.spawn())
            # The consumer accepts the BiDi, then drops it, every time.
            return True

        servicer._run_dial_attempt = _attempt  # type: ignore[method-assign]
        response = await servicer.StartStream(Harness.start_request("dial-window"), FakeServicerContext(ADDRESS))
        dial = next(t for t in asyncio.all_tasks() if t.get_name() == "dial_consumer_dial-window")

        await asyncio.wait_for(dial, timeout=5)

        assert response.accepted is True
        assert len(drops) in attempts
        assert window - 0.05 <= drops[-1] - drops[0] < window + 0.2
        assert await redis.get("idem:dial-window") is not None
        assert servicer._registry.active_count == 0
        assert runner.cancels == [("dial-window", CancellationReason.GRPC_SERVICE_ERROR)]
        assert await runner.close() == [True]


@pytest.mark.contract
class TestFatalEnd:
    @pytest.mark.parametrize("claimed", [True, False], ids=["claim-held", "claim-already-released"])
    async def test_a_fatal_appends_error_then_eos_and_cuts_both_ttls_to_the_post_eos_ttl(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, claimed: bool
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", "33")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", "77")
        await Harness.write_output(redis, "fatal-1", 0, {"root": {"protocol": "stream.start", "task_id": "fatal-1"}})
        await Harness.write_output(redis, "fatal-1", 1, {"root": {"protocol": "text_chunk", "text": "kept"}})
        await redis.expire("task:fatal-1:stream", 77)
        if claimed:
            await redis.set("idem:fatal-1", "replica-7|missions:owner", ex=3600)
        servicer, _dial = Harness.gateway(redis)

        await servicer._emit_fatal_to_redis(
            "fatal-1", StreamErrorCode.MODULE_RUNTIME_ERROR, "module execution failed: KeyError: 'x'", log_extra={}
        )

        entries = await Harness.entries(redis, "fatal-1")
        assert [e.get("data", {}).get("root", {}).get("protocol") for e in entries] == [
            "stream.start",
            "text_chunk",
            "stream.error",
            None,
        ]
        assert [e.get("seq") for e in entries] == ["0", "1", "2", None]
        assert entries[2]["data"] == {
            "root": {
                "protocol": "stream.error",
                "code": "MODULE_RUNTIME_ERROR",
                "message": "module execution failed: KeyError: 'x'",
                "fatal": True,
            }
        }
        assert entries[3] == {"eos": True}
        assert await redis._client.ttl("task:fatal-1:stream") == 33
        # EXPIRE never creates the claim it shortens.
        assert await Harness.keys(redis) == (
            {"task:fatal-1:stream", "idem:fatal-1"} if claimed else {"task:fatal-1:stream"}
        )
        if claimed:
            assert await redis._client.ttl("idem:fatal-1") == 33

    async def test_a_stream_that_already_ended_gets_no_second_terminator(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A reader stops at the first EOS: an error written after it is never read, a second EOS breaks the invariant.

        The TTLs are left to the writer of that EOS, and the dropped error is logged with its content.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", "33")
        await Harness.write_output(redis, "fatal-2", 0, {"root": {"protocol": "stream.start", "task_id": "fatal-2"}})
        await Harness.write_output(redis, "fatal-2", 1, {"root": {"protocol": "text_chunk", "text": "done"}})
        await Harness.write_eos(redis, "fatal-2")
        await redis.expire("task:fatal-2:stream", 77)
        await redis.set("idem:fatal-2", "replica-7|missions:owner", ex=3600)
        servicer, _dial = Harness.gateway(redis)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await servicer._emit_fatal_to_redis(
                "fatal-2", StreamErrorCode.DIAL_BACK_IDLE_TIMEOUT, "no module output in 300s", log_extra={}
            )

        entries = await Harness.entries(redis, "fatal-2")
        assert [e.get("seq") for e in entries] == ["0", "1", None]
        assert entries[-1] == {"eos": True}
        assert await redis._client.ttl("task:fatal-2:stream") == 77
        assert 3500 < await redis._client.ttl("idem:fatal-2") <= 3600
        assert [r.getMessage() for r in caplog.records if "stream.error not written" in r.getMessage()] == [
            (
                "[VALIDATE FATAL-ONE-TERMINATOR] stream already ended; stream.error not written: "
                "code=DIAL_BACK_IDLE_TIMEOUT message=no module output in 300s"
            )
        ]

    async def test_a_fatal_on_a_stream_with_no_entry_takes_seq_1(
        self, redis: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No seed (expired, or never written): the error still gets a seq and both keys a TTL."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", "33")
        servicer, _dial = Harness.gateway(redis)

        await servicer._emit_fatal_to_redis(
            "fatal-3", StreamErrorCode.DIAL_BACK_UNREACHABLE, "consumer unreachable", log_extra={}
        )

        entries = await Harness.entries(redis, "fatal-3")
        assert [(e.get("seq"), e.get("data", {}).get("root", {}).get("code")) for e in entries] == [
            ("1", "DIAL_BACK_UNREACHABLE"),
            (None, None),
        ]
        assert await redis._client.ttl("task:fatal-3:stream") == 33
        assert await Harness.keys(redis) == {"task:fatal-3:stream"}


@pytest.mark.contract
class TestFailedDialAttemptAndTheStream:
    """``_run_dial_attempt`` writes a fatal on a fresh dial only: a re-dial must leave the durable stream alone."""

    @pytest.mark.parametrize(
        ("resume", "appended"),
        [
            pytest.param(False, ["stream.error", "eos"], id="fresh-dial-writes-the-fatal"),
            pytest.param(True, [], id="re-dial-leaves-the-stream-to-the-running-module"),
        ],
    )
    async def test_a_dial_attempt_that_cannot_even_build_its_channel(
        self, redis: RedisClient, resume: bool, appended: list[str]
    ) -> None:
        """The runner is still writing on a re-dial: a stream.error + eos there would cut its output short."""
        await Harness.write_output(redis, "attempt-1", 0, {"root": {"protocol": "stream.start", "task_id": "x"}})
        await Harness.write_output(redis, "attempt-1", 1, {"root": {"protocol": "text_chunk", "text": "running"}})
        # No client_config: the attempt fails before any network I/O.
        servicer = GatewayServicer(redis_client=redis)
        spawned: list[bool] = []

        retriable = await servicer._run_dial_attempt(
            task_id="attempt-1",
            mission_id="missions:owner",
            setup_id="setups:alpha",
            address="10.0.0.5:50080",
            resume=resume,
            on_reply=lambda task: task is None or spawned.append(True),
            on_silent=lambda: True,
        )

        entries = await Harness.entries(redis, "attempt-1")
        tail = ["eos" if e.get("eos") else e["data"]["root"]["protocol"] for e in entries[2:]]
        assert (retriable, spawned, tail) == (False, [], appended)
        assert [e["data"]["root"]["protocol"] for e in entries[:2]] == ["stream.start", "text_chunk"]
