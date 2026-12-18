"""Liveness heartbeat and crash terminals, against real Redis.

Contract (``docs/gateway_protocol.md`` sentinel table): a task that is alive but silent for
``DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S`` writes ``stream.heartbeat`` (or, with an open AG-UI
run, a ``STATE_DELTA`` on ``/run/heartbeatAt``), which keeps the idle guards from closing the
stream; a stream nobody feeds is closed by the guard with ``stream.error`` + ``stream.end``;
a crashed module closes its stream at once instead of idling out.
"""

from __future__ import annotations

import asyncio
import itertools
import time
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from tests.integration.redis._sdk_stack import Consumer, Knobs, RtGate, SdkStack, Wire

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_client import RedisClient

pytestmark = [pytest.mark.integration, pytest.mark.comp_core, pytest.mark.timeout(30)]


class _Timers:
    @staticmethod
    def fast(monkeypatch: pytest.MonkeyPatch, *, heartbeat_s: str) -> None:
        """Both idle guards at 0.6 s; the heartbeat as given."""
        monkeypatch.setenv("DIGITALKIN_MODULE_HEARTBEAT_INTERVAL_S", heartbeat_s)
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_READ_IDLE_TIMEOUT_S", "0.6")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "0.6")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_STREAM_READ_BLOCK_MS", "20")
        Knobs.reload()


@pytest.mark.lifecycle
class TestSilentTask:
    async def test_heartbeats_carry_a_silent_task_past_both_idle_guards(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _Timers.fast(monkeypatch, heartbeat_s="0.15")
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 1}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("quiet", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            pulled = asyncio.create_task(stack.pull("quiet", from_seq=0))  # a second reader, through the read guard
            await asyncio.sleep(1.8)  # three times either idle guard
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            pull_frames = await asyncio.wait_for(pulled, 5)
            await stack.wait_idle("quiet")
            raw = await redis_client._client.xrange("task:quiet:stream")
            length_at_end = len(raw)
            await asyncio.sleep(0.5)
            length_later = await redis_client.xlen("task:quiet:stream")

        pushed = consumer.protocols()
        beats = pushed.count("stream.heartbeat")
        assert [p for p in pushed if p != "stream.heartbeat"] == ["stream.start", "rt_chunk", "rt_chunk", "stream.end"]
        assert [p for _, p, _ in pull_frames] == pushed
        # 1.8 s of silence at one beat per 0.15 s: about twelve, and never fewer than one per guard period.
        assert 6 <= beats <= 14
        # No gap between two consecutive writes exceeded the guard (ids are millisecond timestamps).
        stamps = [int(entry_id.split(b"-")[0]) for entry_id, _ in raw]
        assert max(later - earlier for earlier, later in itertools.pairwise(stamps)) < 600
        # Heartbeats are numbered like any output: the consumer's seq stays gap-free.
        assert consumer.seqs() == list(range(1, len(pushed) + 1))
        # The beat stops with the task.
        assert length_later == length_at_end

    async def test_a_busy_task_never_beats_and_no_silence_outlasts_one_interval(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A beat answers silence only.

        Outputs every 0.1 s keep a 0.4 s beat quiet; once the task goes silent the first beat lands
        one interval after the last output, not up to two.
        """
        _Timers.fast(monkeypatch, heartbeat_s="0.4")
        query = {"root": {"protocol": "rt_emit", "count": 10, "gap_s": 0.1, "hold": True, "tail": 1}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("busy", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            await asyncio.sleep(1.0)
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)
            raw = await redis_client._client.xrange("task:busy:stream")
            protocols = [p for _, p, _ in await Wire.entries(redis_client, "busy")]

        stamps = [int(entry_id.split(b"-")[0]) for entry_id, _ in raw]
        first, last_busy = protocols.index("rt_chunk"), [i for i, p in enumerate(protocols) if p == "rt_chunk"][9]
        assert "stream.heartbeat" not in protocols[first:last_busy]
        assert 2 <= protocols.count("stream.heartbeat") <= 3
        assert [p for p in protocols if p != "stream.heartbeat"] == [
            "stream.start",
            *["rt_chunk"] * 11,
            "<eos>",
        ]
        # ids are millisecond timestamps: from the first output on, no two writes are more than an interval apart.
        assert max(later - earlier for earlier, later in itertools.pairwise(stamps[first:])) <= 400 + 150

    async def test_an_open_agui_run_beats_as_a_state_delta_instead(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _Timers.fast(monkeypatch, heartbeat_s="0.15")
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            stack.setup.content = {"agui": True}
            assert (await stack.start_stream("agui", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            started_ms = time.time() * 1000
            await asyncio.sleep(1.0)
            beats = [d["root"]["event"] for _, p, d in consumer.frames if p == "agui_state_delta"]
            RtGate.release.set()
            await asyncio.wait_for(consumer.done.wait(), 5)

        assert "stream.heartbeat" not in consumer.protocols()
        assert "stream.error" not in consumer.protocols()
        assert 4 <= len(beats) <= 8
        assert {(len(b["delta"]), b["delta"][0]["op"], b["delta"][0]["path"]) for b in beats} == {
            (1, "replace", "/run/heartbeatAt")
        }
        values = [b["delta"][0]["value"] for b in beats]
        assert values == sorted(values)
        assert started_ms - 500 <= values[0] <= started_ms + 1500

    @pytest.mark.regression
    async def test_without_a_heartbeat_the_dial_back_guard_closes_the_stream_in_band(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The control: same silence, heartbeat too slow — proves the guard is armed and what it writes.

        The idle end also stops the module: released afterwards, it writes nothing after the stream's end.
        """
        _Timers.fast(monkeypatch, heartbeat_s="30")
        query = {"root": {"protocol": "rt_emit", "count": 1, "hold": True, "tail": 2}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            assert (await stack.start_stream("mute", consumer.address)).accepted is True
            await asyncio.wait_for(RtGate.held.wait(), 5)
            for _ in range(150):
                if any(p == "<eos>" for _, p, _ in await Wire.entries(redis_client, "mute")):
                    break
                await asyncio.sleep(0.02)
            RtGate.release.set()
            await stack.wait_idle("mute")
            entries = await Wire.entries(redis_client, "mute")
            pulled = await stack.pull("mute", from_seq=0)

        assert [p for _, p, _ in entries] == ["stream.start", "rt_chunk", "stream.error", "<eos>"]
        error = entries[2][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.DIAL_BACK_IDLE_TIMEOUT.value, True)
        assert [(seq, p) for seq, p, _ in pulled] == [
            (1, "stream.start"),
            (2, "rt_chunk"),
            (3, "stream.error"),
            (4, "stream.end"),
        ]

    async def test_a_stream_nobody_feeds_is_closed_by_the_read_guard(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A producer that died without EOS: the puller gets what exists, then a fatal idle error, then the end."""
        _Timers.fast(monkeypatch, heartbeat_s="30")
        await Wire.seed(redis_client, "orphan", 2, eos=False)
        async with SdkStack.running(redis_client) as stack:
            started = time.monotonic()
            frames = await stack.pull("orphan", from_seq=0)
            elapsed = time.monotonic() - started

        assert [(seq, p) for seq, p, _ in frames] == [
            (1, "stream.start"),
            (2, "rt_chunk"),
            (3, "rt_chunk"),
            (0, "stream.error"),
            (0, "stream.end"),
        ]
        error = frames[3][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.STREAM_IDLE_TIMEOUT.value, True)
        assert 0.6 <= elapsed < 2.0


@pytest.mark.lifecycle
class TestBeatBeforeTheTask:
    """The dial-back idle guard runs from the seed: a run slow to resolve its setup beats like a silent task."""

    @staticmethod
    def slow_setup(stack: SdkStack, delay: float, failure: Exception | None = None) -> None:
        """Answer the setup lookup ``delay`` seconds late, or fail it then with ``failure``."""
        resolve = stack.setup.resolve_setup

        async def resolve_setup(setup_id: str, mission_id: str) -> Any:
            await asyncio.sleep(delay)
            if failure is not None:
                raise failure
            return await resolve(setup_id, mission_id)

        stack.setup.resolve_setup = resolve_setup  # type: ignore[method-assign]

    async def test_beats_carry_a_slow_setup_past_the_dial_back_idle_guard(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _Timers.fast(monkeypatch, heartbeat_s="0.15")
        query = {"root": {"protocol": "rt_emit", "count": 1}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            self.slow_setup(stack, 1.5)  # two and a half times the 0.6 s guard
            await stack.run_to_end("slow-setup", consumer)
            entries = await Wire.entries(redis_client, "slow-setup")

        pushed = consumer.protocols()
        assert pushed[0] == "stream.start"
        assert pushed[-2:] == ["rt_chunk", "stream.end"]
        assert set(pushed[1:-2]) == {"stream.heartbeat"}
        assert 6 <= len(pushed) - 3 <= 11
        assert consumer.seqs() == list(range(1, len(pushed) + 1))
        assert [p for _, p, _ in entries][-1] == "<eos>"

    async def test_a_setup_that_fails_after_beating_ends_on_its_error_and_beats_no_more(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _Timers.fast(monkeypatch, heartbeat_s="0.15")
        query = {"root": {"protocol": "rt_emit", "count": 1}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            self.slow_setup(stack, 0.5, RuntimeError("setup backend exploded"))
            await stack.run_to_end("slow-fail", consumer)
            length_at_end = await redis_client.xlen("task:slow-fail:stream")
            await asyncio.sleep(0.5)
            length_later = await redis_client.xlen("task:slow-fail:stream")

        pushed = consumer.protocols()
        assert pushed[0] == "stream.start"
        assert pushed[-2:] == ["stream.error", "stream.end"]
        assert set(pushed[1:-2]) == {"stream.heartbeat"}
        assert len(pushed) >= 5
        error = consumer.frames[-2][2]["root"]
        assert (error["code"], error["fatal"]) == (StreamErrorCode.MODULE_RUNTIME_ERROR.value, True)
        assert length_later == length_at_end


@pytest.mark.regression
class TestCrashTerminals:
    @pytest.mark.parametrize(
        ("agui", "terminals"),
        [
            (False, ["MODULE_FAILED", "stream.end"]),
            (True, ["MODULE_FAILED", "agui_state_delta", "agui_run_error", "stream.end"]),
        ],
        ids=["plain", "agui-run-open"],
    )
    async def test_a_crash_writes_its_terminals_and_eos_at_once(
        self, redis_client: RedisClient, monkeypatch: pytest.MonkeyPatch, agui: bool, terminals: list[str]
    ) -> None:
        _Timers.fast(monkeypatch, heartbeat_s="30")
        query = {"root": {"protocol": "rt_emit", "count": 2, "fail": "api_key=sk-live-1234567890abcdef exploded"}}
        async with SdkStack.running(redis_client) as stack, Consumer.serving(query) as consumer:
            stack.setup.content = {"agui": agui}
            started = time.monotonic()
            await stack.run_to_end("crash", consumer)
            elapsed = time.monotonic() - started
            entries = await Wire.entries(redis_client, "crash")

        assert consumer.protocols() == ["stream.start", "rt_chunk", "rt_chunk", *terminals]
        assert elapsed < 0.5  # well before the 0.6 s idle guards: the module closed the stream itself
        assert entries[-1][1] == "<eos>"
        assert "stream.error" not in consumer.protocols()
        failure = consumer.frames[3][2]
        assert (failure["code"], failure["short_description"]) == ("MODULE_FAILED", "Module execution failed")
        # The failure text is redacted before it is persisted or pushed.
        assert failure["message"] == "RuntimeError: api_key=<redacted> exploded"
        assert "sk-live-1234567890abcdef" not in f"{consumer.frames} {entries}"
        if agui:
            run_error = consumer.frames[5][2]["root"]["event"]
            assert (run_error["type"], run_error["code"]) == ("RUN_ERROR", "MODULE_FAILED")
            assert run_error["message"] == "module execution failed"
            status = consumer.frames[4][2]["root"]["event"]["delta"]
            assert {"op": "replace", "path": "/run/status", "value": "failed"} in status
