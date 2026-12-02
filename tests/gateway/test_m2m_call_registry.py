"""``M2MCallRegistry``: entries, per-target breakers, concurrency slots, TTL sweeper and the dial-back receiver.

The registry is driven directly (no gRPC): the sweeper runs on its real timer, and the dial-back receiver is fed
``StreamRequest`` frames as a peer gateway authors them, including the ones this SDK never emits.
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from typing import TYPE_CHECKING, Any

import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_messages_pb2
from google.protobuf import struct_pb2

from digitalkin.grpc_servers.exceptions import M2MAtCapacityError
from digitalkin.grpc_servers.m2m_call_registry import M2MCallRegistry
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.grpc_servers.m2m import _M2MCallEntry
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.server.channel import get_server_channel_settings
from tests.gateway.m2m_harness import Frames, M2MNet

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]

QUERY = {"root": {"protocol": "transform", "text": "hi", "weights": [0.1, 2.5e300], "nested": {"flag": True}}}
A = Frames.domain("a")
B = Frames.domain("b")
END = Frames.sentinel("stream.end")
FATAL = Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="boom", fatal=True)


class Rig:
    """Entries and peer request streams for a registry under test."""

    @staticmethod
    def entry(task_id: str, target_key: str = "tgt:1", expires_in: float = 60.0, maxsize: int = 0) -> _M2MCallEntry:
        return _M2MCallEntry(
            task_id=task_id,
            query=Frames.struct(QUERY),
            output_queue=asyncio.Queue(maxsize=maxsize),
            expires_at=time.monotonic() + expires_in,
            target_key=target_key,
        )

    @staticmethod
    def queued(entry: _M2MCallEntry) -> list[struct_pb2.Struct | None]:
        items = []
        while not entry.output_queue.empty():
            items.append(entry.output_queue.get_nowait())
        return items

    @staticmethod
    async def peer(task_id: str, frames: list[Any]) -> AsyncIterator[gateway_messages_pb2.StreamRequest]:
        # A peer's request stream: dicts become ``data`` Structs, ready requests pass as is, exceptions are raised.
        for seq, frame in enumerate(frames, start=1):
            if isinstance(frame, BaseException):
                raise frame
            if isinstance(frame, gateway_messages_pb2.StreamRequest):
                yield frame
            else:
                yield gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=seq, data=Frames.struct(frame))

    @staticmethod
    def sweeping(monkeypatch: pytest.MonkeyPatch, **env: str) -> M2MCallRegistry:
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_SWEEPER_INTERVAL_S", "0.05")
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        get_gateway_settings.cache_clear()
        return M2MCallRegistry()


@pytest.mark.unit
class TestEntries:
    def test_unregister_removes_only_the_named_entry(self) -> None:
        registry = M2MCallRegistry()
        first, middle, last = Rig.entry("t-first"), Rig.entry("t-middle"), Rig.entry("t-last")
        for entry in (first, middle, last):
            registry.register(entry)

        assert registry.unregister("t-middle") is middle

        assert registry.entries == {"t-first": first, "t-last": last}
        assert (registry.has("t-middle"), registry.get("t-middle")) == (False, None)
        assert (registry.has("t-last"), registry.get("t-last")) == (True, last)

    def test_unregistering_twice_or_an_unknown_id_answers_none_and_keeps_the_rest(self) -> None:
        registry = M2MCallRegistry()
        kept = Rig.entry("t-kept")
        registry.register(kept)
        registry.register(Rig.entry("t-gone"))
        registry.unregister("t-gone")

        assert registry.unregister("t-gone") is None
        assert registry.unregister("t-never-registered") is None
        assert registry.entries == {"t-kept": kept}


@pytest.mark.contract
class TestBreakerFor:
    def test_each_target_gets_its_own_breaker_built_from_the_m2m_settings(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``DIGITALKIN_M2M_CALL_BREAKER_*``, not the client breaker's ``CLIENT_CIRCUIT_BREAKER_*``."""
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX", "2")
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S", "0.15")
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "1")
        get_gateway_settings.cache_clear()
        registry = M2MCallRegistry()
        same_host_other_port = registry.breaker_for("10.0.0.7:50061")
        breaker = registry.breaker_for("10.0.0.7:50062")

        breaker.record_failure()
        assert breaker.state == CBState.CLOSED
        breaker.record_failure()

        assert registry.breaker_for("10.0.0.7:50062") is breaker
        assert breaker.service_id == "m2m:10.0.0.7:50062"
        assert breaker.state == CBState.OPEN
        assert same_host_other_port.state == CBState.CLOSED
        time.sleep(0.2)
        assert breaker.state == CBState.HALF_OPEN

    @pytest.mark.edge_case
    def test_the_257th_target_evicts_the_least_recently_used_breaker_not_the_oldest(self) -> None:
        registry = M2MCallRegistry()
        breakers = [registry.breaker_for(f"host-{i}:1") for i in range(256)]
        for _ in range(get_gateway_settings().m2m.call_breaker_fail_max):
            breakers[0].record_failure()

        assert registry.breaker_for("host-0:1") is breakers[0]  # the open breaker is used again
        registry.breaker_for("host-256:1")

        assert registry.breaker_for("host-0:1") is breakers[0]
        assert registry.breaker_for("host-0:1").state == CBState.OPEN
        assert registry.breaker_for("host-2:1") is breakers[2]
        assert registry.breaker_for("host-1:1") is not breakers[1]  # host-1 was the least recently used


@pytest.mark.contract
class TestAdvertiseAddress:
    @pytest.mark.parametrize(
        ("env", "address"),
        [
            pytest.param({}, "listen.internal:50061", id="listening-address-when-nothing-is-advertised"),
            pytest.param({"SERVER_CHANNEL_ADVERTISE_HOST": "public.example"}, "public.example:50061", id="host-only"),
            pytest.param({"SERVER_CHANNEL_ADVERTISE_PORT": "443"}, "listen.internal:443", id="port-only"),
            pytest.param(
                {"SERVER_CHANNEL_ADVERTISE_HOST": "public.example", "SERVER_CHANNEL_ADVERTISE_PORT": "443"},
                "public.example:443",
                id="both",
            ),
        ],
    )
    def test_the_dial_back_target_is_the_advertised_address_field_by_field(
        self, monkeypatch: pytest.MonkeyPatch, env: dict[str, str], address: str
    ) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_HOST", "listen.internal")
        monkeypatch.setenv("SERVER_CHANNEL_PORT", "50061")
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        get_server_channel_settings.cache_clear()

        assert M2MCallRegistry().effective_advertise_address() == address


@pytest.mark.concurrency
class TestSlots:
    async def test_a_full_registry_raises_at_capacity_after_the_acquire_timeout(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_MAX_CONCURRENT", "2")
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S", "0.1")
        get_gateway_settings.cache_clear()
        registry = M2MCallRegistry()
        await registry.acquire_slot()
        await registry.acquire_slot()

        started = time.monotonic()
        with pytest.raises(M2MAtCapacityError, match=r"not acquired within 0\.1s \(max_concurrent=2\)"):
            await registry.acquire_slot()
        waited = time.monotonic() - started

        assert 0.1 <= waited < 1.0
        # The timed-out waiter took nothing: one release frees exactly one slot.
        registry.release_slot()
        await registry.acquire_slot()
        with pytest.raises(M2MAtCapacityError):
            await registry.acquire_slot()

    async def test_a_waiter_gets_the_slot_released_within_the_acquire_timeout(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_MAX_CONCURRENT", "1")
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S", "5")
        get_gateway_settings.cache_clear()
        registry = M2MCallRegistry()
        await registry.acquire_slot()
        waiter = asyncio.create_task(registry.acquire_slot())
        await asyncio.sleep(0.05)
        assert not waiter.done()

        registry.release_slot()

        await asyncio.wait_for(waiter, timeout=1.0)
        assert registry._semaphore._value == 0


@pytest.mark.lifecycle
class TestSweeper:
    async def test_only_expired_entries_are_reaped_once_each_and_their_targets_charged(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        registry = Rig.sweeping(monkeypatch)
        live = Rig.entry("t-live", "live:1", expires_in=60.0)
        stale_a = Rig.entry("t-stale-a", "stale-a:1", expires_in=-1.0)
        stale_b = Rig.entry("t-stale-b", "stale-b:1", expires_in=-0.001)
        stale_a.output_queue.put_nowait(Frames.struct(A))
        for entry in (live, stale_a, stale_b):
            registry.register(entry)
        await registry.start()
        try:
            await asyncio.sleep(0.3)  # several ticks: a reaped entry must not be charged again
        finally:
            await registry.stop()

        assert registry.entries == {"t-live": live}
        assert Rig.queued(live) == []
        assert Rig.queued(stale_a) == [Frames.struct(A), None]  # output already queued stays ahead of the wake-up
        assert Rig.queued(stale_b) == [None]
        assert [registry.breaker_for(key)._failure_count for key in ("live:1", "stale-a:1", "stale-b:1")] == [0, 1, 1]

    @pytest.mark.regression
    async def test_a_reaped_call_of_an_older_epoch_does_not_extend_the_open_window(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Admitted while closed, reaped after another call's failure opened the circuit: the reap is not counted."""
        registry = Rig.sweeping(
            monkeypatch, DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX="1", DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S="0.4"
        )
        breaker = registry.breaker_for("tgt:1")
        old = Rig.entry("t-old", expires_in=0.15)
        old.breaker_epoch = breaker.epoch
        registry.register(old)
        breaker.record_failure()
        opened = time.monotonic()
        await registry.start()
        try:
            await M2MNet.until(lambda: not registry.entries, timeout=2.0)
            assert time.monotonic() - opened < 0.4
            await asyncio.sleep(max(0.0, opened + 0.45 - time.monotonic()))
            assert breaker.state == CBState.HALF_OPEN
        finally:
            await registry.stop()

        assert Rig.queued(old) == [None]
        assert breaker._failure_count == 1

    async def test_a_reaped_call_of_the_current_epoch_is_charged(self, monkeypatch: pytest.MonkeyPatch) -> None:
        registry = Rig.sweeping(monkeypatch)
        breaker = registry.breaker_for("tgt:1")
        stale = Rig.entry("t-stale", expires_in=-1.0)
        stale.breaker_epoch = breaker.epoch
        registry.register(stale)
        await registry.start()
        try:
            await M2MNet.until(lambda: not registry.entries, timeout=2.0)
        finally:
            await registry.stop()

        assert (breaker._failure_count, breaker.state) == (1, CBState.CLOSED)

    async def test_one_tick_reaps_every_expired_entry_not_one_per_tick(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A sweeper reaping one entry per tick would leave a backlog of dead calls behind every tick."""
        registry = Rig.sweeping(monkeypatch, DIGITALKIN_M2M_CALL_SWEEPER_INTERVAL_S="0.2")
        stale = [Rig.entry(f"t-stale-{i}", f"stale-{i}:1", expires_in=-1.0) for i in range(3)]
        live = Rig.entry("t-live", "live:1")
        for entry in (stale[0], live, stale[1], stale[2]):
            registry.register(entry)
        await registry.start()
        try:
            await asyncio.sleep(0.3)  # the first tick runs at 0.2 s, the next one at 0.4 s
            assert registry.entries == {"t-live": live}
        finally:
            await registry.stop()

        assert [Rig.queued(entry) for entry in stale] == [[None]] * 3
        assert [registry.breaker_for(f"stale-{i}:1")._failure_count for i in range(3)] == [1, 1, 1]

    async def test_an_entry_expires_on_its_own_deadline_not_on_registration_order(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        registry = Rig.sweeping(monkeypatch)
        short = Rig.entry("t-short", expires_in=0.15)
        long = Rig.entry("t-long", expires_in=60.0)
        registry.register(long)
        registry.register(short)
        await registry.start()
        try:
            await asyncio.sleep(0.08)
            assert set(registry.entries) == {"t-long", "t-short"}  # a tick has passed, nothing is due yet
            await asyncio.sleep(0.25)
        finally:
            await registry.stop()

        assert set(registry.entries) == {"t-long"}
        assert Rig.queued(short) == [None]

    @pytest.mark.edge_case
    async def test_a_tick_before_the_deadline_keeps_the_entry_even_when_the_next_tick_is_past_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Due at 0.35 s, a tick every 0.2 s: the first tick must keep it, the second one reaps it.

        An already expired entry marks the first tick: when it is gone, that tick has handled every entry.
        """
        registry = Rig.sweeping(monkeypatch, DIGITALKIN_M2M_CALL_SWEEPER_INTERVAL_S="0.2")
        marker = Rig.entry("t-marker", "marker:1", expires_in=-1.0)
        due = Rig.entry("t-due", "due:1", expires_in=0.35)
        registry.register(marker)
        registry.register(due)
        await registry.start()
        try:
            await M2MNet.until(lambda: "t-marker" not in registry.entries, timeout=2.0)
            assert registry.entries == {"t-due": due}
            assert (Rig.queued(due), registry.breaker_for("due:1")._failure_count) == ([], 0)
            await M2MNet.until(lambda: not registry.entries, timeout=2.0)
        finally:
            await registry.stop()

        assert Rig.queued(due) == [None]
        assert registry.breaker_for("due:1")._failure_count == 1

    @pytest.mark.edge_case
    async def test_a_full_queue_does_not_stop_the_reap_nor_the_entries_after_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        registry = Rig.sweeping(monkeypatch)
        full = Rig.entry("t-full", "full:1", expires_in=-1.0, maxsize=1)
        full.output_queue.put_nowait(Frames.struct(A))
        after = Rig.entry("t-after", "after:1", expires_in=-1.0)
        registry.register(full)
        registry.register(after)
        await registry.start()
        try:
            await asyncio.sleep(0.2)
        finally:
            await registry.stop()

        assert registry.entries == {}
        assert Rig.queued(full)[:1] == [Frames.struct(A)]  # what was queued is not displaced by the wake-up
        assert Rig.queued(after) == [None]
        assert [registry.breaker_for(key)._failure_count for key in ("full:1", "after:1")] == [1, 1]

    async def test_start_twice_runs_one_sweeper_and_stop_ends_it_until_the_next_start(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        registry = Rig.sweeping(monkeypatch)
        await registry.start()
        await registry.start()
        assert [task.get_name() for task in asyncio.all_tasks()].count("m2m_call_sweeper") == 1

        await registry.stop()
        await registry.stop()
        assert [task.get_name() for task in asyncio.all_tasks()].count("m2m_call_sweeper") == 0
        stopped = Rig.entry("t-while-stopped", expires_in=-1.0)
        registry.register(stopped)
        await asyncio.sleep(0.15)
        assert registry.entries == {"t-while-stopped": stopped}  # nothing sweeps a stopped registry

        await registry.start()
        try:
            await asyncio.sleep(0.15)
        finally:
            await registry.stop()
        assert registry.entries == {}
        assert Rig.queued(stopped) == [None]


class Leg:
    """One dial-back a test feeds frame by frame, then cuts or ends."""

    def __init__(self, registry: M2MCallRegistry, task_id: str, *, resume: bool) -> None:
        self._frames: asyncio.Queue[Any] = asyncio.Queue()
        self.replies: list[gateway_messages_pb2.StreamResponse] = []
        self.answered = asyncio.Event()
        self.task = asyncio.create_task(
            self._serve(registry.handle_dial_back_receive(task_id, self._peer(), resume=resume))
        )

    async def _peer(self) -> AsyncIterator[Any]:
        while (frame := await self._frames.get()) is not None:
            if isinstance(frame, BaseException):
                raise frame
            yield frame

    async def _serve(self, replies: AsyncIterator[gateway_messages_pb2.StreamResponse]) -> None:
        async for reply in replies:
            self.replies.append(reply)
            self.answered.set()

    def push(self, task_id: str, from_seq: int, frame: dict[str, Any]) -> None:
        self._frames.put_nowait(
            gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=from_seq, data=Frames.struct(frame))
        )

    async def cut(self) -> None:
        """Half-close, as a peer that went away; the receiver's ``finally`` has run once this returns."""
        self._frames.put_nowait(None)
        await self.task


@pytest.mark.contract
class TestDialBackResume:
    """A cut dial-back keeps the call for ``call_resume_grace_s``; the target's ``stream.resume`` re-dial continues it."""

    @staticmethod
    def registry(monkeypatch: pytest.MonkeyPatch, grace: str) -> M2MCallRegistry:
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_RESUME_GRACE_S", grace)
        get_gateway_settings.cache_clear()
        return M2MCallRegistry()

    @staticmethod
    async def closed(entry: _M2MCallEntry) -> float:
        """Seconds until the caller is woken with ``None``."""
        started = time.monotonic()
        assert await asyncio.wait_for(entry.output_queue.get(), timeout=2) is None
        return time.monotonic() - started

    @pytest.mark.parametrize(
        ("frames", "queued"),
        [
            pytest.param([A, B], [A, B], id="cut-without-stream-end"),
            pytest.param([], [], id="peer-closes-right-after-the-handshake"),
            pytest.param([A, ConnectionResetError("peer reset"), B, END], [A], id="peer-breaks-mid-stream"),
        ],
    )
    async def test_a_cut_call_is_held_for_the_window_then_woken_with_none(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, frames: list[Any], queued: list[Any]
    ) -> None:
        registry = self.registry(monkeypatch, "0.3")
        entry = Rig.entry("t-mine")
        registry.register(entry)

        with caplog.at_level("WARNING", logger="digitalkin"):
            with contextlib.suppress(ConnectionResetError):
                async for _ in registry.handle_dial_back_receive("t-mine", Rig.peer("t-mine", frames)):
                    pass
            held = Rig.queued(entry)
            waited = await self.closed(entry)

        assert held == [Frames.struct(frame) for frame in queued]  # no None while a re-dial may still come
        assert waited >= 0.25
        assert registry._graces == {}
        assert [r.getMessage() for r in caplog.records if "M2M-RESUME-GRACE" in r.getMessage()] == [
            "[VALIDATE M2M-RESUME-GRACE] no stream.resume from tgt:1 within 0.3s: call cut"
        ]

    async def test_a_re_dial_in_the_window_is_answered_with_the_last_seq_and_continues_the_call(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        registry = self.registry(monkeypatch, "0.3")
        entry = Rig.entry("t-mine")
        registry.register(entry)
        first = Leg(registry, "t-mine", resume=False)
        first.push("t-mine", 1, A)
        first.push("t-mine", 2, B)
        await first.cut()

        second = Leg(registry, "t-mine", resume=True)
        await second.answered.wait()
        second.push("t-mine", 3, Frames.domain("c"))
        second.push("t-mine", 4, END)
        await second.task
        await asyncio.sleep(0.4)  # past the window of the first leg's cut

        assert first.replies == [
            gateway_messages_pb2.StreamResponse(seq=0, task_id="t-mine", data=Frames.struct(QUERY))
        ]
        assert second.replies == [gateway_messages_pb2.StreamResponse(seq=2, task_id="t-mine")]
        assert Rig.queued(entry) == [*(Frames.struct(f) for f in (A, B, Frames.domain("c"), END)), None]
        assert registry._graces == {}

    async def test_each_re_dial_is_answered_with_the_seq_the_previous_leg_reached(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        registry = self.registry(monkeypatch, "5")
        entry = Rig.entry("t-mine")
        registry.register(entry)
        first = Leg(registry, "t-mine", resume=False)
        first.push("t-mine", 1, A)
        await first.cut()
        second = Leg(registry, "t-mine", resume=True)
        second.push("t-mine", 2, B)
        second.push("t-mine", 3, B)
        await second.cut()
        third = Leg(registry, "t-mine", resume=True)
        await third.answered.wait()

        assert [reply.seq for reply in (*second.replies, *third.replies)] == [1, 3]
        assert Rig.queued(entry) == [Frames.struct(A), Frames.struct(B), Frames.struct(B)]
        registry.unregister("t-mine")
        await third.cut()

    async def test_a_replaced_leg_that_ends_late_does_not_end_the_call(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The target re-dialed before this side saw the first leg drop (a half-open connection)."""
        registry = self.registry(monkeypatch, "0.05")
        entry = Rig.entry("t-mine")
        registry.register(entry)
        first = Leg(registry, "t-mine", resume=False)
        first.push("t-mine", 1, A)
        await asyncio.sleep(0.01)
        second = Leg(registry, "t-mine", resume=True)
        await second.answered.wait()

        await first.cut()
        await asyncio.sleep(0.2)
        before_end = Rig.queued(entry)
        second.push("t-mine", 2, END)
        await second.task

        assert before_end == [Frames.struct(A)]
        assert Rig.queued(entry) == [Frames.struct(END), None]

    async def test_a_call_that_ends_during_the_window_is_not_woken_and_leaves_no_task(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``call_module`` unregisters on its own deadline or close: the pending wait goes with the call."""
        registry = self.registry(monkeypatch, "0.2")
        entry = Rig.entry("t-mine")
        registry.register(entry)
        leg = Leg(registry, "t-mine", resume=False)
        leg.push("t-mine", 1, A)
        await leg.cut()
        grace = registry._graces["t-mine"]

        registry.unregister("t-mine")
        await asyncio.sleep(0.3)

        assert grace.cancelled()
        assert (registry._graces, registry._cursors, registry._legs) == ({}, {}, {})
        assert Rig.queued(entry) == [Frames.struct(A)]

    async def test_stop_cancels_the_windows_still_open(self, monkeypatch: pytest.MonkeyPatch) -> None:
        registry = self.registry(monkeypatch, "5")
        registry.register(Rig.entry("t-mine"))
        leg = Leg(registry, "t-mine", resume=False)
        await leg.cut()
        grace = registry._graces["t-mine"]

        await registry.stop()
        await asyncio.sleep(0)

        assert grace.cancelled()
        assert registry._graces == {}

    async def test_a_resume_before_any_frame_is_answered_with_seq_0(self, monkeypatch: pytest.MonkeyPatch) -> None:
        registry = self.registry(monkeypatch, "5")
        registry.register(Rig.entry("t-mine"))

        leg = Leg(registry, "t-mine", resume=True)
        await leg.answered.wait()

        assert leg.replies == [gateway_messages_pb2.StreamResponse(seq=0, task_id="t-mine")]
        registry.unregister("t-mine")
        await leg.cut()


@pytest.mark.wire
class TestDialBackReceive:
    """The frames come from a peer gateway: the receiver must hold on what this SDK would never send."""

    @staticmethod
    async def receive(
        registry: M2MCallRegistry, entry: _M2MCallEntry, frames: list[Any]
    ) -> list[gateway_messages_pb2.StreamResponse]:
        registry.register(entry)
        return [
            reply async for reply in registry.handle_dial_back_receive(entry.task_id, Rig.peer(entry.task_id, frames))
        ]

    async def test_the_only_reply_is_the_cached_query_of_that_task(self) -> None:
        registry = M2MCallRegistry()
        other = Rig.entry("t-other")
        other.query.update({"root": {"protocol": "other-query"}})
        registry.register(other)
        entry = Rig.entry("t-mine")

        replies = await self.receive(registry, entry, [A, B, END])

        assert replies == [gateway_messages_pb2.StreamResponse(seq=0, task_id="t-mine", data=Frames.struct(QUERY))]
        assert Rig.queued(other) == []

    @pytest.mark.parametrize(
        ("frames", "queued"),
        [
            pytest.param([A, B, END], [A, B, END, None], id="clean-end"),
            pytest.param([A, END, B], [A, END, None], id="nothing-after-stream-end"),
            pytest.param([A, FATAL, B, END], [A, FATAL, None], id="nothing-after-a-fatal-error"),
            pytest.param([A, A, B, A, END], [A, A, B, A, END, None], id="duplicates-are-not-deduplicated"),
            pytest.param(
                [
                    Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="diagnostic"),
                    Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="diagnostic", fatal=False),
                    B,
                    END,
                ],
                [
                    Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="diagnostic"),
                    Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="diagnostic", fatal=False),
                    B,
                    END,
                    None,
                ],
                id="an-error-without-fatal-or-with-fatal-false-does-not-end-it",
            ),
            pytest.param(
                [Frames.sentinel("stream.error", code="CODE_FROM_A_NEWER_PEER", fatal=True), B, END],
                [Frames.sentinel("stream.error", code="CODE_FROM_A_NEWER_PEER", fatal=True), None],
                id="a-fatal-error-with-an-unknown-code-and-no-message-still-ends-it",
            ),
            pytest.param(
                [
                    {"protocol": "stream.end"},
                    {"root": "stream.end"},
                    {"root": {"protocol": 7}},
                    {"root": {"protocol": "STREAM.END"}},
                    {"code": "TOOL_FAILED", "message": "top-level failure frame"},
                    B,
                    END,
                ],
                [
                    {"protocol": "stream.end"},
                    {"root": "stream.end"},
                    {"root": {"protocol": 7}},
                    {"root": {"protocol": "STREAM.END"}},
                    {"code": "TOOL_FAILED", "message": "top-level failure frame"},
                    B,
                    END,
                    None,
                ],
                id="only-root-protocol-stream-end-ends-it",
            ),
            pytest.param(
                [
                    gateway_messages_pb2.StreamRequest(task_id="t-mine", from_seq=1),
                    gateway_messages_pb2.StreamRequest(task_id="t-mine", from_seq=2, data=struct_pb2.Struct()),
                    A,
                    END,
                ],
                [A, END, None],
                id="frames-without-data-are-skipped",
            ),
        ],
    )
    async def test_peer_frames_are_queued_until_the_stream_ends(
        self, frames: list[Any], queued: list[dict[str, Any] | None]
    ) -> None:
        registry = M2MCallRegistry()
        other = Rig.entry("t-other")
        registry.register(other)
        entry = Rig.entry("t-mine")

        await self.receive(registry, entry, frames)

        assert Rig.queued(entry) == [item if item is None else Frames.struct(item) for item in queued]
        assert Rig.queued(other) == []

    @pytest.mark.security
    async def test_frames_stamped_with_another_calls_task_id_never_reach_that_call(self) -> None:
        """The dial-back a frame arrives on decides its call, not the ``task_id`` the peer writes in the frame."""
        registry = M2MCallRegistry()
        other = Rig.entry("t-other")
        registry.register(other)
        entry = Rig.entry("t-mine")
        forged = [
            gateway_messages_pb2.StreamRequest(task_id="t-other", from_seq=1, data=Frames.struct(A)),
            gateway_messages_pb2.StreamRequest(task_id="", from_seq=2, data=Frames.struct(B)),
            gateway_messages_pb2.StreamRequest(task_id="t-other", from_seq=3, data=Frames.struct(END)),
            END,
        ]

        await self.receive(registry, entry, forged)

        assert Rig.queued(other) == []
        assert Rig.queued(entry)[-1:] == [None]  # the call the dial-back belongs to is woken, whatever it was sent

    @pytest.mark.regression
    @pytest.mark.parametrize("last", [END, FATAL], ids=["stream-end", "fatal-error"])
    async def test_the_receiver_never_records_a_breaker_outcome(self, last: dict[str, Any]) -> None:
        """``call_module`` owns the outcome: recording it here too opened the breaker at half ``fail_max``."""
        registry = M2MCallRegistry()
        breaker = registry.breaker_for("tgt:1")
        breaker.record_failure()

        await self.receive(registry, Rig.entry("t-mine", "tgt:1"), [A, last])

        assert (breaker._failure_count, breaker.state) == (1, CBState.CLOSED)

    @pytest.mark.edge_case
    async def test_output_beyond_the_queue_bound_is_held_until_the_caller_drains(self) -> None:
        registry = M2MCallRegistry()
        entry = Rig.entry("t-mine", maxsize=2)
        registry.register(entry)
        drained: list[struct_pb2.Struct | None] = []

        async def slow_caller() -> None:
            await asyncio.sleep(0.1)
            while (item := await entry.output_queue.get()) is not None:
                drained.append(item)

        caller = asyncio.create_task(slow_caller())
        frames = [Frames.domain(i) for i in range(5)]
        try:
            async for _ in registry.handle_dial_back_receive("t-mine", Rig.peer("t-mine", [*frames, END])):
                pass
            await asyncio.wait_for(caller, timeout=1.0)
        finally:
            caller.cancel()

        assert drained == [Frames.struct(frame) for frame in [*frames, END]]
