"""Resilience belts of ``GrpcCommunication.call_module`` (``GatewayM2MSettings``), over real gRPC.

Per-target circuit breaker, concurrency cap, per-output deadline, TTL sweeper and cancel propagation. The caller side
is real end to end; the backend and the target are scripted peers (``tests/gateway/m2m_harness.py``).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sys
import time
from typing import Any, ClassVar

import grpc
import grpc.aio
import pytest
from google.protobuf import json_format, struct_pb2

from digitalkin.grpc_servers.exceptions import M2MAtCapacityError, PermissionDeniedError
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.module.utility import StreamErrorOutput, StreamFrame
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.services.communication.exceptions import M2MCallTimeout, M2MTargetUnavailable
from tests.gateway.m2m_harness import Frames, M2MNet, Step

pytestmark = [pytest.mark.comp_gateway, pytest.mark.grpc, pytest.mark.timeout(20)]

A = Frames.domain("a")
B = Frames.domain("b")
BEAT = Frames.sentinel("stream.heartbeat")
END = Frames.sentinel("stream.end")
DIAGNOSTIC = Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="diagnostic")
FATAL = Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="boom", fatal=True)


@pytest.mark.contract
class TestBreakerOutcome:
    """One call records one outcome on its target's breaker; the breaker starts with one earlier failure."""

    ENV: ClassVar[dict[str, str]] = {
        "DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "3",
        "DIGITALKIN_M2M_CALL_TIMEOUT_S": "0.3",
    }

    @pytest.mark.parametrize(
        ("script", "options", "error", "match", "failures"),
        [
            pytest.param([A, END], {}, None, "", 0, id="clean-end-resets-the-streak"),
            pytest.param([A, DIAGNOSTIC, END], {}, None, "", 0, id="non-fatal-error-is-a-success"),
            pytest.param([A, FATAL, END], {}, None, "", 2, id="fatal-error-is-a-failure"),
            pytest.param(
                [A, END],
                {"start": grpc.StatusCode.UNAVAILABLE},
                grpc.aio.AioRpcError,
                "scripted StartStream failure",
                2,
                id="start-stream-unavailable-is-a-failure",
            ),
            pytest.param(
                [A, END],
                {"start": False},
                RuntimeError,
                r"target 127\.0\.0\.1:\d+ rejected StartStream task_id=child-1",
                2,
                id="start-stream-not-accepted-is-a-failure",
            ),
            pytest.param(
                [A, END],
                {"start": grpc.StatusCode.PERMISSION_DENIED},
                PermissionDeniedError,
                "StartStream",
                1,
                id="permission-denied-is-not-a-health-signal",
            ),
            pytest.param([A, Step.HANG], {}, M2MCallTimeout, r"timed out after 0\.3s", 2, id="silence-is-a-failure"),
        ],
    )
    async def test_outcome_recorded_for_the_target(
        self,
        monkeypatch: pytest.MonkeyPatch,
        script: list[Any],
        options: dict[str, Any],
        error: type[Exception] | None,
        match: str,
        failures: int,
    ) -> None:
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee(script, **options)
            bystander = await net.callee([A, END])
            net.breaker(callee).record_failure()
            net.breaker(bystander).record_failure()

            if error is None:
                await net.drain(net.comm(backend), callee)
            else:
                with pytest.raises(error, match=match):
                    await net.drain(net.comm(backend), callee)

            assert (net.failures(callee), net.breaker(callee).state) == (failures, CBState.CLOSED)
            assert net.failures(bystander) == 1  # another target on the same host is never touched
            assert net.is_clean()

    async def test_a_caller_that_stops_at_the_fatal_error_still_charges_the_target(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, FATAL, END])
            net.breaker(callee).record_failure()
            stream = net.comm(backend).call_module(
                "127.0.0.1", callee.port, {"root": {"protocol": "transform"}}, "setups:target", "missions:target"
            )

            with net.parent():
                async with contextlib.aclosing(stream):
                    async for out in stream:
                        if isinstance(kind := StreamFrame.classify(out), StreamErrorOutput) and kind.fatal:
                            break

            assert net.is_clean()
            assert net.failures(callee) == 2

    # A cut waits ``call_resume_grace_s`` for the target's ``stream.resume`` re-dial; these targets never re-dial.
    CUT_ENV: ClassVar[dict[str, str]] = {
        "DIGITALKIN_M2M_CALL_TIMEOUT_S": "5",
        "DIGITALKIN_M2M_CALL_RESUME_GRACE_S": "0.5",
    }

    @pytest.mark.parametrize(
        "script", [pytest.param([A, 0.2], id="half-closed"), pytest.param([A, 0.2, Step.ABORT], id="rpc-aborted")]
    )
    async def test_a_stream_cut_before_stream_end_is_a_failure(
        self, monkeypatch: pytest.MonkeyPatch, script: list[Any]
    ) -> None:
        async with M2MNet(monkeypatch, self.ENV | self.CUT_ENV) as net:
            backend = await net.backend()
            callee = await net.callee(script)
            net.breaker(callee).record_failure()

            started = time.monotonic()
            with contextlib.suppress(Exception):
                await net.drain(net.comm(backend), callee)

            # Charged once the resume window is over, not later for the silence that follows (5 s output deadline).
            assert 0.7 <= time.monotonic() - started < 2.0
            assert net.is_clean()
            assert net.failures(callee) == 2

    @pytest.mark.parametrize(
        "script", [pytest.param([A, 0.2], id="half-closed"), pytest.param([A, 0.2, Step.ABORT], id="rpc-aborted")]
    )
    async def test_a_stream_cut_before_stream_end_does_not_end_like_a_finished_call(
        self, monkeypatch: pytest.MonkeyPatch, script: list[Any]
    ) -> None:
        async with M2MNet(monkeypatch, self.ENV | self.CUT_ENV) as net:
            backend = await net.backend()
            callee = await net.callee(script)
            outputs: list[struct_pb2.Struct] = []

            started = time.monotonic()
            with pytest.raises(RuntimeError, match=r"cut and not resumed before stream\.end task_id=child-1$"):
                await net.drain(net.comm(backend), callee, outputs)

            # Reported after the 0.5 s resume window, not left to the 5 s output deadline.
            assert 0.7 <= time.monotonic() - started < 2.0
            assert outputs == [Frames.struct(A)]
            assert net.is_clean()

    @pytest.mark.parametrize(
        "script", [pytest.param([A, 0.2], id="half-closed"), pytest.param([A, 0.2, Step.ABORT], id="rpc-aborted")]
    )
    async def test_a_cut_no_re_dial_resumed_cancels_the_target_task(
        self, monkeypatch: pytest.MonkeyPatch, script: list[Any]
    ) -> None:
        """Nobody reads the target's output once the call failed: left running, it burns the target's slot."""
        async with M2MNet(monkeypatch, self.ENV | self.CUT_ENV) as net:
            backend = await net.backend()
            callee = await net.callee(script)
            bystander = await net.callee([B, Step.HANG, END])
            comm = net.comm(backend)
            other = asyncio.create_task(net.drain(comm, bystander))
            await net.until(lambda: bystander.sent == {"child-1": 1})

            with contextlib.suppress(RuntimeError):
                await net.drain(comm, callee)

            assert [(signal.WhichOneof("signal"), signal.cancel.task_id) for signal in callee.signals] == [
                ("cancel", "child-2")
            ]
            assert bystander.signals == []
            bystander.hang.set()
            assert await other == [Frames.struct(B), Frames.struct(END)]
            assert net.is_clean()

    async def test_a_re_dial_within_the_window_resumes_the_call_without_cancelling_the_target(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The target re-dials after 0.2 s, inside the 0.5 s window: one success, no failure, no cancel."""
        async with M2MNet(monkeypatch, self.ENV | self.CUT_ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, 0.2, Step.REDIAL, 0.2, B, END])
            net.breaker(callee).record_failure()

            outputs = await net.drain(net.comm(backend), callee)
            await callee.settled()

            assert outputs == [Frames.struct(A), Frames.struct(B), Frames.struct(END)]
            assert callee.signals == []
            assert (net.failures(callee), net.breaker(callee).state) == (0, CBState.CLOSED)
            assert net.registry._graces == {}
            assert net.is_clean()


@pytest.mark.regression
class TestBreakerOpens:
    @staticmethod
    def flaky(healthy_children: set[str]) -> Any:
        """Target script: a clean answer for the listed child tasks, a fatal error for the others."""
        return lambda task_id: [A, END] if task_id in healthy_children else [A, FATAL, END]

    async def test_it_opens_at_fail_max_failed_calls_then_fails_fast_without_any_io(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Receiver and caller share the process: a failure counted on both sides opened it at half ``fail_max``."""
        async with M2MNet(monkeypatch, {"DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "4"}) as net:
            backend = await net.backend()
            callee = await net.callee(self.flaky(set()))
            healthy = await net.callee([A, END])
            comm = net.comm(backend)

            for _ in range(3):
                await net.drain(comm, callee)
            assert (net.failures(callee), net.breaker(callee).state) == (3, CBState.CLOSED)
            await net.drain(comm, callee)
            assert net.breaker(callee).state == CBState.OPEN

            with pytest.raises(M2MTargetUnavailable, match=rf"circuit breaker open for 127\.0\.0\.1:{callee.port}$"):
                await net.drain(comm, callee)

            assert (len(backend.calls), len(callee.starts)) == (4, 4)  # no mint, no StartStream for the refused call
            assert net.is_clean()  # the refused call never took a slot, so it must not give one back
            assert await net.drain(comm, healthy) == [Frames.struct(A), Frames.struct(END)]

    async def test_failures_must_be_consecutive_to_open_it(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with M2MNet(monkeypatch, {"DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "3"}) as net:
            backend = await net.backend()
            callee = await net.callee(self.flaky({"child-3"}))
            comm = net.comm(backend)

            for _ in range(5):
                await net.drain(comm, callee)

            assert (net.failures(callee), net.breaker(callee).state) == (2, CBState.CLOSED)
            await net.drain(comm, callee)
            assert net.breaker(callee).state == CBState.OPEN

    @pytest.mark.concurrency
    async def test_an_open_breaker_fails_fast_even_when_every_slot_is_taken(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The breaker is checked before the slot: a dead target never queues behind the calls to healthy ones."""
        env = {
            "DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "1",
            "DIGITALKIN_M2M_CALL_MAX_CONCURRENT": "1",
            "DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S": "5",
        }
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            broken = await net.callee([FATAL, END])
            busy = await net.callee([A, Step.HANG, END])
            comm = net.comm(backend)
            await net.drain(comm, broken)  # one real failed call opens the breaker
            holder = asyncio.create_task(net.drain(comm, busy))
            await net.until(lambda: busy.sent == {"child-2": 1})

            started = time.monotonic()
            with pytest.raises(M2MTargetUnavailable):
                await net.drain(comm, broken)

            assert time.monotonic() - started < 1.0
            assert (net.free_slots(), len(backend.calls)) == (0, 2)
            busy.hang.set()
            assert await holder == [Frames.struct(A), Frames.struct(END)]
            assert net.is_clean()

    @pytest.mark.parametrize(
        ("probe_child_is_healthy", "state_after_probe"),
        [pytest.param(True, CBState.CLOSED, id="probe-succeeds"), pytest.param(False, CBState.OPEN, id="probe-fails")],
    )
    async def test_after_the_reset_timeout_one_call_decides_the_state(
        self, monkeypatch: pytest.MonkeyPatch, probe_child_is_healthy: bool, state_after_probe: CBState
    ) -> None:
        env = {"DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "2", "DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S": "0.3"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            callee = await net.callee(self.flaky({"child-3"} if probe_child_is_healthy else set()))
            comm = net.comm(backend)
            await net.drain(comm, callee)
            await net.drain(comm, callee)
            with pytest.raises(M2MTargetUnavailable):
                await net.drain(comm, callee)

            # ``CircuitBreaker.state`` moves OPEN to HALF_OPEN when it is read: the test must not read it for the SDK.
            await asyncio.sleep(0.35)
            probe = await net.drain(comm, callee)

            assert [start.task_id for start, _ in callee.starts] == ["child-1", "child-2", "child-3"]
            assert probe[-1] == Frames.struct(END if probe_child_is_healthy else FATAL)
            assert net.breaker(callee).state == state_after_probe
            if probe_child_is_healthy:
                assert net.failures(callee) == 0
            else:
                with pytest.raises(M2MTargetUnavailable):
                    await net.drain(comm, callee)
                assert len(callee.starts) == 3

    async def test_a_refused_call_does_not_push_back_the_probe(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The reset timeout runs from the failure that opened the breaker, not from the calls it refused since."""
        env = {"DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "1", "DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S": "0.5"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            callee = await net.callee(self.flaky({"child-2"}))
            comm = net.comm(backend)
            await net.drain(comm, callee)
            opened = time.monotonic()

            await asyncio.sleep(0.3)
            with pytest.raises(M2MTargetUnavailable):
                await net.drain(comm, callee)
            await asyncio.sleep(max(0.0, opened + 0.6 - time.monotonic()))

            assert await net.drain(comm, callee) == [Frames.struct(A), Frames.struct(END)]
            assert [start.task_id for start, _ in callee.starts] == ["child-1", "child-2"]
            assert (net.failures(callee), net.breaker(callee).state) == (0, CBState.CLOSED)

    @pytest.mark.concurrency
    async def test_a_half_open_breaker_lets_a_single_probe_through(self, monkeypatch: pytest.MonkeyPatch) -> None:
        env = {"DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "1", "DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S": "0.3"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            callee = await net.callee(lambda task_id: [FATAL, END] if task_id == "child-1" else [A, Step.HANG, END])
            comm = net.comm(backend)
            await net.drain(comm, callee)
            await asyncio.sleep(0.35)
            probe_outputs: list[struct_pb2.Struct] = []
            probe = asyncio.create_task(net.drain(comm, callee, probe_outputs))
            await net.until(lambda: len(probe_outputs) == 1)
            try:
                with pytest.raises(M2MTargetUnavailable):
                    await asyncio.wait_for(net.drain(comm, callee), timeout=1.0)
                assert len(callee.starts) == 2
            finally:
                callee.hang.set()
                await asyncio.gather(probe, return_exceptions=True)


@pytest.mark.regression
class TestBreakerEpoch:
    """``CircuitBreaker``: an outcome of an older epoch is ignored; only the half-open probe closes the circuit."""

    async def test_a_success_landing_after_the_circuit_opened_leaves_it_open_until_the_probe_closes_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = {"DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "2", "DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S": "1.0"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            scripts = {"child-1": [A, Step.HANG, END], "child-4": [B, END]}
            callee = await net.callee(lambda task_id: scripts.get(task_id, [A, FATAL, END]))
            comm = net.comm(backend)
            slow = asyncio.create_task(net.drain(comm, callee))
            await net.until(lambda: callee.sent == {"child-1": 1})
            await net.drain(comm, callee)
            await net.drain(comm, callee)
            opened = time.monotonic()
            assert net.breaker(callee).state == CBState.OPEN

            callee.hang.set()

            assert await slow == [Frames.struct(A), Frames.struct(END)]
            assert (net.failures(callee), net.breaker(callee).state) == (2, CBState.OPEN)
            with pytest.raises(M2MTargetUnavailable):
                await net.drain(comm, callee)
            await asyncio.sleep(max(0.0, opened + 1.05 - time.monotonic()))
            assert await net.drain(comm, callee) == [Frames.struct(B), Frames.struct(END)]
            assert (net.failures(callee), net.breaker(callee).state) == (0, CBState.CLOSED)
            assert net.is_clean()

    async def test_a_call_reaped_after_the_circuit_opened_does_not_extend_the_open_window(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = {
            "DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "1",
            "DIGITALKIN_M2M_CALL_TTL_S": "0.8",
            "DIGITALKIN_M2M_CALL_SWEEPER_INTERVAL_S": "0.05",
            "DIGITALKIN_M2M_CALL_TIMEOUT_S": "5",
        }
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            callee = await net.callee(lambda task_id: [A, Step.HANG, END] if task_id == "child-1" else [FATAL, END])
            comm = net.comm(backend)
            slow = asyncio.create_task(net.drain(comm, callee))
            await net.until(lambda: callee.sent == {"child-1": 1})
            breaker = net.breaker(callee)
            assert net.registry.get("child-1").breaker_epoch == breaker.epoch
            await net.drain(comm, callee)
            opened_at = breaker._last_failure_time

            with pytest.raises((RuntimeError, grpc.aio.AioRpcError)):
                await slow

            assert (net.failures(callee), breaker._last_failure_time) == (1, opened_at)
            assert breaker.state == CBState.OPEN
            assert net.is_clean()

    async def test_a_cancelled_probe_frees_its_slot_for_the_next_call(self, monkeypatch: pytest.MonkeyPatch) -> None:
        env = {"DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "1", "DIGITALKIN_M2M_CALL_BREAKER_RESET_TIMEOUT_S": "0.3"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            scripts = {"child-1": [FATAL, END], "child-2": [A, Step.HANG, END]}
            callee = await net.callee(lambda task_id: scripts.get(task_id, [B, END]))
            comm = net.comm(backend)
            await net.drain(comm, callee)
            await asyncio.sleep(0.35)
            outputs: list[struct_pb2.Struct] = []
            probe = asyncio.create_task(net.drain(comm, callee, outputs))
            await net.until(lambda: len(outputs) == 1)

            probe.cancel()
            with pytest.raises(asyncio.CancelledError):
                await probe

            assert await net.drain(comm, callee) == [Frames.struct(B), Frames.struct(END)]
            assert net.breaker(callee).state == CBState.CLOSED
            assert net.is_clean()


@pytest.mark.concurrency
class TestCapacity:
    async def test_a_call_past_the_cap_fails_without_minting_and_frees_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = {"DIGITALKIN_M2M_CALL_MAX_CONCURRENT": "2", "DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S": "0.2"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])
            comm = net.comm(backend)
            running = [asyncio.create_task(net.drain(comm, callee)) for _ in range(2)]
            await net.until(lambda: callee.sent == {"child-1": 1, "child-2": 1})

            with pytest.raises(M2MAtCapacityError, match=r"not acquired within 0\.2s \(max_concurrent=2\)"):
                await net.drain(comm, callee)

            assert len(backend.calls) == 2
            assert net.free_slots() == 0  # the refused call must not release a slot it never held
            assert net.failures(callee) == 0  # a local limit says nothing about the target
            callee.hang.set()
            assert await asyncio.gather(*running) == [[Frames.struct(A), Frames.struct(END)]] * 2
            assert net.is_clean()
            assert await net.drain(comm, callee) == [Frames.struct(A), Frames.struct(END)]

    async def test_a_waiting_call_runs_as_soon_as_a_slot_frees(self, monkeypatch: pytest.MonkeyPatch) -> None:
        env = {"DIGITALKIN_M2M_CALL_MAX_CONCURRENT": "1", "DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S": "10"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            slow = await net.callee([A, Step.HANG, END])
            fast = await net.callee([B, END])
            comm = net.comm(backend)
            first = asyncio.create_task(net.drain(comm, slow))
            await net.until(lambda: slow.sent == {"child-1": 1})
            waiting = asyncio.create_task(net.drain(comm, fast))
            await asyncio.sleep(0.1)
            assert (waiting.done(), len(backend.calls), fast.starts) == (False, 1, [])

            slow.hang.set()

            assert await asyncio.wait_for(waiting, timeout=2.0) == [Frames.struct(B), Frames.struct(END)]
            await first
            assert net.is_clean()


@pytest.mark.edge_case
class TestOutputDeadline:
    ENV: ClassVar[dict[str, str]] = {"DIGITALKIN_M2M_CALL_TIMEOUT_S": "0.3"}

    async def test_the_deadline_is_per_output_and_a_heartbeat_re_arms_it(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The call lasts 0.8 s against a 0.3 s deadline; B and the last A are 0.4 s apart with a heartbeat between."""
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, 0.2, B, 0.2, BEAT, 0.2, A, 0.2, END])

            started = time.monotonic()
            outputs = await net.drain(net.comm(backend), callee)

            assert time.monotonic() - started >= 0.8
            assert outputs == [Frames.struct(A), Frames.struct(B), Frames.struct(A), Frames.struct(END)]
            assert net.failures(callee) == 0

    async def test_a_target_silent_past_the_deadline_times_out_after_its_earlier_output(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, B, Step.HANG, END])
            outputs: list[struct_pb2.Struct] = []

            with pytest.raises(
                M2MCallTimeout,
                match=rf"timed out after 0\.3s waiting for output target=127\.0\.0\.1:{callee.port} task_id=child-1$",
            ):
                await net.drain(net.comm(backend), callee, outputs)

            assert outputs == [Frames.struct(A), Frames.struct(B)]
            assert net.is_clean()

    async def test_a_target_silent_past_the_deadline_is_cancelled_like_a_cut_one(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The target may still run what nobody reads any more: the caller sends it ``SendSignal(cancel)``."""
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])

            with caplog.at_level(logging.WARNING, logger="digitalkin"), pytest.raises(M2MCallTimeout):
                await net.drain(net.comm(backend), callee)

            assert [signal.cancel.task_id for signal in callee.signals] == ["child-1"]
            # One line for the failed call: where, how far it went and why.
            (failed,) = caplog.messages
            assert failed.startswith(f"Call to 127.0.0.1:{callee.port} failed after ")
            assert " ms (last step done: first_output, 1 outputs received, circuit CLOSED): " in failed
            assert "): call_module timed out" in failed
            assert net.is_clean()

    async def test_a_dial_back_arriving_after_the_timeout_is_refused(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, END], dial_delay=0.6)
            outputs: list[struct_pb2.Struct] = []

            with pytest.raises(M2MCallTimeout):
                await net.drain(net.comm(backend), callee, outputs)
            await callee.settled()

            assert outputs == []
            assert [json_format.MessageToDict(reply.data) for reply in callee.replies["child-1"]] == [
                {
                    "root": {
                        "protocol": "stream.error",
                        "code": "DIAL_BACK_INTERNAL",
                        "message": "unknown outbound task_id",
                        "fatal": True,
                    }
                },
                {"root": {"protocol": "stream.end"}},
            ]

    async def test_the_output_queue_of_a_stalled_caller_never_grows_past_its_ceiling(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = {"DIGITALKIN_M2M_CALL_QUEUE_MAXSIZE": "3", "DIGITALKIN_M2M_CALL_TIMEOUT_S": "5"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            callee = await net.callee([*(Frames.domain(f"n-{i}") for i in range(12)), Step.HANG, END])
            stalled = asyncio.Event()
            resume = asyncio.Event()

            async def stall(item: struct_pb2.Struct) -> None:
                stalled.set()
                await resume.wait()

            call = asyncio.create_task(net.drain(net.comm(backend), callee, callback=stall))
            await asyncio.wait_for(stalled.wait(), timeout=5.0)
            await net.until(lambda: callee.sent == {"child-1": 12})
            await asyncio.sleep(0.2)  # let the receiver handle everything the target sent
            depth = net.registry.get("child-1").output_queue.qsize()
            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call

            assert depth == 3

    async def test_a_slow_caller_loses_no_output_beyond_the_queue_bound(self, monkeypatch: pytest.MonkeyPatch) -> None:
        env = {"DIGITALKIN_M2M_CALL_QUEUE_MAXSIZE": "2", "DIGITALKIN_M2M_CALL_TIMEOUT_S": "1"}
        async with M2MNet(monkeypatch, env) as net:
            backend = await net.backend()
            frames = [Frames.domain(f"n-{i}") for i in range(6)]
            callee = await net.callee([*frames, END])
            outputs: list[struct_pb2.Struct] = []

            async def slow_once(item: struct_pb2.Struct) -> None:
                if not outputs:
                    await asyncio.sleep(0.3)

            with contextlib.suppress(M2MCallTimeout):
                await net.drain(net.comm(backend), callee, outputs, callback=slow_once)

            assert outputs == [Frames.struct(frame) for frame in [*frames, END]]


@pytest.mark.lifecycle
class TestCallTtl:
    ENV: ClassVar[dict[str, str]] = {
        "DIGITALKIN_M2M_CALL_TTL_S": "0.3",
        "DIGITALKIN_M2M_CALL_SWEEPER_INTERVAL_S": "0.05",
        "DIGITALKIN_M2M_CALL_TIMEOUT_S": "5",
        "DIGITALKIN_M2M_CALL_BREAKER_FAIL_MAX": "5",
    }

    async def test_a_reaped_call_is_charged_once_to_the_target(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])
            net.breaker(callee).record_failure()

            started = time.monotonic()
            with contextlib.suppress(Exception):
                await net.drain(net.comm(backend), callee)

            assert time.monotonic() - started < 2.0  # ended by the 0.3 s TTL, not by the 5 s output deadline
            assert net.is_clean()
            assert net.failures(callee) == 2

    async def test_a_reaped_call_does_not_end_like_a_finished_call(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])
            outputs: list[struct_pb2.Struct] = []

            started = time.monotonic()
            with pytest.raises((RuntimeError, grpc.aio.AioRpcError)):
                await net.drain(net.comm(backend), callee, outputs)

            assert time.monotonic() - started < 2.0  # ended by the 0.3 s TTL, not by the 5 s output deadline
            assert outputs == [Frames.struct(A)]
            assert net.is_clean()
            # The target still runs the task nobody reads any more.
            assert [signal.cancel.task_id for signal in callee.signals] == ["child-1"]

    async def test_a_silent_call_past_its_ttl_is_ended_by_the_sweeper_not_by_the_output_deadline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """TTL 0.3 s against a 5 s output deadline. How the call ends is the bug pinned by the two tests above."""
        async with M2MNet(monkeypatch, self.ENV) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])
            bystander = await net.callee([B, Step.HANG, END])
            comm = net.comm(backend)
            outputs: list[struct_pb2.Struct] = []
            monkeypatch.setenv("DIGITALKIN_M2M_CALL_TTL_S", "30")
            get_gateway_settings.cache_clear()
            long_lived = asyncio.create_task(net.drain(comm, bystander))
            await net.until(lambda: bystander.sent == {"child-1": 1})
            monkeypatch.setenv("DIGITALKIN_M2M_CALL_TTL_S", "0.3")
            get_gateway_settings.cache_clear()

            started = time.monotonic()
            with contextlib.suppress(RuntimeError, grpc.aio.AioRpcError):
                await net.drain(comm, callee, outputs)
            lasted = time.monotonic() - started

            assert 0.3 <= lasted < 2.0
            assert outputs == [Frames.struct(A)]
            assert list(net.registry.entries) == ["child-1"]  # the call registered with a 30 s TTL is untouched
            assert not long_lived.done()
            bystander.hang.set()
            assert await long_lived == [Frames.struct(B), Frames.struct(END)]
            assert net.is_clean()

    @pytest.mark.contract
    async def test_the_ttl_is_a_lease_renewed_by_every_output_so_a_live_call_outlives_it(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``call_ttl_s`` is the max time with no reader: a frame every 0.15 s for 1.35 s against a 0.6 s TTL lives."""
        async with M2MNet(monkeypatch, self.ENV | {"DIGITALKIN_M2M_CALL_TTL_S": "0.6"}) as net:
            backend = await net.backend()
            beat = 0.15
            script = [A, beat, B, beat, BEAT, beat, A, beat, B, beat, BEAT, beat, A, beat, B, beat, A, beat, END]
            callee = await net.callee(script)

            started = time.monotonic()
            outputs = await net.drain(net.comm(backend), callee)

            assert time.monotonic() - started >= 1.3
            assert outputs == [Frames.struct(frame) for frame in (A, B, A, B, A, B, A, END)]
            assert callee.signals == []
            assert net.is_clean()

    async def test_heartbeats_alone_renew_the_lease(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Heartbeats are never handed to the caller, yet they prove a reader: the call outlives its 0.4 s TTL."""
        async with M2MNet(monkeypatch, self.ENV | {"DIGITALKIN_M2M_CALL_TTL_S": "0.4"}) as net:
            backend = await net.backend()
            callee = await net.callee([A, 0.2, BEAT, 0.2, BEAT, 0.2, BEAT, 0.2, BEAT, END])

            outputs = await net.drain(net.comm(backend), callee)

            assert outputs == [Frames.struct(A), Frames.struct(END)]
            assert callee.signals == []

    async def test_the_lease_slides_to_one_ttl_after_the_last_read(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """With default settings the lease is ``call_ttl_s`` after the last read, not after the registration."""
        monkeypatch.delenv("DIGITALKIN_M2M_CALL_TTL_S", raising=False)
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])
            call = asyncio.create_task(net.drain(net.comm(backend), callee))
            await net.until(lambda: callee.sent == {"child-1": 1})
            await asyncio.sleep(0.2)
            first = net.registry.get("child-1").expires_at
            callee.hang.set()
            await call

            assert first - time.monotonic() > 290

    async def test_a_call_within_its_ttl_is_left_alone_by_the_sweeper(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with M2MNet(monkeypatch, self.ENV | {"DIGITALKIN_M2M_CALL_TTL_S": "30"}) as net:
            backend = await net.backend()
            callee = await net.callee([A, 0.25, B, END])

            outputs = await net.drain(net.comm(backend), callee)

            assert outputs == [Frames.struct(A), Frames.struct(B), Frames.struct(END)]
            assert net.failures(callee) == 0

    async def test_a_target_that_never_answers_start_stream_cannot_hold_the_call_forever(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch, self.ENV | {"DIGITALKIN_M2M_CALL_TIMEOUT_S": "0.3"}) as net:
            backend = await net.backend()
            callee = await net.callee([A, END], start_gate=asyncio.Event())

            with pytest.raises((RuntimeError, grpc.aio.AioRpcError)):
                await asyncio.wait_for(net.drain(net.comm(backend), callee), timeout=2.0)

            assert net.is_clean()


@pytest.mark.lifecycle
class TestCancellation:
    async def test_cancel_mid_stream_signals_the_child_task_once_and_charges_nobody(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])
            bystander = await net.callee([A, Step.HANG, END])
            net.breaker(callee).record_failure()
            comm = net.comm(backend)
            outputs: list[struct_pb2.Struct] = []
            other = asyncio.create_task(net.drain(comm, bystander))
            await net.until(lambda: bystander.sent == {"child-1": 1})
            call = asyncio.create_task(net.drain(comm, callee, outputs))
            await net.until(lambda: len(outputs) == 1)

            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call

            assert [(signal.WhichOneof("signal"), signal.cancel.task_id) for signal in callee.signals] == [
                ("cancel", "child-2")
            ]
            assert bystander.signals == []
            assert net.failures(callee) == 1  # a cancel is the caller's choice: neither failure nor success
            assert list(net.registry.entries) == ["child-1"]  # the other call is still registered
            bystander.hang.set()
            assert await other == [Frames.struct(A), Frames.struct(END)]
            assert net.is_clean()

    @pytest.mark.skipif(
        sys.version_info < (3, 11), reason="Python 3.10 has no Task.cancelling(): a cancelled caller reads as a close"
    )
    async def test_a_caller_cancelled_while_handling_an_output_still_cancels_the_child_task(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END])
            comm = net.comm(backend)
            handling = asyncio.Event()

            async def caller() -> None:
                stream = comm.call_module(
                    "127.0.0.1", callee.port, {"root": {"protocol": "transform"}}, "setups:target", "missions:target"
                )
                with net.parent():
                    async with contextlib.aclosing(stream):
                        async for _ in stream:
                            handling.set()
                            await asyncio.Event().wait()  # relaying the output when the cancel lands

            call = asyncio.create_task(caller())
            await asyncio.wait_for(handling.wait(), timeout=5.0)
            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call

            assert net.is_clean()
            assert [signal.cancel.task_id for signal in callee.signals] == ["child-1"]

    async def test_cancel_before_the_child_task_is_minted_signals_nothing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            gate = asyncio.Event()
            backend = await net.backend(gate=gate)
            callee = await net.callee([A, END])
            call = asyncio.create_task(net.drain(net.comm(backend), callee))
            await net.until(lambda: len(backend.calls) == 1)

            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call
            gate.set()

            assert (callee.starts, callee.signals) == ([], [])
            assert net.is_clean()

    async def test_cancel_while_start_stream_is_pending_signals_the_minted_child(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with M2MNet(monkeypatch) as net:
            backend = await net.backend()
            callee = await net.callee([A, END], start_gate=asyncio.Event())
            call = asyncio.create_task(net.drain(net.comm(backend), callee))
            await net.until(lambda: len(callee.starts) == 1)

            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call

            assert [signal.cancel.task_id for signal in callee.signals] == ["child-1"]
            assert net.is_clean()

    @pytest.mark.parametrize(
        "signal",
        [pytest.param(Step.HANG, id="signal-hangs"), pytest.param(grpc.StatusCode.UNAVAILABLE, id="signal-fails")],
    )
    async def test_a_cancel_signal_that_cannot_be_delivered_never_blocks_the_cancel(
        self, monkeypatch: pytest.MonkeyPatch, signal: Any
    ) -> None:
        async with M2MNet(monkeypatch, {"DIGITALKIN_M2M_CALL_CANCEL_SIGNAL_TIMEOUT_S": "0.2"}) as net:
            backend = await net.backend()
            callee = await net.callee([A, Step.HANG, END], signal=signal)
            outputs: list[struct_pb2.Struct] = []
            call = asyncio.create_task(net.drain(net.comm(backend), callee, outputs))
            await net.until(lambda: len(outputs) == 1)

            started = time.monotonic()
            call.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call

            assert time.monotonic() - started < 1.5
            assert len(callee.signals) == 1
            assert net.is_clean()
