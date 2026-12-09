"""``GrpcCommunication.call_module``: the stream handed to the caller, over real gRPC.

Three real servers per test (see ``tests/gateway/m2m_harness.py``): the backend mints the child task, the scripted
target dials back, and the caller's real ``GatewayServicer`` receives the dial-back. The target is a peer, so its
scripts include what this SDK never emits.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any

import grpc
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_messages_pb2
from google.protobuf import struct_pb2

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError, TransientServerError
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.communication.default_communication import DefaultCommunication
from digitalkin.services.communication.grpc_communication import GrpcCommunication
from tests.gateway.m2m_harness import Frames, M2MNet, Step

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]

RICH = {
    "root": {
        "protocol": "transform",
        "above_2_53": 2**53 + 1,
        "fraction": 0.1,
        "huge": -2.5e300,
        "items": [1, "two", None, {"deep": [True, False]}],
        "text": "héllo ☃",
    }
}
A = Frames.domain("a")
B = Frames.domain("b")
BEAT = Frames.sentinel("stream.heartbeat")
END = Frames.sentinel("stream.end")
START = Frames.sentinel("stream.start", task_id="child-1", mission_id="missions:target", setup_id="setups:target")
CANCELLED = Frames.sentinel("stream.cancelled", reason="cancelled")
DIAGNOSTIC = Frames.sentinel("stream.error", code="MODULE_RUNTIME_ERROR", message="diagnostic")
FATAL = Frames.sentinel("stream.error", code="SETUP_ACCESS_DENIED", message="denied", fatal=True)


@pytest.fixture
async def net(monkeypatch: pytest.MonkeyPatch) -> Any:
    async with M2MNet(monkeypatch) as rig:
        yield rig


@pytest.mark.contract
@pytest.mark.grpc
class TestDeliveredStream:
    @pytest.mark.parametrize(
        ("script", "delivered"),
        [
            pytest.param([A, RICH, B, END], [A, RICH, B, END], id="every-output-in-order-then-stream-end"),
            pytest.param([BEAT, A, BEAT, BEAT, B, BEAT, END], [A, B, END], id="heartbeats-are-never-delivered"),
            pytest.param([A, END, B], [A, END], id="nothing-after-stream-end"),
            pytest.param([A, A, B, A, END], [A, A, B, A, END], id="a-peer-duplicate-is-delivered-as-sent"),
            pytest.param(
                [A, DIAGNOSTIC, B, END], [A, DIAGNOSTIC, B, END], id="an-error-without-fatal-does-not-cut-the-stream"
            ),
            pytest.param([A, CANCELLED, END], [A, CANCELLED, END], id="a-cancelled-target-is-reported-then-ended"),
            pytest.param(
                [
                    gateway_messages_pb2.StreamRequest(task_id="child-1", from_seq=1),
                    gateway_messages_pb2.StreamRequest(task_id="child-1", from_seq=2, data=struct_pb2.Struct()),
                    A,
                    END,
                ],
                [A, END],
                id="frames-without-data-are-skipped",
            ),
            pytest.param([START, A, END], [A, END], id="stream-start-is-filtered"),
        ],
    )
    async def test_the_caller_receives_exactly_the_peer_outputs(
        self, net: M2MNet, script: list[Any], delivered: list[dict[str, Any]]
    ) -> None:
        backend = await net.backend()
        callee = await net.callee(script)
        seen_by_callback: list[struct_pb2.Struct] = []

        async def callback(item: struct_pb2.Struct) -> None:  # ruff: ignore[unused-async]
            seen_by_callback.append(item)

        outputs = await net.drain(net.comm(backend), callee, callback=callback)

        assert outputs == [Frames.struct(frame) for frame in delivered]
        assert len(seen_by_callback) == len(outputs)
        assert all(seen is out for seen, out in zip(seen_by_callback, outputs, strict=True))
        assert (net.failures(callee), net.breaker(callee).state) == (0, CBState.CLOSED)
        assert callee.signals == []  # only a cancelled call signals the target
        assert net.is_clean()

    async def test_a_fatal_error_is_delivered_last_and_charged_to_the_target(self, net: M2MNet) -> None:
        backend = await net.backend()
        callee = await net.callee([A, FATAL, B, END])

        outputs = await net.drain(net.comm(backend), callee)

        assert outputs == [Frames.struct(A), Frames.struct(FATAL)]
        assert net.failures(callee) == 1
        assert callee.signals == []  # the target ended the task itself: there is nothing left to cancel
        assert net.is_clean()

    async def test_the_callback_runs_before_the_output_is_yielded(self, net: M2MNet) -> None:
        backend = await net.backend()
        callee = await net.callee([A, B, END])
        order: list[tuple[str, str]] = []

        async def callback(item: struct_pb2.Struct) -> None:  # ruff: ignore[unused-async]
            order.append(("callback", item.fields["root"].struct_value.fields["value"].string_value))

        with net.parent():
            async for out in net.comm(backend).call_module(
                "127.0.0.1",
                callee.port,
                {"root": {"protocol": "transform"}},
                "setups:target",
                "missions:target",
                callback,
            ):
                value = out.fields["root"].struct_value.fields["value"].string_value
                order.append(("yield", value))

        assert order == [
            ("callback", "a"),
            ("yield", "a"),
            ("callback", "b"),
            ("yield", "b"),
            ("callback", ""),
            ("yield", ""),
        ]

    @pytest.mark.edge_case
    async def test_a_raising_callback_ends_the_call_and_leaves_nothing_behind(self, net: M2MNet) -> None:
        backend = await net.backend()
        callee = await net.callee([A, B, END])
        outputs: list[struct_pb2.Struct] = []

        async def callback(item: struct_pb2.Struct) -> None:  # ruff: ignore[unused-async]
            if item == Frames.struct(B):
                msg = "callback refused b"
                raise ValueError(msg)

        with pytest.raises(ValueError, match="callback refused b"):
            await net.drain(net.comm(backend), callee, outputs, callback=callback)

        assert outputs == [Frames.struct(A)]
        assert net.is_clean()

    @pytest.mark.lifecycle
    async def test_a_caller_that_stops_reading_early_gives_back_its_slot_and_entry(self, net: M2MNet) -> None:
        """Stopping early is the caller's choice: the target is not charged for it."""
        backend = await net.backend()
        callee = await net.callee([A, B, Step.HANG, END])
        bystander = await net.callee([A, Step.HANG, END])
        net.breaker(callee).record_failure()
        comm = net.comm(backend)
        other = asyncio.create_task(net.drain(comm, bystander))
        await net.until(lambda: bystander.sent == {"child-1": 1})
        stream = comm.call_module(
            "127.0.0.1", callee.port, {"root": {"protocol": "transform"}}, "setups:target", "missions:target"
        )
        seen: list[struct_pb2.Struct] = []

        with net.parent():
            async with contextlib.aclosing(stream):
                async for out in stream:
                    seen.append(out)
                    if len(seen) == 2:
                        break

        assert seen == [Frames.struct(A), Frames.struct(B)]
        assert list(net.registry.entries) == ["child-1"]  # only the bystander's call is still registered
        assert net.free_slots() == get_gateway_settings().m2m.call_max_concurrent - 1
        assert (net.failures(callee), net.breaker(callee).state) == (1, CBState.CLOSED)  # no outcome recorded
        bystander.hang.set()
        assert await other == [Frames.struct(A), Frames.struct(END)]
        assert net.is_clean()


@pytest.mark.wire
@pytest.mark.grpc
class TestQueryHandedToTheTarget:
    @pytest.mark.parametrize(
        "input_data",
        [
            pytest.param({"root": RICH["root"] | {"above_2_53": 4.5}}, id="dict"),
            pytest.param(Frames.struct(RICH), id="struct"),
        ],
    )
    async def test_the_dial_back_is_answered_once_with_the_query(self, net: M2MNet, input_data: Any) -> None:
        backend = await net.backend()
        callee = await net.callee([A, B, END])
        expected = input_data if isinstance(input_data, struct_pb2.Struct) else Frames.struct(input_data)

        await net.drain(net.comm(backend), callee, input_data=input_data)
        await callee.settled()

        assert callee.replies == {
            "child-1": [gateway_messages_pb2.StreamResponse(seq=0, task_id="child-1", data=expected)]
        }


@pytest.mark.concurrency
@pytest.mark.grpc
class TestConcurrentCalls:
    async def test_each_call_receives_only_the_outputs_of_its_own_child_task(self, net: M2MNet) -> None:
        """Two calls share one target and one registry; a third runs against another target in between."""
        backend = await net.backend()
        shared = await net.callee(
            lambda task_id: [Frames.domain(f"{task_id}-1"), 0.05, Frames.domain(f"{task_id}-2"), END]
        )
        other = await net.callee(lambda task_id: [Frames.domain(f"other-{task_id}"), END])
        comm = net.comm(backend)

        results = await asyncio.gather(
            net.drain(comm, shared),
            net.drain(comm, other),
            net.drain(comm, shared),
            net.drain(net.comm(backend), other),
        )

        children = sorted(start.task_id for start, _ in shared.starts)
        assert sorted(parent for parent, _, _ in backend.calls) == ["tasks:parent"] * 4
        assert sorted([*children, *(start.task_id for start, _ in other.starts)]) == [
            "child-1",
            "child-2",
            "child-3",
            "child-4",
        ]
        by_first = {out[0].fields["root"].struct_value.fields["value"].string_value: out for out in results}
        assert sorted(by_first) == sorted([
            f"{children[0]}-1",
            f"{children[1]}-1",
            *(f"other-{start.task_id}" for start, _ in other.starts),
        ])
        for child in children:
            assert by_first[f"{child}-1"] == [
                Frames.struct(Frames.domain(f"{child}-1")),
                Frames.struct(Frames.domain(f"{child}-2")),
                Frames.struct(END),
            ]
        for start, _ in other.starts:
            assert by_first[f"other-{start.task_id}"] == [
                Frames.struct(Frames.domain(f"other-{start.task_id}")),
                Frames.struct(END),
            ]
        assert net.is_clean()

    async def test_a_dial_back_that_lands_before_the_start_stream_answer_is_served(self, net: M2MNet) -> None:
        """The target dials back while ``StartStream`` is still pending: the call must already be registered."""
        backend = await net.backend()
        callee = await net.callee([A, B, END], dial_first=True)
        query = {"root": {"protocol": "transform", "text": "early"}}

        outputs = await asyncio.wait_for(net.drain(net.comm(backend), callee, input_data=query), timeout=5.0)
        await callee.settled()

        assert outputs == [Frames.struct(A), Frames.struct(B), Frames.struct(END)]
        assert callee.replies == {
            "child-1": [gateway_messages_pb2.StreamResponse(seq=0, task_id="child-1", data=Frames.struct(query))]
        }
        assert net.is_clean()


@pytest.mark.wire
@pytest.mark.grpc
class TestDialBackResume:
    """The SDK gateway re-dials a consumer with ``stream.resume`` when its dial-back drops mid-stream."""

    async def test_a_dial_back_dropped_mid_stream_is_resumed_by_the_targets_re_dial(self, net: M2MNet) -> None:
        """``stream.resume``: "the consumer answers with its cursor in ``seq``": the ``from_seq`` of A, the last frame."""
        backend = await net.backend()
        callee = await net.callee([A, Step.REDIAL, B, END])
        outputs: list[struct_pb2.Struct] = []

        with contextlib.suppress(RuntimeError, grpc.aio.AioRpcError):
            await net.drain(net.comm(backend), callee, outputs)
        await callee.settled()

        assert "stream.error" not in [Frames.protocol_of(reply.data) for reply in callee.replies["child-1"]]
        assert callee.replies["child-1"][1:] == [gateway_messages_pb2.StreamResponse(seq=1, task_id="child-1")]
        assert outputs == [Frames.struct(A), Frames.struct(B), Frames.struct(END)]
        assert callee.signals == []
        assert net.is_clean()


@pytest.mark.edge_case
@pytest.mark.grpc
class TestMint:
    """The backend mints the child task: nothing reaches the target unless it did."""

    @staticmethod
    async def refused(net: M2MNet, comm: GrpcCommunication, error: type[Exception], match: str, **options: Any) -> Any:
        callee = await net.callee([A, END])
        net.breaker(callee).record_failure()
        with pytest.raises(error, match=match):
            await net.drain(comm, callee, **options)
        assert callee.starts == []
        assert net.failures(callee) == 1  # the backend is not the target: its breaker is neither charged nor reset
        assert net.is_clean()
        return callee

    async def test_an_empty_minted_id_fails_before_start_stream(self, net: M2MNet) -> None:
        backend = await net.backend(child="")

        await self.refused(
            net, net.comm(backend), RuntimeError, r"no task_id from AssociateTask \(parent=tasks:parent\)"
        )

        assert len(backend.calls) == 1

    @pytest.mark.parametrize(
        ("code", "error"),
        [
            pytest.param(grpc.StatusCode.PERMISSION_DENIED, PermissionDeniedError, id="permission-denied"),
            pytest.param(grpc.StatusCode.NOT_FOUND, ServerError, id="unknown-parent"),
        ],
    )
    async def test_a_refused_mint_is_not_retried_and_fails_before_start_stream(
        self, net: M2MNet, code: grpc.StatusCode, error: type[Exception]
    ) -> None:
        backend = await net.backend(failures=(code,))

        await self.refused(net, net.comm(backend), error, "AssociateTask")

        assert len(backend.calls) == 1

    async def test_a_transient_mint_failure_is_retried_with_the_same_idempotency_key(self, net: M2MNet) -> None:
        backend = await net.backend(failures=(grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.INTERNAL))
        callee = await net.callee([A, END])

        outputs = await net.drain(net.comm(backend), callee)

        assert outputs == [Frames.struct(A), Frames.struct(END)]
        keys = [metadata["x-idempotency-key"] for _, metadata, _ in backend.calls]
        assert len(keys) == 3
        assert len(set(keys)) == 1
        assert [start.task_id for start, _ in callee.starts] == ["child-1"]

    @pytest.mark.idempotency
    async def test_a_lost_mint_answer_is_retried_into_the_same_sub_task(self, net: M2MNet) -> None:
        """The backend minted, then the answer was lost: the retry carries the key and names the same sub-task."""
        backend = await net.backend(lost=(grpc.StatusCode.INTERNAL,))
        callee = await net.callee([A, END])

        outputs = await net.drain(net.comm(backend), callee)

        assert outputs == [Frames.struct(A), Frames.struct(END)]
        assert len(backend.calls) == 2
        assert len({metadata["x-idempotency-key"] for _, metadata, _ in backend.calls}) == 1
        assert backend.sub_tasks == {"tasks:parent": ["child-1"]}
        assert [start.task_id for start, _ in callee.starts] == ["child-1"]

    @pytest.mark.idempotency
    async def test_an_unconfirmed_mint_fails_closed_before_start_stream(self, net: M2MNet) -> None:
        """Every attempt ended on a transient status: no task id, so no call, and the error says it may be retried."""
        backend = await net.backend(failures=(grpc.StatusCode.UNAVAILABLE,) * 3)

        await self.refused(
            net, net.comm(backend), TransientServerError, r"AssociateTask\] \[UNAVAILABLE\] .*\(after 3 attempts\)"
        )

        assert len(backend.calls) == 3
        assert len({metadata["x-idempotency-key"] for _, metadata, _ in backend.calls}) == 1

    async def test_an_answer_for_another_parent_fails_before_start_stream(self, net: M2MNet) -> None:
        backend = await net.backend(echo="tasks:someone-else")

        await self.refused(
            net, net.comm(backend), RuntimeError, r"answered parent tasks:someone-else, not tasks:parent$"
        )

        assert len(backend.calls) == 1

    async def test_a_backend_that_echoes_no_parent_is_accepted(self, net: M2MNet) -> None:
        """A backend older than the echo leaves ``parent_task_id`` empty: the call goes on."""
        backend = await net.backend(echo="")
        callee = await net.callee([A, END])

        outputs = await net.drain(net.comm(backend), callee)

        assert outputs == [Frames.struct(A), Frames.struct(END)]
        assert [start.task_id for start, _ in callee.starts] == ["child-1"]

    async def test_a_call_outside_a_task_fails_before_any_associate_task(self, net: M2MNet) -> None:
        """The protocol requires ``parent_task_id``: a call with no running task is refused locally, nothing sent."""
        backend = await net.backend()

        await self.refused(net, net.comm(backend), RuntimeError, "needs a running parent task", parent="")

        assert backend.calls == []

    async def test_without_a_backend_config_the_call_fails_closed(self, net: M2MNet) -> None:
        await self.refused(
            net, net.comm(None), RuntimeError, "gateway_backend_config is required for M2M AssociateTask"
        )

    async def test_without_a_call_registry_the_call_fails_before_any_io(self, net: M2MNet) -> None:
        backend = await net.backend()
        callee = await net.callee([A, END])
        GrpcCommunication.set_m2m_call_registry(None)
        comm = GrpcCommunication(
            "missions:own",
            "setups:own",
            "setup_versions:own",
            ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
            gateway_backend_config=net.client(backend.port),
        )
        try:
            with pytest.raises(RuntimeError, match="needs an M2MCallRegistry"):
                await net.drain(comm, callee)
        finally:
            await comm.close()

        assert (backend.calls, callee.starts) == ([], [])

    async def test_the_process_registry_is_used_by_clients_built_after_it_was_set(self, net: M2MNet) -> None:
        backend = await net.backend()
        callee = await net.callee([A, END])
        GrpcCommunication.set_m2m_call_registry(net.registry)
        try:
            comm = GrpcCommunication(
                "missions:own",
                "setups:own",
                "setup_versions:own",
                ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE),
                gateway_backend_config=net.client(backend.port),
            )
        finally:
            GrpcCommunication.set_m2m_call_registry(None)
        try:
            outputs = await net.drain(comm, callee)
        finally:
            await comm.close()

        assert outputs == [Frames.struct(A), Frames.struct(END)]


@pytest.mark.parity
class TestDefaultCommunication:
    async def test_local_mode_yields_nothing_and_never_calls_back(self) -> None:
        called: list[Any] = []

        async def callback(item: Any) -> None:  # ruff: ignore[unused-async]
            called.append(item)

        outputs = [
            out
            async for out in DefaultCommunication("missions:m", "setups:s", "setup_versions:v").call_module(
                "127.0.0.1", 1, {"root": {"protocol": "transform"}}, "setups:s", "missions:m", callback
            )
        ]

        assert (outputs, called) == ([], [])
