"""``GatewayServicer.Stream`` as the receiving end of a dial-back (module-to-module calls).

A remote gateway that this process called dials back and opens the BiDi with ``stream.init``, or with
``stream.resume`` when it re-dials after a cut.
Contract (``docs/gateway_protocol.md``, sentinel table and dial-back section; ``M2MCallRegistry``):

- The first frame decides: only a ``stream.init`` or ``stream.resume`` sentinel under ``root`` for an
  in-flight outbound ``task_id`` is a dial-back; the reply is the cached query, once, or on a resume the
  ``seq`` of the last frame received, without data.
- Every pushed frame that carries data is queued for ``call_module`` in arrival order, until
  ``stream.end`` or a ``stream.error`` with ``fatal=true``. "A frame without ``fatal`` is read as
  non-fatal": it does not end the call. The queue is always closed with ``None``: at once on the
  terminator, after ``DIGITALKIN_M2M_CALL_RESUME_GRACE_S`` on a cut that no re-dial resumed.
- An unknown ``task_id`` gets ``stream.error(fatal)`` + ``stream.end`` and touches no other call.
- The receive path records no circuit-breaker outcome ("recorded only in ``call_module``").

The remote gateway is a real gRPC client: every frame crosses protobuf serialization. It keeps its
request stream open like a gateway still draining, so the SDK has to end the RPC itself, and it never
writes after the frame that ends the call: such a write races the end of the RPC and fails the whole
call client-side. Frames that follow a terminator are fed without a transport instead (``_feed``),
which also shows how many frames the handler pulled.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

import grpc.aio
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_messages_pb2, gateway_service_pb2_grpc

from digitalkin.models.grpc_servers.m2m import _M2MCallEntry
from digitalkin.models.settings.gateway import get_gateway_settings
from tests.gateway.test_dial_consumer import (
    SKIP_NO_FAKEREDIS,
    _chunk,
    _dial_stack,
    _error_of,
    _ident,
    _keys,
    _Producer,
    _serving,
    _struct,
)

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from google.protobuf import struct_pb2

    from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
    from tests.gateway.test_dial_consumer import _FakeRedisClient

pytestmark = [pytest.mark.timeout(15), pytest.mark.comp_gateway, pytest.mark.grpc, SKIP_NO_FAKEREDIS]

# A query with a fraction, a null and a nested list, compared whole after the protobuf round-trip.
CACHED_QUERY = {"root": {"protocol": "ask", "q": "hello", "top_p": 0.35, "tags": ["a", None, 2]}}
INIT = {"root": {"protocol": "stream.init"}}
END = {"root": {"protocol": "stream.end"}}
FATAL = {"root": {"protocol": "stream.error", "code": "CODE_FROM_A_NEWER_PEER", "message": "boom", "fatal": True}}
DIAGNOSTIC = {"root": {"protocol": "stream.error", "code": "MODULE_RUNTIME_ERROR", "message": "retrying"}}
NOT_FATAL = {"root": {"protocol": "stream.error", "code": "MODULE_RUNTIME_ERROR", "message": "m", "fatal": False}}
ROOTLESS_END = {"protocol": "stream.end"}
RESUME = {"root": {"protocol": "stream.resume"}}


@pytest.fixture
async def stack() -> AsyncIterator[tuple[_FakeRedisClient, Callable[..., GatewayServicer]]]:
    async with _dial_stack() as built:
        yield built


def _register(gateway: GatewayServicer, task_id: str, *, maxsize: int = 0) -> asyncio.Queue[struct_pb2.Struct | None]:
    """Register an in-flight outbound call the way ``call_module`` does; returns its output queue."""
    queue: asyncio.Queue[struct_pb2.Struct | None] = asyncio.Queue(maxsize=maxsize)
    gateway._m2m.register(
        _M2MCallEntry(
            task_id=task_id,
            query=_struct({"root": {**CACHED_QUERY["root"], "for": task_id}}),
            output_queue=queue,
            expires_at=asyncio.get_running_loop().time() + 60,
            target_key=f"10.0.0.9:{len(gateway._m2m.entries) + 5000}",
        )
    )
    return queue


def _frame(task_id: str, index: int, payload: dict[str, Any] | None) -> Any:
    return gateway_messages_pb2.StreamRequest(
        task_id=task_id, from_seq=index, data=None if payload is None else _struct(payload)
    )


async def _dial_in(address: str, task_id: str, *payloads: dict[str, Any] | None, cut: bool = False) -> list[Any]:
    """Act as the remote gateway over gRPC: push one StreamRequest per payload (``None`` = no data).

    The request stream then stays open until the SDK ends the RPC (5s at most, else the call fails);
    ``cut=True`` half-closes it instead, as a remote gateway that went away mid-stream.
    """
    over = asyncio.Event()
    async with grpc.aio.insecure_channel(address) as channel:
        stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)

        async def _frames() -> AsyncIterator[Any]:
            await asyncio.sleep(0)
            for index, payload in enumerate(payloads):
                yield _frame(task_id, index, payload)
            if not cut:
                await over.wait()

        try:
            return [response async for response in stub.Stream(_frames(), timeout=5)]
        finally:
            over.set()


async def _feed(gateway: GatewayServicer, task_id: str, *payloads: dict[str, Any] | None) -> tuple[list[Any], int]:
    """Drive ``Stream`` without a transport, each frame through protobuf bytes.

    Returns:
        The replies and the number of frames the handler pulled from the request stream.
    """
    pulled = 0

    async def _frames() -> AsyncIterator[Any]:
        nonlocal pulled
        for index, payload in enumerate(payloads):
            await asyncio.sleep(0)
            pulled += 1
            yield gateway_messages_pb2.StreamRequest.FromString(_frame(task_id, index, payload).SerializeToString())

    replies = [
        gateway_messages_pb2.StreamResponse.FromString(reply.SerializeToString())
        async for reply in gateway.Stream(_frames(), None)  # type: ignore[arg-type]
    ]
    return replies, pulled


async def _closed(queue: asyncio.Queue[struct_pb2.Struct | None]) -> list[struct_pb2.Struct | None]:
    """Everything queued up to and including the ``None`` that ends the call (a cut: once the resume window is over)."""
    items: list[struct_pb2.Struct | None] = []
    while (item := await asyncio.wait_for(queue.get(), timeout=2)) is not None:
        items.append(item)
    return [*items, None]


def _drained(queue: asyncio.Queue[struct_pb2.Struct | None]) -> list[struct_pb2.Struct | None]:
    items: list[struct_pb2.Struct | None] = []
    while not queue.empty():
        items.append(queue.get_nowait())
    return items


def _chunk_dict(i: int) -> dict[str, Any]:
    return {"root": {"protocol": "chunk", "i": i, "ratio": i + 0.1, "path": [{"k": f"v{i}"}, None, True]}}


@pytest.mark.contract
class TestDialBackReceive:
    async def test_replies_once_with_the_query_of_that_task_and_queues_outputs_in_order(self, stack) -> None:
        redis, build = stack
        gateway = build(_Producer(redis))
        queue_a = _register(gateway, "t-a")
        queue_b = _register(gateway, "t-b")
        async with _serving(gateway) as address:
            responses = await _dial_in(address, "t-b", INIT, _chunk_dict(1), _chunk_dict(2), END)

        # Exactly one reply, and the RPC was ended by this side on ``stream.end`` (the remote never half-closed).
        assert responses == [
            gateway_messages_pb2.StreamResponse(
                seq=0, task_id="t-b", data=_struct({"root": {**CACHED_QUERY["root"], "for": "t-b"}})
            )
        ]
        assert _drained(queue_b) == [_chunk(1), _chunk(2), _struct(END), None]
        assert _drained(queue_a) == []
        # Outcome of the call is call_module's to record: the receive path creates no breaker at all.
        assert dict(gateway._m2m._breakers) == {}
        assert set(gateway._m2m.entries) == {"t-a", "t-b"}
        assert await _keys(redis) == set()

    @pytest.mark.parametrize(
        ("pushed", "cut", "queued"),
        [
            pytest.param([_chunk_dict(1), END], False, [_chunk_dict(1), END], id="stream-end-ends-the-call"),
            pytest.param([_chunk_dict(1), FATAL], False, [_chunk_dict(1), FATAL], id="fatal-error-ends-the-call"),
            pytest.param(
                [DIAGNOSTIC, _chunk_dict(1), NOT_FATAL, _chunk_dict(2), END],
                False,
                [DIAGNOSTIC, _chunk_dict(1), NOT_FATAL, _chunk_dict(2), END],
                id="error-without-fatal-does-not-end-it",
            ),
            pytest.param(
                [_chunk_dict(1), None, {}, _chunk_dict(2), END],
                False,
                [_chunk_dict(1), _chunk_dict(2), END],
                id="field-less-frames-are-skipped",
            ),
            pytest.param(
                [_chunk_dict(1), ROOTLESS_END, _chunk_dict(2), END],
                False,
                [_chunk_dict(1), ROOTLESS_END, _chunk_dict(2), END],
                id="sentinel-outside-root-is-a-domain-frame",
            ),
            pytest.param(
                [_chunk_dict(2), _chunk_dict(1), _chunk_dict(2)],
                True,
                [_chunk_dict(2), _chunk_dict(1), _chunk_dict(2)],
                id="cut-mid-stream-makes-up-no-stream-end",
            ),
            pytest.param([INIT, END], False, [INIT, END], id="second-init-is-forwarded-not-answered"),
            pytest.param([], True, [], id="cut-right-after-the-handshake"),
        ],
    )
    async def test_queue_holds_exactly_the_frames_up_to_the_terminator_then_none(
        self,
        stack,
        monkeypatch: pytest.MonkeyPatch,
        pushed: list[dict[str, Any] | None],
        cut: bool,
        queued: list[dict[str, Any]],
    ) -> None:
        """Unless the remote cuts the stream, it is this side that ends the RPC, on the terminator.

        A cut is not a clean end: no ``stream.end`` is made up for it (a fatal ``stream.error`` may mark it).
        """
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_RESUME_GRACE_S", "0.05")
        get_gateway_settings.cache_clear()
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "t-call")
        async with _serving(gateway) as address:
            responses = await _dial_in(address, "t-call", INIT, *pushed, cut=cut)

        assert len(responses) == 1
        items = await _closed(queue)
        assert items[-1] is None
        body = items[:-1]
        if cut and len(body) > len(queued) and _ident(body[-1]) == "stream.error":
            assert _error_of(body[-1])[2] is True
            body = body[:-1]
        assert body == [_struct(frame) for frame in queued]
        assert dict(gateway._m2m._breakers) == {}

    @pytest.mark.parametrize("terminator", [END, FATAL], ids=["stream-end", "fatal-error"])
    async def test_nothing_is_read_past_the_frame_that_ends_the_call(self, stack, terminator: dict[str, Any]) -> None:
        """Frames already in flight behind the terminator are neither queued nor pulled from the stream."""
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "t-call")

        replies, pulled = await _feed(gateway, "t-call", INIT, _chunk_dict(1), terminator, _chunk_dict(2), END, FATAL)

        assert [(reply.seq, reply.task_id, _ident(reply)) for reply in replies] == [(0, "t-call", "ask")]
        assert pulled == 3
        assert _drained(queue) == [_chunk(1), _struct(terminator), None]

    async def test_outputs_beyond_a_full_queue_are_logged_by_kind_and_size_and_do_not_break_the_bidi(
        self, stack, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A caller that drains nothing within its deadline: each overflow frame is dropped and logged, the RPC ends well.

        The overflow is held up to the caller's per-output deadline (``call_timeout_s``) before it is dropped.
        """
        monkeypatch.setenv("DIGITALKIN_M2M_CALL_TIMEOUT_S", "0.2")
        get_gateway_settings.cache_clear()
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "t-full", maxsize=2)
        async with _serving(gateway) as address:
            with caplog.at_level(logging.WARNING, logger="digitalkin"):
                responses = await _dial_in(address, "t-full", INIT, _chunk_dict(1), _chunk_dict(2), _chunk_dict(3), END)

        assert len(responses) == 1
        assert _drained(queue)[:2] == [_chunk(1), _chunk(2)]
        dropped = list(dict.fromkeys(r.getMessage() for r in caplog.records if r.getMessage().startswith("Output of ")))
        assert len(dropped) == 2
        # The output is conversation content: the log names its kind and size, never its values.
        assert all(line.endswith(" bytes") and "v3" not in line and "string_value" not in line for line in dropped)
        assert "EndOfStreamOutput" in dropped[1]


@pytest.mark.wire
class TestDialBackDispatch:
    @pytest.mark.parametrize("handshake", [INIT, RESUME], ids=["init", "resume"])
    async def test_unknown_task_is_refused_in_band_and_no_other_call_is_touched(
        self, stack, handshake: dict[str, Any]
    ) -> None:
        """A re-dial for a call this process no longer holds (ended, reaped, restarted) is refused like a dial."""
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "t-known")
        async with _serving(gateway) as address:
            responses = await _dial_in(address, "t-know", handshake)
        replies, pulled = await _feed(gateway, "t-know", handshake, _chunk_dict(1), END)

        assert [(r.seq, r.task_id, _ident(r)) for r in responses] == [
            (0, "t-know", "stream.error"),
            (0, "t-know", "stream.end"),
        ]
        assert _error_of(responses[0]) == ("DIAL_BACK_INTERNAL", "unknown outbound task_id", True)
        # Outputs pushed behind the refused handshake are not even read, let alone routed to the other call.
        assert (replies, pulled) == (responses, 1)
        assert _drained(queue) == []
        assert set(gateway._m2m.entries) == {"t-known"}

    @pytest.mark.parametrize(
        "first",
        [
            pytest.param({"protocol": "stream.init"}, id="init-outside-root"),
            pytest.param({"root": {"protocol": "stream.initx"}}, id="lookalike-protocol"),
            pytest.param({"protocol": "stream.resume"}, id="resume-outside-root"),
            pytest.param(_chunk_dict(1), id="domain-frame-first"),
            pytest.param(None, id="no-data"),
        ],
    )
    async def test_only_a_root_stream_init_as_first_frame_is_a_dial_back(
        self, stack, first: dict[str, Any] | None
    ) -> None:
        """Anything else is a replay or attach ``Stream``: here an unknown task, never the M2M call."""
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "t-m2m")
        async with _serving(gateway) as address:
            responses = await _dial_in(address, "t-m2m", first)
        replies, pulled = await _feed(gateway, "t-m2m", first, INIT, _chunk_dict(1), END)

        assert [_ident(r) for r in responses] == ["stream.error", "stream.end"]
        assert _error_of(responses[0]) == ("NOT_FOUND", "task not found", True)
        # A later ``stream.init`` does not turn the call into a dial-back: only the first frame decides.
        assert (replies, pulled) == (responses, 1)
        assert _drained(queue) == []

    async def test_invalid_task_id_is_refused_before_the_registry_is_consulted(self, stack) -> None:
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "bad id")
        async with _serving(gateway) as address:
            responses = await _dial_in(address, "bad id", INIT)
        replies, pulled = await _feed(gateway, "bad id", INIT, _chunk_dict(1), END)

        assert [(r.seq, r.task_id, _ident(r)) for r in responses] == [
            (0, "bad id", "stream.error"),
            (0, "bad id", "stream.end"),
        ]
        assert _error_of(responses[0]) == ("INVALID_ARGUMENT", "invalid task_id", True)
        assert (replies, pulled) == (responses, 1)
        assert _drained(queue) == []

    async def test_resume_handshake_of_an_in_flight_call_is_never_answered_with_the_query(self, stack) -> None:
        """The re-dialing gateway reads the first reply as a cursor: the query again would replay the call from 0.

        The remote half-closes right after the handshake, so the test holds whether this side ends the RPC
        or waits for outputs; nothing it answers is the query, and nothing is queued for the call.
        """
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "t-cut")
        async with _serving(gateway) as address:
            await _dial_in(address, "t-cut", INIT, _chunk_dict(1), _chunk_dict(2), cut=True)
            first_leg = _drained(queue)
            responses = await _dial_in(address, "t-cut", RESUME, cut=True)

        # The cut call waits for the re-dial: nothing ends it yet.
        assert first_leg == [_chunk(1), _chunk(2)]
        assert [_ident(r) for r in responses if _ident(r) == "ask"] == []
        assert [item for item in _drained(queue) if item is not None] == []

    async def test_resume_redial_of_an_in_flight_call_is_answered_with_a_cursor(self, stack) -> None:
        """``stream.resume``: "the consumer answers with its cursor in ``seq``" — this SDK is that consumer.

        The first leg delivered frames 1 and 2 (``from_seq``), so the cursor is 2 and the rest follows it.
        """
        redis, build = stack
        gateway = build(_Producer(redis))
        queue = _register(gateway, "t-cut")
        async with _serving(gateway) as address:
            await _dial_in(address, "t-cut", INIT, _chunk_dict(1), _chunk_dict(2), cut=True)
            first_leg = _drained(queue)
            responses = await _dial_in(address, "t-cut", RESUME, _chunk_dict(3), END)

        assert first_leg[:2] == [_chunk(1), _chunk(2)]
        assert [(r.seq, r.task_id, len(r.data.fields)) for r in responses] == [(2, "t-cut", 0)]
        assert _drained(queue) == [_chunk(3), _struct(END), None]
