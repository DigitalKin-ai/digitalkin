"""Server-initiated dial-back: the fresh dial of ``GatewayServicer._dial_consumer``.

Contract: ``docs/gateway_protocol.md`` (Server-initiated dial-back, sentinel namespace).

- The gateway opens the BiDi with ``stream.init``; nothing else is pushed and the module is not
  started until the consumer's first reply that carries data (the query).
- Outputs are pushed as ``StreamRequest`` with ``from_seq`` as the per-frame counter, ``stream.start``
  first and exactly one ``stream.end`` last.
- A dial that fails before the query writes one fatal ``stream.error`` + EOS to the durable stream,
  releases the ``idem:{id}`` claim and is never re-dialed; a retry starts from a clean stream.

The consumer is a real in-process gRPC server; Redis is fakeredis behind the ``RedisClient`` surface.
The module runner is the only faked collaborator: it stands for the producer writing to Redis.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import socket
from typing import TYPE_CHECKING, Any, NoReturn
from unittest.mock import MagicMock

import grpc.aio
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_messages_pb2, gateway_service_pb2_grpc
from google.protobuf import struct_pb2
from grpc._cython.cygrpc import UsageError
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.stream_session import StreamSession
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.communication.grpc_communication import GrpcCommunication

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Callable, Generator, Iterable

try:
    import fakeredis.aioredis as fakeredis_aio
except ImportError:
    fakeredis_aio = None  # type: ignore[assignment]

SKIP_NO_FAKEREDIS = pytest.mark.skipif(fakeredis_aio is None, reason="fakeredis not installed")
pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_gateway, SKIP_NO_FAKEREDIS]


# ---------------------------------------------------------------------------
# Fake Redis adapter (matches the RedisClient interface used by the gateway)
# ---------------------------------------------------------------------------


class _FakeRedisClient:
    def __init__(self) -> None:
        self._client = fakeredis_aio.FakeRedis()

    async def xadd(self, name: str, fields: dict[str, str | bytes], *, maxlen: int | None = None) -> bytes:
        kwargs: dict[str, Any] = {}
        if maxlen is not None:
            kwargs["maxlen"] = maxlen
            kwargs["approximate"] = True
        return await self._client.xadd(name, fields, **kwargs)  # type: ignore[return-value]

    async def xread(self, streams: dict[str, str | bytes], *, count: int = 50, block: int = 0) -> list:
        return await self._client.xread(streams, count=count, block=block)  # type: ignore[return-value]

    async def xrevrange(self, name: str, max_id: str = "+", min_id: str = "-", count: int | None = None) -> list:
        return await self._client.xrevrange(name, max=max_id, min=min_id, count=count)  # type: ignore[return-value]

    async def xlen(self, name: str) -> int:
        return await self._client.xlen(name)  # type: ignore[return-value]

    async def exists(self, *names: str) -> int:
        return await self._client.exists(*names)  # type: ignore[return-value]

    async def delete(self, *names: str) -> int:
        return await self._client.delete(*names)  # type: ignore[return-value]

    async def expire(self, name: str, seconds: int) -> bool:
        return await self._client.expire(name, seconds)  # type: ignore[return-value]

    async def get(self, name: str) -> bytes | None:
        return await self._client.get(name)  # type: ignore[return-value]

    async def set(self, name: str, value: str | bytes, *, ex: int | None = None) -> bool:
        return await self._client.set(name, value, ex=ex)  # type: ignore[return-value]

    async def hset(self, name: str, mapping: dict[str, str]) -> int:
        return await self._client.hset(name, mapping=mapping)  # type: ignore[return-value]

    async def publish(self, channel: str, message: str | bytes) -> int:
        return await self._client.publish(channel, message)  # type: ignore[return-value]

    async def eval(self, script: str, keys: list[str], args: list[str]) -> int | str | bytes | None:
        return await self._client.eval(script, len(keys), *keys, *args)  # type: ignore[return-value]

    def pipeline(self) -> Any:
        return self._client.pipeline()

    def pubsub(self) -> Any:
        return self._client.pubsub()

    async def close(self) -> None:
        await self._client.aclose()


# ---------------------------------------------------------------------------
# Legacy consumer, kept for the other gateway test files that import it
# ---------------------------------------------------------------------------


class _FakeConsumerServicer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """Records the BiDi traffic and drives the consumer-side handshake."""

    def __init__(
        self,
        *,
        query_data: dict | None = None,
        extra_upstream: list[dict] | None = None,
        hang: bool = False,
        ignore_stream_end: bool = False,
        hold_open: bool = False,
    ) -> None:
        self.received: list[Any] = []
        self.query_data = query_data
        self.extra_upstream = extra_upstream or []
        self.hang = hang
        self.ignore_stream_end = ignore_stream_end
        self.hold_open = hold_open

    async def StartStream(self, request, context) -> Any:
        return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=request.task_id)

    async def SendSignal(self, request, context) -> Any:
        return gateway_dto_pb2.SendSignalResponse(success=False, task_id=request.cancel.task_id)

    async def Stream(self, request_iterator, context) -> Any:
        first = await anext(request_iterator)
        self.received.append(first)

        if self.hang:
            try:
                async for msg in request_iterator:
                    self.received.append(msg)
            except Exception:
                return
            return

        if self.query_data is not None:
            qstruct = struct_pb2.Struct()
            qstruct.update(self.query_data)
            yield gateway_messages_pb2.StreamResponse(seq=0, task_id=first.task_id, data=qstruct)

        for payload in self.extra_upstream:
            ustruct = struct_pb2.Struct()
            ustruct.update(payload)
            yield gateway_messages_pb2.StreamResponse(seq=0, task_id=first.task_id, data=ustruct)

        if self.hold_open:
            try:
                async for msg in request_iterator:
                    self.received.append(msg)
            except Exception:
                return
            await asyncio.sleep(3600)
            return

        try:
            async for msg in request_iterator:
                self.received.append(msg)
                root = msg.data.fields.get("root")
                if root is not None:
                    pf = root.struct_value.fields.get("protocol")
                    if pf is not None and pf.string_value == "stream.end" and not self.ignore_stream_end:
                        return
        except Exception:
            return


def _mock_context(metadata: dict[str, str] | None = None) -> MagicMock:
    ctx = MagicMock()
    ctx.invocation_metadata.return_value = list(metadata.items()) if metadata else []
    return ctx


def _start_request(
    task_id: str = "task_dial", setup_id: str = "setups:test", mission_id: str = "missions:test"
) -> gateway_dto_pb2.StartStreamRequest:
    return gateway_dto_pb2.StartStreamRequest(task_id=task_id, setup_id=setup_id, mission_id=mission_id)


# ---------------------------------------------------------------------------
# Shared dial-back harness (also imported by the resume / full-duplex / dial-back-branch files)
# ---------------------------------------------------------------------------


def _struct(data: dict[str, Any]) -> struct_pb2.Struct:
    out = struct_pb2.Struct()
    out.update(data)
    return out


def _chunk(i: int) -> struct_pb2.Struct:
    """Domain output ``i``: a float that is not a whole number and a nested list, so a lossy copy shows."""
    return _struct({"root": {"protocol": "chunk", "i": i, "ratio": i + 0.1, "path": [{"k": f"v{i}"}, None, True]}})


def _protocol_of(frame: Any) -> str:
    """``data.root.protocol`` of a StreamRequest / StreamResponse / Struct, ``""`` when there is none."""
    data = frame if isinstance(frame, struct_pb2.Struct) else frame.data
    root = data.fields.get("root")
    if root is None:
        return ""
    protocol = root.struct_value.fields.get("protocol")
    return protocol.string_value if protocol is not None else ""


def _ident(frame: Any) -> str:
    """Short identity of a frame: ``chunk:<i>`` for a domain output, else its protocol."""
    data = frame if isinstance(frame, struct_pb2.Struct) else frame.data
    protocol = _protocol_of(data)
    if protocol == "chunk":
        return f"chunk:{int(data.fields['root'].struct_value.fields['i'].number_value)}"
    return protocol


def _wire(frames: Iterable[Any]) -> list[tuple[int, str]]:
    """``(from_seq, identity)`` of each pushed StreamRequest."""
    return [(frame.from_seq, _ident(frame)) for frame in frames]


def _error_of(frame: Any) -> tuple[str, str, bool]:
    """``(code, message, fatal)`` of a ``stream.error`` frame."""
    data = frame if isinstance(frame, struct_pb2.Struct) else frame.data
    root = data.fields["root"].struct_value.fields
    return root["code"].string_value, root["message"].string_value, root["fatal"].bool_value


async def _until(predicate: Callable[[], bool], timeout: float = 8.0) -> None:
    """Wait for ``predicate``; fail instead of going on when it never holds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() > deadline:
            msg = "condition not reached within the timeout"
            raise AssertionError(msg)
        await asyncio.sleep(0.01)


def _settled(gateway: GatewayServicer, task_id: str) -> Callable[[], bool]:
    """Predicate: the dial-back of ``task_id`` is over, its session gone and its task reaped by the registry.

    The registry's done-callback of a finished dial runs one loop turn after the session is unregistered
    and reaps whatever session carries that id. fakeredis never suspends on a claim, so a ``StartStream``
    re-issued in that turn would lose its fresh session: wait for the callback, not only for the session.
    """
    name = f"dial_consumer_{task_id}"

    def _over() -> bool:
        return gateway._registry.get(task_id) is None and all(
            task.get_name() != name for task in gateway._registry._monitored_tasks
        )

    return _over


async def _stream_entries(redis: _FakeRedisClient, task_id: str) -> list[tuple[bytes, dict[bytes, bytes]]]:
    """Raw entries of the durable stream, to compare it byte for byte."""
    return await redis._client.xrange(f"task:{task_id}:stream")


async def _stream_structs(redis: _FakeRedisClient, task_id: str) -> list[struct_pb2.Struct | None]:
    """Decoded entries of the durable stream; ``None`` stands for the EOS marker."""
    out: list[struct_pb2.Struct | None] = []
    for _entry_id, fields in await _stream_entries(redis, task_id):
        if fields.get(b"eos") == b"true":
            out.append(None)
            continue
        parsed = struct_pb2.Struct()
        parsed.ParseFromString(fields[b"pb"])
        out.append(parsed)
    return out


async def _stream_idents(redis: _FakeRedisClient, task_id: str) -> list[str]:
    return ["eos" if entry is None else _ident(entry) for entry in await _stream_structs(redis, task_id)]


async def _stream_errors(redis: _FakeRedisClient, task_id: str) -> list[tuple[str, str, bool]]:
    return [
        _error_of(entry)
        for entry in await _stream_structs(redis, task_id)
        if entry is not None and _protocol_of(entry) == "stream.error"
    ]


async def _keys(redis: _FakeRedisClient) -> set[str]:
    return {key.decode() for key in await redis._client.keys("*")}


@contextlib.contextmanager
def _refusing_address() -> Generator[str, None, None]:
    """``127.0.0.1:<port>`` held bound but not listening while the block runs.

    Connections are refused, and no other process (tests run in parallel on this host) can start
    listening on the port in between, as it could on a port picked and released beforehand.

    Yields:
        The ``host:port`` to dial.
    """
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        yield f"127.0.0.1:{sock.getsockname()[1]}"


def _cached_channels(address: str) -> list[str]:
    """Cache keys of the channels to ``address`` still held in the process-wide channel cache."""
    return [key for key in GrpcClientWrapper._channel_cache if key.startswith(f"{address}:")]


@contextlib.asynccontextmanager
async def _serving(servicer: Any) -> AsyncGenerator[str, None]:
    """Serve ``servicer`` as a GatewayService on a real in-process gRPC server.

    Yields:
        The ``host:port`` to dial.
    """
    server = grpc.aio.server()
    gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        yield f"127.0.0.1:{port}"
    finally:
        await server.stop(grace=0.1)


class _ScriptedConsumer(gateway_service_pb2_grpc.GatewayServiceServicer):
    """Consumer-side GatewayService: the n-th BiDi runs the n-th script (the last one repeats).

    ``connections[n]`` holds every StreamRequest the gateway pushed on the n-th BiDi, in order.
    A script is an async generator ``(frames, context)`` yielding the StreamResponse replies.
    """

    def __init__(self, *scripts: Callable[[AsyncIterator[Any], Any], AsyncIterator[Any]]) -> None:
        self._scripts = scripts
        self.connections: list[list[Any]] = []

    async def Stream(self, request_iterator, context) -> Any:
        frames: list[Any] = []
        self.connections.append(frames)
        script = self._scripts[min(len(self.connections), len(self._scripts)) - 1]

        async def _recorded() -> AsyncIterator[Any]:
            async for msg in request_iterator:
                frames.append(msg)
                yield msg

        async for reply in script(_recorded(), context):
            yield reply

    @staticmethod
    def answering(
        *replies: gateway_messages_pb2.StreamResponse,
        die_after: int | None = None,
        hold_open: bool = False,
    ) -> Callable[[AsyncIterator[Any], Any], AsyncIterator[Any]]:
        """Read the handshake, send ``replies``, then read pushes until ``stream.end``.

        Args:
            replies: The replies, in order (a query, a resume cursor, follow-ups, field-less frames).
            die_after: Abort the RPC once this many pushed frames were read, before ``stream.end``.
            hold_open: Never close the response stream, even after the gateway half-closes.
        """

        async def _script(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            for reply in replies:
                yield reply
            seen = 0
            async for msg in frames:
                seen += 1
                if die_after is not None and seen >= die_after:
                    await context.abort(grpc.StatusCode.CANCELLED, "consumer died")
                if _protocol_of(msg) == "stream.end" and not hold_open:
                    return
            if hold_open:
                await asyncio.sleep(3600)

        return _script

    @staticmethod
    def closing(
        *replies: gateway_messages_pb2.StreamResponse,
    ) -> Callable[[AsyncIterator[Any], Any], AsyncIterator[Any]]:
        """Read the handshake, send ``replies``, then close the response stream at once."""

        async def _script(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            for reply in replies:
                yield reply

        return _script

    @staticmethod
    def aborting(code: grpc.StatusCode, details: str) -> Callable[[AsyncIterator[Any], Any], AsyncIterator[Any]]:
        """Read the handshake then fail the RPC without any reply."""

        async def _script(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            await context.abort(code, details)
            yield  # pragma: no cover

        return _script


class _Producer:
    """Stand-in for ``ModuleRunner``: records its calls and writes the module's outputs to Redis.

    ``phases`` is a list of ``(gate, seqs)``: once ``gate()`` holds, chunk ``i`` is written with stored
    ``seq=i`` for each ``i`` of ``seqs``. ``pace_s`` spaces the writes of a phase.
    """

    def __init__(
        self,
        redis: _FakeRedisClient,
        *phases: tuple[Callable[[], bool], Iterable[int]],
        eos: bool = True,
        pace_s: float = 0.0,
    ) -> None:
        self._redis = redis
        self._phases = phases
        self._eos = eos
        self._pace_s = pace_s
        self.calls: list[dict[str, Any]] = []
        self.on_fatal: Any = None
        self.done = False
        self.cancels: list[tuple[str, CancellationReason]] = []
        self.ended_streams: list[str] = []

    @staticmethod
    def now() -> bool:
        return True

    def cancel(self, task_id: str, reason: CancellationReason, *, stream_ended: bool = False) -> bool:
        """``ModuleRunner.cancel``: record the local cancel; True while the module had not finished."""
        self.cancels.append((task_id, reason))
        if stream_ended:
            self.ended_streams.append(task_id)
        return not self.done

    async def run(self, query: Any, *, task_id: str, setup_id: str, mission_id: str, on_fatal: Any) -> None:
        self.calls.append({"query": query, "task_id": task_id, "setup_id": setup_id, "mission_id": mission_id})
        self.on_fatal = on_fatal
        key = f"task:{task_id}:stream"
        for gate, seqs in self._phases:
            await _until(gate, timeout=20.0)
            for i in seqs:
                if self._pace_s:
                    await asyncio.sleep(self._pace_s)
                await self._redis.xadd(key, {"pb": _chunk(i).SerializeToString(), "seq": str(i)})
        if self._eos:
            await self._redis.xadd(key, {"eos": b"true"})
        self.done = True


@contextlib.asynccontextmanager
async def _dial_stack() -> AsyncGenerator[tuple[_FakeRedisClient, Callable[..., GatewayServicer]], None]:
    """Build gateways on one fakeredis client; every gateway is shut down on exit.

    Yields:
        The Redis client and the gateway factory ``(runner, with_client_config=True)``.
    """
    redis = _FakeRedisClient()
    built: list[GatewayServicer] = []

    def _build(runner: Any, *, with_client_config: bool = True) -> GatewayServicer:
        gateway = GatewayServicer(
            redis_client=redis,  # type: ignore[arg-type]
            client_config=ClientConfig(host="127.0.0.1", port=1, security=SecurityMode.INSECURE)
            if with_client_config
            else None,
            module_runner=runner,
        )
        built.append(gateway)
        return gateway

    try:
        yield redis, _build
    finally:
        for gateway in built:
            await gateway._registry.shutdown()
        await redis.close()


def _reply(data: struct_pb2.Struct | None = None, *, seq: int = 0, task_id: str = "") -> Any:
    """A consumer → gateway StreamResponse."""
    return gateway_messages_pb2.StreamResponse(seq=seq, task_id=task_id, data=data)


async def _start(gateway: GatewayServicer, task_id: str, address: str) -> Any:
    """Issue ``StartStream`` with distinct setup and mission ids, advertising ``address``."""
    return await gateway.StartStream(
        _start_request(task_id, f"setups:{task_id}", f"missions:{task_id}"),
        _mock_context({"x-client-address": address}),
    )


@pytest.fixture
async def stack() -> AsyncIterator[tuple[_FakeRedisClient, Callable[..., GatewayServicer]]]:
    async with _dial_stack() as built:
        yield built


@pytest.fixture
def fast_redial(monkeypatch: pytest.MonkeyPatch) -> None:
    """Short re-dial backoff, so "was not re-dialed" is observable within a test."""
    monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_BASE_S", "0.05")
    monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_BACKOFF_MAX_S", "0.1")


QUERY = {"root": {"protocol": "agui_stream", "user_prompt": "hello", "temperature": 0.7, "ids": [1, 2.5, "x"]}}


# ===========================================================================
# Fresh dial: handshake, gating, labels
# ===========================================================================


@pytest.mark.contract
@pytest.mark.grpc
class TestFreshDialHandshake:
    async def test_pushes_init_then_the_whole_stream_with_counter_labels(self, stack) -> None:
        """init@0, stream.start@1, each output once in order with its payload intact, stream.end last."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1, 2, 3]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            response = await _start(gateway, "t-fresh", address)
            await _until(_settled(gateway, "t-fresh"))

        assert (response.accepted, response.task_id) == (True, "t-fresh")
        assert len(consumer.connections) == 1
        frames = consumer.connections[0]
        assert _wire(frames) == [
            (0, "stream.init"),
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (4, "chunk:3"),
            (5, "stream.end"),
        ]
        assert {frame.task_id for frame in frames} == {"t-fresh"}
        assert [frame.data for frame in frames[2:5]] == [_chunk(1), _chunk(2), _chunk(3)]
        start = frames[1].data.fields["root"].struct_value.fields
        assert (start["task_id"].string_value, start["setup_id"].string_value, start["mission_id"].string_value) == (
            "t-fresh",
            "setups:t-fresh",
            "missions:t-fresh",
        )
        # The module ran: the claim is kept (at-most-once), only the session is gone.
        assert await redis.exists("idem:t-fresh") == 1
        # The dial gave its channel ref back: no connection to the consumer is kept open.
        assert _cached_channels(address) == []

    async def test_query_reaches_the_runner_once_by_value_with_the_task_ids(self, stack) -> None:
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-query", address)
            await _until(_settled(gateway, "t-query"))

        assert len(runner.calls) == 1
        call = runner.calls[0]
        assert call["query"] == _struct(QUERY)
        assert (call["task_id"], call["setup_id"], call["mission_id"]) == (
            "t-query",
            "setups:t-query",
            "missions:t-query",
        )

    async def test_nothing_is_pushed_and_the_module_waits_until_the_consumer_replies(self, stack) -> None:
        """``stream.start`` is already in Redis, yet the drain and the module wait for the query.

        A read stays pending on the request stream during the wait, so a frame pushed early is recorded.
        """
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]))
        gateway = build(runner)
        before_reply: dict[str, Any] = {}

        async def _slow(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            early = asyncio.ensure_future(anext(frames))
            await asyncio.sleep(0.4)
            before_reply["stream"] = await _stream_idents(redis, "t-gate")
            before_reply["runner_calls"] = len(runner.calls)
            before_reply["pushed"] = _wire(consumer.connections[0])
            yield _reply(_struct(QUERY))
            msg = await early
            while _protocol_of(msg) != "stream.end":
                msg = await anext(frames)

        consumer = _ScriptedConsumer(_slow)
        async with _serving(consumer) as address:
            await _start(gateway, "t-gate", address)
            await _until(_settled(gateway, "t-gate"))

        assert before_reply == {"stream": ["stream.start"], "runner_calls": 0, "pushed": [(0, "stream.init")]}
        assert _wire(consumer.connections[0])[1:] == [(1, "stream.start"), (2, "chunk:1"), (3, "stream.end")]

    async def test_field_less_reply_is_not_the_query(self, stack) -> None:
        """A peer frame with no data (only ``seq`` / ``task_id``) neither starts the module nor counts as a query."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            _ScriptedConsumer.answering(
                _reply(seq=7, task_id="t-empty"), _reply(struct_pb2.Struct()), _reply(_struct(QUERY))
            )
        )
        async with _serving(consumer) as address:
            await _start(gateway, "t-empty", address)
            await _until(_settled(gateway, "t-empty"))

        assert [call["query"] for call in runner.calls] == [_struct(QUERY)]
        assert _wire(consumer.connections[0]) == [
            (0, "stream.init"),
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "stream.end"),
        ]

    async def test_follow_up_replies_are_dropped_not_run_and_not_stored(self, stack) -> None:
        """Only the first reply is a query: a second query, a forged sentinel and a cursor leave no trace."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1, 2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            _ScriptedConsumer.answering(
                _reply(_struct(QUERY)),
                _reply(_struct({"root": {"protocol": "agui_stream", "user_prompt": "second turn"}})),
                _reply(_struct({"root": {"protocol": "stream.end"}})),
                _reply(_struct({"root": {"protocol": "stream.error", "code": "X", "message": "m", "fatal": True}})),
                _reply(seq=99),
            )
        )
        async with _serving(consumer) as address:
            await _start(gateway, "t-follow", address)
            await _until(_settled(gateway, "t-follow"))

        assert [call["query"] for call in runner.calls] == [_struct(QUERY)]
        assert await _stream_idents(redis, "t-follow") == ["stream.start", "chunk:1", "chunk:2", "eos"]
        assert _wire(consumer.connections[0])[1:] == [
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (4, "stream.end"),
        ]
        assert await _keys(redis) == {"task:t-follow:stream", "idem:t-follow"}

    async def test_every_key_left_by_a_dial_expires_with_its_own_configured_ttl(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The stream gets its TTL from the seed (this producer never re-arms it); the read leaves no key."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL", "431")
        redis, build = stack
        gateway = build(_Producer(redis, (_Producer.now, [1])))
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-ttl", address)
            await _until(_settled(gateway, "t-ttl"))

        assert await _keys(redis) == {"task:t-ttl:stream", "idem:t-ttl"}
        assert await redis._client.ttl("task:t-ttl:stream") in {430, 431}
        assert 0 < await redis._client.ttl("idem:t-ttl") <= 3600

    @pytest.mark.parametrize(
        "address",
        ["0.0.0.0:50051", "consumer-without-port", "10.0.0.5:0", "10.0.0.5:70000"],
        ids=["wildcard-bind-address", "no-port", "port-zero", "port-above-65535"],
    )
    async def test_start_stream_advertising_an_address_that_cannot_be_dialed_claims_nothing(
        self, stack, address: str
    ) -> None:
        """``validate_address`` refuses wildcard, malformed and out-of-range addresses before anything is claimed."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)

        response = await gateway.StartStream(_start_request("t-noaddr"), _mock_context({"x-client-address": address}))
        await asyncio.sleep(0.1)

        assert (response.accepted, response.task_id) == (False, "t-noaddr")
        assert gateway._registry.get("t-noaddr") is None
        assert await _keys(redis) == set()
        assert runner.calls == []
        assert [task.get_name() for task in gateway._registry._monitored_tasks] == []

    async def test_without_an_address_no_task_starts_and_a_stream_query_starts_none(self, stack) -> None:
        """The dial-back is the only start (``docs/gateway_protocol.md``, StartStream and "Replay and attach").

        StartStream without ``x-client-address`` is refused before anything is claimed, and a ``Stream`` whose
        first frame carries a query reads an unknown task: its ``data`` is never a module input.
        """
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]))
        gateway = build(runner)

        response = await gateway.StartStream(
            _start_request("t-pull", "setups:t-pull", "missions:t-pull"), _mock_context()
        )
        async with _serving(gateway) as address, grpc.aio.insecure_channel(address) as channel:
            stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)

            async def _requests() -> AsyncIterator[Any]:
                await asyncio.sleep(0)
                yield gateway_messages_pb2.StreamRequest(task_id="t-pull", from_seq=0, data=_struct(QUERY))

            responses = [reply async for reply in stub.Stream(_requests(), timeout=10)]
        await asyncio.sleep(0.1)

        assert (response.accepted, response.task_id) == (False, "t-pull")
        assert [(reply.seq, _ident(reply)) for reply in responses] == [(0, "stream.error"), (0, "stream.end")]
        assert _error_of(responses[0]) == ("NOT_FOUND", "task not found", True)
        assert runner.calls == []
        assert gateway._registry.get("t-pull") is None
        assert await _keys(redis) == set()


@pytest.mark.contract
class TestDialBackWireDirection:
    async def test_every_pushed_frame_is_a_stream_request_under_the_lifetime_deadline(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``StreamRequest`` and ``StreamResponse`` share field tags: only the Python type tells them apart."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S", "77")
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1, 2]))
        gateway = build(runner)
        pushed: list[Any] = []
        seen: dict[str, Any] = {"released": 0}

        class _RecordingStub:
            def Stream(self, outgoing, *, timeout) -> Any:
                seen["timeout"] = timeout

                async def _bidi() -> AsyncIterator[Any]:
                    pushed.append(await anext(outgoing))
                    yield _reply(_struct(QUERY))
                    pushed.extend([msg async for msg in outgoing])

                return _bidi()

        async def _release() -> None:
            await asyncio.sleep(0)
            seen["released"] += 1

        def _dial(self, address) -> Any:
            seen["address"] = address
            return _RecordingStub(), _release

        monkeypatch.setattr(GrpcCommunication, "dial_consumer_stream", _dial)

        await _start(gateway, "t-type", "10.1.2.3:50080")
        await _until(_settled(gateway, "t-type"))

        assert seen == {"released": 1, "timeout": 77.0, "address": "10.1.2.3:50080"}
        assert [type(msg) for msg in pushed] == [gateway_messages_pb2.StreamRequest] * 5
        assert _wire(pushed) == [
            (0, "stream.init"),
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (4, "stream.end"),
        ]


# ===========================================================================
# Failures before the query
# ===========================================================================


@pytest.mark.lifecycle
@pytest.mark.grpc
class TestDialFailureBeforeQuery:
    @pytest.mark.parametrize(
        ("script", "code", "message"),
        [
            pytest.param(
                _ScriptedConsumer.closing(),
                "DIAL_BACK_NO_QUERY",
                "consumer never replied (dial-back BiDi closed without reply)",
                id="closes-without-reply",
            ),
            pytest.param(
                _ScriptedConsumer.closing(_reply(seq=3), _reply(struct_pb2.Struct())),
                "DIAL_BACK_NO_QUERY",
                "consumer never replied (dial-back BiDi closed without reply)",
                id="only-field-less-replies",
            ),
            pytest.param(
                _ScriptedConsumer.aborting(grpc.StatusCode.PERMISSION_DENIED, "nope"),
                "DIAL_BACK_RPC_ERROR",
                "dial-back BiDi failed: [PERMISSION_DENIED]",
                id="rpc-status",
            ),
        ],
    )
    async def test_one_fatal_error_then_claim_released_and_no_redial(
        self, stack, fast_redial, script, code: str, message: str
    ) -> None:
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(script)
        async with _serving(consumer) as address:
            await _start(gateway, "t-fail", address)
            await _until(_settled(gateway, "t-fail"))
            await asyncio.sleep(0.4)

            assert len(consumer.connections) == 1
        assert await _stream_idents(redis, "t-fail") == ["stream.start", "stream.error", "eos"]
        assert await _stream_errors(redis, "t-fail") == [(code, message, True)]
        assert await redis.exists("idem:t-fail") == 0
        assert runner.calls == []

    async def test_unreachable_consumer_is_one_rpc_error(self, stack, fast_redial) -> None:
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)

        with _refusing_address() as address:
            await _start(gateway, "t-down", address)
            await _until(_settled(gateway, "t-down"))

        errors = await _stream_errors(redis, "t-down")
        assert [(code, fatal) for code, _message, fatal in errors] == [("DIAL_BACK_RPC_ERROR", True)]
        # The client reads the status: the peer's details name the consumer's host and port.
        assert errors[0][1] == "dial-back BiDi failed: [UNAVAILABLE]"
        assert await _stream_idents(redis, "t-down") == ["stream.start", "stream.error", "eos"]
        assert await redis.exists("idem:t-down") == 0
        assert runner.calls == []

    async def test_channel_closed_before_the_bidi_is_an_rpc_error_not_a_crash(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``stub.Stream`` raising ``cygrpc.UsageError`` ends the dial task normally, channel released."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        released: list[str] = []

        class _ClosedStub:
            def Stream(self, outgoing, *, timeout) -> NoReturn:
                msg = "Channel is closed."
                raise UsageError(msg)

        async def _release() -> None:
            await asyncio.sleep(0)
            released.append("released")

        def _dial(self, address) -> Any:
            self._channel = MagicMock(_closed=True)
            return _ClosedStub(), _release

        monkeypatch.setattr(GrpcCommunication, "dial_consumer_stream", _dial)

        await _start(gateway, "t-usage", "10.1.2.3:50080")
        dial_task = next(t for t in gateway._registry._monitored_tasks if t.get_name() == "dial_consumer_t-usage")
        await asyncio.wait_for(dial_task, timeout=5)

        assert dial_task.exception() is None
        assert released == ["released"]
        assert await _stream_errors(redis, "t-usage") == [
            ("DIAL_BACK_RPC_ERROR", "dial-back channel closed before BiDi could start", True)
        ]
        assert await _stream_idents(redis, "t-usage") == ["stream.start", "stream.error", "eos"]
        assert gateway._registry.get("t-usage") is None
        assert await redis.exists("idem:t-usage") == 0

    @pytest.mark.parametrize(
        "error",
        [ValueError("bad frame"), RuntimeError("loop is closed"), AssertionError("unexpected call state")],
        ids=["value-error", "runtime-error", "assertion-error"],
    )
    async def test_unexpected_error_inside_the_bidi_is_one_internal_error_not_a_crash(
        self, stack, monkeypatch: pytest.MonkeyPatch, error: Exception
    ) -> None:
        """Reported once as ``DIAL_BACK_INTERNAL`` (not also as "never replied"), without the exception text."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        released: list[str] = []

        class _BrokenStub:
            def Stream(self, outgoing, *, timeout) -> Any:
                async def _bidi() -> AsyncIterator[Any]:
                    await anext(outgoing)
                    raise error
                    yield  # pragma: no cover

                return _bidi()

        async def _release() -> None:
            await asyncio.sleep(0)
            released.append("released")

        def _dial(_self: GrpcCommunication, _address: str) -> Any:
            return _BrokenStub(), _release

        monkeypatch.setattr(GrpcCommunication, "dial_consumer_stream", _dial)

        await _start(gateway, "t-broken", "10.1.2.3:50080")
        dial_task = next(t for t in gateway._registry._monitored_tasks if t.get_name() == "dial_consumer_t-broken")
        await asyncio.wait_for(dial_task, timeout=5)

        assert dial_task.exception() is None
        assert released == ["released"]
        assert await _stream_errors(redis, "t-broken") == [
            ("DIAL_BACK_INTERNAL", "dial-back internal error (see gateway logs)", True)
        ]
        assert await _stream_idents(redis, "t-broken") == ["stream.start", "stream.error", "eos"]
        assert gateway._registry.get("t-broken") is None
        assert await redis.exists("idem:t-broken") == 0
        assert runner.calls == []

    async def test_consumer_that_never_replies_is_cut_at_the_lifetime_ceiling_which_the_error_names(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``DEADLINE_EXCEEDED`` alone does not say which deadline fired: the message names the setting."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S", "1")
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)

        async def _mute(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            async for _frame in frames:
                pass
            return
            yield  # pragma: no cover

        consumer = _ScriptedConsumer(_mute)
        async with _serving(consumer) as address:
            await _start(gateway, "t-mute", address)
            await _until(_settled(gateway, "t-mute"))
            await asyncio.sleep(0.3)

            assert len(consumer.connections) == 1
        assert _wire(consumer.connections[0]) == [(0, "stream.init")]
        errors = await _stream_errors(redis, "t-mute")
        assert [(code, fatal) for code, _message, fatal in errors] == [("DIAL_BACK_RPC_ERROR", True)]
        assert re.fullmatch(
            r"dial-back BiDi failed: \[DEADLINE_EXCEEDED\] dial-back BiDi hit the 1s safety ceiling "
            r"\(dial_back_max_lifetime_s\) after [01]\.\ds \(output_started=False\)",
            errors[0][1],
        ), errors[0][1]
        assert await _stream_idents(redis, "t-mute") == ["stream.start", "stream.error", "eos"]
        assert await redis.exists("idem:t-mute") == 0
        assert runner.calls == []

    async def test_consumer_silent_past_the_handshake_timeout_fails_as_no_query_and_releases_the_claim(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A consumer that holds the BiDi open and never answers ``stream.init`` is not waited for an hour."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_HANDSHAKE_TIMEOUT_S", "0.3")
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]))
        gateway = build(runner)

        async def _mute(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            async for _frame in frames:
                pass
            return
            yield  # pragma: no cover

        consumer = _ScriptedConsumer(_mute)
        async with _serving(consumer) as address:
            await _start(gateway, "t-silent", address)
            await _until(_settled(gateway, "t-silent"), timeout=5.0)
            await asyncio.sleep(0.3)

            assert len(consumer.connections) == 1
        assert _wire(consumer.connections[0]) == [(0, "stream.init")]
        assert await _stream_errors(redis, "t-silent") == [
            ("DIAL_BACK_NO_QUERY", "consumer sent no reply within 0.3s", True)
        ]
        assert await _stream_idents(redis, "t-silent") == ["stream.start", "stream.error", "eos"]
        assert await redis.exists("idem:t-silent") == 0
        assert gateway._registry.get("t-silent") is None
        assert runner.calls == []
        assert runner.cancels == [], "no module was started, so none is cancelled"

    @pytest.mark.parametrize(
        ("replies", "refusal"),
        [
            pytest.param(
                (
                    _struct({"root": {"protocol": "stream.error", "code": "NOT_FOUND", "message": "?", "fatal": True}}),
                    _struct({"root": {"protocol": "stream.end"}}),
                ),
                "stream.error",
                id="error-then-end",
            ),
            pytest.param((_struct({"root": {"protocol": "stream.end"}}),), "stream.end", id="end-alone"),
            pytest.param(
                (_struct({"root": {"protocol": "stream.cancelled", "reason": "x"}}),), "stream.cancelled", id="cancel"
            ),
        ],
    )
    async def test_sentinel_first_reply_is_a_refusal_and_runs_nothing(
        self, stack, fast_redial, replies: tuple[struct_pb2.Struct, ...], refusal: str
    ) -> None:
        """A ``stream.*`` frame is never the query: the module would get a sentinel as its input."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(*(_reply(data) for data in replies)))
        async with _serving(consumer) as address:
            await _start(gateway, "t-refused", address)
            await _until(_settled(gateway, "t-refused"))
            await asyncio.sleep(0.3)

            assert len(consumer.connections) == 1
        assert runner.calls == []
        assert await _stream_errors(redis, "t-refused") == [
            ("DIAL_BACK_NO_QUERY", f"consumer refused the dial ({refusal})", True)
        ]
        assert await _stream_idents(redis, "t-refused") == ["stream.start", "stream.error", "eos"]
        assert await redis.exists("idem:t-refused") == 0

    async def test_address_refused_by_the_dial_itself_fails_the_task_as_unreachable(self, stack) -> None:
        """Defence in depth behind ``StartStream``'s check: no stub, the real channel builder refuses it."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        await gateway._registry.register(StreamSession(task_id="t-badaddr"))
        await gateway._idempotency.claim("t-badaddr", "replica-1", "missions:t-badaddr")

        await gateway._dial_consumer(
            task_id="t-badaddr",
            mission_id="missions:t-badaddr",
            setup_id="setups:t-badaddr",
            address="consumer-without-port",
        )

        assert await _stream_errors(redis, "t-badaddr") == [
            ("DIAL_BACK_UNREACHABLE", "dial-back channel build failed: InvalidConsumerAddressError", True)
        ]
        assert await _stream_idents(redis, "t-badaddr") == ["stream.error", "eos"]
        assert gateway._registry.get("t-badaddr") is None
        assert await redis.exists("idem:t-badaddr") == 0
        assert runner.calls == []

    async def test_a_dial_back_that_ends_leaves_the_session_a_replayed_start_stream_registered(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The dial-back unregisters its own session only: a replay registered meanwhile for the task_id stays."""
        redis, build = stack
        gateway = build(_Producer(redis))
        replay = StreamSession(task_id="t-replay")
        await gateway._registry.register(StreamSession(task_id="t-replay"))
        emit = gateway._emit_fatal_to_redis

        async def _emit_then_replay(*args: Any, **kwargs: Any) -> None:
            await emit(*args, **kwargs)
            await gateway._registry.unregister("t-replay")
            await gateway._registry.register(replay)

        monkeypatch.setattr(gateway, "_emit_fatal_to_redis", _emit_then_replay)

        await gateway._dial_consumer(
            task_id="t-replay", mission_id="missions:t-replay", setup_id="setups:t-replay", address="no-port"
        )

        assert gateway._registry.get("t-replay") is replay
        assert replay._stop_event.is_set() is False

    async def test_channel_that_cannot_be_built_fails_the_task_as_unreachable(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An ``OSError`` while building the channel (unreadable certificate) names its type, not the path."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)

        def _dial(self, address) -> NoReturn:
            raise FileNotFoundError(2, "No such file or directory", "/certs/ca.pem")

        monkeypatch.setattr(GrpcCommunication, "dial_consumer_stream", _dial)

        await _start(gateway, "t-nochan", "10.1.2.3:50080")
        await _until(_settled(gateway, "t-nochan"))

        assert await _stream_errors(redis, "t-nochan") == [
            ("DIAL_BACK_UNREACHABLE", "dial-back channel build failed: FileNotFoundError", True)
        ]
        assert await _stream_idents(redis, "t-nochan") == ["stream.start", "stream.error", "eos"]
        assert await redis.exists("idem:t-nochan") == 0
        assert runner.calls == []

    async def test_gateway_without_client_config_fails_the_task_in_band(self, stack) -> None:
        redis, build = stack
        gateway = build(_Producer(redis), with_client_config=False)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-nocfg", address)
            await _until(_settled(gateway, "t-nocfg"))

        assert consumer.connections == []
        assert await _stream_errors(redis, "t-nocfg") == [
            ("DIAL_BACK_INTERNAL", "gateway has no client_config to dial back with", True)
        ]
        assert await redis.exists("idem:t-nocfg") == 0

    async def test_gateway_without_module_runner_fails_the_task_after_the_query(self, stack) -> None:
        redis, build = stack
        gateway = build(None)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-norun", address)
            await _until(_settled(gateway, "t-norun"))

        assert await _stream_errors(redis, "t-norun") == [
            ("DIAL_BACK_INTERNAL", "gateway has no ModuleRunner configured", True)
        ]
        assert await _stream_idents(redis, "t-norun") == ["stream.start", "stream.error", "eos"]
        assert await redis.exists("idem:t-norun") == 0

    async def test_session_gone_before_the_dial_touches_neither_peer_nor_redis(self, stack) -> None:
        """The channel is built before the session check: it must be given back, not left cached."""
        redis, build = stack
        runner = _Producer(redis)
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await gateway._dial_consumer(
                task_id="t-ghost", mission_id="missions:ghost", setup_id="setups:ghost", address=address
            )
            await asyncio.sleep(0.2)

        assert consumer.connections == []
        assert runner.calls == []
        assert await _keys(redis) == set()
        assert _cached_channels(address) == []

    async def test_retry_after_a_failed_dial_starts_from_a_clean_stream(self, stack, fast_redial) -> None:
        """The released claim lets the same ``task_id`` start again, without the first attempt's error + EOS."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1, 2]))
        gateway = build(runner)
        at_second_handshake: dict[str, Any] = {}

        async def _answers_the_retry(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            at_second_handshake["keys"] = await _keys(redis)
            at_second_handshake["stream"] = await _stream_idents(redis, "t-retry")
            yield _reply(_struct(QUERY))
            async for msg in frames:
                if _protocol_of(msg) == "stream.end":
                    return

        consumer = _ScriptedConsumer(_ScriptedConsumer.closing(), _answers_the_retry)
        async with _serving(consumer) as address:
            first = await _start(gateway, "t-retry", address)
            await _until(_settled(gateway, "t-retry"))
            assert await _stream_idents(redis, "t-retry") == ["stream.start", "stream.error", "eos"]

            second = await _start(gateway, "t-retry", address)
            await _until(lambda: len(consumer.connections) == 2 and _settled(gateway, "t-retry")())

        assert (first.accepted, second.accepted) == (True, True)
        # A fresh claim drops the stream of the failed dial before anything is pushed.
        assert at_second_handshake == {"keys": {"task:t-retry:stream", "idem:t-retry"}, "stream": ["stream.start"]}
        assert _wire(consumer.connections[1]) == [
            (0, "stream.init"),
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (4, "stream.end"),
        ]
        assert len(runner.calls) == 1
        assert await redis.exists("idem:t-retry") == 1


@pytest.mark.lifecycle
@pytest.mark.grpc
class TestConsumerGoneMidStream:
    """The BiDi ends before ``stream.end``: a terminal refusal is not re-dialed and the module is cancelled."""

    @staticmethod
    def _refusing_after(frames_seen: int, code: grpc.StatusCode) -> Callable[[AsyncIterator[Any], Any], Any]:
        async def _script(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(_struct(QUERY))
            for _ in range(frames_seen):
                await anext(frames)
            await context.abort(code, "run already finalized for 10.0.0.7")

        return _script

    @pytest.mark.parametrize(
        "code",
        [grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.NOT_FOUND, grpc.StatusCode.INVALID_ARGUMENT],
        ids=lambda code: code.name,
    )
    async def test_terminal_status_is_not_re_dialed_and_the_module_is_cancelled(
        self, stack, fast_redial, code: grpc.StatusCode
    ) -> None:
        """The backend answers these when the run ended or is unknown to it: a re-dial is refused again."""
        redis, build = stack
        hold = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (hold.is_set, [2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(self._refusing_after(2, code))
        async with _serving(consumer) as address:
            await _start(gateway, "t-terminal", address)
            await _until(_settled(gateway, "t-terminal"))
            await asyncio.sleep(0.4)

            assert len(consumer.connections) == 1
        assert runner.cancels == [("t-terminal", CancellationReason.GRPC_SERVICE_ERROR)]
        assert runner.done is False, "the runner task itself is cancelled"
        # The module ran: its claim is kept (at-most-once); the stream is left to its TTL.
        assert await redis.exists("idem:t-terminal") == 1
        assert await _stream_idents(redis, "t-terminal") == ["stream.start", "chunk:1"]

    async def test_consumer_gone_for_the_whole_reconnect_window_gets_the_module_cancelled(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Every re-dial is refused until the window ends: the module would otherwise write for nobody."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "0.4")
        redis, build = stack
        hold = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (hold.is_set, [2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
            _ScriptedConsumer.aborting(grpc.StatusCode.UNAVAILABLE, "rebooting"),
        )
        with caplog.at_level("WARNING"):
            async with _serving(consumer) as address:
                await _start(gateway, "t-window", address)
                await _until(_settled(gateway, "t-window"))

        assert len(consumer.connections) >= 2
        assert runner.cancels == [("t-window", CancellationReason.GRPC_SERVICE_ERROR)]
        assert [r.getMessage() for r in caplog.records if r.getMessage().startswith("Consumer given up")] == [
            (
                "Consumer given up before the end of the stream (reconnect window of 0.4s elapsed): "
                "the running task is cancelled"
            )
        ]
        assert await redis.exists("idem:t-window") == 1

    @pytest.mark.parametrize("comes_back", [True, False])
    async def test_an_outage_warns_at_the_cut_not_at_each_failed_redial(
        self,
        stack,
        fast_redial,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        comes_back: bool,
    ) -> None:
        """One warning opens the outage, the failed re-dials stay at debug, one line closes it."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "10" if comes_back else "0.6")
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), (lambda: comes_back and len(consumer.connections) == 5, [2]))
        gateway = build(runner)
        rebooting = _ScriptedConsumer.aborting(grpc.StatusCode.UNAVAILABLE, "rebooting")
        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
            *[rebooting] * 3,
            _ScriptedConsumer.answering(_reply(seq=2)) if comes_back else rebooting,
        )
        with caplog.at_level("DEBUG", logger="digitalkin"):
            async with _serving(consumer) as address:
                await _start(gateway, "t-outage", address)
                await _until(_settled(gateway, "t-outage"))

        assert len(consumer.connections) >= 5
        told = [
            (record.levelname, record.getMessage())
            for record in caplog.records
            if record.levelname != "DEBUG" and not record.getMessage().startswith("Task accepted")
        ]
        cut = ("WARNING", f"Call to consumer {address} ended: [UNAVAILABLE] run already finalized for 10.0.0.7")
        closing = (
            ("INFO", f"Consumer {address} resumed after a cut: the stream goes on after seq 2")
            if comes_back
            else (
                "WARNING",
                "Consumer given up before the end of the stream (reconnect window of 0.6s elapsed): "
                "the running task is cancelled",
            )
        )
        assert told == [cut, closing]
        failed = [r for r in caplog.records if r.getMessage().endswith("ended: [UNAVAILABLE] rebooting")]
        assert len(failed) >= 3, "each failed re-dial is still told at debug"

    async def test_a_consumer_cut_again_after_it_resumed_warns_again(
        self, stack, fast_redial, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A cut after an answered resume opens another outage."""
        redis, build = stack
        runner = _Producer(
            redis,
            (_Producer.now, [1]),
            (lambda: len(consumer.connections) == 2, [2]),
            (lambda: len(consumer.connections) == 3, [3]),
        )

        async def _resumed_then_cut(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(seq=2)
            await anext(frames)
            await context.abort(grpc.StatusCode.UNAVAILABLE, "cut again")

        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
            _resumed_then_cut,
            _ScriptedConsumer.answering(_reply(seq=3)),
        )
        gateway = build(runner)
        with caplog.at_level("WARNING"):
            async with _serving(consumer) as address:
                await _start(gateway, "t-cut-twice", address)
                await _until(_settled(gateway, "t-cut-twice"))

        assert [r.getMessage() for r in caplog.records if r.getMessage().startswith("Call to consumer")] == [
            f"Call to consumer {address} ended: [UNAVAILABLE] run already finalized for 10.0.0.7",
            f"Call to consumer {address} ended: [UNAVAILABLE] cut again",
        ]

    @pytest.mark.parametrize("at_the_resume", [False, True])
    async def test_a_consumer_refusing_for_good_is_told_in_one_line(
        self, stack, fast_redial, caplog: pytest.LogCaptureFixture, at_the_resume: bool
    ) -> None:
        redis, build = stack
        hold = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (hold.is_set, [2]))
        gateway = build(runner)
        refusal = grpc.StatusCode.FAILED_PRECONDITION
        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE if at_the_resume else refusal),
            _ScriptedConsumer.aborting(refusal, "run already finalized for 10.0.0.7"),
        )
        with caplog.at_level("WARNING"):
            async with _serving(consumer) as address:
                await _start(gateway, "t-refusal", address)
                await _until(_settled(gateway, "t-refusal"))

        cut = f"Call to consumer {address} ended: [UNAVAILABLE] run already finalized for 10.0.0.7"
        assert [r.getMessage() for r in caplog.records if "onsumer" in r.getMessage()] == [
            *([cut] if at_the_resume else []),
            (
                f"Consumer {address} refused the task for good, it is not dialed again: "
                "[FAILED_PRECONDITION] run already finalized for 10.0.0.7"
            ),
            (
                "Consumer given up before the end of the stream (the last call ended for good): "
                "the running task is cancelled"
            ),
        ]

    @pytest.mark.parametrize("code", [grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.NOT_FOUND], ids=lambda c: c.name)
    async def test_a_first_dial_that_fails_is_told_once_as_an_error(
        self, stack, fast_redial, caplog: pytest.LogCaptureFixture, code: grpc.StatusCode
    ) -> None:
        """The line that names the consumer and its status is the only one: "Task failed" gives its code at debug."""
        redis, build = stack
        gateway = build(_Producer(redis))
        consumer = _ScriptedConsumer(_ScriptedConsumer.aborting(code, "no such run"))
        with caplog.at_level("DEBUG", logger="digitalkin"):
            async with _serving(consumer) as address:
                await _start(gateway, "t-first", address)
                await _until(_settled(gateway, "t-first"))

        assert await _stream_errors(redis, "t-first") == [
            ("DIAL_BACK_RPC_ERROR", f"dial-back BiDi failed: [{code.name}]", True)
        ]
        [record] = [r for r in caplog.records if r.levelname in {"WARNING", "ERROR"}]
        assert record.levelname == "ERROR"
        assert address in record.getMessage()
        assert record.getMessage().endswith(f"[{code.name}] no such run")

    async def test_a_transient_status_is_re_dialed_and_nothing_is_cancelled(self, stack, fast_redial) -> None:
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), (lambda: len(consumer.connections) == 2, [2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
            _ScriptedConsumer.answering(_reply(seq=2)),
        )
        async with _serving(consumer) as address:
            await _start(gateway, "t-transient", address)
            await _until(_settled(gateway, "t-transient"))

        assert len(consumer.connections) == 2
        assert _wire(consumer.connections[1]) == [(0, "stream.resume"), (3, "chunk:2"), (4, "stream.end")]
        assert runner.cancels == []

    @pytest.mark.parametrize(
        "code", [grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.NOT_FOUND], ids=lambda code: code.name
    )
    async def test_a_resume_the_worker_refuses_at_its_first_frame_is_not_re_dialed_and_the_module_is_cancelled(
        self, stack, fast_redial, code: grpc.StatusCode
    ) -> None:
        """The Horizon worker refuses in ``init()``, at a connection's first frame (run ended, no message for it)."""
        redis, build = stack
        hold = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (hold.is_set, [2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
            _ScriptedConsumer.aborting(code, "Run t-refused has already ended"),
        )
        async with _serving(consumer) as address:
            await _start(gateway, "t-refused", address)
            await _until(_settled(gateway, "t-refused"))
            await asyncio.sleep(0.3)

            assert len(consumer.connections) == 2
        assert _wire(consumer.connections[1]) == [(0, "stream.resume")]
        assert runner.cancels == [("t-refused", CancellationReason.GRPC_SERVICE_ERROR)]
        assert runner.ended_streams == []
        # A refused resume writes nothing: the module's own stream.cancelled + stream.end end the stream.
        assert await _stream_idents(redis, "t-refused") == ["stream.start", "chunk:1"]

    async def test_an_idle_resume_ends_the_workers_run_in_band_and_cancels_the_module(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The worker keeps a half-closed call open and shows the run as streaming: an idle resume must end it."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "0.5")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S", "0.2")
        redis, build = stack
        hold = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (hold.is_set, [2]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
            _ScriptedConsumer.answering(_reply(seq=2), hold_open=True),
        )
        async with _serving(consumer) as address:
            await _start(gateway, "t-idle-resume", address)
            await _until(_settled(gateway, "t-idle-resume"))

        assert [ident for _seq, ident in _wire(consumer.connections[1])] == [
            "stream.resume",
            "stream.error",
            "stream.end",
        ]
        assert _error_of(consumer.connections[1][1])[0] == "DIAL_BACK_IDLE_TIMEOUT"
        assert await _stream_idents(redis, "t-idle-resume") == ["stream.start", "chunk:1", "stream.error", "eos"]
        assert set(runner.cancels) == {("t-idle-resume", CancellationReason.GRPC_SERVICE_ERROR)}
        assert runner.ended_streams == ["t-idle-resume"]

    async def test_a_client_reading_through_stream_keeps_the_module_when_the_dial_back_gives_up(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """``Stream`` with ``from_seq`` is the documented recovery when the dial-back endpoint is gone."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S", "1")
        redis, build = stack
        hold = asyncio.Event()
        runner = _Producer(redis, (_Producer.now, [1]), (hold.is_set, [2, 3]))
        gateway = build(runner)
        consumer = _ScriptedConsumer(
            self._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
            _ScriptedConsumer.aborting(grpc.StatusCode.UNAVAILABLE, "dial-back endpoint still gone"),
        )

        async def _read_through_stream(gateway_address: str) -> list[Any]:
            async with grpc.aio.insecure_channel(gateway_address) as channel:

                async def _requests() -> AsyncIterator[Any]:
                    await asyncio.sleep(0)
                    yield gateway_messages_pb2.StreamRequest(task_id="t-attached", from_seq=2)

                stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)
                return [response async for response in stub.Stream(_requests(), timeout=15)]

        with caplog.at_level("WARNING"):
            async with _serving(consumer) as address, _serving(gateway) as gateway_address:
                await _start(gateway, "t-attached", address)
                session = gateway._registry.get("t-attached")
                assert session is not None
                await _until(lambda: len(consumer.connections) >= 1 and len(consumer.connections[0]) >= 3)
                reader = asyncio.create_task(_read_through_stream(gateway_address))
                await _until(lambda: session.readers == 1)
                await _until(_settled(gateway, "t-attached"))

                assert runner.cancels == []
                hold.set()
                received = await asyncio.wait_for(reader, timeout=5)

        assert [(response.seq, _ident(response)) for response in received] == [
            (3, "chunk:2"),
            (4, "chunk:3"),
            (5, "stream.end"),
        ]
        assert session.readers == 0
        assert runner.cancels == []
        assert [r.getMessage() for r in caplog.records if r.getMessage().startswith("Consumer given up")] == [
            (
                "Consumer given up before the end of the stream (reconnect window of 1s elapsed): "
                "the task goes on for 1 attached readers"
            )
        ]


# ===========================================================================
# Closing the BiDi
# ===========================================================================


@pytest.mark.lifecycle
@pytest.mark.regression
@pytest.mark.grpc
class TestDialBackClose:
    @pytest.mark.parametrize(
        ("fatal", "talks_after_end"),
        [(False, False), (True, False), (False, True)],
        ids=["after-stream-end", "after-fatal-error", "consumer-still-talking-after-the-end"],
    )
    async def test_consumer_holding_the_bidi_open_is_cut_after_the_close_grace(
        self, stack, monkeypatch: pytest.MonkeyPatch, fatal: bool, talks_after_end: bool
    ) -> None:
        """Teardown waits ``dial_back_close_grace_s`` after the last push, not ``dial_back_max_lifetime_s``.

        A reply that lands after ``stream.end`` re-arms the grace once; it must not park the read unbounded.
        """
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S", "0.5")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_MAX_LIFETIME_S", "20")
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=not fatal)
        gateway = build(runner)

        async def _never_closes(frames: AsyncIterator[Any], context: Any) -> AsyncIterator[Any]:
            await anext(frames)
            yield _reply(_struct(QUERY))
            async for msg in frames:
                if talks_after_end and _protocol_of(msg) == "stream.end":
                    yield _reply(_struct({"root": {"protocol": "agui_stream", "user_prompt": "one more thing"}}))
            await asyncio.sleep(3600)

        consumer = _ScriptedConsumer(_never_closes)
        loop = asyncio.get_running_loop()
        async with _serving(consumer) as address:
            await _start(gateway, "t-hold", address)
            if fatal:
                await _until(lambda: runner.on_fatal is not None)
                await runner.on_fatal(StreamErrorCode.SETUP_ACCESS_DENIED, "denied")
            await _until(
                lambda: (
                    bool(consumer.connections and consumer.connections[0])
                    and _ident(consumer.connections[0][-1]) == "stream.end"
                )
            )
            last_push = loop.time()
            await _until(_settled(gateway, "t-hold"))
            waited = loop.time() - last_push

        frames = consumer.connections[0]
        expected = ["stream.init", "stream.start", "chunk:1", *(["stream.error"] if fatal else []), "stream.end"]
        assert [ident for _seq, ident in _wire(frames)] == expected
        if fatal:
            # The module's own failure code and text reach the consumer, not a gateway code.
            assert _error_of(frames[3]) == ("SETUP_ACCESS_DENIED", "denied", True)
        assert 0.4 <= waited < 3.0
        assert len(runner.calls) == 1

    @pytest.mark.parametrize(
        "code", [StreamErrorCode.REDIS_UNAVAILABLE, StreamErrorCode.MODULE_RUNTIME_ERROR, StreamErrorCode.NOT_FOUND]
    )
    async def test_a_failure_of_the_runner_is_not_logged_again_by_the_gateway(
        self, stack, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, code: StreamErrorCode
    ) -> None:
        """The runner logged it with its details: the gateway only traces it."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S", "0.2")
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=False)
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        with caplog.at_level("DEBUG", logger="digitalkin"):
            async with _serving(consumer) as address:
                await _start(gateway, "t-told", address)
                await _until(lambda: runner.on_fatal is not None)
                await runner.on_fatal(code, "told by the runner")
                await _until(_settled(gateway, "t-told"))

        assert [(r.levelname, r.getMessage()) for r in caplog.records if "Task failed" in r.getMessage()] == [
            ("DEBUG", f"Task failed: [{code.value}]")
        ]
        assert [message for _, message, _ in await _stream_errors(redis, "t-told")] == ["told by the runner"]
        assert "told by the runner" not in caplog.text

    async def test_conforming_consumer_is_released_without_waiting_the_grace(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_CLOSE_GRACE_S", "10")
        redis, build = stack
        gateway = build(_Producer(redis, (_Producer.now, [1])))
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        loop = asyncio.get_running_loop()
        async with _serving(consumer) as address:
            started = loop.time()
            await _start(gateway, "t-clean", address)
            await _until(_settled(gateway, "t-clean"))
            elapsed = loop.time() - started

        assert elapsed < 3.0

    async def test_idle_timer_restarts_on_every_output(self, stack, monkeypatch: pytest.MonkeyPatch) -> None:
        """Outputs 0.3s apart for 1.5s outlive a 0.8s idle timeout: it is an idle bound, not a total one."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "0.8")
        redis, build = stack
        gateway = build(_Producer(redis, (_Producer.now, [1, 2, 3, 4, 5]), pace_s=0.3))
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-beat", address)
            await _until(_settled(gateway, "t-beat"))

        assert await _stream_errors(redis, "t-beat") == []
        assert _wire(consumer.connections[0])[1:] == [
            (1, "stream.start"),
            (2, "chunk:1"),
            (3, "chunk:2"),
            (4, "chunk:3"),
            (5, "chunk:4"),
            (6, "chunk:5"),
            (7, "stream.end"),
        ]

    async def test_silent_module_fails_the_durable_stream_with_idle_timeout(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "1")
        monkeypatch.setenv("DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL", "123")
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=False)
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-idle", address)
            await _until(_settled(gateway, "t-idle"))
            await asyncio.sleep(0.3)

            assert len(consumer.connections) == 1
        assert await _stream_errors(redis, "t-idle") == [
            ("DIAL_BACK_IDLE_TIMEOUT", "dial-back idle timeout: no module output in 1s", True)
        ]
        assert await _stream_idents(redis, "t-idle") == ["stream.start", "chunk:1", "stream.error", "eos"]
        # The module did run: the claim stays, so the task is not run twice.
        assert await redis.exists("idem:t-idle") == 1
        assert len(runner.calls) == 1
        # It runs for nobody now: cancelled, its own end dropped (the stream already ends on the idle error).
        assert runner.cancels[0] == ("t-idle", CancellationReason.GRPC_SERVICE_ERROR)
        assert runner.ended_streams == ["t-idle"]
        # A fatal end is an end: stream and claim are cut to the post-EOS TTL (600s and 3600s before it).
        assert await redis._client.ttl("task:t-idle:stream") in {122, 123}
        assert await redis._client.ttl("idem:t-idle") in {122, 123}

    async def test_idle_timeout_reaches_the_consumer_as_error_then_end(
        self, stack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``stream.end`` is the last entry on every stream, no exceptions: the pushed BiDi included."""
        monkeypatch.setenv("DIGITALKIN_GATEWAY_DIAL_BACK_IDLE_TIMEOUT_S", "1")
        redis, build = stack
        gateway = build(_Producer(redis, (_Producer.now, [1]), eos=False))
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-idle-wire", address)
            await _until(_settled(gateway, "t-idle-wire"))
            await asyncio.sleep(0.2)

        frames = consumer.connections[0]
        assert [ident for _seq, ident in _wire(frames)] == [
            "stream.init",
            "stream.start",
            "chunk:1",
            "stream.error",
            "stream.end",
        ]
        assert _error_of(frames[3])[0] == "DIAL_BACK_IDLE_TIMEOUT"

    async def test_missing_module_runner_reaches_the_consumer_as_error_then_end(self, stack) -> None:
        _redis, build = stack
        gateway = build(None)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        async with _serving(consumer) as address:
            await _start(gateway, "t-norun-wire", address)
            await _until(_settled(gateway, "t-norun-wire"))
            await asyncio.sleep(0.3)

        assert _wire(consumer.connections[0]) == [
            (0, "stream.init"),
            (1, "stream.start"),
            (2, "stream.error"),
            (3, "stream.end"),
        ]


# ===========================================================================
# Redis outage while pushing
# ===========================================================================


@pytest.mark.chaos
@pytest.mark.grpc
class TestDialBackRedisOutage:
    async def test_redis_cut_mid_drain_ends_the_push_with_the_named_error_then_stream_end(
        self, stack, fast_redial, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Redis cannot take the error, so the consumer gets it in band, once, and is not re-dialed after the end."""
        redis, build = stack
        runner = _Producer(redis, (_Producer.now, [1]), eos=False)
        gateway = build(runner)
        consumer = _ScriptedConsumer(_ScriptedConsumer.answering(_reply(_struct(QUERY))))
        real_xread = redis.xread
        down = asyncio.Event()

        async def _xread(streams: dict[str, str | bytes], *, count: int = 50, block: int = 0) -> list:
            if down.is_set():
                msg = "Connection reset by peer"
                raise RedisConnectionError(msg)
            return await real_xread(streams, count=count, block=block)

        monkeypatch.setattr(redis, "xread", _xread)
        async with _serving(consumer) as address:
            await _start(gateway, "t-outage", address)
            await _until(lambda: bool(consumer.connections) and len(consumer.connections[0]) == 3)
            down.set()
            await _until(_settled(gateway, "t-outage"))
            await asyncio.sleep(0.3)

            assert len(consumer.connections) == 1
        frames = consumer.connections[0]
        assert _wire(frames) == [
            (0, "stream.init"),
            (1, "stream.start"),
            (2, "chunk:1"),
            (0, "stream.error"),
            (0, "stream.end"),
        ]
        assert _error_of(frames[3]) == (
            "REDIS_UNAVAILABLE",
            "redis unavailable during stream read: ConnectionError",
            True,
        )
        assert {frame.task_id for frame in frames} == {"t-outage"}
        assert await _stream_idents(redis, "t-outage") == ["stream.start", "chunk:1"]
        assert await redis.exists("idem:t-outage") == 1
        assert len(runner.calls) == 1
        # The consumer was told the run ended: nothing reads the module any more, so it is cancelled.
        assert runner.cancels == [("t-outage", CancellationReason.GRPC_SERVICE_ERROR)]
