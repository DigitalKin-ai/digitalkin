"""Shared harness of the gateway-stream test slice.

The gateway talks to Redis through the SDK's own ``RedisClient``; only the server behind it is faked
(``fakeredis``, Lua included), so key names, TTLs, pipelines and scripts are the real ones.
"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any

import fakeredis
import fakeredis.aioredis
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_messages_pb2
from google.protobuf import json_format, struct_pb2
from typing_extensions import Self

from digitalkin.core.task_manager.redis.redis_client import RedisClient
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer

if TYPE_CHECKING:
    from collections.abc import Iterable


class FakeServicerContext:
    """The part of ``grpc.aio.ServicerContext`` the gateway reads: the invocation metadata."""

    def __init__(self, metadata: Iterable[tuple[str, str | bytes]] = ()) -> None:
        self._metadata = tuple(metadata)

    def invocation_metadata(self) -> tuple[tuple[str, str | bytes], ...]:
        return self._metadata


class RequestStream:
    """A client request stream that, like a live gRPC call, stays open until the client half-closes.

    ``hold_open=True`` parks after the last message; ``close()`` half-closes it.
    """

    def __init__(self, messages: Iterable[Any], *, hold_open: bool = False) -> None:
        self._messages = list(messages)
        self._closed = asyncio.Event()
        if not hold_open:
            self._closed.set()
        self.consumed = 0

    def __aiter__(self) -> RequestStream:
        """Iterate the client's frames."""
        return self

    async def __anext__(self) -> Any:
        """Next frame; parks once they are all sent until the client half-closes."""
        if self.consumed < len(self._messages):
            self.consumed += 1
            return self._messages[self.consumed - 1]
        await self._closed.wait()
        raise StopAsyncIteration

    def close(self) -> None:
        self._closed.set()


class Raising:
    """An async callable that fails with ``error`` whatever it is called with: a dependency that is down."""

    def __init__(self, error: BaseException) -> None:
        self._error = error
        self.calls = 0

    async def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """Fail like the dependency would, after yielding to the loop once."""
        self.calls += 1
        await asyncio.sleep(0)
        raise self._error


class BrokenRequestStream:
    """A client request stream whose transport fails on the first read."""

    def __init__(self, error: BaseException) -> None:
        self._error = error

    def __aiter__(self) -> Self:
        """Iterate the client's frames."""
        return self

    async def __anext__(self) -> Any:
        """Fail like a reset connection."""
        await asyncio.sleep(0)
        raise self._error


class RecordedDial:
    """Stands in for ``GatewayServicer._dial_consumer``: records the dial-back StartStream schedules.

    Like the real dial-back it lives as long as the stream: it parks until cancelled, so the registry
    does not reap the session behind the test's back.
    """

    def __init__(self) -> None:
        self.calls: list[dict[str, str]] = []
        self.started = asyncio.Event()

    async def __call__(self, **kwargs: str) -> None:
        self.calls.append(kwargs)
        self.started.set()
        await asyncio.Event().wait()


class SignalTap:
    """Everything published on ``signal_ch:*`` while a block runs."""

    def __init__(self, redis: RedisClient) -> None:
        self._pubsub = redis.pubsub()

    async def __aenter__(self) -> Self:
        """Subscribe before the block runs."""
        await self._pubsub.psubscribe("signal_ch:*")
        await self._pubsub.get_message(timeout=0.2)
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Unsubscribe."""
        await self._pubsub.aclose()

    async def drain(self) -> list[tuple[str, dict[str, Any]]]:
        messages = []
        while (message := await self._pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)) is not None:
            messages.append((message["channel"].decode(), json.loads(message["data"])))
        return messages


class Harness:
    """Builders and decoders shared by the slice's tests."""

    @staticmethod
    def redis() -> RedisClient:
        """Real ``RedisClient`` whose two pools talk to one in-memory fake server.

        Returns:
            The client; close it with ``await client.close()``.
        """
        client = RedisClient("redis://gateway-stream-slice.invalid:6379/0")
        server = fakeredis.FakeServer()
        client._client = fakeredis.aioredis.FakeRedis(server=server)
        client._blocking_client = fakeredis.aioredis.FakeRedis(server=server)
        return client

    @staticmethod
    def gateway(redis: RedisClient, **kwargs: Any) -> tuple[GatewayServicer, RecordedDial]:
        """Gateway over ``redis`` whose dial-back is recorded instead of run.

        Returns:
            The servicer and the recorder of the scheduled dial-backs.
        """
        servicer = GatewayServicer(redis_client=redis, **kwargs)
        dial = RecordedDial()
        servicer._dial_consumer = dial  # type: ignore[method-assign]
        return servicer, dial

    @staticmethod
    def struct(data: dict[str, Any]) -> struct_pb2.Struct:
        out = struct_pb2.Struct()
        out.update(data)
        return out

    @staticmethod
    def start_request(
        task_id: str, *, setup_id: str = "setups:alpha", mission_id: str = "missions:owner"
    ) -> gateway_dto_pb2.StartStreamRequest:
        return gateway_dto_pb2.StartStreamRequest(task_id=task_id, setup_id=setup_id, mission_id=mission_id)

    @staticmethod
    def stream_request(
        task_id: str, from_seq: int = 0, data: dict[str, Any] | None = None
    ) -> gateway_messages_pb2.StreamRequest:
        return gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=from_seq, data=Harness.struct(data or {}))

    @staticmethod
    def cancel(task_id: str) -> gateway_dto_pb2.SendSignalRequest:
        return gateway_dto_pb2.SendSignalRequest(cancel=gateway_messages_pb2.CancelSignal(task_id=task_id))

    @staticmethod
    def wire(messages: Iterable[Any]) -> list[tuple[int, str, dict[str, Any]]]:
        """Decode stream frames (either direction) to ``(seq, task_id, data)``.

        Returns:
            One tuple per frame, in order.
        """
        return [
            (
                msg.seq if isinstance(msg, gateway_messages_pb2.StreamResponse) else msg.from_seq,
                msg.task_id,
                json_format.MessageToDict(msg.data),
            )
            for msg in messages
        ]

    @staticmethod
    def sentinels(messages: Iterable[Any]) -> list[tuple[int, dict[str, Any]]]:
        """Decode frames to ``(seq, root)``; a root-less frame decodes to its whole data.

        Returns:
            One tuple per frame, in order.
        """
        return [(seq, data.get("root", data)) for seq, _task, data in Harness.wire(messages)]

    @staticmethod
    async def write_output(redis: RedisClient, task_id: str, seq: int, data: dict[str, Any]) -> None:
        """Persist one frame the way a producer does: ``{pb, seq}`` on ``task:{id}:stream``."""
        await redis.xadd(f"task:{task_id}:stream", {"pb": Harness.struct(data).SerializeToString(), "seq": str(seq)})

    @staticmethod
    async def write_eos(redis: RedisClient, task_id: str) -> None:
        await redis.xadd(f"task:{task_id}:stream", {"eos": b"true"})

    @staticmethod
    async def entries(redis: RedisClient, task_id: str) -> list[dict[str, Any]]:
        """Read ``task:{id}:stream`` straight from the server.

        Returns:
            Per entry ``{"eos": True}`` or ``{"seq": <stored seq or None>, "data": <dict>}``.
        """
        decoded: list[dict[str, Any]] = []
        for _entry_id, fields in await redis._client.xrange(f"task:{task_id}:stream"):
            if fields.get(b"eos") == b"true":
                decoded.append({"eos": True})
                continue
            data = struct_pb2.Struct()
            data.ParseFromString(fields[b"pb"])
            seq = fields.get(b"seq")
            decoded.append({"seq": None if seq is None else seq.decode(), "data": json_format.MessageToDict(data)})
        return decoded

    @staticmethod
    async def keys(redis: RedisClient) -> set[str]:
        return {key.decode() for key in await redis._client.keys("*")}
