"""Three-party M2M rig for ``GrpcCommunication.call_module`` tests.

Everything the SDK owns is real: ``GrpcCommunication``, the caller's ``GatewayServicer`` (its ``Stream`` hands the
dial-back to ``M2MCallRegistry.handle_dial_back_receive``), the registry, its breakers and its sweeper, and the gRPC
transport between them. Only the two true outside parties are scripted:

- ``Backend``: the platform ``GatewayService`` that mints the child task (``AssociateTask``).
- ``ScriptedCallee``: the target module's gateway, a peer. It answers ``StartStream`` and dials back with the frames
  a test scripts, including the ones this SDK never emits (no ``stream.end``, RPC abort, silence, late dial).
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import grpc
import grpc.aio
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_messages_pb2, gateway_service_pb2_grpc
from google.protobuf import struct_pb2
from typing_extensions import Self

from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.server.channel import get_server_channel_settings
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.communication.grpc_communication import GrpcCommunication

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable, Iterator

    import pytest

    from digitalkin.grpc_servers.m2m_call_registry import M2MCallRegistry


class Step(enum.Enum):
    """Scripted peer behaviour that is not a frame."""

    HANG = "hang"  # keep the dial-back open and silent
    ABORT = "abort"  # cancel the dial-back RPC from the peer side
    REDIAL = "redial"  # half-close this dial-back, then open a new one with ``stream.resume`` for the rest


class Frames:
    """Builders of the Structs a peer puts on the wire."""

    @staticmethod
    def struct(data: dict[str, Any]) -> struct_pb2.Struct:
        message = struct_pb2.Struct()
        message.update(data)
        return message

    @staticmethod
    def sentinel(protocol: str, **fields: Any) -> dict[str, Any]:
        return {"root": {"protocol": protocol, **fields}}

    @staticmethod
    def domain(value: Any, protocol: str = "transform") -> dict[str, Any]:
        return {"root": {"protocol": protocol, "value": value}}

    @staticmethod
    def protocol_of(frame: struct_pb2.Struct) -> str:
        root = frame.fields.get("root")
        holder = root.struct_value if root is not None else frame
        value = holder.fields.get("protocol")
        return value.string_value if value is not None else ""


class Backend(gateway_service_pb2_grpc.GatewayServiceServicer):
    """Platform backend: mints ``child-N`` per ``(parent, x-idempotency-key)`` and records what it was sent.

    Like horizon-back #463, a retried key names the sub-task it first minted, and the parent lists each
    sub-task once (``array::add``). A call without a key mints a fresh sub-task, as before #463.

    Attributes:
        failures: Statuses of the first attempts, raised before anything is minted.
        lost: Statuses of the attempts after ``failures``, raised once the sub-task is minted (a lost answer).
        child: Forces the minted id, ``""`` included.
        echo: Forces the ``parent_task_id`` answered, ``""`` playing a backend that echoes nothing.
        sub_tasks: Parent task id to the sub-task ids it lists.
    """

    def __init__(
        self,
        *,
        failures: tuple[grpc.StatusCode, ...] = (),
        lost: tuple[grpc.StatusCode, ...] = (),
        child: str | None = None,
        echo: str | None = None,
        gate: asyncio.Event | None = None,
    ) -> None:
        self.failures = failures
        self.lost = lost
        self.child = child
        self.echo = echo
        self.gate = gate
        self.calls: list[tuple[str, dict[str, Any], float]] = []
        self.minted: dict[tuple[str, str], str] = {}
        self.sub_tasks: dict[str, list[str]] = {}
        self.port = 0

    async def AssociateTask(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        metadata = dict(context.invocation_metadata() or ())
        self.calls.append((request.parent_task_id, metadata, context.time_remaining()))
        attempt = len(self.calls)
        if self.gate is not None:
            await self.gate.wait()
        if attempt <= len(self.failures):
            await context.abort(self.failures[attempt - 1], "scripted backend failure")
        key = metadata.get("x-idempotency-key") or f"unkeyed-{attempt}"
        child = self.minted.setdefault((request.parent_task_id, key), f"child-{len(self.minted) + 1}")
        listed = self.sub_tasks.setdefault(request.parent_task_id, [])
        if child not in listed:
            listed.append(child)
        if attempt <= len(self.failures) + len(self.lost):
            await context.abort(self.lost[attempt - len(self.failures) - 1], "answer lost after the mint")
        return gateway_dto_pb2.AssociateTaskResponse(
            task_id=self.child if self.child is not None else child,
            parent_task_id=self.echo if self.echo is not None else request.parent_task_id,
        )


class ScriptedCallee(gateway_service_pb2_grpc.GatewayServiceServicer):
    """Target gateway (a peer): accepts ``StartStream`` and dials back with a scripted frame sequence.

    A script item is a dict (sent as the ``data`` Struct), a ready ``StreamRequest`` (sent as is), a float (pause in
    seconds) or a ``Step``. A script that ends without ``stream.end`` half-closes the dial-back: a mid-stream cut.
    ``dial_first`` completes the dial-back handshake before ``StartStream`` is answered, as a fast peer on a slow
    link does.
    """

    def __init__(
        self,
        script: list[Any] | Callable[[str], list[Any]],
        *,
        start: bool | grpc.StatusCode = True,
        start_gate: asyncio.Event | None = None,
        signal: bool | grpc.StatusCode | Step = True,
        dial_delay: float = 0.0,
        dial_first: bool = False,
    ) -> None:
        self.script = script
        self.start = start
        self.start_gate = start_gate
        self.signal = signal
        self.dial_delay = dial_delay
        self.dial_first = dial_first
        self.answered: dict[str, asyncio.Event] = {}
        self.starts: list[tuple[Any, list[tuple[str, Any]]]] = []
        self.signals: list[Any] = []
        self.replies: dict[str, list[Any]] = {}
        self.sent: dict[str, int] = {}
        self.hang = asyncio.Event()
        self.dials: list[asyncio.Task[None]] = []
        self.port = 0

    async def StartStream(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        metadata = list(context.invocation_metadata() or ())
        self.starts.append((request, metadata))
        if self.start_gate is not None:
            await self.start_gate.wait()
        if isinstance(self.start, grpc.StatusCode):
            await context.abort(self.start, "scripted StartStream failure")
        if not self.start:
            return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=request.task_id)
        # A peer reads the first ``x-client-address`` it is given: the worst case for a caller that sends two.
        address = next(value for key, value in metadata if key == "x-client-address")
        self.answered[request.task_id] = asyncio.Event()
        self.dials.append(asyncio.create_task(self._dial_back(address, request.task_id)))
        if self.dial_first:
            await self.answered[request.task_id].wait()
        return gateway_dto_pb2.StartStreamResponse(accepted=True, task_id=request.task_id)

    async def SendSignal(self, request: Any, context: grpc.aio.ServicerContext) -> Any:
        self.signals.append(request)
        if self.signal is Step.HANG:
            await self.hang.wait()
        if isinstance(self.signal, grpc.StatusCode):
            await context.abort(self.signal, "scripted SendSignal failure")
        return gateway_dto_pb2.SendSignalResponse(success=True, task_id=request.cancel.task_id)

    async def _frames(
        self, task_id: str, abort: asyncio.Event, handshake: str, steps: list[tuple[int, Any]]
    ) -> AsyncIterator[Any]:
        yield gateway_messages_pb2.StreamRequest(task_id=task_id, data=Frames.struct(Frames.sentinel(handshake)))
        for seq, step in steps:
            if isinstance(step, float):
                await asyncio.sleep(step)
            elif step is Step.HANG:
                await self.hang.wait()
            elif step is Step.ABORT:
                abort.set()
                await asyncio.Event().wait()
            elif isinstance(step, gateway_messages_pb2.StreamRequest):
                yield step
                self.sent[task_id] = self.sent.get(task_id, 0) + 1
            else:
                yield gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=seq, data=Frames.struct(step))
                self.sent[task_id] = self.sent.get(task_id, 0) + 1

    async def _dial_back(self, address: str, task_id: str) -> None:
        await asyncio.sleep(self.dial_delay)
        script = self.script(task_id) if callable(self.script) else self.script
        segments: list[list[tuple[int, Any]]] = [[]]
        for seq, step in enumerate(script, start=1):
            if step is Step.REDIAL:
                segments.append([])
            else:
                segments[-1].append((seq, step))
        try:
            async with grpc.aio.insecure_channel(address) as channel:
                stub = gateway_service_pb2_grpc.GatewayServiceStub(channel)
                for index, steps in enumerate(segments):
                    abort = asyncio.Event()
                    handshake = "stream.init" if index == 0 else "stream.resume"
                    call = stub.Stream(self._frames(task_id, abort, handshake, steps))
                    killer = asyncio.create_task(self._cancel_on(abort, call))
                    try:
                        async for reply in call:
                            self.replies.setdefault(task_id, []).append(reply)
                            self.answered[task_id].set()
                    except grpc.aio.AioRpcError:
                        pass
                    except asyncio.CancelledError:
                        if not abort.is_set():  # the test released this peer: stop, do not re-dial
                            raise
                    finally:
                        killer.cancel()
        finally:
            self.answered[task_id].set()

    @staticmethod
    async def _cancel_on(abort: asyncio.Event, call: Any) -> None:
        await abort.wait()
        call.cancel()

    async def settled(self) -> None:
        """Wait until every dial-back this target opened is over."""
        await asyncio.gather(*self.dials, return_exceptions=True)

    async def release(self) -> None:
        self.hang.set()
        if self.start_gate is not None:
            self.start_gate.set()
        for dial in self.dials:
            dial.cancel()
        await asyncio.gather(*self.dials, return_exceptions=True)


class M2MNet:
    """Caller side of the rig: a real ``GatewayServicer`` on a real port, advertised through the real settings."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, env: dict[str, str] | None = None) -> None:
        self._monkeypatch = monkeypatch
        self._env = env or {}
        self._servers: list[grpc.aio.Server] = []
        self._comms: list[GrpcCommunication] = []
        self._callees: list[ScriptedCallee] = []
        self.gateway: GatewayServicer
        self.port = 0

    async def __aenter__(self) -> Self:
        """Start the caller gateway and advertise its real port."""
        for key, value in self._env.items():
            self._monkeypatch.setenv(key, value)
        get_gateway_settings.cache_clear()
        CircuitBreaker.clear_all()
        redis = MagicMock()
        redis.verify = AsyncMock(return_value=True)
        redis.xadd = AsyncMock()
        redis.xlen = AsyncMock(return_value=0)
        self.gateway = GatewayServicer(
            redis_client=redis,
            client_config=self.client(1),
            module_runner=MagicMock(run=AsyncMock()),
        )
        self.port = await self.serve(self.gateway)
        self._monkeypatch.setenv("SERVER_CHANNEL_ADVERTISE_HOST", "127.0.0.1")
        self._monkeypatch.setenv("SERVER_CHANNEL_ADVERTISE_PORT", str(self.port))
        get_server_channel_settings.cache_clear()
        await self.gateway.start()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        """Release the scripted peers, close the clients, stop every server."""
        for callee in self._callees:
            await callee.release()
        for comm in self._comms:
            await comm.close()
        await self.gateway.stop()
        for server in self._servers:
            await server.stop(grace=0.1)
        CircuitBreaker.clear_all()

    @staticmethod
    def client(port: int) -> ClientConfig:
        return ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE)

    async def serve(self, servicer: gateway_service_pb2_grpc.GatewayServiceServicer) -> int:
        server = grpc.aio.server()
        gateway_service_pb2_grpc.add_GatewayServiceServicer_to_server(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        await server.start()
        self._servers.append(server)
        return port

    async def backend(self, **options: Any) -> Backend:
        backend = Backend(**options)
        backend.port = await self.serve(backend)
        return backend

    async def callee(self, script: list[Any] | Callable[[str], list[Any]], **options: Any) -> ScriptedCallee:
        callee = ScriptedCallee(script, **options)
        callee.port = await self.serve(callee)
        self._callees.append(callee)
        return callee

    def comm(self, backend: Backend | None) -> GrpcCommunication:
        comm = GrpcCommunication(
            mission_id="missions:own",
            setup_id="setups:own",
            setup_version_id="setup_versions:own",
            client_config=self.client(1),
            m2m_calls=self.gateway.m2m,
            gateway_backend_config=self.client(backend.port) if backend is not None else None,
        )
        self._comms.append(comm)
        return comm

    async def drain(
        self,
        comm: GrpcCommunication,
        callee: ScriptedCallee,
        sink: list[struct_pb2.Struct] | None = None,
        *,
        parent: str = "tasks:parent",
        input_data: Any = None,
        setup_id: str = "setups:target",
        mission_id: str = "missions:target",
        **options: Any,
    ) -> list[struct_pb2.Struct]:
        """Iterate one ``call_module`` to its end, appending every yielded Struct to ``sink``."""
        outputs = sink if sink is not None else []
        with self.parent(parent):
            async for out in comm.call_module(
                "127.0.0.1",
                callee.port,
                input_data if input_data is not None else {"root": {"protocol": "transform", "text": "hi"}},
                setup_id,
                mission_id,
                **options,
            ):
                outputs.append(out)
        return outputs

    @staticmethod
    @contextlib.contextmanager
    def parent(task_id: str = "tasks:parent") -> Iterator[None]:
        """Run as the module task ``task_id``: ``call_module`` mints its sub-task under it, as in production.

        A task created inside the block keeps the binding (``asyncio`` copies the context).
        """
        token = RequestContext.bind(task_id=task_id)
        try:
            yield
        finally:
            RequestContext.reset(token)

    @staticmethod
    async def until(condition: Callable[[], bool], timeout: float = 5.0) -> None:
        """Poll ``condition`` on the running loop; fail the test when it never holds."""

        async def poll() -> None:
            while not condition():  # ruff: ignore[async-busy-wait]
                await asyncio.sleep(0.01)

        await asyncio.wait_for(poll(), timeout)

    @property
    def registry(self) -> M2MCallRegistry:
        return self.gateway.m2m

    def free_slots(self) -> int:
        return self.registry._semaphore._value

    def breaker(self, callee: ScriptedCallee) -> CircuitBreaker:
        return self.registry.breaker_for(f"127.0.0.1:{callee.port}")

    def failures(self, callee: ScriptedCallee) -> int:
        return self.breaker(callee)._failure_count

    def is_clean(self) -> bool:
        """No registry entry left and every concurrency slot back."""
        return not self.registry.entries and self.free_slots() == get_gateway_settings().m2m.call_max_concurrent
