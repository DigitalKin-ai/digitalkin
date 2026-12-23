"""A real ``grpc.aio`` server standing for a backend service (not a test module).

The SDK client under test dials it over a real channel, so every assertion reads what crossed
the wire: the serialized request, the deadline, the status code. A test scripts the next answers
of an RPC (a status, a delay, or a response the backend double would never build) to play a
refusing, slow or misbehaving peer; an unscripted call reaches the servicer registered on ``server``.
"""

from __future__ import annotations

import asyncio
import inspect
from typing import TYPE_CHECKING, Any

import grpc
import grpc.aio
from typing_extensions import Self

from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import ControlFlow, GrpcCompression, SecurityMode

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from google.protobuf.message import Message


class BackendPeer(grpc.aio.ServerInterceptor):
    """Records every unary call and answers the scripted ones itself."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Message]] = []
        self.deadlines: list[float | None] = []
        # The invocation metadata of each call, parallel to ``calls``.
        self.metadata: list[dict[str, str]] = []
        self.script: dict[str, list[Message | tuple[grpc.StatusCode, str] | float]] = {}
        self.port = 0
        self.server = grpc.aio.server(interceptors=[self])

    async def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Awaitable[grpc.RpcMethodHandler]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> grpc.RpcMethodHandler:
        handler = await continuation(handler_call_details)
        if handler is None or handler.unary_unary is None:
            return handler
        rpc = handler_call_details.method.rsplit("/", 1)[-1]
        servicer_method = handler.unary_unary

        async def behavior(request: Message, context: grpc.aio.ServicerContext) -> Any:
            self.calls.append((rpc, request))
            self.deadlines.append(context.time_remaining())
            self.metadata.append({pair.key: pair.value for pair in context.invocation_metadata() or ()})
            queued = self.script.get(rpc)
            if queued:
                outcome = queued.pop(0)
                if isinstance(outcome, tuple):
                    await context.abort(*outcome)
                if not isinstance(outcome, float):
                    return outcome
                await asyncio.sleep(outcome)
            answer = servicer_method(request, context)
            return await answer if inspect.isawaitable(answer) else answer

        return grpc.unary_unary_rpc_method_handler(
            behavior,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )

    def answer(self, rpc: str, *outcomes: Message | tuple[grpc.StatusCode, str] | float) -> None:
        """Queue the next answers of ``rpc``.

        A response message is sent as is, a ``(status, details)`` pair refuses the call, and a
        number of seconds delays it before the servicer answers.
        """
        self.script.setdefault(rpc, []).extend(outcomes)

    def sent(self, rpc: str) -> list[Message]:
        """The requests of ``rpc`` that reached the peer, in arrival order."""
        return [request for name, request in self.calls if name == rpc]

    @staticmethod
    def typed(value: Any) -> Any:
        """Pair every scalar with its type name, so ``1`` and ``1.0`` (and a tuple and a list) differ."""
        if isinstance(value, dict):
            return {key: BackendPeer.typed(item) for key, item in value.items()}
        if isinstance(value, list | tuple):
            return (type(value).__name__, [BackendPeer.typed(item) for item in value])
        return (type(value).__name__, value)

    def config(self) -> ClientConfig:
        return ClientConfig(
            host="127.0.0.1",
            port=self.port,
            mode=ControlFlow.ASYNC,
            security=SecurityMode.INSECURE,
            compression=GrpcCompression.NONE,
        )

    async def __aenter__(self) -> Self:
        """Bind a free local port and start serving."""
        self.port = self.server.add_insecure_port("127.0.0.1:0")
        await self.server.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Stop the server at once, cancelling what is in flight."""
        await self.server.stop(None)
