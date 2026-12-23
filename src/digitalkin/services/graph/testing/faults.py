"""Fault injection for the in-process ``GraphService``: outages, lost answers, cut streams, deadlines.

``GraphFaults`` is a server interceptor placed in front of ``GraphServicer`` (``GraphServicer.start(engine, faults)``).
It records every attempt that reaches the server and applies the scripted ``GraphFault`` of each call, with the
statuses and ``grpc-status-details-bin`` the real service sends. Time is a ``ManualClock``: a slow call moves it
instead of waiting, and the client under test reads the same clock.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Generator, Sequence
from typing import Any

import grpc
import grpc.aio
from google.protobuf.message import Message

from digitalkin.services.graph.errors import GraphTransportError
from digitalkin.services.graph.testing.servicer import GraphServicer


class ManualClock:
    """A monotonic clock moved by hand, a stand-in for ``time`` (``monotonic``) and ``asyncio`` (``sleep``).

    Attributes:
        now: The current time in seconds.
        sleeps: Every ``sleep`` requested, in order.
    """

    def __init__(self, now: float = 1000.0) -> None:
        """Start the clock.

        Args:
            now: The initial time in seconds.
        """
        self.now = now
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        """Read the clock.

        Returns:
            The current time in seconds.
        """
        return self.now

    async def sleep(self, seconds: float) -> None:
        """Move the clock instead of waiting, then yield to the event loop once.

        Args:
            seconds: The duration asked for.
        """
        self.sleeps.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


class GraphFault:
    """The failure of one call, applied by ``GraphFaults`` at its fault point.

    The fault point is the arrival of a unary call or an upload (once the upload is read), and the frame
    ``after_frames`` of a server stream. There the fault waits for ``gate``, then moves the clock by ``delay``
    (past the client's deadline the call ends ``DEADLINE_EXCEEDED``), then ends the call with ``code``: no status
    (``None``, the call goes on), ``OK`` (a stream ends there without its trailer) or that status, with
    ``google.rpc.ErrorInfo{reason, domain: "graph.digitalkin.ai"}`` in its details when ``reason`` is set.
    ``applied`` runs the servicer first (the write commits, its answer is lost); ``answer`` replaces the servicer.

    Attributes:
        code: The status ending the call, ``None`` for none.
        reason: ``ErrorInfo.reason`` of the status, e.g. ``SHARD_UNAVAILABLE``.
        message: The status details.
        extra: Details packed before the ``ErrorInfo``.
        applied: Run the servicer before the status.
        after_frames: Frames of a server stream relayed before the fault point.
        gate: Held at the fault point until set.
        delay: Seconds the call takes on the clock.
        answer: The response sent instead of the servicer's.
    """

    def __init__(
        self,
        code: grpc.StatusCode | None = None,
        reason: str = "",
        *,
        message: str = "injected fault",
        extra: Sequence[Message] = (),
        applied: bool = False,
        after_frames: int = 0,
        gate: asyncio.Event | None = None,
        delay: float = 0.0,
        answer: Message | None = None,
    ) -> None:
        """Describe the fault.

        Args:
            code: The status ending the call, ``None`` for none, ``OK`` to end a stream early.
            reason: ``ErrorInfo.reason`` of the status.
            message: The status details.
            extra: Details packed before the ``ErrorInfo``.
            applied: Run the servicer before the status (the answer is lost).
            after_frames: Frames of a server stream relayed before the fault point.
            gate: Held at the fault point until set.
            delay: Seconds the call takes on the clock.
            answer: The response sent instead of the servicer's (unary calls and uploads).
        """
        self.code = code
        self.reason = reason
        self.message = message
        self.extra = extra
        self.applied = applied
        self.after_frames = after_frames
        self.gate = gate
        self.delay = delay
        self.answer = answer

    @classmethod
    def unavailable(cls, reason: str = "") -> "GraphFault":
        """An outage before the call is applied.

        Args:
            reason: ``SHARD_UNAVAILABLE``, ``GRAPH_SUSPECT`` or none.

        Returns:
            The fault.
        """
        return cls(grpc.StatusCode.UNAVAILABLE, reason)

    @classmethod
    def lost(cls, code: grpc.StatusCode = grpc.StatusCode.UNAVAILABLE, reason: str = "") -> "GraphFault":
        """The call is applied, then its answer is lost.

        Args:
            code: The status the client gets instead of the answer.
            reason: ``ErrorInfo.reason`` of the status.

        Returns:
            The fault.
        """
        return cls(code, reason, applied=True)

    @classmethod
    def cut(
        cls, after_frames: int, code: grpc.StatusCode = grpc.StatusCode.UNAVAILABLE, reason: str = ""
    ) -> "GraphFault":
        """A server stream cut after some frames.

        Args:
            after_frames: Frames relayed first.
            code: The status ending the stream (``OK``: no trailer, no error).
            reason: ``ErrorInfo.reason`` of the status.

        Returns:
            The fault.
        """
        return cls(code, reason, after_frames=after_frames)

    @classmethod
    def hold(cls, gate: asyncio.Event, after_frames: int = 0) -> "GraphFault":
        """Hold the call until ``gate`` is set, then let it go on.

        Args:
            gate: The gate.
            after_frames: Frames of a server stream relayed first.

        Returns:
            The fault.
        """
        return cls(gate=gate, after_frames=after_frames)

    @classmethod
    def slow(cls, delay: float, *, applied: bool = False) -> "GraphFault":
        """A call that takes ``delay`` seconds on the clock.

        Args:
            delay: Seconds; at or past the client's deadline the call ends ``DEADLINE_EXCEEDED``.
            applied: The server applies the call before the deadline passes.

        Returns:
            The fault.
        """
        return cls(delay=delay, applied=applied)


class GraphAttempt:
    """One call as the server received it.

    Attributes:
        rpc: The RPC name, e.g. ``ApplyPatch``.
        request: A copy of the request (the ``ImportHeader`` of an upload, ``None`` before it).
        frames: Copies of the frames of an upload, in order.
        deadline: Seconds left before the client's deadline on arrival, ``None`` without one.
        fault: The fault applied to the call.
        response: The response the servicer produced for a unary call or an upload, even when it was lost.
        handled: The servicer produced its response (a result or an in-band refusal).
        cancelled: The client cancelled the call while the server held it.
    """

    def __init__(self, rpc: str, request: Message | None, deadline: float | None, fault: GraphFault | None) -> None:
        """Record an arrival.

        Args:
            rpc: The RPC name.
            request: A copy of the request.
            deadline: Seconds left before the client's deadline.
            fault: The fault of the call.
        """
        self.rpc = rpc
        self.request = request
        self.frames: list[Message] = []
        self.deadline = deadline
        self.fault = fault
        self.response: Message | None = None
        self.handled = False
        self.cancelled = False

    @property
    def key(self) -> str:
        """The ``idempotency_key`` of the request, ``""`` when it has none."""
        request = self.request
        if request is None or "idempotency_key" not in request.DESCRIPTOR.fields_by_name:
            return ""
        return request.idempotency_key  # type: ignore[attr-defined]  # checked on the descriptor


class GraphFaults(grpc.aio.ServerInterceptor):
    """Record every call and apply the scripted faults, outermost in the server's interceptor chain.

    Faults are queued per RPC (``add``, one per call, in order); ``always`` applies a fault to every later call
    of an RPC once its queue is empty.

    Attributes:
        clock: The clock a slow call moves.
        attempts: Every call received, in arrival order.
    """

    def __init__(self, clock: ManualClock | None = None) -> None:
        """Start with no fault.

        Args:
            clock: The clock shared with the client under test (a fresh one when omitted).
        """
        self.clock = clock or ManualClock()
        self.attempts: list[GraphAttempt] = []
        self._queued: dict[str, list[GraphFault]] = {}
        self._always: dict[str, GraphFault] = {}
        self._changed = asyncio.Event()

    def add(self, rpc: str, *faults: GraphFault) -> None:
        """Queue faults for the next calls of an RPC, one per call.

        Args:
            rpc: The RPC name.
            *faults: The faults, in call order.
        """
        self._queued.setdefault(rpc, []).extend(faults)

    def always(self, rpc: str, fault: GraphFault | None) -> None:
        """Apply a fault to every call of an RPC whose queue is empty (``None`` stops it).

        Args:
            rpc: The RPC name.
            fault: The fault.
        """
        if fault is None:
            self._always.pop(rpc, None)
        else:
            self._always[rpc] = fault

    def of(self, rpc: str) -> list[GraphAttempt]:
        """Return the calls of one RPC.

        Args:
            rpc: The RPC name.

        Returns:
            Its attempts, in arrival order.
        """
        return [a for a in self.attempts if a.rpc == rpc]

    async def until(self, predicate: Callable[[], bool]) -> None:
        """Wait until a condition on the recorded calls holds (checked at every arrival and cancellation).

        Args:
            predicate: The condition.
        """
        while not predicate():
            self._changed.clear()
            await self._changed.wait()

    def _arrive(self, rpc: str, request: Message | None, context: grpc.aio.ServicerContext) -> GraphAttempt:
        """Record a call and pick its fault.

        Args:
            rpc: The RPC name.
            request: The request, copied.
            context: The call context.

        Returns:
            The attempt.
        """
        queued = self._queued.get(rpc)
        fault = queued.pop(0) if queued else self._always.get(rpc)
        copy = None
        if request is not None:
            copy = type(request)()
            copy.CopyFrom(request)
        attempt = GraphAttempt(rpc, copy, context.time_remaining(), fault)
        self.attempts.append(attempt)
        self._changed.set()
        return attempt

    async def _strike(self, attempt: GraphAttempt, context: grpc.aio.ServicerContext) -> bool:
        """Apply the fault point of a call: gate, delay, status.

        Args:
            attempt: The call.
            context: The call context.

        Returns:
            True when the call goes on, False when a stream ends there with ``OK``.
        """
        fault = attempt.fault
        if fault is None:
            return True
        if fault.gate is not None:
            await fault.gate.wait()
        if fault.delay:
            self.clock.now += fault.delay
            if attempt.deadline is not None and fault.delay >= attempt.deadline:
                await context.abort(grpc.StatusCode.DEADLINE_EXCEEDED, "Deadline Exceeded")
        if fault.code is None:
            return True
        if fault.code == grpc.StatusCode.OK:
            return False
        error = GraphTransportError(fault.code.name, fault.message, reason=fault.reason)
        await GraphServicer.abort(context, error, extra=fault.extra, message=fault.message)
        return False

    @contextlib.contextmanager
    def _watch(self, attempt: GraphAttempt) -> Generator[None, None, None]:
        """Record that the client cancelled a call.

        Args:
            attempt: The call.

        Yields:
            Nothing: the body runs the call.

        Raises:
            asyncio.CancelledError: Re-raised once recorded.
        """
        try:
            yield
        except asyncio.CancelledError:
            attempt.cancelled = True
            self._changed.set()
            raise

    async def _respond(
        self, attempt: GraphAttempt, context: grpc.aio.ServicerContext, call: Callable[[], Awaitable[Any]]
    ) -> Any:
        """Answer a unary call or an upload through its fault.

        Args:
            attempt: The call.
            context: The call context.
            call: Runs the rest of the chain.

        Returns:
            The response.
        """
        fault = attempt.fault
        with self._watch(attempt):
            if fault is not None and fault.answer is not None:
                await self._strike(attempt, context)
                return fault.answer
            if fault is not None and fault.applied:
                attempt.response = await call()
                attempt.handled = True
            await self._strike(attempt, context)
            if attempt.response is None:
                attempt.response = await call()
                attempt.handled = True
            return attempt.response

    async def _stream(
        self,
        inner: Callable[[Any, grpc.aio.ServicerContext], AsyncGenerator[Any, None]],
        rpc: str,
        request: Message,
        context: grpc.aio.ServicerContext,
    ) -> AsyncGenerator[Any, None]:
        """Run a server stream through its fault.

        Args:
            inner: The rest of the chain.
            rpc: The RPC name.
            request: The request.
            context: The call context.

        Yields:
            The frames relayed; ``handled`` is set before the last one leaves, so a caller holding it sees it set.
        """
        attempt = self._arrive(rpc, request, context)
        fault = attempt.fault
        async with contextlib.aclosing(inner(request, context)) as frames:
            with self._watch(attempt):
                sent = 0
                while fault is not None and sent < fault.after_frames:
                    frame = await anext(frames, None)
                    if frame is None:
                        break
                    sent += 1
                    yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]
                if not await self._strike(attempt, context):
                    return
                frame = await anext(frames, None)
                while frame is not None:
                    following = await anext(frames, None)
                    attempt.handled = following is None
                    yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]
                    frame = following
                attempt.handled = True

    async def _upload(
        self,
        inner: Callable[[AsyncIterator[Any], grpc.aio.ServicerContext], Awaitable[Any]],
        rpc: str,
        request_iterator: AsyncIterator[Any],
        context: grpc.aio.ServicerContext,
    ) -> Any:
        """Read a whole upload, then answer it through its fault.

        The upload is read before any status: a status sent while the client still writes races in grpc core,
        which may report ``INTERNAL`` instead of the status sent.

        Args:
            inner: The rest of the chain.
            rpc: The RPC name.
            request_iterator: The client frames.
            context: The call context.

        Returns:
            The response.
        """
        attempt = self._arrive(rpc, None, context)
        async for frame in request_iterator:
            copy = type(frame)()
            copy.CopyFrom(frame)
            attempt.frames.append(copy)
            if attempt.request is None and frame.WhichOneof("frame") == "header":
                attempt.request = copy.header

        async def replay() -> AsyncIterator[Any]:  # ruff: ignore[unused-async]
            for frame in attempt.frames:
                yield frame

        return await self._respond(attempt, context, lambda: inner(replay(), context))

    async def intercept_service(
        self,
        continuation: Callable[[grpc.HandlerCallDetails], Awaitable[grpc.RpcMethodHandler | None]],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> grpc.RpcMethodHandler | None:
        """Wrap the handler of every ``GraphService`` call.

        Args:
            continuation: Resolves the next handler.
            handler_call_details: Inbound call details.

        Returns:
            The wrapped handler.
        """
        handler = await continuation(handler_call_details)
        if handler is None:
            return None
        rpc = handler_call_details.method.rsplit("/", 1)[-1]
        if handler.request_streaming:
            upload: Any = handler.stream_unary

            async def run_upload(frames: AsyncIterator[Any], context: grpc.aio.ServicerContext) -> Any:
                return await self._upload(upload, rpc, frames, context)

            return grpc.stream_unary_rpc_method_handler(
                run_upload,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )
        if handler.response_streaming:
            stream: Any = handler.unary_stream

            async def run_stream(request: Any, context: grpc.aio.ServicerContext) -> AsyncIterator[Any]:
                async with contextlib.aclosing(self._stream(stream, rpc, request, context)) as frames:
                    async for frame in frames:
                        yield frame  # ruff: ignore[yield-in-context-manager-in-async-generator]

            return grpc.unary_stream_rpc_method_handler(
                run_stream,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )
        unary: Any = handler.unary_unary

        async def run_unary(request: Any, context: grpc.aio.ServicerContext) -> Any:
            return await self._respond(self._arrive(rpc, request, context), context, lambda: unary(request, context))

        return grpc.unary_unary_rpc_method_handler(
            run_unary,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )
