"""GatewayService gRPC servicer: StartStream, Stream, SendSignal."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
from typing import TYPE_CHECKING, Any

import grpc
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_enums_pb2, gateway_messages_pb2
from grpc._cython.cygrpc import UsageError as _GrpcUsageError  # ruff: ignore[import-private-name]
from redis.exceptions import RedisError

from digitalkin.core.exceptions import RedisUnreachableError
from digitalkin.core.profiling.step_timer import StepTimer
from digitalkin.core.task_manager.redis.proto_streams import ProtoStreamReader
from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.m2m_call_registry import M2MCallRegistry
from digitalkin.grpc_servers.stream_registry import StreamRegistry
from digitalkin.grpc_servers.stream_session import StreamSession
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.validators import GatewayValidator
from digitalkin.logger import logger
from digitalkin.models.core.redis import ClaimResult
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.utility import (
    EndOfStreamOutput,
    StreamErrorOutput,
    StreamFrame,
    StreamInitHandshake,
    StreamResumeHandshake,
    StreamStartOutput,
    UtilityProtocol,
)
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.communication.exceptions import InvalidConsumerAddressError
from digitalkin.services.communication.grpc_communication import GrpcCommunication

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator, Callable

    from digitalkin.core.task_manager.module_runner import ModuleRunner
    from digitalkin.core.task_manager.redis.redis_client import RedisClient


class GatewayServicer:
    """Inter-module broker. All data flows through Redis Streams."""

    _registry: StreamRegistry
    _redis_client: RedisClient

    @staticmethod
    def _label_ceiling(tail: list) -> int | None:
        """Highest label a consumer can have seen, from the newest entries of a stream.

        A frame is labelled by its stored seq + 1 and a seq-less entry takes the next label, so the last stored
        seq, plus one label per seq-less entry after it, plus the closing ``stream.end``, bounds a real cursor.

        Args:
            tail: Newest-first ``(entry_id, fields)`` pairs read off the stream.

        Returns:
            The highest label, or None when the tail holds no entry with a seq to measure from.
        """
        seq_less = 0
        for _entry_id, fields in tail:
            if fields.get(b"eos") == b"true":
                continue
            if (raw := fields.get(b"seq")) is None:
                seq_less += 1
                continue
            try:
                return int(raw) + seq_less + 2
            except ValueError:
                continue
        return None

    @staticmethod
    def _sentinel(seq: int, task_id: str, sentinel: UtilityProtocol) -> Any:
        """Build a StreamResponse carrying a control sentinel.

        ``seq=0`` marks gateway-emitted control entries; Redis-replayed
        entries start at 1.

        Args:
            seq: Sequence number; 0 for gateway control entries.
            task_id: Task ID echoed on the wire.
            sentinel: The ``stream.*`` sentinel model.

        Returns:
            StreamResponse proto.
        """
        return gateway_messages_pb2.StreamResponse(seq=seq, task_id=task_id, data=sentinel.to_struct())

    async def _fatal_close(self, task_id: str, code: StreamErrorCode, message: str) -> AsyncGenerator:
        """Yield ``stream.error(fatal=true)`` then ``stream.end``.

        Args:
            task_id: Task ID.
            code: Stable error code.
            message: Human-readable detail.

        Yields:
            StreamResponse sentinels.
        """
        yield self._sentinel(0, task_id, StreamErrorOutput(code=code, message=message, fatal=True))
        yield self._sentinel(0, task_id, EndOfStreamOutput())

    def __init__(
        self,
        redis_client: RedisClient,
        cache_handler: Any = None,
        client_config: Any = None,
        module_runner: ModuleRunner | None = None,
    ) -> None:
        """Initialize the gateway servicer.

        Args:
            redis_client: Redis for stream persistence and signals.
            cache_handler: Async callback for cache invalidation signals.
            client_config: ClientConfig for outbound dial-back.
            module_runner: Orchestrator invoked once the consumer's first
                reply lands. Required in embedded mode.
        """
        self._registry = StreamRegistry()
        self._redis_client = redis_client
        self._idempotency = RedisIdempotency(redis_client)
        self._cache_handler = cache_handler
        self._client_config = client_config
        self._module_runner = module_runner
        self._m2m = M2MCallRegistry()

    @property
    def m2m(self) -> M2MCallRegistry:
        """M2M call registry shared with ``GrpcCommunication``."""
        return self._m2m

    def _spawn(self, coro: Any, *, name: str) -> asyncio.Task[Any]:
        """Schedule ``coro`` as a supervised fire-and-forget task.

        Args:
            coro: Coroutine to schedule.
            name: asyncio task name.

        Returns:
            The created task.
        """
        task = asyncio.create_task(coro, name=name)
        self._registry.monitor_task(task)
        return task

    async def start(self) -> None:
        """Start the M2M call-registry TTL sweeper and PSUBSCRIBE the signal listener.

        Pre-warms both Redis pools so the first XADD and first XREAD don't pay
        DNS+TCP+AUTH on cold connections.

        Raises:
            RedisUnreachableError: Redis ping failed; gateway cannot serve traffic.
        """
        if not await self._redis_client.verify():
            raise RedisUnreachableError(GatewayValidator.mask_redis_url(self._redis_client.url))
        await self._m2m.start()
        listener = SharedRedisListener.singleton_or_none()
        if listener is not None:
            try:
                await listener.start()
            except Exception:
                logger.warning("Signal listener not started: the first task starts it again", exc_info=True)

    async def stop(self) -> None:
        """Shut down registries and cancel the M2M sweeper. Does not close the borrowed RedisClient."""
        await self._m2m.stop()
        await self._registry.shutdown()

    async def AssociateTask(self, request: Any, context: grpc.aio.ServicerContext) -> Any:  # ruff: ignore[unused-method-argument, no-self-use]
        """Not served by the SDK — the backend mints sub-tasks.

        Present only so the generated ``add_GatewayServiceServicer_to_server`` finds all
        four RPCs; nothing dials the module for it. Callers use the backend endpoint.
        """
        await context.abort(grpc.StatusCode.UNIMPLEMENTED, "AssociateTask is served by the backend")

    async def StartStream(  # ruff: ignore[complex-structure, too-many-return-statements, too-many-locals, too-many-statements]
        self,
        request: Any,
        context: grpc.aio.ServicerContext,
    ) -> Any:
        """Register a task session and schedule the dial-back.

        Args:
            request: StartStreamRequest proto.
            context: gRPC service context.

        Returns:
            StartStreamResponse(accepted, task_id).
        """
        timer = StepTimer()
        task_id = request.task_id
        log_extra = {
            "task_id": task_id,
            "setup_id": request.setup_id,
            "mission_id": request.mission_id,
        }
        # Bind IDs for this handler's logs + any outbound gRPC (task-local context).
        RequestContext.bind(task_id=task_id, setup_id=request.setup_id, mission_id=request.mission_id)

        err = (
            GatewayValidator.validate_id(task_id, "task_id")
            or GatewayValidator.validate_id(request.setup_id, "setup_id")
            or GatewayValidator.validate_id(request.mission_id, "mission_id")
        )
        timer.mark("validate_ids")
        if err is not None:
            logger.warning("Task refused: %s", err, extra=log_extra)
            return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=task_id)

        md = dict(context.invocation_metadata() or [])
        raw_address = md.get("x-client-address", "")
        if isinstance(raw_address, bytes):
            raw_address = raw_address.decode("utf-8", errors="replace")
        client_address = raw_address.strip()
        addr_err = GatewayValidator.validate_address(client_address, "x-client-address")
        timer.mark("validate_address")
        if addr_err is not None:
            logger.warning("Task refused: %s, received %r", addr_err, client_address, extra=log_extra)
            return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=task_id)

        if self._registry.get(task_id) is not None:
            logger.debug("Task refused: it is already open here", extra=log_extra)
            return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=task_id)
        timer.mark("dedup_check")

        # Durable at-most-once guard: survives session teardown and spans replicas.
        # Reconnection is server-driven (the live dial-back auto re-dials the same
        # consumer), so a re-issued StartStream for an already-claimed/running task is
        # REFUSED — one task_id maps to exactly one dial.
        try:
            claim = await self._idempotency.claim(task_id, SharedRedisListener.PROCESS_ID, request.mission_id)
        except RedisError as exc:
            # The response has no reason field: the log is the only place the cause is recorded.
            logger.error(
                "Task refused, its claim failed in Redis: %s: %s",
                type(exc).__name__,
                DebugValue.visible(exc),
                extra=log_extra,
            )
            return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=task_id)
        timer.mark("idempotency_claim")
        if claim is not ClaimResult.CLAIMED:
            logger.debug("Task refused: it was already started", extra=log_extra)
            return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=task_id)

        session = StreamSession(task_id=task_id)
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            accepted = await self._registry.register(session)
            timer.mark("registry_register")
            if not accepted:
                logger.warning(
                    "Task refused: too many streams, %d are open", self._registry.active_count, extra=log_extra
                )
                # Release the claim so this task can be retried once capacity frees up.
                await self._release_claim(task_id, log_extra)
                return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=task_id)

            # Seed stream.start so the consumer's first XREAD finds data immediately.
            start_info = StreamStartOutput(
                task_id=task_id, mission_id=request.mission_id, setup_id=request.setup_id
            ).to_struct()
            timer.mark("build_start_info")
            stream_key = f"task:{task_id}:stream"
            # A fresh claim owns the task: drop any stream left by a released failed dial so a
            # retry never replays its stream.error + eos, and arm a TTL before the first output.
            cancel_key = f"cancel:{task_id}"
            pipe = self._redis_client.pipeline()
            pipe.delete(stream_key)
            pipe.xadd(stream_key, {"pb": start_info.SerializeToString(), "seq": "0"})
            pipe.expire(stream_key, get_gateway_settings().stream.redis_stream_initial_ttl)
            pipe.get(cancel_key)
            try:
                _, _, _, tombstone = await pipe.execute()
            except RedisError as exc:
                logger.error(
                    "Task refused, its stream could not be created in Redis: %s",
                    ToolError.redact_exception(exc),
                    extra=log_extra,
                )
                # Claimed + registered but the stream couldn't be seeded: undo both so a retry re-runs.
                await self._release_claim(task_id, log_extra)
                await self._registry.unregister(task_id, session)
                return gateway_dto_pb2.StartStreamResponse(accepted=False, task_id=task_id)
            # A pre-start cancel binds the task unless another mission sent it (a mission-less one binds).
            if tombstone and tombstone.decode() != request.mission_id:
                # Compare-and-delete: a cancel the owner sends meanwhile overwrites the value and is kept.
                try:
                    await self._redis_client.eval(
                        "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0",
                        [cancel_key],
                        [tombstone.decode()],
                    )
                    logger.warning(
                        "Earlier cancel ignored: it came from mission %s, which does not own the task",
                        tombstone.decode(),
                        extra=log_extra,
                    )
                except RedisError as exc:
                    logger.warning(
                        "Earlier cancel from mission %s, which does not own the task, could not be removed: "
                        "it may stop the task: %s: %s",
                        tombstone.decode(),
                        type(exc).__name__,
                        DebugValue.visible(exc),
                        extra=log_extra,
                    )
            timer.mark("xadd_stream_start")
        except BaseException as exc:
            # The caller left (a cancel) or the seed failed unexpectedly before the dial-back took the task over:
            # nothing else frees the claim (held for the idem TTL) or the session (counted against max_streams).
            logger.log(
                logging.DEBUG if isinstance(exc, asyncio.CancelledError) else logging.WARNING,
                "Task start interrupted before the consumer was dialed: %s",
                DebugValue.visible(repr(exc)),
                extra=log_extra,
            )
            await self._release_claim(task_id, log_extra)
            await self._registry.unregister(task_id, session)
            raise

        self._spawn(
            self._dial_consumer(
                task_id=task_id,
                mission_id=request.mission_id,
                setup_id=request.setup_id,
                address=client_address,
            ),
            name=f"dial_consumer_{task_id}",
        )
        timer.mark("schedule_dial_consumer")
        timer.log("task acceptance", task_id)

        logger.info(
            "Task accepted: dialing consumer %s, %d streams open",
            client_address,
            self._registry.active_count,
            extra=log_extra,
        )
        return gateway_dto_pb2.StartStreamResponse(accepted=True, task_id=task_id)

    async def _release_claim(self, task_id: str, log_extra: dict[str, str]) -> None:
        """Release the claim of a task that never started, so that it can be started again. Never raises.

        Args:
            task_id: Task whose claim is released.
            log_extra: ``{task_id, setup_id, mission_id}`` for log correlation.
        """
        try:
            await self._idempotency.release(task_id)
        except RedisError:
            logger.exception(
                "Failed to release the claim of the task: it cannot be started again until the claim expires",
                extra=log_extra,
            )

    async def _emit_fatal_to_redis(
        self,
        task_id: str,
        code: StreamErrorCode,
        message: str,
        *,
        log_extra: dict[str, str],
        logged: bool = False,
    ) -> None:
        """Write ``stream.error(fatal=true)`` + EOS to the task's Redis stream.

        Converts dial-back and runner failures into the in-band protocol error
        consumers observe. The error takes the next seq after the stream's last
        entry, like an output; a stream that already ends on EOS is left as is.
        Never raises.

        Args:
            task_id: Task whose stream gets the error.
            code: Stable code from :class:`StreamErrorCode`.
            message: Human-readable detail.
            log_extra: ``{task_id, setup_id, mission_id}`` for log correlation.
            logged: The caller already logged the failure: only its code is logged here, at debug, as the message of
                a runner failure can quote the module.
        """
        error = StreamErrorOutput(code=code, message=message, fatal=True)
        detail = "" if logged else f" {message}"
        ttl = get_gateway_settings().stream.redis_stream_ttl
        try:
            # The runner writes the outputs with its own seq counter; this second writer (dial failures, dial-back
            # idle timeout, the runner's on_fatal) reads the last seq off the stream and appends in the same script,
            # so a concurrent output can neither take the same seq nor land between the error and its EOS.
            seq = await self._redis_client.eval(
                "local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)[1]\n"
                "local seq = 1\n"
                "if last then\n"
                "    local fields = last[2]\n"
                "    for i = 1, #fields, 2 do\n"
                "        if fields[i] == 'eos' then return 0 end\n"
                "        if fields[i] == 'seq' then seq = (tonumber(fields[i + 1]) or 0) + 1 end\n"
                "    end\n"
                "end\n"
                "redis.call('XADD', KEYS[1], '*', 'pb', ARGV[1], 'seq', seq)\n"
                "redis.call('XADD', KEYS[1], '*', 'eos', 'true')\n"
                "redis.call('EXPIRE', KEYS[1], ARGV[2])\n"
                "redis.call('EXPIRE', KEYS[2], ARGV[2])\n"
                "return seq",
                [f"task:{task_id}:stream", f"idem:{task_id}"],
                [error.to_struct().SerializeToString(), str(ttl)],  # type: ignore[list-item]
            )
        except RedisError as exc:
            # Redacted: raised while the runner handles a failure, it chains the module's own error.
            logger.error(
                "Task failed, and the error that ends its stream could not be written to Redis: [%s]%s",
                error.code.value,
                detail,
                exc_info=ToolError.redact_exception(exc),
                extra=log_extra,
            )
            return
        if not seq:
            logger.warning(
                "Error not sent, the stream already ended: [%s]%s", error.code.value, detail, extra=log_extra
            )
            return
        logger.log(
            logging.DEBUG if logged else logging.ERROR,
            "Task failed: [%s]%s",
            error.code.value,
            detail,
            extra=log_extra,
        )

    async def Stream(  # ruff: ignore[complex-structure, too-many-return-statements, too-many-branches, too-many-statements]
        self,
        request_iterator: AsyncIterator[Any],
        context: grpc.aio.ServicerContext,  # ruff: ignore[unused-method-argument]
    ) -> AsyncGenerator[Any, None]:
        """BiDi: replay or attach to a task's output, or receive the dial-back of an outbound M2M call.

        A first frame carrying ``stream.init`` or ``stream.resume`` is a remote gateway dialing back an outbound
        call. Any other first frame carries ``task_id`` and the resume cursor in ``from_seq``; its ``data`` is
        dropped, since only the dial-back starts a task. Errors flow as ``stream.error`` + ``stream.end``
        sentinels — never via ``context.abort``.

        Args:
            request_iterator: BiDi stream of StreamRequest from the client.
            context: gRPC service context.

        Yields:
            StreamResponse — sentinels and module output.
        """
        try:
            first_msg = await anext(request_iterator)
        except StopAsyncIteration:
            return

        task_id = first_msg.task_id
        from_seq = first_msg.from_seq

        if GatewayValidator.validate_id(task_id, "task_id") is not None:
            logger.warning("Stream read refused: invalid task id %r", task_id[:256])
            async for out in self._fatal_close(task_id, StreamErrorCode.INVALID_ARGUMENT, "invalid task_id"):
                yield out
            return

        # Dial-back-receive: remote gateway delivering outputs for an outbound call we initiated. Marked by
        # ``stream.init`` (first dial) or ``stream.resume`` (re-dial after a cut) + known task_id.
        handshake = StreamFrame.classify(first_msg.data)
        if isinstance(handshake, StreamInitHandshake | StreamResumeHandshake):
            if not self._m2m.has(task_id):
                logger.warning(
                    "Dial-back (%s) refused: no call to another module is open for this task",
                    handshake.protocol,
                    extra={"task_id": task_id},
                )
                async for out in self._fatal_close(
                    task_id,
                    StreamErrorCode.DIAL_BACK_INTERNAL,
                    "unknown outbound task_id",
                ):
                    yield out
                return
            async for out in self._m2m.handle_dial_back_receive(
                task_id, request_iterator, resume=isinstance(handshake, StreamResumeHandshake)
            ):
                yield out
            return

        session = self._registry.get(task_id)
        stream_key = f"task:{task_id}:stream"
        tail: list = []
        stream_len = 0
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            if from_seq > 0:
                # One round trip: the length for the late-client check, the tail to bound the cursor.
                pipe = self._redis_client.pipeline()
                pipe.xlen(stream_key)
                pipe.xrevrange(stream_key, "+", "-", count=3)
                stream_len, tail = await pipe.execute()
            elif session is None:
                stream_len = await self._redis_client.xlen(stream_key)
        except RedisError as exc:
            logger.error(
                "Stream read refused by a Redis error: %s",
                ToolError.redact_exception(exc),
                extra={"task_id": task_id},
            )
            async for out in self._fatal_close(task_id, StreamErrorCode.REDIS_UNAVAILABLE, "redis unavailable"):
                yield out
            return
        if (ceiling := self._label_ceiling(tail)) is not None and from_seq > ceiling:
            logger.warning(
                "Stream read refused: cursor %d is past the last seq %d",
                from_seq,
                ceiling,
                extra={"task_id": task_id},
            )
            async for out in self._fatal_close(task_id, StreamErrorCode.INVALID_ARGUMENT, "seq out of range"):
                yield out
            return

        # Late client: session finished but data still in Redis.
        if session is None:
            if stream_len > 0:
                async for resp in self._consume_guarded(task_id, from_seq):
                    yield resp
                return
            logger.warning(
                "Stream read refused: the task is unknown or its stream has expired", extra={"task_id": task_id}
            )
            async for out in self._fatal_close(task_id, StreamErrorCode.NOT_FOUND, "task not found"):
                yield out
            return

        if first_msg.data and len(first_msg.data.fields) > 0:
            logger.debug(
                "Data of the client's first message ignored: %s",
                DebugValue(first_msg.data),
                extra={"task_id": task_id},
            )

        upstream_task = self._spawn(
            self._read_peer_upstream(request_iterator, task_id, session),
            name=f"peer_upstream_{task_id}",
        )

        ended = False
        last: Any = None
        # While a client reads here, a dial-back that gives up leaves the module running for it.
        session.readers += 1
        try:
            async for last in self._consume_guarded(task_id, from_seq):
                yield last
            ended = True
        finally:
            session.readers -= 1
            if not upstream_task.done():
                upstream_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await upstream_task
            # Only the stream's own stream.end releases the session (it is labelled past the last entry; the end of
            # an idle or Redis error is a seq-0 control frame): a client leaving mid-stream, or an error on this
            # read, must not stop the dial-back pushing the same task (an attached reader and the dial-back coexist).
            if ended and last.seq:
                removed = await self._registry.unregister(task_id, session)
                if removed is not None:
                    await removed.teardown()
            elif not ended:
                logger.debug(
                    "Client left before the end of the stream: the task is not stopped", extra={"task_id": task_id}
                )

    @staticmethod
    async def _read_peer_upstream(
        request_iterator: AsyncIterator,
        task_id: str,
        session: StreamSession,
    ) -> None:
        """Drain follow-up upstream messages; nothing consumes them, so each is logged and dropped.

        Args:
            request_iterator: BiDi stream from the client.
            task_id: Task identifier.
            session: Stream session (stop-event check).
        """
        try:
            async for msg in request_iterator:
                if session._stop_event.is_set():  # ruff: ignore[private-member-access]
                    break
                if msg.data and len(msg.data.fields) > 0:
                    logger.debug(
                        "Follow-up message of the client ignored: %s",
                        DebugValue(msg.data),
                        extra={"task_id": task_id},
                    )
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Failed to read the client's messages", extra={"task_id": task_id})

    async def SendSignal(  # ruff: ignore[complex-structure, too-many-return-statements]
        self,
        request: Any,
        context: grpc.aio.ServicerContext,  # ruff: ignore[unused-method-argument]
    ) -> Any:
        """Forward a cancel via Redis pub/sub or dispatch a cache invalidation.

        A ``SETUP`` / ``TOOLS`` invalidation targets the caller's ``x-setup-id``.

        Args:
            request: SendSignalRequest proto.
            context: gRPC service context.

        Returns:
            SendSignalResponse proto.
        """
        timer = StepTimer()
        signal = request.WhichOneof("signal")
        task_id = request.cancel.task_id
        last_mark = "none"
        log_extra = {"task_id": task_id}

        try:  # ruff: ignore[too-many-statements-in-try-clause]
            if signal is None:
                logger.warning("Signal refused: the request names none", extra=log_extra)
                return gateway_dto_pb2.SendSignalResponse(success=False, task_id=task_id)

            if signal == "invalidate":
                scope = gateway_enums_pb2.CacheScope.Name(request.invalidate.scope)
                setup_id = RequestContext.current().get("setup_id", "")
                if self._cache_handler is not None:
                    await self._cache_handler(scope, setup_id)
                    timer.mark("cache_handler")
                    last_mark = "cache_handler"
                payload = json.dumps({
                    "action": f"invalidate_{scope.lower()}",
                    "setup_id": setup_id,
                    "published_at_ns": time.time_ns(),
                    # Tag origin so this process skips its own fan-out (no double invalidate).
                    "origin": SharedRedisListener.PROCESS_ID,
                })
                try:
                    await self._redis_client.publish("signal_ch:_global_", payload)
                    timer.mark("global_publish")
                    last_mark = "global_publish"
                except RedisError:
                    logger.warning(
                        "Failed to publish the invalidation of cache %s: only this process applied it",
                        scope,
                        exc_info=True,
                    )
                timer.log("cache invalidation")
                return gateway_dto_pb2.SendSignalResponse(success=True)

            if GatewayValidator.validate_id(task_id, "task_id") is not None:
                logger.warning(
                    "Signal %s refused at the id check, after %.2f ms: invalid task id %r",
                    signal,
                    timer.elapsed_now_ms(),
                    task_id[:256],
                    extra=log_extra,
                )
                return gateway_dto_pb2.SendSignalResponse(success=False, task_id=task_id)
            timer.mark("validate_task_id")
            last_mark = "validate_task_id"

            # The task may run on any replica, or not be registered yet: publish, and leave a
            # durable tombstone (the caller's mission) the ModuleRunner checks around registration.
            # A claimed task (``idem`` = ``{process}|{mission}``) only accepts its own mission's cancel;
            # a caller without ``x-mission-id`` is let through and logged.
            mission_id = RequestContext.current().get("mission_id", "")
            idem_exists, _receivers = await self._redis_client.eval(
                "local owner = redis.call('GET', KEYS[1])\n"
                "local sep = owner and string.find(owner, '|', 1, true)\n"
                "if sep and ARGV[1] ~= '' and string.sub(owner, sep + 1) ~= ARGV[1] then\n"
                "    return {-1, 0}\n"
                "end\n"
                "redis.call('SET', KEYS[2], ARGV[1], 'EX', tonumber(ARGV[2]))\n"
                "return {owner and 1 or 0, redis.call('PUBLISH', KEYS[3], ARGV[3])}",
                [f"idem:{task_id}", f"cancel:{task_id}", f"signal_ch:{task_id}"],
                [
                    mission_id,
                    str(get_gateway_settings().stream.redis_stream_initial_ttl),
                    json.dumps({"action": "cancel", "task_id": task_id, "published_at_ns": time.time_ns()}),
                ],
            )
            timer.mark("redis_publish")
            last_mark = "redis_publish"
            if idem_exists == -1:
                logger.warning(
                    "Signal %s refused at the owner check, after %.0f ms: mission %s does not own the task",
                    signal,
                    timer.elapsed_now_ms(),
                    mission_id,
                    extra=log_extra,
                )
                return gateway_dto_pb2.SendSignalResponse(success=False, task_id=task_id)
            if not mission_id:
                logger.warning(
                    "Signal %s accepted without an owner check: the request carries no mission id",
                    signal,
                    extra=log_extra,
                )
            if not idem_exists:
                logger.warning(
                    "Signal %s found no such task, after %.0f ms: it is kept and applies if the task starts",
                    signal,
                    timer.elapsed_now_ms(),
                    extra=log_extra,
                )
                return gateway_dto_pb2.SendSignalResponse(success=False, task_id=task_id)
            timer.log("signal delivery", task_id)
            return gateway_dto_pb2.SendSignalResponse(success=True, task_id=task_id)

        except RedisError as exc:
            # The response has no reason field: the log is the only place the cause is recorded.
            logger.error(
                "Failed to deliver signal %s after %.0f ms (last step done: %s): %s: %s",
                signal,
                timer.elapsed_now_ms(),
                last_mark,
                type(exc).__name__,
                DebugValue.visible(exc),
                extra=log_extra,
            )
            return gateway_dto_pb2.SendSignalResponse(success=False, task_id=task_id)
        except Exception:
            logger.exception(
                "Failed to deliver signal %s after %.0f ms (last step done: %s)",
                signal,
                timer.elapsed_now_ms(),
                last_mark,
                extra=log_extra,
            )
            return gateway_dto_pb2.SendSignalResponse(success=False, task_id=task_id)

    async def _consume_from_redis(
        self,
        task_id: str,
        from_seq: int,
    ) -> AsyncGenerator:
        """Zero-copy read from Redis Stream into ``StreamResponse`` messages.

        Delivers the frames labelled above ``from_seq`` and labels each by its stored seq + 1, so a trimmed
        head or gap surfaces as a seq jump; an entry stored without seq takes the next label. Always
        terminates with an explicit ``stream.end`` sentinel.

        Args:
            task_id: Task reference ID.
            from_seq: The consumer's highest seen label (0 for the whole stream).

        Yields:
            StreamResponse messages.
        """
        t0 = time.perf_counter_ns()
        reader = ProtoStreamReader(task_id, self._redis_client)
        seq = from_seq
        first = True

        async for struct_data in reader.read_structs(skip_to_seq=from_seq - 1 if from_seq > 0 else None):
            if first:
                logger.debug(
                    "First stream entry after cursor %d read in %.0f ms",
                    from_seq,
                    (time.perf_counter_ns() - t0) / 1e6,
                    extra={"task_id": task_id},
                )
                first = False
            seq = max(reader._last_seq + 1, seq + 1)  # ruff: ignore[private-member-access]
            yield gateway_messages_pb2.StreamResponse(seq=seq, task_id=task_id, data=struct_data)

        # Reader EOS — emit an explicit stream.end so every stream ends uniformly. It follows the last entry read,
        # a dropped one included, so a loss at the tail still shows as a gap.
        if reader._last_seq:  # ruff: ignore[private-member-access]
            seq = max(seq, reader._last_seq + 1)  # ruff: ignore[private-member-access]
        yield self._sentinel(seq + 1, task_id, EndOfStreamOutput())

    async def _consume_guarded(
        self,
        task_id: str,
        from_seq: int,
    ) -> AsyncGenerator:
        """Drive ``_consume_from_redis`` under an idle deadline.

        The Redis reader only stops on an ``eos`` marker. A producer that dies
        without writing one (process killed, or its EOS write lost) would
        otherwise make a consumer's ``Stream`` RPC hang forever. If no new
        entry arrives within ``read_idle_timeout_s``, emit ``stream.error`` +
        ``stream.end`` and return.

        Args:
            task_id: Task reference ID.
            from_seq: Resume point.

        Yields:
            StreamResponse messages, then a terminal sentinel on idle timeout.
        """
        idle = get_gateway_settings().stream.read_idle_timeout_s
        reader = aiter(self._consume_from_redis(task_id, from_seq))
        while True:
            try:
                resp = await asyncio.wait_for(anext(reader), timeout=idle)
            except StopAsyncIteration:
                return
            except TimeoutError:
                logger.warning(
                    "Stream read ended: no output in %g s and no end of stream", idle, extra={"task_id": task_id}
                )
                yield self._sentinel(
                    0,
                    task_id,
                    StreamErrorOutput(
                        code=StreamErrorCode.STREAM_IDLE_TIMEOUT,
                        message=f"no stream output or EOS within {idle:.0f}s",
                        fatal=True,
                    ),
                )
                yield self._sentinel(0, task_id, EndOfStreamOutput())
                return
            except RedisError as exc:
                # RedisError spans ConnectionError/TimeoutError/OutOfMemoryError and this branch
                # kills the caller's in-flight call — name the concrete one or it is undiagnosable.
                logger.warning(
                    "Stream read stopped by a Redis error: %s: %s",
                    type(exc).__name__,
                    DebugValue.visible(exc),
                    exc_info=True,
                    extra={"task_id": task_id},
                )
                # The client reads the error type only; the text names the Redis host.
                yield self._sentinel(
                    0,
                    task_id,
                    StreamErrorOutput(
                        code=StreamErrorCode.REDIS_UNAVAILABLE,
                        message=f"redis unavailable during stream read: {type(exc).__name__}",
                        fatal=True,
                    ),
                )
                yield self._sentinel(0, task_id, EndOfStreamOutput())
                return
            yield resp

    async def _dial_consumer(  # ruff: ignore[complex-structure, too-many-branches, too-many-statements]
        self,
        task_id: str,
        mission_id: str,
        setup_id: str,
        address: str,
    ) -> None:
        """Dial the consumer's GatewayService.Stream, with server-side auto-reconnect.

        First attempt is a fresh dial (``stream.init`` → consumer query →
        ``ModuleRunner`` → drain from seq 0). If the BiDi dies before the stream
        is fully delivered and the module is still producing, re-dial the SAME
        address in resume mode (``stream.resume`` → consumer replies with its
        cursor in ``seq`` → drain from that cursor, deduping the Redis queue) with
        jittered backoff until the client returns or the reconnect window
        (``DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_WINDOW_S``) elapses. The module
        runs as a separate task, spawned exactly once, so it keeps writing to
        Redis across reconnects. A dial-back that gives up before ``stream.end``
        (window elapsed, stream unreadable or gone, an attempt ended for good)
        cancels that task: nothing reads its output any more.

        Args:
            task_id: Task to push.
            mission_id: Mission ID (logging context).
            setup_id: Setup ID (logging context).
            address: ``host:port`` of the consumer's GatewayService.
        """
        log_extra = {"task_id": task_id, "setup_id": setup_id, "mission_id": mission_id}
        # Bind IDs so the dial-back BiDi + logs carry them (task-local spawned context).
        RequestContext.bind(task_id=task_id, setup_id=setup_id, mission_id=mission_id)

        # The module runner's task, once an attempt spawned it.
        runner: asyncio.Task[Any] | None = None
        # Its own session: a StartStream replayed meanwhile registers another for the task_id, which stays.
        own = self._registry.get(task_id)

        reconnect = get_gateway_settings().dial_reconnect
        deadline: float | None = None
        # Resumes left unanswered in a row; an answer (or the replay from the start) resets it.
        silent = 0

        def _on_reply(task: asyncio.Task[Any] | None) -> None:
            nonlocal runner, deadline, silent
            silent = 0
            if task is not None:
                runner = task
            if deadline is not None:
                # A consumer that answered ends the outage: its next cut gets a whole reconnect window.
                deadline = None

        def _on_silent() -> bool:
            """Count a resume left unanswered past the handshake timeout.

            Returns:
                True to deliver the stream from its start, False to cut the call and re-dial the resume.
            """
            nonlocal silent
            redials = get_gateway_settings().dial_back_silent_resume_redials
            if silent >= redials:
                return True
            silent += 1
            # The backend is also silent when its init failed or was slow: a replay from the start would duplicate
            # what it stored, its next connection answers its cursor. The window is not re-armed.
            logger.warning(
                "Consumer did not answer the resume, attempt %d of %d: the call is cut and dialed again",
                silent,
                redials,
                extra=log_extra,
            )
            return False

        resume = False
        # Why the dial-back stopped serving a task it started; empty while it delivers or once stream.end went out.
        gave_up = ""
        try:
            while True:
                verdict = await self._run_dial_attempt(
                    task_id=task_id,
                    mission_id=mission_id,
                    setup_id=setup_id,
                    address=address,
                    resume=resume,
                    on_reply=_on_reply,
                    on_silent=_on_silent,
                )
                # Delivered, or failed before the module started (the claim is released below).
                if verdict is None or runner is None:
                    break
                if not verdict:
                    gave_up = "the last call ended for good"
                    break
                # Client BiDi died mid-stream. Re-dial only while there is a
                # retained stream to resume and the reboot window hasn't elapsed.
                session = self._registry.get(task_id)
                if session is None or session._stop_event.is_set():  # ruff: ignore[private-member-access]
                    break
                try:
                    stream_len = await self._redis_client.xlen(f"task:{task_id}:stream")
                except RedisError as exc:
                    gave_up = f"stream length unreadable: {type(exc).__name__}"
                    break
                if stream_len == 0:
                    gave_up = "stream gone"
                    break
                now = time.monotonic()
                if deadline is None:
                    deadline = now + reconnect.window_s
                if now >= deadline:
                    gave_up = f"reconnect window of {reconnect.window_s:g}s elapsed"
                    break
                delay = min(random.uniform(reconnect.backoff_base_s, reconnect.backoff_max_s), deadline - now)  # ruff: ignore[suspicious-non-cryptographic-random-usage]
                await asyncio.sleep(max(0.0, delay))
                resume = True
        finally:
            if runner is None:
                logger.debug("Releasing the claim of the task: its module never started", extra=log_extra)
                await self._release_claim(task_id, log_extra)
            elif gave_up and own is not None and own.readers:
                # A client reading the task through Stream is the documented recovery path: the module goes on.
                logger.warning(
                    "Consumer given up before the end of the stream (%s): the task goes on for %d attached readers",
                    gave_up,
                    own.readers,
                    extra=log_extra,
                )
            elif gave_up and self._module_runner is not None:
                # Nothing reads the task's output any more: a runner still preparing never starts the module, a
                # started one is cancelled here (no signal: Redis may be what failed). The consumer gets nothing.
                runner.cancel()
                cancelled = self._module_runner.cancel(task_id, CancellationReason.GRPC_SERVICE_ERROR)
                logger.warning(
                    "Consumer given up before the end of the stream (%s): %s",
                    gave_up,
                    "the running task is cancelled" if cancelled else "no running task to cancel",
                    extra=log_extra,
                )
            # End-of-stream cleanup (once). Output stream is left intact for replay.
            try:
                removed = await self._registry.unregister(task_id, own) if own is not None else None
                if removed is not None:
                    await removed.teardown()
            except Exception:
                logger.exception("Failed to close the stream session of the task", extra=log_extra)

    async def _run_dial_attempt(  # ruff: ignore[complex-structure, too-many-branches, too-many-locals, too-many-statements]
        self,
        *,
        task_id: str,
        mission_id: str,
        setup_id: str,
        address: str,
        resume: bool,
        on_reply: Callable[[asyncio.Task[Any] | None], None],
        on_silent: Callable[[], bool],
    ) -> bool | None:
        """Run one dial-back BiDi attempt (fresh or resume).

        Fresh (``resume=False``): sends ``stream.init``, spawns the
        ``ModuleRunner`` on the consumer's first reply (calling
        ``on_reply`` with its task), drains from seq 0. Resume: sends
        ``stream.resume``, reads the consumer's cursor from the first reply's
        ``seq``, skips the runner, drains from that cursor. The first reply is
        awaited ``dial_back_handshake_timeout_s``: a fresh dial without one fails
        as ``DIAL_BACK_NO_QUERY``, a resume without one is cut to be re-dialed, or
        drains from the start when ``on_silent`` says so. A first reply that is a
        ``stream.*`` sentinel is a refusal. Releases the channel before
        returning; does NOT unregister the session (the caller owns lifecycle).

        Args:
            task_id: Task to push.
            mission_id: Mission ID (logging context).
            setup_id: Setup ID (logging context).
            address: ``host:port`` of the consumer's GatewayService.
            resume: Re-attach to an existing task's output instead of starting it.
            on_reply: Called once when the consumer answers the handshake (a resume replayed from the start
                included): with the runner's task when this attempt spawns the module runner, else None.
            on_silent: Called when a resume gets no reply within the handshake timeout: True replays the stream
                from its start, False cuts the call for a re-dial.

        Returns:
            None once ``stream.end`` was delivered; True if the BiDi died before it (a re-dial candidate);
            False when the attempt ended for good without it (a refusal, a terminal status, a failure).
        """
        log_extra = {"task_id": task_id, "setup_id": setup_id, "mission_id": mission_id}

        async def _fail(code: StreamErrorCode, message: str, *, logged: bool = False) -> None:
            """Emit a fatal to Redis (fresh dial) or log only (resume).

            In resume mode the durable stream is authoritative and still being
            written by the runner; injecting ``stream.error``+``eos`` would
            poison it, so failures are logged and the stream left intact (a
            re-dial or the give-up cancel ends it).

            Args:
                code: Stable code from :class:`StreamErrorCode`.
                message: Human-readable detail.
                logged: The failure was just logged with its details: only its code is logged here, at debug.
            """
            if resume:
                detail = "" if logged else f" {message}"
                logger.log(
                    logging.DEBUG if logged else logging.WARNING,
                    "Resume of the consumer failed, the stream is kept: [%s]%s",
                    code.value,
                    detail,
                    extra=log_extra,
                )
            else:
                await self._emit_fatal_to_redis(task_id, code=code, message=message, log_extra=log_extra, logged=logged)

        cfg = self._client_config
        if cfg is None:
            await _fail(
                StreamErrorCode.DIAL_BACK_INTERNAL,
                "gateway has no client_config to dial back with",
            )
            return False
        # setup_version_id is unused on the dial-back path.
        comm = GrpcCommunication(
            mission_id=mission_id,
            setup_id=setup_id,
            setup_version_id="",
            client_config=cfg,
        )
        # Resume re-dials a peer that just died — force a fresh channel so we
        # never reuse a cached connection left wedged mid-reconnect.
        if resume:
            await comm.evict_consumer_channel(address)
        t_dial0 = time.perf_counter_ns()
        try:
            stub, release = comm.dial_consumer_stream(address)
        except (InvalidConsumerAddressError, OSError) as exc:
            # The client reads the error type only: the text names an address or a certificate path. An invalid
            # address is defence in depth (StartStream's validate_address should have caught it).
            logger.exception("Failed to open a channel to consumer %s", address, extra=log_extra)
            await _fail(
                StreamErrorCode.DIAL_BACK_UNREACHABLE,
                f"dial-back channel build failed: {type(exc).__name__}",
                logged=True,
            )
            return False

        session = self._registry.get(task_id)
        if session is None:
            logger.warning(
                "Consumer %s not dialed: the stream session of the task is already closed", address, extra=log_extra
            )
            await release()
            return False

        # Dialing out, this gateway is the gRPC client: outbound is StreamRequest, inbound
        # StreamResponse — both share field tags so re-wrapping ``_consume_from_redis`` output is a rename.
        handshake = StreamResumeHandshake() if resume else StreamInitHandshake()
        init_request = gateway_messages_pb2.StreamRequest(from_seq=0, task_id=task_id, data=handshake.to_struct())

        # Gate the output drain on the consumer's first reply (query, or cursor on resume).
        output_started = asyncio.Event()
        # Set when ``_outgoing()`` exits; bounds the inbound close wait.
        outgoing_done = asyncio.Event()
        # Consumer's resume cursor, captured from the first reply's ``seq``.
        resume_cursor = 0
        # Set when that cursor is past the stream's end: the consumer replied, but nothing is served.
        cursor_refused = False
        # Set once the reader reaches EOS and stream.end is delivered to the consumer.
        delivered_eos = False

        # The task grpc runs ``_outgoing()`` in; stopped with the attempt so a dead BiDi leaves no drain behind.
        outgoing_task: asyncio.Task[Any] | None = None

        async def _outgoing() -> AsyncGenerator:
            nonlocal delivered_eos, outgoing_task
            outgoing_task = asyncio.current_task()
            try:
                yield init_request
                logger.debug("Handshake %s sent, waiting for the consumer's reply", handshake.protocol, extra=log_extra)
                await output_started.wait()
                idle_timeout = get_gateway_settings().dial_back_idle_timeout_s
                reader_iter = aiter(self._consume_from_redis(task_id, from_seq=resume_cursor if resume else 0))
                error: StreamErrorOutput | None = None
                while True:
                    try:
                        cli_msg = await asyncio.wait_for(anext(reader_iter), timeout=idle_timeout)
                    except StopAsyncIteration:
                        delivered_eos = True
                        break
                    except TimeoutError:
                        error = StreamErrorOutput(
                            code=StreamErrorCode.DIAL_BACK_IDLE_TIMEOUT,
                            message=f"dial-back idle timeout: no module output in {idle_timeout:.0f}s",
                            fatal=True,
                        )
                        # A resume ends the same way: an idle task is never re-dialed, and its module is cancelled
                        # below, so the stream ends here, in Redis and on the consumer (the Horizon worker keeps a
                        # half-closed call open and would show the run as streaming).
                        await self._emit_fatal_to_redis(
                            task_id, code=error.code, message=error.message, log_extra=log_extra
                        )
                        if self._module_runner is not None:
                            # The stream now ends on the idle error: the module runs for nobody, and its
                            # stream.cancelled + stream.end must not follow that end.
                            self._module_runner.cancel(
                                task_id, CancellationReason.GRPC_SERVICE_ERROR, stream_ended=True
                            )
                        break
                    except RedisError as exc:
                        # Same reasoning as _consume_guarded: name the concrete error.
                        logger.warning(
                            "Stream read stopped by a Redis error: %s: %s",
                            type(exc).__name__,
                            DebugValue.visible(exc),
                            exc_info=True,
                            extra=log_extra,
                        )
                        error = StreamErrorOutput(
                            code=StreamErrorCode.REDIS_UNAVAILABLE,
                            message=f"redis unavailable during stream read: {type(exc).__name__}",
                            fatal=True,
                        )
                        break
                    yield gateway_messages_pb2.StreamRequest(
                        task_id=task_id,
                        from_seq=cli_msg.seq,
                        data=cli_msg.data,
                    )
                if error is not None:
                    for sc in (self._sentinel(0, task_id, error), self._sentinel(0, task_id, EndOfStreamOutput())):
                        yield gateway_messages_pb2.StreamRequest(task_id=task_id, from_seq=sc.seq, data=sc.data)
            finally:
                outgoing_done.set()

        async def _runner_fatal(code: StreamErrorCode, message: str) -> None:
            await self._emit_fatal_to_redis(task_id, code=code, message=message, log_extra=log_extra, logged=True)

        retriable = False
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            logger.debug("Dialing consumer %s with %s", address, handshake.protocol, extra=log_extra)
            responses = stub.Stream(_outgoing(), timeout=get_gateway_settings().dial_back_max_lifetime_s)
            first = True
            handshake_timeout = get_gateway_settings().dial_back_handshake_timeout_s
            # After `_outgoing()` exits, bound the inbound wait by
            # ``dial_back_close_grace_s`` for non-conforming consumers.
            response_iter = aiter(responses)
            # The read in flight, kept across a silent handshake: cancelling a grpc read cancels the call.
            pending: asyncio.Future[Any] | None = None
            while True:
                grace = get_gateway_settings().dial_back_close_grace_s
                if pending is None:
                    pending = asyncio.ensure_future(anext(response_iter))
                if outgoing_done.is_set():
                    read: Any = asyncio.wait_for(pending, timeout=grace)
                else:
                    # Bound a read parked before ``outgoing_done`` fires: once the outputs
                    # (incl. a fatal stream.error+EOS) finish draining, switch to the close-grace
                    # wait instead of parking to the ``dial_back_max_lifetime_s`` RPC deadline.
                    # The first reply is bounded by the handshake timeout.
                    drained = asyncio.ensure_future(outgoing_done.wait())
                    await asyncio.wait(
                        {pending, drained},
                        timeout=handshake_timeout if first else None,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    drained.cancel()
                    if not (pending.done() or outgoing_done.is_set()):
                        if not resume:
                            await _fail(
                                StreamErrorCode.DIAL_BACK_NO_QUERY,
                                f"consumer sent no reply within {handshake_timeout:g}s",
                            )
                            output_started.set()
                            pending.cancel()
                            break
                        if not on_silent():
                            # A cut like any other: the read is cancelled with the call, the resume re-dialed.
                            retriable = True
                            output_started.set()
                            pending.cancel()
                            break
                        # The Horizon backend answers a resume only when it stored an event: after the re-dials,
                        # silence is read as "nothing stored" and the whole stream is delivered.
                        logger.warning(
                            "Consumer did not answer the resume within %g s: the stream is sent from its start",
                            handshake_timeout,
                            extra=log_extra,
                        )
                        output_started.set()
                        on_reply(None)
                        first = False
                        continue
                    read = pending if pending.done() else asyncio.wait_for(pending, timeout=grace)
                pending = None
                try:
                    upstream = await read
                except StopAsyncIteration:
                    break
                except TimeoutError:
                    logger.debug(
                        "Consumer did not close the call within %g s of the last frame: closing it",
                        grace,
                        extra=log_extra,
                    )
                    break

                # A stream.* sentinel first (an SDK consumer's stream.error + stream.end for a task it does not know)
                # is a refusal, neither the query nor a cursor.
                if first and isinstance(reply := StreamFrame.classify(upstream.data), UtilityProtocol):
                    await _fail(StreamErrorCode.DIAL_BACK_NO_QUERY, f"consumer refused the dial ({reply.protocol})")
                    output_started.set()
                    break

                # Resume: first reply carries the cursor in ``seq`` (empty
                # data), so it must be handled before the data gate below.
                if first and resume:
                    try:
                        ceiling = self._label_ceiling(
                            await self._redis_client.xrevrange(f"task:{task_id}:stream", "+", "-", count=3)
                        )
                    except RedisError as exc:
                        # A Redis blip must not end a resume whose stream is intact: the cursor is served unbounded,
                        # and the drain reports Redis itself (REDIS_UNAVAILABLE) if it is still down.
                        logger.warning(
                            "Resume cursor %d accepted unchecked, the end of the stream is unreadable: %s: %s",
                            upstream.seq,
                            type(exc).__name__,
                            DebugValue.visible(exc),
                            extra=log_extra,
                        )
                        ceiling = None
                    if ceiling is not None and upstream.seq > ceiling:
                        # The stream is left intact and the BiDi closes without a drain: no cursor to serve.
                        logger.warning(
                            "Resume refused: the consumer's cursor %d is past the last seq %d",
                            upstream.seq,
                            ceiling,
                            extra=log_extra,
                        )
                        cursor_refused = True
                        break
                    resume_cursor = upstream.seq
                    logger.info(
                        "Consumer %s resumed after a cut: the stream goes on after seq %d",
                        address,
                        resume_cursor,
                        extra=log_extra,
                    )
                    output_started.set()
                    on_reply(None)
                    first = False
                    continue

                if not (upstream.data and len(upstream.data.fields) > 0):
                    if resume and upstream.seq:
                        # A cursor past the handshake timeout: the drain already started from the stream's start.
                        logger.warning(
                            "Late resume cursor %d ignored: the stream is already sent from its start",
                            upstream.seq,
                            extra=log_extra,
                        )
                    continue
                if first:
                    if self._module_runner is None:
                        await _fail(
                            StreamErrorCode.DIAL_BACK_INTERNAL,
                            "gateway has no ModuleRunner configured",
                        )
                        # The drain pushes the stream.error + stream.end just written before the BiDi closes.
                        output_started.set()
                        first = False
                        continue
                    logger.debug("Consumer replied: starting the module", extra=log_extra)
                    on_reply(
                        self._spawn(
                            self._module_runner.run(
                                upstream.data,
                                task_id=task_id,
                                setup_id=setup_id,
                                mission_id=mission_id,
                                on_fatal=_runner_fatal,
                            ),
                            name=f"module_runner_{task_id}",
                        )
                    )
                    output_started.set()
                    first = False
                    continue
                logger.debug(
                    "Follow-up message of the consumer ignored: %s",
                    DebugValue(upstream.data),
                    extra=log_extra,
                )
        except grpc.aio.AioRpcError as exc:
            code_name = exc.code().name
            details = exc.details() or ""
            # The peer's details can name internal hosts: the client reads the status code, the log the details.
            reported = f"dial-back BiDi failed: [{code_name}]"
            if exc.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                # Name which deadline fired (dial_back_max_lifetime_s).
                details = (
                    f"dial-back BiDi hit the {get_gateway_settings().dial_back_max_lifetime_s:.0f}s "
                    f"safety ceiling (dial_back_max_lifetime_s) after "
                    f"{(time.perf_counter_ns() - t_dial0) / 1e9:.1f}s "
                    f"(output_started={output_started.is_set()})"
                )
                reported = f"{reported} {details}"
            # Client BiDi died before the stream finished → re-dial candidate, unless the consumer refused the task
            # for good (the backend: run ended, no message or mission for it, no task id).
            refused = not delivered_eos and exc.code() in {
                grpc.StatusCode.FAILED_PRECONDITION,
                grpc.StatusCode.NOT_FOUND,
                grpc.StatusCode.INVALID_ARGUMENT,
            }
            retriable = not (delivered_eos or refused)
            if not output_started.is_set() and not resume:
                # The task fails here: this line tells it, with the details the client does not read.
                level = logging.ERROR
            elif refused:
                level = logging.WARNING
            elif delivered_eos or not output_started.is_set() or exc.code() == grpc.StatusCode.CANCELLED:
                # Normal life (the consumer leaves, or has the whole stream), or a re-dial that failed: the cut
                # before it was told at its own level, and "Consumer given up" tells the end of an outage.
                level = logging.DEBUG
            else:
                level = logging.WARNING
            logger.log(
                level,
                "Consumer %s refused the task for good, it is not dialed again: [%s] %s"
                if refused
                else "Call to consumer %s ended: [%s] %s",
                address,
                code_name,
                DebugValue.visible(details),
                extra=log_extra,
            )
            if not output_started.is_set():
                await _fail(StreamErrorCode.DIAL_BACK_RPC_ERROR, reported, logged=True)
                # Suppress DIAL_BACK_NO_QUERY in finally — RPC error already emitted.
                output_started.set()
        except _GrpcUsageError as exc:
            level = logging.WARNING if output_started.is_set() else logging.DEBUG if resume else logging.ERROR
            logger.log(
                level,
                "Channel to consumer %s closed under the call: %s",
                address,
                DebugValue.visible(exc),
                extra=log_extra,
            )
            if not output_started.is_set():
                await _fail(
                    StreamErrorCode.DIAL_BACK_RPC_ERROR,
                    "dial-back channel closed before BiDi could start",
                    logged=True,
                )
                output_started.set()
            retriable = not delivered_eos
        except (RuntimeError, AssertionError, ValueError):
            logger.exception("Unexpected error in the call to consumer %s", address, extra=log_extra)
            if not output_started.is_set():
                await _fail(
                    StreamErrorCode.DIAL_BACK_INTERNAL,
                    "dial-back internal error (see gateway logs)",
                    logged=True,
                )
                output_started.set()
        finally:
            if not (output_started.is_set() or cursor_refused):
                await _fail(
                    StreamErrorCode.DIAL_BACK_NO_QUERY,
                    "consumer never replied (dial-back BiDi closed without reply)",
                )
            # Unblock _outgoing if consumer never replied.
            output_started.set()
            if outgoing_task is not None and not outgoing_done.is_set():
                # grpc only stops the request iterator on a client-side cancel: a BiDi the consumer ended would
                # leave this drain parked, and its idle timeout would fail the stream a resume attempt serves.
                outgoing_task.cancel()
            await release()
        return None if delivered_eos else retriable
