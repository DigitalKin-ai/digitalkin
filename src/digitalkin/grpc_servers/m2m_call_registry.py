"""Process-singleton state for in-flight M2M outbound calls."""

from __future__ import annotations

import asyncio
import contextlib
import time
from collections import OrderedDict
from typing import TYPE_CHECKING, Any

from agentic_mesh_protocol.gateway.v1 import gateway_messages_pb2

from digitalkin.grpc_servers.exceptions import M2MAtCapacityError
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.logger import logger
from digitalkin.models.module.utility import EndOfStreamOutput, StreamErrorOutput, StreamFrame
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.server.channel import get_server_channel_settings

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, AsyncIterator

    from google.protobuf import struct_pb2

    from digitalkin.models.grpc_servers.m2m import _M2MCallEntry


class M2MCallRegistry:
    """In-flight outbound-call state and dial-back-receive driver."""

    def __init__(self) -> None:
        """Initialize the registry."""
        self._entries: dict[str, _M2MCallEntry] = {}
        # Per call: the last seq a dial-back delivered (the cursor a ``stream.resume`` is answered with), and the
        # dial-back delivering it now, so the end of a leg a re-dial replaced does not end the call.
        self._cursors: dict[str, int] = {}
        self._legs: dict[str, AsyncIterator[Any]] = {}
        # Per cut call: the task ending it after ``call_resume_grace_s``, cancelled by a re-dial or the call's end.
        self._graces: dict[str, asyncio.Task[None]] = {}
        self._semaphore = asyncio.Semaphore(get_gateway_settings().m2m.call_max_concurrent)
        self._breakers: OrderedDict[str, CircuitBreaker] = OrderedDict()
        self._sweeper: asyncio.Task[None] | None = None

    def register(self, entry: _M2MCallEntry) -> None:
        """Register a fresh outbound call (caller must hold a slot)."""
        self._entries[entry.task_id] = entry

    def unregister(self, task_id: str) -> _M2MCallEntry | None:
        """Remove the call entry and its dial-back state.

        Returns:
            The removed entry, or ``None`` if absent.
        """
        grace = self._graces.pop(task_id, None)
        if grace is not None:
            grace.cancel()
        self._cursors.pop(task_id, None)
        self._legs.pop(task_id, None)
        return self._entries.pop(task_id, None)

    def get(self, task_id: str) -> _M2MCallEntry | None:
        """Look up an in-flight call.

        Returns:
            The entry, or ``None``.
        """
        return self._entries.get(task_id)

    def has(self, task_id: str) -> bool:
        """Whether ``task_id`` has an in-flight entry.

        Returns:
            True if present.
        """
        return task_id in self._entries

    @property
    def entries(self) -> dict[str, _M2MCallEntry]:
        """The live entries dict."""
        return self._entries

    def breaker_for(self, target_key: str) -> CircuitBreaker:
        """Lazy-create the per-target circuit breaker.

        Returns:
            The circuit breaker.
        """
        breaker = self._breakers.get(target_key)
        if breaker is not None:
            self._breakers.move_to_end(target_key)
            return breaker
        m2m = get_gateway_settings().m2m
        breaker = CircuitBreaker(
            service_id=f"m2m:{target_key}",
            fail_max=m2m.call_breaker_fail_max,
            reset_timeout=m2m.call_breaker_reset_timeout_s,
        )
        self._breakers[target_key] = breaker
        if len(self._breakers) > 256:  # ruff: ignore[magic-value-comparison]
            self._breakers.popitem(last=False)
        return breaker

    async def acquire_slot(self) -> None:
        """Acquire one concurrency slot, of ``DIGITALKIN_M2M_CALL_MAX_CONCURRENT`` (defaults to 200).

        Raises:
            M2MAtCapacityError: When no slot frees within ``DIGITALKIN_M2M_CALL_ACQUIRE_TIMEOUT_S`` (defaults to 30 s).
        """
        m2m = get_gateway_settings().m2m
        try:
            await asyncio.wait_for(
                self._semaphore.acquire(),
                timeout=m2m.call_acquire_timeout_s,
            )
        except TimeoutError as exc:
            msg = (
                f"call slot not acquired within "
                f"{m2m.call_acquire_timeout_s}s (max_concurrent="
                f"{m2m.call_max_concurrent})"
            )
            raise M2MAtCapacityError(msg) from exc

    def release_slot(self) -> None:
        """Release one outbound concurrency slot."""
        self._semaphore.release()

    def effective_advertise_address(self) -> str:  # ruff: ignore[no-self-use]
        """``host:port`` the local gateway advertises as its dial-back target.

        Returns:
            ``host:port`` string from channel settings (``advertise_host`` / ``advertise_port`` fall back to
            ``host`` / ``port``).
        """
        host, port = get_server_channel_settings().advertise_address
        return f"{host}:{port}"

    async def start(self) -> None:
        """Spawn the TTL sweeper task."""
        if self._sweeper is None:
            self._sweeper = asyncio.create_task(self._sweep_loop(), name="m2m_call_sweeper")

    async def stop(self) -> None:
        """Cancel the TTL sweeper task and the resume windows still open."""
        for grace in self._graces.values():
            grace.cancel()
        self._graces.clear()
        if self._sweeper is not None:
            self._sweeper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sweeper
            self._sweeper = None

    async def _sweep_loop(self) -> None:
        """Reap entries whose lease lapsed (no reader for ``call_ttl_s``) and unblock waiting consumers."""
        while True:
            m2m = get_gateway_settings().m2m
            try:
                await asyncio.sleep(m2m.call_sweeper_interval_s)
            except asyncio.CancelledError:
                return
            now = time.monotonic()
            for tid, entry in list(self._entries.items()):
                if entry.expires_at >= now:
                    continue
                self.unregister(tid)
                try:
                    entry.output_queue.put_nowait(None)
                except asyncio.QueueFull:
                    logger.warning(
                        "[m2m-sweeper] queue full while reaping task_id=%s target=%s",
                        tid,
                        entry.target_key,
                    )
                log_extra = {"task_id": tid, "setup_id": entry.setup_id, "mission_id": entry.mission_id}
                breaker = self.breaker_for(entry.target_key)
                if entry.breaker_epoch is not None and entry.breaker_epoch != breaker.epoch:
                    # TODO(validate): M2M-BREAKER-EPOCH an outcome from before a breaker state change is ignored
                    logger.info(
                        "[VALIDATE M2M-BREAKER-EPOCH] reaped call of epoch %d not counted, breaker at epoch %d",
                        entry.breaker_epoch,
                        breaker.epoch,
                        extra=log_extra,
                    )
                breaker.record_failure(entry.breaker_epoch)
                logger.warning(
                    "[m2m-sweeper] reaped task_id=%s target=%s (no reader for %.1fs)",
                    tid,
                    entry.target_key,
                    m2m.call_ttl_s,
                    extra=log_extra,
                )

    async def handle_dial_back_receive(
        self,
        task_id: str,
        request_iterator: AsyncIterator[Any],
        *,
        resume: bool = False,
    ) -> AsyncGenerator[Any, None]:
        """Serve a dial-back BiDi initiated by a remote gateway.

        Answers ``stream.init`` with the cached query and ``stream.resume`` with the last seq received, then pushes
        inbound Structs onto the registered ``output_queue`` until ``stream.end`` or fatal ``stream.error``, then
        ``None``. A leg cut before either keeps the call for ``call_resume_grace_s``: a re-dial resumes it, else the
        call gets ``None``.

        Args:
            task_id: The outbound call the dial-back belongs to.
            request_iterator: The remote gateway's frames after its handshake.
            resume: The handshake was ``stream.resume``.

        Yields:
            StreamResponse: the cached query, or the cursor in ``seq`` on a resume.
        """
        handle = self._entries[task_id]
        log_extra = {
            "task_id": handle.task_id,
            "setup_id": handle.setup_id,
            "mission_id": handle.mission_id,
            "target_key": handle.target_key,
        }
        self._legs[task_id] = request_iterator
        grace = self._graces.pop(task_id, None)
        if grace is not None:
            grace.cancel()
        if resume:
            cursor = self._cursors.get(task_id, 0)
            # TODO(validate): M2M-RESUME-CURSOR a target re-dialing a cut call resumes after the last frame received
            logger.info("[VALIDATE M2M-RESUME-CURSOR] stream.resume answered with cursor %d", cursor, extra=log_extra)
            yield gateway_messages_pb2.StreamResponse(seq=cursor, task_id=task_id)
        else:
            logger.info("[m2m-dialback] dial-back received, replying with query", extra=log_extra)
            yield gateway_messages_pb2.StreamResponse(seq=0, task_id=task_id, data=handle.query)

        ended = False
        try:
            async for upstream in request_iterator:
                if not (upstream.data and len(upstream.data.fields) > 0):
                    continue

                kind = StreamFrame.classify(upstream.data)
                self._cursors[task_id] = upstream.from_seq

                if not await self._hold(handle, upstream.data):
                    # TODO(validate): M2M-DROP-BY-SIZE a dropped output is logged by kind, seq and size, never content
                    logger.warning(
                        "[VALIDATE M2M-DROP-BY-SIZE] [m2m-dialback] output_queue full — DROPPED output %s seq=%d "
                        "(%d bytes)",
                        type(kind).__name__,
                        upstream.from_seq,
                        upstream.data.ByteSize(),
                        extra=log_extra,
                    )

                # Breaker outcome is recorded only in call_module.
                if isinstance(kind, EndOfStreamOutput) or (isinstance(kind, StreamErrorOutput) and kind.fatal):
                    ended = True
                    return
        finally:
            if ended:
                await self._hold(handle, None)
            elif self._legs.get(task_id) is request_iterator:
                self._graces[task_id] = asyncio.create_task(self._close_unresumed(handle), name=f"m2m_grace_{task_id}")
            if self._entries.get(task_id) is not handle:
                # A leg that outlived its call wrote a cursor nobody will read.
                self._cursors.pop(task_id, None)

    async def _close_unresumed(self, handle: _M2MCallEntry) -> None:
        """End a cut call with ``None`` unless a re-dial or the call's end cancels this within ``call_resume_grace_s``.

        Args:
            handle: The call whose dial-back was cut.
        """
        grace = get_gateway_settings().m2m.call_resume_grace_s
        log_extra = {"task_id": handle.task_id, "setup_id": handle.setup_id, "mission_id": handle.mission_id}
        logger.warning(
            "[m2m-dialback] dial-back to %s cut before stream.end; waiting %.1fs for stream.resume",
            handle.target_key,
            grace,
            extra=log_extra,
        )
        await asyncio.sleep(grace)
        del self._graces[handle.task_id]
        # TODO(validate): M2M-RESUME-GRACE a cut call no re-dial resumed fails after call_resume_grace_s
        logger.warning(
            "[VALIDATE M2M-RESUME-GRACE] no stream.resume from %s within %.1fs: call cut",
            handle.target_key,
            grace,
            extra=log_extra,
        )
        await self._hold(handle, None)

    async def _hold(self, handle: _M2MCallEntry, item: struct_pb2.Struct | None) -> bool:
        """Queue ``item`` for the caller; a full queue holds it while the caller is still registered.

        The hold is bounded by ``call_timeout_s``, the caller's own per-output deadline.

        Args:
            handle: The call entry whose queue takes the item.
            item: An output, or ``None`` for the end of the dial-back.

        Returns:
            False when the item was not queued.
        """
        try:
            handle.output_queue.put_nowait(item)
        except asyncio.QueueFull:
            if self._entries.get(handle.task_id) is not handle:
                return False
            # TODO(validate): M2M-FULL-QUEUE-HELD a slow caller loses no output beyond the queue bound
            logger.info("[VALIDATE M2M-FULL-QUEUE-HELD] output_queue full, holding the output for %s", handle.task_id)
            try:
                await asyncio.wait_for(handle.output_queue.put(item), timeout=get_gateway_settings().m2m.call_timeout_s)
            except TimeoutError:  # not the builtin before Python 3.11
                return False
        return True
