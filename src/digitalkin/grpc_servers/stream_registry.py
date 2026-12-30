"""Stream registry: per-instance session tracking + dial-back asyncio task supervision.

Sessions are tracked in a local bounded LRU cache. Session lifecycle is
bound to the dial-back asyncio task: the task's ``finally`` calls
``unregister`` on normal completion; if it doesn't run (process killed,
``BaseException`` propagated past finally), the task done-callback
force-unregisters as a backstop.

No Redis I/O on register/unregister — the gateway is fully local for
session lifecycle.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from functools import partial
from typing import TYPE_CHECKING, Any

from digitalkin.core.resilience.task_supervisor import log_unhandled
from digitalkin.logger import logger
from digitalkin.models.settings.gateway import get_gateway_settings

if TYPE_CHECKING:
    from digitalkin.grpc_servers.stream_session import StreamSession


class StreamRegistry:
    """Tracks active stream sessions per-instance + supervises spawned tasks.

    Local dict is a bounded LRU cache of sessions with active BiDi
    connections on this gateway instance. Capacity is enforced
    process-locally against ``max_streams``.
    """

    _local_cache: OrderedDict[str, StreamSession]
    _monitored_tasks: set[asyncio.Task[Any]]

    def __init__(self) -> None:
        """Initialize the stream registry.

        Capacity comes from ``GatewaySettings`` (env ``DIGITALKIN_GATEWAY_MAX_STREAMS``).
        """
        self._local_cache = OrderedDict()
        self._monitored_tasks = set()

    @property
    def active_count(self) -> int:
        """Number of locally cached sessions."""
        return len(self._local_cache)

    async def register(self, session: StreamSession) -> bool:
        """Register a new session. Capacity is enforced process-locally.

        Args:
            session: The stream session to register.

        Returns:
            True if registered, False if at capacity (this instance): ``DIGITALKIN_GATEWAY_MAX_STREAMS``
            sessions, defaults to 20000.
        """
        settings = get_gateway_settings()
        if len(self._local_cache) >= settings.max_streams:
            # H3: reject at capacity instead of evicting a live session.
            return False

        self._local_cache[session.task_id] = session
        self._local_cache.move_to_end(session.task_id)
        logger.debug("StreamRegistry.register: task_id=%s local=%d", session.task_id, len(self._local_cache))
        return True

    def get(self, task_id: str) -> StreamSession | None:
        """Get a session from local cache.

        Args:
            task_id: Session identifier.

        Returns:
            The session, or None if not cached locally.
        """
        session = self._local_cache.get(task_id)
        if session is not None:
            self._local_cache.move_to_end(task_id)
        return session

    async def unregister(self, task_id: str, only: StreamSession | None = None) -> StreamSession | None:
        """Unregister a session from the local cache.

        Args:
            task_id: Session to remove.
            only: When given, remove the entry only if it is this very session (compare-and-delete): a session
                registered again for the same ``task_id`` meanwhile is kept.

        Returns:
            The removed session, or None if not found locally (or if ``only`` is no longer the registered one).
        """
        if only is not None and self._local_cache.get(task_id) is not only:
            return None
        session = self._local_cache.pop(task_id, None)
        if session is not None:
            logger.debug("StreamRegistry.unregister: task_id=%s local=%d", task_id, len(self._local_cache))
        return session

    def monitor_task(self, task: asyncio.Task[Any]) -> None:
        """Track a fire-and-forget asyncio task for the reaper to supervise.

        The reaper has one job: monitor tasks and clean them. Calling
        ``monitor_task`` enrolls ``task`` in that watch:

        - The registry holds a strong reference, so the task can't be
          garbage-collected mid-flight.
        - When the task finishes, the done-callback runs:
          cancellation and clean exits are silent; an unhandled exception
          is logged at error level. This replaces asyncio's opaque
          ``Task exception was never retrieved`` warning with a real,
          actionable log line tagged with the task name.
        - On ``shutdown()``, every still-running monitored task is
          cancelled and awaited.

        Args:
            task: An ``asyncio.Task`` to supervise.
        """
        self._monitored_tasks.add(task)
        name = task.get_name()
        # The session is bound to the task now: a session registered later for the same task_id is not its own.
        session = self._local_cache.get(name[len("dial_consumer_") :]) if name.startswith("dial_consumer_") else None
        task.add_done_callback(partial(self._on_monitored_task_done, session=session))

    def _on_monitored_task_done(self, task: asyncio.Task[Any], session: StreamSession | None = None) -> None:
        """Done-callback: log exceptions via shared helper + reap local zombies.

        For a task named ``dial_consumer_<task_id>``, if the session it was monitored with is still the
        registered one, the dial-back's ``finally`` didn't run (e.g., ``BaseException`` like ``SystemExit``
        propagated past it). Schedule an async compare-and-delete + teardown as a backstop.

        Args:
            task: The finished task.
            session: The session registered for the task when it was monitored, if a dial-back.
        """
        self._monitored_tasks.discard(task)
        log_unhandled(task)

        # Local zombie sweep — replaces the old heartbeat-based reaper loop.
        if session is not None and self._local_cache.get(session.task_id) is session:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return  # No loop — registry is shutting down.
            reap_task = loop.create_task(self._reap_local(session), name=f"reap_{session.task_id}")
            self._monitored_tasks.add(reap_task)
            reap_task.add_done_callback(self._on_monitored_task_done)

    async def _reap_local(self, session: StreamSession) -> None:
        """Force-unregister a session whose dial-back finished without cleanup; a newer one is kept."""
        task_id = session.task_id
        if await self.unregister(task_id, session) is not None:
            logger.warning(
                "Reaping local zombie: dial-back finished without unregister, task_id=%s",
                task_id,
            )
            await session.teardown()

    async def shutdown(self) -> None:
        """Cancel monitored tasks then tear down any remaining sessions.

        Order matters:

        1. Cancel every monitored asyncio task. Their ``finally`` blocks run
           — including ``_dial_consumer.finally``, which calls
           ``unregister(task_id)`` — so most sessions clean themselves up.
        2. Sweep any sessions left in ``_local_cache`` defensively.
        """
        for task in list(self._monitored_tasks):
            if not task.done():
                task.cancel()
        if self._monitored_tasks:
            await asyncio.gather(*self._monitored_tasks, return_exceptions=True)
            self._monitored_tasks.clear()

        for sid in list(self._local_cache):
            session = await self.unregister(sid)
            if session is not None:
                await session.teardown()
