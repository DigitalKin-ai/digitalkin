"""Task executor — runs module as a single asyncio task.

Signal cancellation: ``SharedRedisListener.dispatch_signal`` writes the
side channel (``pending_signal_action`` + ``last_signal_published_ns``)
on the ``TaskSession`` and calls ``task.cancel()``. The
``except asyncio.CancelledError`` block below reads
``pending_signal_action`` and invokes ``_handle_cancel``; ``stop`` is a
hard cancel that only changes the recorded reason.
"""

import asyncio
import datetime as dt
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

from digitalkin.core.resilience.task_supervisor import log_unhandled
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.logger import logger
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.module.module import ModuleStatus
from digitalkin.modules.tool_error import ToolError


class TaskExecutor:
    """Runs module coroutine as a single asyncio task.

    Signal cancellation: SharedRedisListener calls task.cancel() directly
    when a cancel/stop signal arrives via Redis pub/sub.
    """

    _backstops: set[asyncio.Task[None]]

    def __init__(self) -> None:
        """Initialize the executor."""
        self._backstops = set()

    async def execute_task(  # ruff: ignore[complex-structure, too-many-statements]
        self,
        task_id: str,
        mission_id: str,
        coro: Coroutine[Any, Any, None],
        session: TaskSession,
        *,
        on_finalize: Callable[[], Awaitable[None]] | None = None,
    ) -> asyncio.Task[None]:
        """Execute a task as a single asyncio task.

        Cleanup is folded into the task's ``finally``; a done-callback backstop
        runs it when the task is cancelled before its first step.

        Args:
            task_id: Unique identifier for the task.
            mission_id: Mission identifier for the task.
            coro: The coroutine to execute (module.start(...)).
            session: TaskSession for state management.
            on_finalize: Optional async callable invoked at the end of the
                task's ``finally`` — typically ``manager._cleanup_task(task_id, mission_id)``.

        Returns:
            The module task.
        """
        ids = {"mission_id": mission_id, "task_id": task_id}
        started = False

        async def _cancelled() -> None:
            reason = session.cancel_cause()
            session.pending_signal_action = ""
            await session._handle_cancel(reason)  # ruff: ignore[private-member-access]

        async def _finalize() -> None:
            if on_finalize is None:
                return
            try:
                await on_finalize()
            except Exception as error:
                logger.error(
                    "Task cleanup failed; its resources may leak", exc_info=ToolError.redact_exception(error), extra=ids
                )

        async def _run() -> None:
            nonlocal started
            started = True
            session.started_at = dt.datetime.now(dt.UTC)
            try:  # ruff: ignore[too-many-statements-in-try-clause]  # a status write failing is a failed task
                await session.set_status("running")
                await coro

                if session.module.status == ModuleStatus.FAILED:
                    # The module reported its own failure (MODULE_FAILED) instead of raising: the task failed.
                    await session.set_status("failed")
                else:
                    await session.set_status("completed")
                    session.cancellation_reason = CancellationReason.COMPLETED

            except asyncio.CancelledError:
                await _cancelled()
            except Exception as e:
                await session.set_status("failed")
                session.record_exception(e)
                logger.error("Task failed", exc_info=ToolError.redact_exception(e), extra=ids)
            finally:
                coro.close()
                session.completed_at = dt.datetime.now(dt.UTC)
                duration = (session.completed_at - session.started_at).total_seconds()
                if session.cancelled:
                    logger.info(
                        "Task done: %s in %.2f s (%s)",
                        session.status,
                        duration,
                        session.cancellation_reason.value,
                        extra=ids,
                    )
                else:
                    logger.info("Task done: %s in %.2f s", session.status, duration, extra=ids)
                await _finalize()

        async def _early_cancel() -> None:
            session.completed_at = dt.datetime.now(dt.UTC)
            await _cancelled()
            logger.info(
                "Task done: %s before it started (%s)", session.status, session.cancellation_reason.value, extra=ids
            )
            await _finalize()

        def _backstop(_: asyncio.Task[None]) -> None:
            if started:
                return
            coro.close()
            fin = asyncio.create_task(_early_cancel(), name=f"{task_id}_backstop")
            self._backstops.add(fin)
            fin.add_done_callback(self._backstops.discard)
            fin.add_done_callback(log_unhandled)

        task = asyncio.create_task(_run(), name=f"{task_id}_main")
        task.add_done_callback(_backstop)

        if session.signal_service is not None:
            listener = SharedRedisListener.singleton_or_none()
            if listener is None:
                logger.warning("Task runs without cancel signals: no signal listener is running", extra=ids)
            else:
                try:
                    listener.register(task_id, session, task)
                except Exception:
                    logger.warning(
                        "Task runs without cancel signals: its registration failed", extra=ids, exc_info=True
                    )

        return task
