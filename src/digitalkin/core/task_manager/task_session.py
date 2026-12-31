"""Task session lifecycle: status, cancellation, cleanup."""

from __future__ import annotations

import asyncio
import datetime as dt
import time
import traceback
from typing import TYPE_CHECKING

from digitalkin.logger import logger
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.modules.tool_error import ToolError

if TYPE_CHECKING:
    from digitalkin.modules._base_module import BaseModule
    from digitalkin.services.task_manager.task_manager_strategy import TaskManagerStrategy


class TaskSession:
    """Ephemeral in-memory lifecycle context for one task."""

    signal_service: TaskManagerStrategy | None
    module: BaseModule

    _status: str

    task_id: str
    mission_id: str

    created_at: dt.datetime
    started_at: dt.datetime | None
    completed_at: dt.datetime | None

    is_cancelled: asyncio.Event
    cancellation_reason: CancellationReason

    _last_exception: str | None
    _last_traceback: str | None
    _cleanup_done: bool

    pending_signal_action: str = ""
    last_signal_published_ns: int = 0

    def __init__(
        self,
        task_id: str,
        mission_id: str,
        module: BaseModule,
    ) -> None:
        """Initialize Task Session.

        Args:
            task_id: Unique task identifier
            mission_id: Mission identifier
            module: Module instance
        """
        # signal_service is None for config-setup TaskSessions (no signals to dispatch); see
        # SingleJobManager.create_config_setup_instance_job. Real-task sessions get it wired
        # by preload_instance setting context.task_manager before _create_session runs.
        self.signal_service = module.context.task_manager
        self.module = module
        module.task_session = self

        self._status = "pending"
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=1000)

        self.task_id = task_id
        self.mission_id = mission_id

        self.created_at = dt.datetime.now(dt.UTC)
        self.started_at = None
        self.completed_at = None

        self.is_cancelled = asyncio.Event()
        self.cancellation_reason = CancellationReason.UNKNOWN

        self._last_exception = None
        self._last_traceback = None
        self._cleanup_done = False
        self.pending_signal_action = ""
        self.last_signal_published_ns = 0

    @property
    def status(self) -> str:
        """Current task status. Use ``set_status()`` to update."""
        return self._status

    async def set_status(self, value: str) -> None:
        """Set status.

        Args:
            value: New status (e.g., "running", "completed", "cancelled").
        """
        self._status = value

    @property
    def cancelled(self) -> bool:
        """Task cancellation status."""
        return self.is_cancelled.is_set()

    @property
    def setup_id(self) -> str:
        """The setup_id from the module context."""
        return self.module.context.session.setup_id

    @property
    def setup_version_id(self) -> str:
        """The setup_version_id from the module context."""
        return self.module.context.session.setup_version_id

    @property
    def session_ids(self) -> dict[str, str]:
        """All session IDs from the module context for structured logging."""
        return self.module.context.session.current_ids()

    def record_exception(self, exc: Exception) -> None:
        """Record exception details for logging.

        Args:
            exc: The exception that caused the task to fail.
        """
        self._last_exception = str(exc)
        self._last_traceback = traceback.format_exc()

    def cancel_cause(self) -> CancellationReason:
        """Why the task is being cancelled, readable while its coroutine still unwinds.

        ``cancellation_reason`` is only final once the task has ended, after the module stopped;
        this reads the same inputs in the same order: a ``stop`` signal, a reason the manager set
        (timeout, shutdown), then a ``cancel`` signal.

        Returns:
            The cause, ``UNKNOWN`` when nothing recorded one.
        """
        if self.pending_signal_action == "stop":
            return CancellationReason.SIGNAL_SERVICE_STOP
        if self.cancellation_reason not in {CancellationReason.UNKNOWN, CancellationReason.COMPLETED}:
            return self.cancellation_reason
        if self.pending_signal_action == "cancel":
            return CancellationReason.SIGNAL_SERVICE_CANCEL
        return CancellationReason.UNKNOWN

    async def _handle_cancel(self, reason: CancellationReason = CancellationReason.UNKNOWN) -> None:
        """Mark the task cancelled with ``reason``. Idempotent.

        ``stop`` and ``cancel`` signals both land here: ``stop`` is a hard cancel that
        differs only by ``CancellationReason.SIGNAL_SERVICE_STOP``.

        Args:
            reason: The reason for cancellation (signal, cleanup, etc.)
        """
        if self.cancelled:
            logger.debug(
                "Cancel ignored (%s): the task is already cancelled (%s)",
                reason.value,
                self.cancellation_reason.value,
                extra=self.session_ids,
            )
            return

        self.cancellation_reason = reason
        await self.set_status("cancelled")
        self.is_cancelled.set()

        pub_ns = self.last_signal_published_ns
        self.last_signal_published_ns = 0
        if pub_ns:
            logger.debug(
                "Task cancelled %.2f ms after its signal was sent",
                (time.time_ns() - pub_ns) / 1e6,
                extra=self.session_ids,
            )

    async def cleanup(self) -> None:
        """Drain queue, stop the module, then release its services. Idempotent once it completes."""
        ids = {"task_id": self.task_id, "mission_id": self.mission_id}

        if self._cleanup_done:
            return

        try:
            while not self.queue.empty():
                answer = self.queue.get_nowait()
                logger.debug("Unread answer dropped: %s", type(answer).__name__, extra=ids)
                self.queue.task_done()
        except asyncio.QueueEmpty:
            pass

        if self.module is not None:
            try:
                await self.module.stop(self.cancellation_reason.value if self.cancelled else None)
            except Exception as error:
                logger.error(
                    "Module stop failed during the task cleanup", exc_info=ToolError.redact_exception(error), extra=ids
                )

            if self.module.context is not None:
                try:
                    await self.module.context.cleanup()
                except Exception as error:
                    logger.error("Module context cleanup failed", exc_info=ToolError.redact_exception(error), extra=ids)

        self._cleanup_done = True
        self.module = None  # type: ignore[assignment]
