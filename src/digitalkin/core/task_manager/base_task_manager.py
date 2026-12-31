"""Base task manager with common lifecycle management."""

import asyncio
import types
from abc import ABC, abstractmethod
from collections.abc import Coroutine
from typing import Any, Self

from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.logger import logger
from digitalkin.models.core.task_monitor import CancellationReason, SignalMessage, SignalType
from digitalkin.models.settings.task_manager import get_task_manager_settings
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.tool_error import ToolError


class BaseTaskManager(ABC):
    """Shared task orchestration, signaling, and cancellation logic.

    Subclasses implement local or remote execution strategies.
    """

    tasks: dict[str, asyncio.Task]
    tasks_sessions: dict[str, TaskSession]
    default_timeout: float
    _shutdown_event: asyncio.Event
    _tasks_lock: asyncio.Lock

    def __init__(self, default_timeout: float = 300.0) -> None:
        """Initialize task manager properties.

        Args:
            default_timeout: Default timeout for task operations in seconds.
        """
        settings = get_task_manager_settings()
        self.tasks = {}
        self.tasks_sessions = {}
        self.default_timeout = default_timeout
        self._shutdown_event = asyncio.Event()
        self._tasks_lock = asyncio.Lock()
        self._task_slot = asyncio.Semaphore(settings.max_concurrent_tasks)
        self._active_slots = 0
        self._system_gate = asyncio.Semaphore(settings.max_concurrent_tasks + settings.max_queued_tasks)
        self._waiting_count = 0
        self._few_slots_left = False

        logger.debug(
            "Task manager ready: %d task slots, %d queue places, cancel grace period %g s",
            settings.max_concurrent_tasks,
            settings.max_queued_tasks,
            default_timeout,
        )

    @property
    def max_concurrent_tasks(self) -> int:
        """Maximum number of concurrent tasks (from ``TaskManagerSettings``)."""
        return get_task_manager_settings().max_concurrent_tasks

    @property
    def task_count(self) -> int:
        """Number of active tasks (pending or running)."""
        return sum(1 for s in list(self.tasks_sessions.values()) if s.status in {"pending", "running"})

    @property
    def running_tasks(self) -> set[str]:
        """IDs of currently running tasks."""
        return {task_id for task_id, task in list(self.tasks.items()) if not task.done()}

    async def _cleanup_task(self, task_id: str, mission_id: str) -> None:
        """Pop the session, clean it up, release its slot. Idempotent.

        The body runs shielded: a cancel landing mid-cleanup waits for it to finish, then re-raises.

        Args:
            task_id: Task to clean up.
            mission_id: Mission associated with the task.

        Raises:
            asyncio.CancelledError: The caller was cancelled while cleanup ran.
        """
        owner = self.tasks_sessions.get(task_id)
        ids = {"mission_id": mission_id if owner is None else owner.mission_id, "task_id": task_id}

        async def _body() -> None:
            session = self.tasks_sessions.pop(task_id, None)
            self.tasks.pop(task_id, None)

            if session is None:
                return

            try:
                await session.cleanup()
            except Exception as error:
                logger.error("Task session cleanup failed", exc_info=ToolError.redact_exception(error), extra=ids)
            finally:
                self._active_slots -= 1
                self._task_slot.release()
                if get_task_manager_settings().max_queued_tasks > 0:
                    self._system_gate.release()
                logger.debug("Task session and slot released; %d tasks left", len(self.tasks_sessions), extra=ids)

        body = asyncio.create_task(_body(), name=f"{task_id}_cleanup")
        try:
            await asyncio.shield(body)
        except asyncio.CancelledError:
            if body.cancelled():
                raise
            logger.debug("Cancel received during the task cleanup; the cleanup finishes first", extra=ids)
            await asyncio.wait({body})
            raise

    async def _validate_task_creation(self, task_id: str, coro: Coroutine[Any, Any, None]) -> None:
        """Validate task creation preconditions.

        Args:
            task_id: The ID of the task to create
            coro: The coroutine to execute

        Raises:
            ValueError: If task_id already exists
        """
        if task_id in self.tasks_sessions:
            coro.close()
            msg = f"Task {task_id} already exists"
            raise ValueError(msg)

    async def _acquire_task_slot(self, coro: Coroutine[Any, Any, None]) -> None:
        """Acquire a task slot, queueing if necessary.

        Args:
            coro: The coroutine to close if admission is denied.

        Raises:
            RuntimeError: If the system is at full capacity, or the manager was shut down.
        """
        if get_task_manager_settings().max_queued_tasks > 0:
            await self._acquire_with_queue(coro)
        else:
            await self._acquire_direct(coro)
        if self._shutdown_event.is_set():
            # A caller that waited for a slot through shutdown would start a task nothing cancels any more.
            self._release_admission()
            coro.close()
            msg = "Task manager is shut down"
            raise RuntimeError(msg)

    async def _acquire_direct(self, coro: Coroutine[Any, Any, None]) -> None:
        """Legacy path: single semaphore with timeout (DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS=0).

        Raises:
            RuntimeError: If no slot becomes available within ``DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT``
                (defaults to 30 s).
        """
        settings = get_task_manager_settings()
        try:
            await asyncio.wait_for(self._task_slot.acquire(), timeout=settings.task_wait_timeout)
        except TimeoutError:
            coro.close()
            msg = (
                f"Maximum concurrent tasks ({settings.max_concurrent_tasks}) reached, "
                f"waited {settings.task_wait_timeout}s"
            )
            raise RuntimeError(msg) from None
        except BaseException:
            coro.close()
            raise

        self._take_slot(settings.max_concurrent_tasks)

    async def _acquire_with_queue(self, coro: Coroutine[Any, Any, None]) -> None:
        """Queue-based admission: enter system gate, then wait for execution slot.

        Raises:
            RuntimeError: If the system gate stays full past ``DIGITALKIN_TASK_MANAGER_ADMISSION_TIMEOUT`` (defaults
                to 5 s), or no slot frees within ``DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT`` (defaults to 600 s).
        """
        settings = get_task_manager_settings()
        max_conc = settings.max_concurrent_tasks
        total_capacity = max_conc + settings.max_queued_tasks

        try:
            await asyncio.wait_for(self._system_gate.acquire(), timeout=settings.admission_timeout)
        except TimeoutError:
            coro.close()
            msg = (
                f"System at full capacity ({total_capacity} tasks admitted), "
                f"rejected after {settings.admission_timeout}s"
            )
            raise RuntimeError(msg) from None

        self._waiting_count += 1
        if self._task_slot.locked():
            logger.info("Task queued: all %d slots are busy, %d tasks waiting", max_conc, self._waiting_count)
        try:
            await asyncio.wait_for(self._task_slot.acquire(), timeout=settings.queue_slot_timeout)
        except TimeoutError:
            self._system_gate.release()
            coro.close()
            msg = f"Queued task waited {settings.queue_slot_timeout}s for execution slot, giving up"
            raise RuntimeError(msg) from None
        except BaseException:
            self._system_gate.release()
            coro.close()
            raise
        finally:
            self._waiting_count -= 1

        self._take_slot(max_conc)

    def _take_slot(self, max_conc: int) -> None:
        """Count an acquired slot; warn when fewer than 20 % become free, not again until more than that were.

        Args:
            max_conc: Number of execution slots.
        """
        self._active_slots += 1
        available = max_conc - self._active_slots
        few = available < max_conc * 2 // 10
        if few and not self._few_slots_left:
            logger.warning("Few task slots left: %d of %d free", available, max_conc)
        self._few_slots_left = few

    def _release_admission(self) -> None:
        """Undo one admission acquired by ``_acquire_task_slot`` but never registered.

        Mirrors ``_cleanup_task``'s slot accounting — releases the execution slot,
        decrements the active counter, and frees the system gate.
        """
        self._active_slots -= 1
        self._task_slot.release()
        if get_task_manager_settings().max_queued_tasks > 0:
            self._system_gate.release()

    def _create_session(
        self,
        task_id: str,
        mission_id: str,
        module: BaseModule,
    ) -> TaskSession:
        """Create task session.

        Args:
            task_id: The ID of the task
            mission_id: The ID of the mission
            module: The module instance

        Returns:
            TaskSession instance
        """
        session = TaskSession(
            task_id=task_id,
            mission_id=mission_id,
            module=module,
        )
        self.tasks_sessions[task_id] = session
        return session

    @abstractmethod
    async def create_task(
        self,
        task_id: str,
        mission_id: str,
        module: BaseModule,
        coro: Coroutine[Any, Any, None],
    ) -> None:
        """Create and manage a new task.

        Subclasses implement specific execution strategies.

        Args:
            task_id: Unique identifier for the task
            mission_id: Mission identifier
            module: Module instance to execute
            coro: Coroutine to execute

        Raises:
            ValueError: If task_id duplicated
            RuntimeError: If admission is refused (full capacity, slot wait timed out) or the manager was shut down.
        """
        ...

    async def send_signal(self, task_id: str, mission_id: str, signal_type: str, payload: dict) -> bool:
        """Send signal to a specific task.

        Args:
            task_id: The ID of the task
            mission_id: The ID of the mission
            signal_type: Type of signal to send
            payload: Signal payload

        Returns:
            True if the signal was sent successfully, False otherwise
        """
        if task_id not in self.tasks_sessions:
            logger.warning(
                "Signal %s not sent: the task is not registered here",
                signal_type,
                extra={"mission_id": mission_id, "task_id": task_id},
            )
            return False

        session = self.tasks_sessions[task_id]
        if session.signal_service is None:
            logger.warning(
                "Signal %s not sent: the task has no signal service",
                signal_type,
                extra={"mission_id": session.mission_id, "task_id": task_id},
            )
            return False
        logger.debug("Sending signal %s", signal_type, extra={"mission_id": session.mission_id, "task_id": task_id})
        await session.signal_service.send_signal(
            task_id,
            SignalMessage(
                task_id=task_id,
                mission_id=mission_id,
                setup_id=session.setup_id,
                setup_version_id=session.setup_version_id,
                action=SignalType[signal_type.upper()],
                payload=payload,
            ).model_dump(exclude_none=True),
        )
        return True

    async def cancel_task(self, task_id: str, mission_id: str, grace_period: float | None = None) -> bool:
        """Cancel a task with graceful shutdown and fallback.

        The cancel signal is published first; a task still running after ``grace_period`` is cancelled locally and
        recorded as ``TIMEOUT`` unless a cause was already set, then waited for at most ``grace_period`` again. A
        signal that cannot be published cancels the task locally at once. A task that swallows the cancel is
        abandoned: its session and slot stay, and its own end releases them.

        Args:
            task_id: The ID of the task to cancel
            mission_id: The ID of the mission
            grace_period: Optional seconds of each of the two waits, so the call lasts at most twice this.
                Defaults to ``default_timeout``.

        Returns:
            True once the task ended (or was unknown) and its session and slot were released; False when the
            task still runs 2 x ``grace_period`` after the request.
        """
        session = self.tasks_sessions.get(task_id)
        ids = {"mission_id": mission_id if session is None else session.mission_id, "task_id": task_id}
        task = self.tasks.get(task_id)
        if task is None:
            if task_id in self.tasks_sessions:
                # No local asyncio task (a remote worker runs it): the signal is the only way to reach it.
                try:
                    await self.send_signal(task_id, mission_id, "cancel", {})
                except Exception:
                    logger.exception("Cancel signal not published; the task may still run remotely", extra=ids)
            else:
                logger.warning("Nothing to cancel: the task is not registered here", extra=ids)
            await self._cleanup_task(task_id, mission_id)
            return True

        grace_period = grace_period or self.default_timeout
        logger.debug("Cancelling the task, grace period %g s", grace_period, extra=ids)

        try:
            await self.send_signal(task_id, mission_id, "cancel", {})
        except Exception:
            # Releasing the session here would leave the task running without it: cancel it locally instead.
            logger.exception("Cancel signal not published; cancelling the task locally", extra=ids)
            session = self.tasks_sessions.get(task_id)
            if session is not None and not session.pending_signal_action:
                session.pending_signal_action = "cancel"
            task.cancel()

        # asyncio.wait never cancels the task nor raises its CancelledError: a timeout is told apart from an end.
        await asyncio.wait({task}, timeout=grace_period)
        if not task.done():
            session = self.tasks_sessions.get(task_id)
            if session is not None and session.cancellation_reason == CancellationReason.UNKNOWN:
                session.cancellation_reason = CancellationReason.TIMEOUT
            logger.warning("Task still running %g s after its cancel; forcing it", grace_period, extra=ids)
            task.cancel()
            await asyncio.wait({task}, timeout=grace_period)
            if not task.done():
                logger.error(
                    "Task still running %g s after the forced cancel; abandoned with its session and slot",
                    grace_period,
                    extra=ids,
                )
                return False

        await self._cleanup_task(task_id, mission_id)
        return True

    async def clean_session(self, task_id: str, mission_id: str) -> bool:
        """Force cleanup of task session, cancelling the task if still running.

        Args:
            task_id: The ID of the task
            mission_id: The ID of the mission

        Returns:
            True if the session was cleaned; False when the task is unknown, or when it swallowed the cancel and
            was abandoned (``cancel_task`` returned False): its own end then releases the session.
        """
        if task_id not in self.tasks_sessions:
            logger.warning(
                "No session to clean: the task is not registered here",
                extra={"mission_id": mission_id, "task_id": task_id},
            )
            return False

        if (task := self.tasks.get(task_id)) is not None and not task.done():
            if not await self.cancel_task(mission_id=mission_id, task_id=task_id):
                return False
        else:
            await self._cleanup_task(task_id, mission_id)

        return True

    async def cancel_all_tasks(
        self, mission_id: str, grace_period: float | None = None
    ) -> dict[str, bool | BaseException]:
        """Cancel all running tasks.

        Args:
            mission_id: The ID of the mission
            grace_period: Seconds each task gets to stop before it is force-cancelled
                (``default_timeout`` when omitted).

        Returns:
            Dictionary mapping task_id to True (ended, session released) or False (abandoned, or the cancel raised)
        """
        grace_period = grace_period or self.default_timeout
        task_ids = list(self.running_tasks)
        missions = {task_id: session.mission_id for task_id, session in self.tasks_sessions.items()}

        cancel_coros = [
            self.cancel_task(
                task_id=task_id,
                mission_id=mission_id,
                grace_period=grace_period,
            )
            for task_id in task_ids
        ]
        results_list = await asyncio.gather(*cancel_coros, return_exceptions=True)

        results: dict[str, bool | BaseException] = {}
        for task_id, result in zip(task_ids, results_list):
            if isinstance(result, Exception):
                logger.error(
                    "Task cancel failed",
                    exc_info=ToolError.redact_exception(result),
                    extra={"mission_id": missions.get(task_id, mission_id), "task_id": task_id},
                )
                results[task_id] = False
            else:
                results[task_id] = result

        return results

    async def shutdown(self, mission_id: str, grace_period: float = 30.0) -> None:
        """Graceful shutdown of all tasks.

        Args:
            mission_id: The ID of the mission
            grace_period: Seconds each task gets to stop before it is force-cancelled
        """
        logger.debug(
            "Task manager stopping: %d tasks to cancel, grace period %g s", len(self.running_tasks), grace_period
        )

        self._shutdown_event.set()

        for session in self.tasks_sessions.values():
            if session.cancellation_reason == CancellationReason.UNKNOWN:
                session.cancellation_reason = CancellationReason.SHUTDOWN

        results = await self.cancel_all_tasks(mission_id, grace_period)

        remaining_sessions = list(self.tasks_sessions.keys())
        if remaining_sessions:
            logger.debug("Cleaning up the task sessions left after the cancels: %s", remaining_sessions)
            # asyncio.wait, not wait_for: a cleanup is shielded, so cancelling its wait would wait on it again.
            cleanups = asyncio.gather(
                *[self._cleanup_task(task_id, mission_id) for task_id in remaining_sessions], return_exceptions=True
            )
            _, stuck = await asyncio.wait({cleanups}, timeout=grace_period)
            if stuck:
                logger.error(
                    "Not all of these task sessions were cleaned up within %g s: %s",
                    grace_period,
                    remaining_sessions,
                )

        failed = sum(1 for success in results.values() if not success)
        logger.info("Task manager stopped: %d tasks cancelled, %d not stopped", len(results) - failed, failed)

    async def __aenter__(self) -> Self:
        """Enter async context manager.

        Returns:
            Self for use in async with statements
        """
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: types.TracebackType | None,
    ) -> None:
        """Exit async context manager and clean up resources.

        Args:
            exc_type: Exception type if an exception occurred
            exc_val: Exception value if an exception occurred
            exc_tb: Exception traceback if an exception occurred
        """
        await self.shutdown(mission_id="context_manager_cleanup")
