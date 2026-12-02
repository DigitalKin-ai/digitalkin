"""In-process module manager.

Task output goes to the task's Redis Stream through the ``ModuleRunner`` callback;
the in-memory session queue serves config setup only.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Any

import grpc

from digitalkin.core.common import ModuleFactory
from digitalkin.core.job_manager.base_job_manager import BaseJobManager
from digitalkin.core.profiling.step_timer import StepTimer
from digitalkin.core.task_manager.local_task_manager import LocalTaskManager
from digitalkin.core.task_manager.redis.redis_outbox import RedisOutbox
from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.logger import logger
from digitalkin.models.module.base_types import InputModelT, OutputModelT, SetupModelT
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.settings.task_manager import get_job_manager_settings
from digitalkin.services.task_manager.redis_task_manager import RedisTaskManager

if TYPE_CHECKING:
    from collections.abc import Callable

    from digitalkin.core.task_manager.redis.redis_client import RedisClient
    from digitalkin.models.services.services import ServicesMode
    from digitalkin.modules._base_module import BaseModule


class SingleJobManager(BaseJobManager[InputModelT, OutputModelT, SetupModelT]):
    """Runs module instances in this process, up to the task manager's slot and queue limits.

    It provides functionality to create, stop, and monitor module jobs, as well as
    to handle their output data.
    """

    _redis_client: RedisClient
    _config_sessions: dict[str, TaskSession]

    def __init__(
        self,
        module_class: type[BaseModule],
        services_mode: ServicesMode,
        redis_client: RedisClient,
        default_timeout: float = 300.0,
    ) -> None:
        """Initialize the job manager.

        Concurrency and setup-timeout come from
        ``JobManagerSettings`` and ``TaskManagerSettings``.

        Args:
            module_class: The class of the module to be managed.
            services_mode: The mode of operation for the services (LOCAL or REMOTE).
            default_timeout: Default timeout for task operations. Defaults to 300 s.
            redis_client: Redis client for signal delivery and stream persistence.
        """
        task_manager = LocalTaskManager(default_timeout)
        super().__init__(module_class, services_mode, task_manager)

        self._lock = asyncio.Lock()
        self._redis_client = redis_client
        # Config-setup sessions hold no task slot, so they stay out of tasks_sessions/_cleanup_task.
        self._config_sessions = {}
        # task-id-stateless; safe to share across preload_instance calls.
        self._redis_task_manager = RedisTaskManager(self._redis_client)
        self._outbox = RedisOutbox(self._redis_client)
        self._recovery: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Start resending, in the background, the costs a stopped process left in the outbox."""
        self._recovery = asyncio.create_task(self._recover_costs(), name="cost-outbox-recovery")

    async def _recover_costs(self) -> None:
        """Resend the outbox's costs through a cost strategy of this module's services; never raises."""
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            cost = self.module_class.services_config.init_strategy("cost", "", "", "")
            cost.outbox = self._outbox
            try:
                await cost.recover()
            finally:
                await cost.close()
        except Exception:
            logger.warning("Cost outbox recovery failed; what was not resent stays in the outbox", exc_info=True)

    async def stop(self) -> None:
        """Stop the outbox recovery, cancel every running task (10 s grace), then release the shared Redis listener."""
        if self._recovery is not None:
            self._recovery.cancel()
            await asyncio.gather(self._recovery, return_exceptions=True)
        try:
            await self.shutdown(mission_id="server_shutdown", grace_period=10.0)
        finally:
            await self._redis_task_manager.close()

    async def generate_config_setup_module_response(self, job_id: str) -> SetupModelT | ModuleCodeModel:
        """Generate a stream consumer for a module's output data.

        This method creates an asynchronous generator that streams output data
        from a specific module job. If the module does not exist, it generates
        an error message.

        Args:
            job_id: The unique identifier of the job.

        Returns:
            SetupModelT | ModuleCodeModel: the SetupModelT object fully processed.
        """
        if (session := self._config_sessions.get(job_id)) is None:
            return ModuleCodeModel(
                code=str(grpc.StatusCode.NOT_FOUND),
                message=f"Module {job_id} not found",
            )

        logger.debug("Module %s found: %s", job_id, session.module)
        try:
            timeout = get_job_manager_settings().config_setup_timeout
            return await asyncio.wait_for(session.queue.get(), timeout=timeout)
        except TimeoutError:
            timeout = get_job_manager_settings().config_setup_timeout
            logger.error("Timeout waiting for config setup response from module %s", job_id)
            return ModuleCodeModel(
                code=str(grpc.StatusCode.DEADLINE_EXCEEDED),
                message=f"Module {job_id} did not respond within {timeout} seconds",
            )
        finally:
            self._config_sessions.pop(job_id, None)
            try:
                await session.cleanup()
            except Exception:
                logger.exception("Config setup session cleanup failed", extra={"job_id": job_id})

    async def create_config_setup_instance_job(
        self,
        config_setup_data: SetupModelT,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        request_metadata: dict[str, str] | None = None,
    ) -> str:
        """Create and start a new module setup configuration job.

        Args:
            config_setup_data: The input data required to start the job.
            mission_id: The mission ID associated with the job.
            setup_id: The setup ID associated with the module.
            setup_version_id: The setup ID.
            request_metadata: gRPC request metadata (headers) to forward to the module.

        Returns:
            str: The unique identifier (job ID) of the created job.

        Raises:
            Exception: If the module fails to start.
        """
        job_id = str(uuid.uuid4())
        module = ModuleFactory.create_module_instance(
            self.module_class, job_id, mission_id, setup_id, setup_version_id, request_metadata=request_metadata
        )
        session = TaskSession(job_id, mission_id, module)
        self._config_sessions[job_id] = session
        logger.info("config session tracked outside task slots", extra={"task_id": job_id})

        timeout = get_job_manager_settings().config_setup_timeout
        try:
            # The answer is queued as the module gives it: a ``ModuleCodeModel`` is a failure, a setup model never
            # is, whatever its fields (a dumped dict could not tell them apart).
            await asyncio.wait_for(module.start_config_setup(config_setup_data, session.queue.put), timeout=timeout)
            logger.debug("Module %s (%s) started successfully", job_id, module.name)
        except TimeoutError:  # not the builtin before Python 3.11
            # TODO(validate): CONFIG-SETUP-TIMEOUT a module that does not answer is DEADLINE_EXCEEDED after the timeout
            logger.warning(
                "[VALIDATE CONFIG-SETUP-TIMEOUT] config setup did not answer within %ss",
                timeout,
                extra={"task_id": job_id},
            )
            session.queue.put_nowait(
                ModuleCodeModel(
                    code=str(grpc.StatusCode.DEADLINE_EXCEEDED),
                    message=f"Module {job_id} did not respond within {timeout} seconds",
                )
            )
        except BaseException:
            self._config_sessions.pop(job_id, None)
            try:
                await session.cleanup()
            except Exception:
                logger.debug("Session cleanup failed during error handling", exc_info=True)
            logger.exception("Failed to start module", extra={"task_id": job_id})
            raise
        return job_id

    async def preload_instance(
        self,
        setup_data: SetupModelT,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        callback: Callable,
        request_metadata: dict[str, str] | None = None,
        job_id: str | None = None,
        tool_cache: Any = None,
        setup: Any = None,
        invalidate_setup: Callable[[], None] | None = None,
    ) -> tuple[Any, str, Callable]:
        """Build a module instance and run its idempotent ``prepare()``.

        Lets the orchestrator pay init costs in parallel with the
        consumer's first reply.

        Args:
            setup_data: Setup configuration.
            mission_id: Mission ID.
            setup_id: Setup ID.
            setup_version_id: Setup version ID.
            callback: Output callback the module streams to.
            request_metadata: gRPC request headers.
            job_id: Optional externally-provided job ID.
            tool_cache: Pre-resolved ToolCache.
            setup: Borrowed SetupStrategy (servicer's shared instance); wired
                before ``prepare()`` so ``initialize()`` can build setup toolkits.
            invalidate_setup: Callback clearing the servicer's setup cache after
                an agent-driven setup edit; installed on ``context.callbacks``.

        Returns:
            ``(module, job_id, callback)``.
        """
        timer = StepTimer()
        job_id = job_id or str(uuid.uuid4())
        module = ModuleFactory.create_module_instance(
            self.module_class,
            job_id,
            mission_id,
            setup_id,
            setup_version_id,
            request_metadata=request_metadata,
            tool_cache=tool_cache,
        )
        timer.mark("factory_create")

        module.context.task_manager = self._redis_task_manager
        module.context.cost.outbox = self._outbox
        # Borrowed services must be wired before prepare(): initialize() runs
        # inside prepare() and is where modules build their toolkits.
        if setup is not None:
            module.context.setup = setup
        if invalidate_setup is not None:
            module.context.callbacks.invalidate_setup = invalidate_setup
        timer.mark("redis_task_manager")

        try:
            await module.prepare(setup_data, callback)
        except BaseException:
            # stop() is skipped: its stream.end would land before the caller's stream.error.
            logger.warning("prepare failed; releasing instance", extra={"task_id": job_id})
            try:
                await module.cleanup()
            finally:
                await module.context.cleanup()
            raise
        timer.mark("prepare")
        timer.log("preload_instance", task_id=job_id)
        return module, job_id, callback

    async def run_instance(
        self,
        module: Any,
        job_id: str,
        mission_id: str,
        input_data: InputModelT,
        setup_data: SetupModelT,
        callback: Callable,
    ) -> str:
        """Run a pre-prepared module instance with input.

        ``module`` must come from :meth:`preload_instance`. Schedules
        the run in the task manager and returns the job_id.

        Args:
            module: Pre-prepared module instance.
            job_id: Job/task ID assigned by ``preload_instance``.
            mission_id: Mission ID for task manager scoping.
            input_data: The first input (the query) to feed ``run()``.
            setup_data: The setup the instance was prepared with.
            callback: Output callback (already attached to context).

        Returns:
            The ``job_id`` (echoed for caller convenience).
        """
        timer = StepTimer()
        await self.create_task(
            job_id,
            mission_id,
            module,
            module.start(input_data, setup_data, callback, done_callback=None),
        )
        timer.mark("create_task")
        timer.log("run_instance", task_id=job_id)
        logger.info("Managed task started: '%s'", job_id, extra={"task_id": job_id})
        return job_id

    async def list_modules(self) -> dict[str, dict[str, Any]]:
        """List all modules along with their statuses.

        Returns:
            dict[str, dict[str, Any]]: A dictionary containing information about all modules and their statuses.
        """
        return {
            job_id: {
                "name": session.module.name,
                "status": session.module.status,
                "class": session.module.__class__.__name__,
            }
            for job_id, session in self.tasks_sessions.items()
            if session.module is not None
        }
