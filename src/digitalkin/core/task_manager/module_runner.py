"""Module runner invoked by the dial-back orchestrator."""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

from ag_ui.core import RunErrorEvent
from google.protobuf import json_format, struct_pb2
from pydantic import ValidationError
from redis.exceptions import RedisError, ResponseError

from digitalkin.core.profiling.step_timer import StepTimer
from digitalkin.core.profiling.task_profiler import TaskProfiler
from digitalkin.core.task_manager.output_trace import OutputTrace
from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.logger import logger
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.events import RunErrorCode
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.ag_ui import AgUiOutput, AgUiRunErrorOutput
from digitalkin.models.module.base_types import DataModel
from digitalkin.models.module.module import ModuleStatus
from digitalkin.models.module.utility import (
    EndOfStreamOutput,
    StreamCancelledOutput,
    StreamFrame,
    StreamHeartbeatOutput,
)
from digitalkin.models.services.storage import BaseRole
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.profiling import ProfilerMode, get_profiling_settings
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.setup.exceptions import SetupNotFoundError
from digitalkin.services.user_profile.exceptions import UserProfileServiceError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from digitalkin.core.task_manager.redis.redis_client import RedisClient
    from digitalkin.grpc_servers.module_servicer import ModuleServicer


class ModuleRunner:
    """Run one task end-to-end: setup → module instance → output drain."""

    _redis_client: RedisClient
    _servicer: ModuleServicer

    def __init__(self, redis_client: RedisClient, servicer: ModuleServicer) -> None:
        """Initialize the runner.

        Args:
            redis_client: Redis used to write module outputs.
            servicer: ModuleServicer for setup and job management.
        """
        self._redis_client = redis_client
        self._servicer = servicer
        # Running tasks whose stream the gateway already ended: their outputs are dropped, never written after EOS.
        self._ended_streams: set[str] = set()

    def cancel(self, task_id: str, reason: CancellationReason, *, stream_ended: bool = False) -> bool:
        """Cancel a task running in this process, recording ``reason`` as its cause.

        A later cancel signal for the task is a no-op, as after any signalled cancel.

        Args:
            task_id: Task to cancel.
            reason: Cause carried by the task's ``stream.cancelled``.
            stream_ended: The gateway already wrote the stream's terminator: the task's last outputs
                (``stream.cancelled``, ``stream.end``) are dropped instead of following it.

        Returns:
            True when a running task was cancelled; False when none runs here or it is already being cancelled.
        """
        task = self._servicer.job_manager.tasks.get(task_id)
        session = self._servicer.job_manager.tasks_sessions.get(task_id)
        if task is None or session is None or task.done() or session.pending_signal_action:
            return False
        if stream_ended:
            self._ended_streams.add(task_id)
            task.add_done_callback(lambda _: self._ended_streams.discard(task_id))
        session.pending_signal_action = "cancel"
        session.cancellation_reason = reason
        task.cancel()
        return True

    async def run(  # ruff: ignore[complex-structure, too-many-branches, too-many-locals, too-many-statements]
        self,
        query: struct_pb2.Struct,
        *,
        task_id: str,
        setup_id: str,
        mission_id: str,
        on_fatal: Callable[[StreamErrorCode, str], Awaitable[None]],
    ) -> None:
        """Execute one module task to completion.

        Args:
            query: First input Struct received from the consumer.
            task_id: Task identifier (stream key ``task:{task_id}:stream``).
            setup_id: Setup identifier.
            mission_id: Mission identifier (logging context).
            on_fatal: Async callback ``(code, message)`` invoked on
                unhandled exception; the caller writes ``stream.error`` + EOS.

        Raises:
            asyncio.CancelledError: The runner was cancelled; re-raised after cleanup.
        """
        log_extra = {"task_id": task_id, "setup_id": setup_id, "mission_id": mission_id}
        stream_key = f"task:{task_id}:stream"
        timer = StepTimer()
        # Bind IDs so every downstream gRPC call (registry/storage/cost/...) and
        # log record made during this task carries them via the interceptors/filter.
        ctx_token = RequestContext.bind(task_id=task_id, setup_id=setup_id, mission_id=mission_id)

        # Construct profiler outside try so finally can always stop it.
        profiling = get_profiling_settings()
        profiler_mode = (
            ProfilerMode(profiling.profiler)
            if profiling.profiler in {p.value for p in ProfilerMode}
            else ProfilerMode.NONE
        )
        profiler = TaskProfiler(task_id=task_id, mode=profiler_mode, output_dir=profiling.profile_output_dir)

        module: Any = None
        module_task: asyncio.Task[Any] | None = None
        created = False
        eos_written = False
        cancel_reason: str | None = None
        runner_start_ns = time.perf_counter_ns()
        first_logged = False
        seq = 0
        stream_settings = get_gateway_settings().stream
        stream_maxlen = stream_settings.redis_stream_maxlen
        idem_key = f"idem:{task_id}"
        idem_ttl = get_redis_settings().idem_ttl
        last_write_ns = time.monotonic_ns()
        # One write at a time: concurrent sends land in Redis in the order of their seq.
        write_lock = asyncio.Lock()
        trace = OutputTrace(log_extra) if DebugValue.enabled() else None

        async def _on_output(output_data: Any) -> None:  # ruff: ignore[complex-structure]
            nonlocal first_logged, seq, eos_written, last_write_ns
            last_write_ns = time.monotonic_ns()
            data = output_data.model_dump(mode="json")
            is_eos = isinstance(StreamFrame.classify(data), EndOfStreamOutput)
            async with write_lock:
                if task_id in self._ended_streams:
                    eos_written = True
                if eos_written:
                    if is_eos:
                        logger.debug("Second stream.end not written", extra=log_extra)
                    else:
                        # A reader stops at stream.end: an entry written after it would never be read. Logged by
                        # type and size: the output is module content.
                        logger.warning(
                            "Output dropped, the stream already ended: %s, %d bytes",
                            type(output_data).__name__,
                            len(json.dumps(data, default=str)),
                            extra=log_extra,
                        )
                    if not is_eos:
                        logger.debug("Dropped output: %s", DebugValue(output_data), extra=log_extra)
                    return
                if is_eos:
                    if trace is not None:
                        trace.close()
                    await self._redis_client.xadd(stream_key, {"eos": b"true"})
                    eos_written = True
                    await self._redis_client.expire(stream_key, stream_settings.redis_stream_ttl)
                    await self._redis_client.expire(idem_key, stream_settings.redis_stream_ttl)
                    return

                seq += 1
                s = struct_pb2.Struct()
                s.update(data)
                # Sliding TTLs: every output re-arms stream + idem in the same round trip until EOS.
                pipe = self._redis_client.pipeline()
                pipe.xadd(
                    stream_key,
                    {"pb": s.SerializeToString(), "seq": str(seq)},
                    maxlen=stream_maxlen,
                    approximate=True,
                )
                pipe.expire(stream_key, stream_settings.redis_stream_initial_ttl)
                pipe.expire(idem_key, idem_ttl)
                try:
                    await pipe.execute()
                except ResponseError:
                    # Redis refused the transaction (EXECABORT, OOM, WRONGTYPE): nothing landed, so the seq is
                    # given back and the stored seqs stay gapless.
                    seq -= 1
                    logger.debug(
                        "Output write refused by Redis; seq %d goes to the next output", seq + 1, extra=log_extra
                    )
                    raise
                except BaseException as exc:
                    # A timeout, a dropped connection or a cancel may come after EXEC landed: the seq stays taken.
                    # A gap reads as a trimmed stream; a reused seq would hide the next output from a resume.
                    logger.debug(
                        "Output write interrupted (%s), it may have landed; seq %d is not reused",
                        type(exc).__name__,
                        seq,
                        extra=log_extra,
                    )
                    raise
                if trace is not None:
                    trace.add(seq, output_data, data)
            if not first_logged:
                logger.debug(
                    "First output written %.0f ms after the start of the run",
                    (time.perf_counter_ns() - runner_start_ns) / 1e6,
                    extra=log_extra,
                )
                first_logged = True

        async def _heartbeat() -> None:
            interval_s = get_module_settings().heartbeat_interval_s
            while not eos_written:
                # Sleep only the rest of the silence window, so no gap exceeds one interval.
                remaining_s = interval_s - (time.monotonic_ns() - last_write_ns) / 1e9
                if remaining_s > 0:
                    await asyncio.sleep(remaining_s)
                    continue
                run = None if module is None else module.context.agui_run
                try:
                    if run is not None and run.open:
                        await run.update(module.context, (("run", "heartbeatAt"), run.now_ms()))
                    else:
                        await _on_output(
                            DataModel[StreamHeartbeatOutput](
                                root=StreamHeartbeatOutput(), annotations={"role": BaseRole.SYSTEM}
                            )
                        )
                except Exception as exc:
                    # The beat task is never awaited: log here or the failure is lost. One failed write (a Redis
                    # blip) must not silence the task for good: the next beat is a full interval later.
                    logger.warning(
                        "Heartbeat failed; the next one is in %g s",
                        interval_s,
                        exc_info=ToolError.redact_exception(exc),
                        extra=log_extra,
                    )
                    await asyncio.sleep(interval_s)

        async def _fatal(code: StreamErrorCode, message: str) -> None:
            if created or eos_written:
                # The running task, or the stream.end already written, ends the stream: a second terminator would
                # follow it. The code only: the failure was just logged, and its text can quote the module.
                logger.warning(
                    "Stream error not sent, %s: %s",
                    "the stream already ended" if eos_written else "the running task ends the stream",
                    code.value,
                    extra=log_extra,
                )
                return
            # Under the lock: a beat being written lands before the stream.error + stream.end, none after them.
            async with write_lock:
                beat.cancel()
            await on_fatal(code, ToolError.redact(message))

        # The gateway's dial-back idle guard runs from the seed: setup, preload and the slot wait beat too.
        beat = asyncio.create_task(_heartbeat(), name=f"{task_id}_heartbeat")
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            timer.mark("entry")
            profiler.start()

            try:  # ruff: ignore[too-many-statements-in-try-clause]
                setup_version = await self._servicer.resolve_setup(setup_id, mission_id)
                timer.mark("setup_resolve")

                setup_data = await self._servicer.module_class.create_setup_model(setup_version.content)
                timer.mark("setup_model")
                logger.debug(
                    "Version %s of setup %s: %s", setup_version.id, setup_id, DebugValue(setup_data), extra=log_extra
                )

                tool_cache = self._servicer.get_tool_cache(setup_version.setup_id)
                if tool_cache is None:
                    registry = self._servicer._get_registry()  # ruff: ignore[private-member-access]
                    communication = self._servicer._get_communication()  # ruff: ignore[private-member-access]
                    if registry is not None and communication is not None:
                        tool_cache = await self._servicer.get_or_build_tool_cache(
                            setup_version.setup_id,
                            lambda: setup_data.build_tool_cache(registry, communication),
                        )
                timer.mark("tool_cache_lookup")
            except SetupNotFoundError as exc:
                # A missing or archived setup is the caller's error, not a module failure: no traceback.
                logger.warning(
                    "Setup %s not found: %s",
                    setup_id,
                    DebugValue.visible(exc),
                    extra=log_extra,
                )
                DebugValue.tell_failure(exc)
                await _fatal(StreamErrorCode.NOT_FOUND, f"setup not found: {setup_id}")
                return
            except UserProfileServiceError as exc:
                # The user-profile service failed or refused the access check (UNAUTHENTICATED for a task it does not
                # know): no answer on the access, and no module failure. Only resolve_setup reaches that service here.
                logger.error(
                    "Task refused: the access check of setup %s failed: %s",
                    setup_id,
                    DebugValue.visible(exc),
                    extra=log_extra,
                )
                DebugValue.tell_failure(exc)
                # The service error text carries the peer's details (an UNAVAILABLE names internal addresses): log only.
                await _fatal(StreamErrorCode.SETUP_ACCESS_CHECK_FAILED, f"access check of setup {setup_id} failed")
                return
            except ValidationError as exc:
                # Without the input values: a setup can hold credentials.
                missing_paths = [".".join(str(p) for p in e["loc"]) for e in exc.errors() if e["type"] == "missing"]
                logger.error(
                    "Setup content refused by the setup model of %s: missing fields %s, errors %s",
                    self._servicer.module_class.__name__,
                    missing_paths,
                    DebugValue.refusals(exc),
                    extra=log_extra,
                )
                DebugValue.tell_failure(exc)
                missing_summary = f" missing_fields={missing_paths}" if missing_paths else ""
                await _fatal(
                    StreamErrorCode.SETUP_VALIDATION_ERROR,
                    f"setup validation failed for {setup_id}:{missing_summary or ' see logs'}",
                )
                return

            input_dict = json_format.MessageToDict(query)
            timer.mark("struct_to_dict")

            # Only this parse is the payload's fault: a ValidationError raised later by module code is a runtime error.
            try:
                input_data = self._servicer.module_class.create_input_model(input_dict)
            except ValidationError as exc:
                top_level_keys = list(query.fields.keys())
                input_format_cls = (
                    self._servicer.module_class._extended_input_format  # ruff: ignore[private-member-access]
                    or self._servicer.module_class.input_format
                )
                model_name = input_format_cls.__name__ if input_format_cls is not None else "<unknown>"
                missing_paths = [".".join(str(p) for p in e["loc"]) for e in exc.errors() if e["type"] == "missing"]
                # Field paths and error types only: the input is the user's content.
                logger.warning(
                    "Run input refused by %s: top-level fields %s, %d bytes, missing fields %s, errors %s",
                    model_name,
                    top_level_keys,
                    query.ByteSize(),
                    missing_paths,
                    DebugValue.refusals(exc),
                    extra=log_extra,
                )
                DebugValue.tell_failure(exc)
                output_format = self._servicer.module_class.output_format
                if isinstance(output_format, type) and issubclass(output_format, AgUiOutput):
                    await _on_output(
                        AgUiOutput(
                            root=AgUiRunErrorOutput(
                                event=RunErrorEvent.model_validate({
                                    "message": "invalid run input",
                                    "code": RunErrorCode.INPUT_INVALID,
                                    "metadata": {"retryable": RunErrorCode.INPUT_INVALID.retryable},
                                })
                            )
                        )
                    )
                missing_summary = f" missing_fields={missing_paths}" if missing_paths else ""
                await _fatal(
                    StreamErrorCode.INPUT_VALIDATION_ERROR,
                    f"input validation failed for {model_name}: top_keys={top_level_keys}{missing_summary}",
                )
                return
            timer.mark("pydantic_input")

            cancel_key = f"cancel:{task_id}"
            if await self._redis_client.exists(cancel_key):
                logger.info(
                    "Task done: cancelled before it started (%s)",
                    CancellationReason.SIGNAL_SERVICE_CANCEL.value,
                    extra=log_extra,
                )
                await _on_output(
                    DataModel[StreamCancelledOutput](
                        root=StreamCancelledOutput(reason=CancellationReason.SIGNAL_SERVICE_CANCEL.value),
                        annotations={"role": BaseRole.SYSTEM},
                    )
                )
                await _on_output(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))
                return

            # Share the servicer's setup service (same instance + channel) so setup-CRUD
            # toolkits can reach it; borrowed, so context cleanup never closes it. Wired
            # inside preload_instance, before prepare()/initialize() builds the toolkits.
            module, job_id, callback = await self._servicer.job_manager.preload_instance(
                setup_data,
                mission_id=mission_id,
                setup_id=setup_version.setup_id,
                setup_version_id=setup_version.id,
                request_metadata={"x-task-id": task_id},
                job_id=task_id,
                tool_cache=tool_cache,
                callback=_on_output,
                setup=self._servicer.setup,
                invalidate_setup=self._servicer.invalidate_setup_cache,
            )
            timer.mark("preload_join")

            if await self._redis_client.exists(cancel_key):
                cancel_reason = CancellationReason.SIGNAL_SERVICE_CANCEL.value
                logger.info("Task done: cancelled before it started (%s)", cancel_reason, extra=log_extra)
                return

            await self._servicer.job_manager.run_instance(
                module=module,
                job_id=job_id,
                mission_id=mission_id,
                input_data=input_data,
                setup_data=setup_data,
                callback=callback,
            )
            created = True
            module_task = self._servicer.job_manager.tasks.get(job_id)
            if module_task is not None:
                # From here the beat lives as long as the task: its done-callback stops it.
                module_task.add_done_callback(lambda _: beat.cancel())
                if trace is not None:
                    # The gateway may end the stream itself: what waits for an end is told with the run at the latest.
                    module_task.add_done_callback(lambda _: trace.close())
            timer.mark("create_job")
            timer.log("run start", task_id)

            if await self._redis_client.exists(cancel_key):
                self.cancel(job_id, CancellationReason.SIGNAL_SERVICE_CANCEL)

        except asyncio.CancelledError:
            if not created:
                logger.info("Task done: cancelled before it started", extra=log_extra)
                await _fatal(
                    StreamErrorCode.MODULE_RUNTIME_ERROR,
                    "module runner cancelled before the task started",
                )
            raise
        except RedisError as exc:
            # The client reads the error type only; the text names the Redis host.
            logger.error("Redis error in the runner: %s", ToolError.redact_exception(exc), extra=log_extra)
            await _fatal(StreamErrorCode.REDIS_UNAVAILABLE, f"redis unavailable: {type(exc).__name__}")
        except PermissionDeniedError as exc:
            logger.warning("Access denied before the task started: %s", DebugValue.visible(exc), extra=log_extra)
            DebugValue.tell_failure(exc)
            await _fatal(StreamErrorCode.SETUP_ACCESS_DENIED, str(exc))
        except Exception as exc:
            logger.error("Unexpected error in the runner", exc_info=ToolError.redact_exception(exc), extra=log_extra)
            await _fatal(
                StreamErrorCode.MODULE_RUNTIME_ERROR,
                f"module execution failed: {type(exc).__name__}: {exc}",
            )
        finally:
            held: asyncio.CancelledError | None = None
            if module_task is None:
                # No task took the beat over: it ends with the run, after the write it may be making.
                try:
                    async with write_lock:
                        beat.cancel()
                except asyncio.CancelledError as exc:
                    # A cancel landing in that wait must neither leave the beat running nor skip the stop below.
                    beat.cancel()
                    held = exc
            if module is not None and not created and module.status not in {ModuleStatus.STOPPED, ModuleStatus.FAILED}:
                if cancel_reason is None:
                    logger.debug("Stopping the prepared module: its task never started", extra=log_extra)
                    # Only a failure path gets here, and on_fatal already wrote stream.error + EOS.
                    eos_written = True
                try:
                    await module.stop(cancel_reason)
                finally:
                    await module.context.cleanup()
            if trace is not None and module_task is None:
                trace.close()
            profiler.stop()
            RequestContext.reset(ctx_token)
            if held is not None:
                raise held
