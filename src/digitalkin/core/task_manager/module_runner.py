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

        async def _on_output(output_data: Any) -> None:
            nonlocal first_logged, seq, eos_written, last_write_ns
            last_write_ns = time.monotonic_ns()
            data = output_data.model_dump(mode="json")
            is_eos = isinstance(StreamFrame.classify(data), EndOfStreamOutput)
            if write_lock.locked():
                # TODO(validate): OUTPUT-WRITE-SERIALISED concurrent outputs are stored in the order of their seq
                logger.info("[VALIDATE OUTPUT-WRITE-SERIALISED] output waits for the previous write", extra=log_extra)
            async with write_lock:
                if task_id in self._ended_streams:
                    eos_written = True
                if eos_written:
                    if is_eos:
                        logger.info("duplicate stream.end skipped", extra=log_extra)
                    else:
                        # A reader stops at stream.end: an entry written after it would never be read. Logged by
                        # type and size: the output is module content.
                        # TODO(validate): OUTPUT-AFTER-EOS-DROPPED stream.end stays the last entry of the stream
                        logger.warning(
                            "[VALIDATE OUTPUT-AFTER-EOS-DROPPED] output after stream.end dropped: %s bytes=%d",
                            type(output_data).__name__,
                            len(json.dumps(data, default=str)),
                            extra=log_extra,
                        )
                    return
                if is_eos:
                    await self._redis_client.xadd(stream_key, {"eos": b"true"})
                    eos_written = True
                    await self._redis_client.expire(stream_key, stream_settings.redis_stream_ttl)
                    await self._redis_client.expire(idem_key, stream_settings.redis_stream_ttl)
                    t_eos_write_end = time.perf_counter_ns()
                    run_s = (t_eos_write_end - runner_start_ns) / 1e9
                    if run_s > stream_settings.redis_stream_initial_ttl:
                        logger.info(
                            "EOS written after %.0fs (> initial TTL %ds); stream + idem kept",
                            run_s,
                            stream_settings.redis_stream_initial_ttl,
                            extra=log_extra,
                        )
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
                    # TODO(validate): SEQ-AFTER-WRITE stored seqs stay gapless after a failed output write
                    logger.info(
                        "[VALIDATE SEQ-AFTER-WRITE] output write refused; seq %d left to the next output",
                        seq + 1,
                        extra=log_extra,
                    )
                    raise
                except BaseException as exc:
                    # A timeout, a dropped connection or a cancel may come after EXEC landed: the seq stays taken.
                    # A gap reads as a trimmed stream; a reused seq would hide the next output from a resume.
                    # TODO(validate): SEQ-KEPT-UNKNOWN-WRITE a write of unknown outcome never lets a seq be reused
                    logger.info(
                        "[VALIDATE SEQ-KEPT-UNKNOWN-WRITE] output write outcome unknown (%s); seq %d stays taken",
                        type(exc).__name__,
                        seq,
                        extra=log_extra,
                    )
                    raise
            if not first_logged:
                logger.debug(
                    "[perf] producer_first_byte_to_redis: %.1fms task_id=%s",
                    (time.perf_counter_ns() - runner_start_ns) / 1e6,
                    task_id,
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
                if not created:
                    # TODO(validate): HEARTBEAT-FROM-START setup, preload and slot wait beat, no dial-back idle timeout
                    logger.info(
                        "[VALIDATE HEARTBEAT-FROM-START] beat before the task started (module preloaded=%s)",
                        module is not None,
                        extra=log_extra,
                    )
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
                except Exception:
                    # The beat task is never awaited: log here or the failure is lost. One failed write (a Redis
                    # blip) must not silence the task for good: the next beat is a full interval later.
                    # TODO(validate): HEARTBEAT-SURVIVES-FAILED-BEAT a failed beat is retried, the beat goes on
                    logger.warning(
                        "[VALIDATE HEARTBEAT-SURVIVES-FAILED-BEAT] heartbeat failed; next beat in %.1fs",
                        interval_s,
                        exc_info=True,
                        extra=log_extra,
                    )
                    await asyncio.sleep(interval_s)

        async def _fatal(code: StreamErrorCode, message: str) -> None:
            redacted = ToolError.redact(message)
            if created or eos_written:
                # The running task, or the stream.end already written, ends the stream: a second terminator would
                # follow it.
                # TODO(validate): RUNNER-ONE-TERMINATOR no stream.error + EOS lands on a stream a task already ends
                logger.warning(
                    "[VALIDATE RUNNER-ONE-TERMINATOR] stream.error dropped, the stream has its terminator: %s %s",
                    code.value,
                    redacted,
                    extra=log_extra,
                )
                return
            # Under the lock: a beat being written lands before the stream.error + stream.end, none after them.
            async with write_lock:
                beat.cancel()
            if redacted != message:
                # TODO(validate): RUNNER-FATAL-REDACT stream.error.message on the dial-back path carries no credential
                logger.info(
                    "[VALIDATE RUNNER-FATAL-REDACT] stream.error %s message redacted", code.value, extra=log_extra
                )
            await on_fatal(code, redacted)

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
                # TODO(validate): RUNNER-SETUP-NOT-FOUND a setup the backend answers NOT_FOUND ends the run as NOT_FOUND
                logger.warning(
                    "[VALIDATE RUNNER-SETUP-NOT-FOUND] setup %s not found: %s",
                    setup_id,
                    ToolError.redact(str(exc)),
                    extra=log_extra,
                )
                await _fatal(StreamErrorCode.NOT_FOUND, f"setup not found: {setup_id}")
                return
            except UserProfileServiceError as exc:
                # The user-profile service failed or refused the access check (UNAUTHENTICATED for a task it does not
                # know): no answer on the access, and no module failure. Only resolve_setup reaches that service here.
                # TODO(validate): RUNNER-ACCESS-CHECK-FAILED a failed setup access check ends the run with its own code
                logger.warning(
                    "[VALIDATE RUNNER-ACCESS-CHECK-FAILED] access check of setup %s failed: %s",
                    setup_id,
                    ToolError.redact(str(exc)),
                    extra=log_extra,
                )
                # The service error text carries the peer's details (an UNAVAILABLE names internal addresses): log only.
                await _fatal(StreamErrorCode.SETUP_ACCESS_CHECK_FAILED, f"access check of setup {setup_id} failed")
                return
            except ValidationError as exc:
                # Without the input values: a setup can hold credentials.
                try:
                    errors_json = json.dumps(exc.errors(include_url=False, include_input=False), default=str)
                except (TypeError, ValueError):
                    errors_json = repr(exc.errors(include_input=False))
                missing_paths = [".".join(str(p) for p in e["loc"]) for e in exc.errors() if e["type"] == "missing"]
                logger.error(
                    "ValidationError on setup model: module_class=%s missing=%s errors=%s",
                    self._servicer.module_class.__name__,
                    missing_paths,
                    errors_json,
                    extra=log_extra,
                )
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
                try:
                    errors_json = json.dumps(exc.errors(include_url=False, include_input=False), default=str)
                except (TypeError, ValueError):
                    errors_json = repr(exc.errors(include_input=False))
                missing_paths = [".".join(str(p) for p in e["loc"]) for e in exc.errors() if e["type"] == "missing"]
                # Field paths and error types only: the input is the user's content.
                logger.error(
                    "ValidationError on input model %s: module_class=%s top_keys=%s wire_bytes=%d missing=%s errors=%s",
                    model_name,
                    self._servicer.module_class.__name__,
                    top_level_keys,
                    query.ByteSize(),
                    missing_paths,
                    errors_json,
                    extra=log_extra,
                )
                output_format = self._servicer.module_class.output_format
                if isinstance(output_format, type) and issubclass(output_format, AgUiOutput):
                    logger.info("invalid run input; emitting RUN_ERROR", extra=log_extra)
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
                logger.info("cancelled before preload; aborting", extra=log_extra)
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
                logger.info("cancelled after preload; stopping instance", extra=log_extra)
                cancel_reason = CancellationReason.SIGNAL_SERVICE_CANCEL.value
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
            timer.mark("create_job")
            timer.log("ModuleRunner", task_id)

            if await self._redis_client.exists(cancel_key) and self.cancel(
                job_id, CancellationReason.SIGNAL_SERVICE_CANCEL
            ):
                logger.info("cancelled during registration; task cancelled", extra=log_extra)

        except asyncio.CancelledError:
            if not created:
                logger.warning("runner cancelled before the task started", extra=log_extra)
                await _fatal(
                    StreamErrorCode.MODULE_RUNTIME_ERROR,
                    "module runner cancelled before the task started",
                )
            raise
        except RedisError as exc:
            # The client reads the error type only; the text names the Redis host.
            # TODO(validate): RUNNER-REDIS-TEXT the consumer's REDIS_UNAVAILABLE names the error type only
            logger.warning(
                "[VALIDATE RUNNER-REDIS-TEXT] ModuleRunner: redis unavailable: %s: %s",
                type(exc).__name__,
                exc,
                extra=log_extra,
            )
            await _fatal(StreamErrorCode.REDIS_UNAVAILABLE, f"redis unavailable: {type(exc).__name__}")
        except PermissionDeniedError as exc:
            logger.warning("ModuleRunner: setup access denied: %s", exc, extra=log_extra)
            await _fatal(StreamErrorCode.SETUP_ACCESS_DENIED, str(exc))
        except Exception as exc:
            logger.exception("ModuleRunner: module job failed", extra=log_extra)
            if isinstance(exc, ValidationError):
                # TODO(validate): RUNNER-MODULE-VALIDATION-ERROR a module ValidationError is MODULE_RUNTIME_ERROR
                logger.info(
                    "[VALIDATE RUNNER-MODULE-VALIDATION-ERROR] module raised a ValidationError: MODULE_RUNTIME_ERROR",
                    extra=log_extra,
                )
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
                    # TODO(validate): HEARTBEAT-STOP-ON-CANCEL a cancel during a beat write stops beat and module
                    logger.info(
                        "[VALIDATE HEARTBEAT-STOP-ON-CANCEL] runner cancelled during a beat write; beat stopped",
                        extra=log_extra,
                    )
            if module is not None and not created and module.status not in {ModuleStatus.STOPPED, ModuleStatus.FAILED}:
                if cancel_reason is None:
                    logger.warning("task never created; stopping preloaded instance", extra=log_extra)
                    # Only a failure path gets here, and on_fatal already wrote stream.error + EOS.
                    eos_written = True
                try:
                    await module.stop(cancel_reason)
                finally:
                    await module.context.cleanup()
            profiler.stop()
            RequestContext.reset(ctx_token)
            if held is not None:
                raise held
