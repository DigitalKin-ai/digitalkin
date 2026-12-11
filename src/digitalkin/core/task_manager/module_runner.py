"""Module runner invoked by the dial-back orchestrator."""

from __future__ import annotations

import asyncio
import json
import time
from typing import TYPE_CHECKING, Any

from ag_ui.core import RunErrorEvent
from google.protobuf import json_format, struct_pb2
from pydantic import ValidationError
from redis.exceptions import RedisError

from digitalkin.core.exceptions import BackpressureTimeoutError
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

        top_level_keys: list[str] = []
        input_dict: dict[str, Any] | None = None
        query_byte_size = 0
        module: Any = None
        created = False
        cancel_reason: str | None = None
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
            except ValidationError as exc:
                try:
                    errors_json = json.dumps(exc.errors(include_url=False), default=str)
                except (TypeError, ValueError):
                    errors_json = repr(exc.errors())
                missing_paths = [".".join(str(p) for p in e["loc"]) for e in exc.errors() if e["type"] == "missing"]
                logger.error(
                    "ValidationError on setup model: module_class=%s missing=%s errors=%s",
                    self._servicer.module_class.__name__,
                    missing_paths,
                    errors_json,
                    extra=log_extra,
                )
                missing_summary = f" missing_fields={missing_paths}" if missing_paths else ""
                await on_fatal(
                    StreamErrorCode.SETUP_VALIDATION_ERROR,
                    f"setup validation failed for {setup_id}:{missing_summary or ' see logs'}",
                )
                return

            runner_start_ns = time.perf_counter_ns()
            first_logged = False
            seq = 0
            stream_settings = get_gateway_settings().stream
            stream_maxlen = stream_settings.redis_stream_maxlen
            idem_key = f"idem:{task_id}"
            idem_ttl = get_redis_settings().idem_ttl
            eos_written = False
            last_write_ns = time.monotonic_ns()
            write_lock = asyncio.Lock()

            async def _on_output(output_data: Any) -> None:
                nonlocal first_logged, seq, eos_written, last_write_ns
                if write_lock.locked():
                    # TODO(validate): STREAM-WRITE-ORDER a concurrent sender waits, so no "Gap in proto stream"
                    logger.info("[VALIDATE STREAM-WRITE-ORDER] output waits for the write in flight", extra=log_extra)
                # One pooled connection per pipeline: concurrent senders (mission title) would land out of seq order.
                async with write_lock:
                    last_write_ns = time.monotonic_ns()
                    data = output_data.model_dump(mode="json")
                    if isinstance(StreamFrame.classify(data), EndOfStreamOutput):
                        if eos_written:
                            logger.info("duplicate stream.end skipped", extra=log_extra)
                            return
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
                    if not eos_written:
                        pipe.expire(stream_key, stream_settings.redis_stream_initial_ttl)
                        pipe.expire(idem_key, idem_ttl)
                    await pipe.execute()
                    if not first_logged:
                        logger.debug(
                            "[perf] producer_first_byte_to_redis: %.1fms task_id=%s",
                            (time.perf_counter_ns() - runner_start_ns) / 1e6,
                            task_id,
                            extra=log_extra,
                        )
                        first_logged = True

            top_level_keys = list(query.fields.keys())
            query_byte_size = query.ByteSize()
            input_dict = json_format.MessageToDict(query)
            timer.mark("struct_to_dict")

            input_data = self._servicer.module_class.create_input_model(input_dict)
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
            timer.mark("create_job")
            timer.log("ModuleRunner", task_id)

            async def _heartbeat() -> None:
                interval_s = get_module_settings().heartbeat_interval_s
                while not eos_written:
                    # Sleep only the rest of the silence window, so no gap exceeds one interval.
                    remaining_s = interval_s - (time.monotonic_ns() - last_write_ns) / 1e9
                    if remaining_s > 0:
                        await asyncio.sleep(remaining_s)
                        continue
                    run = module.context.agui_run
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
                        # The beat task is never awaited: log here or the failure is lost.
                        logger.exception("ModuleRunner: heartbeat stopped", extra=log_extra)
                        return

            module_task = self._servicer.job_manager.tasks.get(job_id)
            if module_task is None or eos_written:
                logger.debug(
                    "ModuleRunner: no heartbeat (task registered=%s)", module_task is not None, extra=log_extra
                )
            else:
                # The task's done-callback holds the only reference and stops the beat with it.
                beat = asyncio.create_task(_heartbeat())
                module_task.add_done_callback(lambda _: beat.cancel())

            if await self._redis_client.exists(cancel_key):
                task = self._servicer.job_manager.tasks.get(job_id)
                session = self._servicer.job_manager.tasks_sessions.get(job_id)
                if task is not None and session is not None and not task.done() and not session.pending_signal_action:
                    logger.info("cancelled during registration; cancelling task", extra=log_extra)
                    session.pending_signal_action = "cancel"
                    task.cancel()

        except asyncio.CancelledError:
            if not created:
                logger.warning("runner cancelled before the task started", extra=log_extra)
                await on_fatal(
                    StreamErrorCode.MODULE_RUNTIME_ERROR,
                    "module runner cancelled before the task started",
                )
            raise
        except ValidationError as exc:
            input_format_cls = (
                self._servicer.module_class._extended_input_format  # ruff: ignore[private-member-access]
                or self._servicer.module_class.input_format
            )
            model_name = input_format_cls.__name__ if input_format_cls is not None else "<unknown>"
            dict_repr = repr(input_dict)[:4096] if input_dict is not None else "<unbuilt>"
            try:
                errors_json = json.dumps(exc.errors(include_url=False), default=str)
            except (TypeError, ValueError):
                errors_json = repr(exc.errors())
            missing_paths = [".".join(str(p) for p in e["loc"]) for e in exc.errors() if e["type"] == "missing"]
            logger.error(
                "ValidationError on input model %s\n"
                "  module_class=%s top_keys=%s wire_bytes=%d missing=%s\n"
                "  errors=%s\n"
                "  input_dict=%s",
                model_name,
                self._servicer.module_class.__name__,
                top_level_keys,
                query_byte_size,
                missing_paths,
                errors_json,
                dict_repr,
                extra=log_extra,
            )
            output_format = self._servicer.module_class.output_format
            if input_dict is not None and isinstance(output_format, type) and issubclass(output_format, AgUiOutput):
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
            await on_fatal(
                StreamErrorCode.INPUT_VALIDATION_ERROR,
                f"input validation failed for {model_name}: top_keys={top_level_keys}{missing_summary}",
            )
        except BackpressureTimeoutError as exc:
            logger.exception("ModuleRunner: backpressure timeout", extra=log_extra)
            await on_fatal(StreamErrorCode.BACKPRESSURE_TIMEOUT, str(exc))
        except RedisError as exc:
            await on_fatal(
                StreamErrorCode.REDIS_UNAVAILABLE,
                f"redis unavailable: {type(exc).__name__}: {exc}",
            )
        except PermissionDeniedError as exc:
            logger.warning("ModuleRunner: setup access denied: %s", exc, extra=log_extra)
            await on_fatal(StreamErrorCode.SETUP_ACCESS_DENIED, str(exc))
        except Exception as exc:
            logger.exception("ModuleRunner: module job failed", extra=log_extra)
            await on_fatal(
                StreamErrorCode.MODULE_RUNTIME_ERROR,
                f"module execution failed: {type(exc).__name__}: {exc}",
            )
        finally:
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
