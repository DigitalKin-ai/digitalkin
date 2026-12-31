"""gRPC client implementation for Communication service."""

from __future__ import annotations

import asyncio
import re
import sys
import time
import uuid
from typing import TYPE_CHECKING, Any

import grpc.aio
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_messages_pb2, gateway_service_pb2_grpc
from agentic_mesh_protocol.module.v1 import module_dto_pb2, module_service_pb2_grpc
from google.protobuf import json_format, struct_pb2

from digitalkin.core.profiling.step_timer import StepTimer
from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import CircuitOpenError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.grpc_servers.utils.validators import GatewayValidator
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.utility import (
    EndOfStreamOutput,
    StreamErrorOutput,
    StreamFrame,
    StreamHeartbeatOutput,
    StreamStartOutput,
)
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.services.base_strategy import BaseStrategy
from digitalkin.services.communication.communication_strategy import CommunicationStrategy
from digitalkin.services.communication.exceptions import (
    CommunicationServiceError,
    InvalidConsumerAddressError,
    M2MCallTimeout,
    M2MTargetUnavailable,
)

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable

    from digitalkin.grpc_servers.m2m_call_registry import M2MCallRegistry


class _GatewayBackendClient(GrpcClientWrapper):
    """Resilient client to the backend GatewayService (own circuit breaker) for AssociateTask."""

    service_name: str = "GatewayBackendService"

    def __init__(self, client_config: ClientConfig) -> None:
        """Dial the backend GatewayService and cache its stub.

        Args:
            client_config: Backend services-provider config (same host as user_profile).
        """
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(gateway_service_pb2_grpc.GatewayServiceStub)


class GrpcCommunication(CommunicationStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC client for module-to-module communication."""

    service_name: str = "CommunicationService"

    _shared_m2m_calls: M2MCallRegistry | None = None

    @classmethod
    def set_m2m_call_registry(cls, registry: M2MCallRegistry | None) -> None:
        """Register the process-singleton ``M2MCallRegistry`` for ``call_module``."""
        cls._shared_m2m_calls = registry

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        client_config: ClientConfig,
        m2m_calls: M2MCallRegistry | None = None,
        gateway_backend_config: ClientConfig | None = None,
    ) -> None:
        """Initialize the gRPC communication client.

        Args:
            mission_id: Mission identifier.
            setup_id: Setup identifier.
            setup_version_id: Setup version identifier.
            client_config: gRPC client config.
            m2m_calls: Optional ``M2MCallRegistry``; falls back to the
                class-level slot from :meth:`set_m2m_call_registry`.
            gateway_backend_config: Backend GatewayService config for AssociateTask
                (same host as user_profile). Required for M2M tool calls.
        """
        BaseStrategy.__init__(self, mission_id, setup_id, setup_version_id)
        self.client_config = client_config
        self._m2m_calls = m2m_calls if m2m_calls is not None else self._shared_m2m_calls
        self._pool_keys: dict[str, grpc.aio.Channel] = {}
        self._stale_channels: list[tuple[str, grpc.aio.Channel]] = []
        self._gateway_backend = (
            _GatewayBackendClient(gateway_backend_config) if gateway_backend_config is not None else None
        )

    def _channel_config(self, host: str, port: int) -> ClientConfig:
        """Build the client config for a target, inheriting this client's transport settings.

        Args:
            host: Target host.
            port: Target port.

        Returns:
            The target's ClientConfig.
        """
        return ClientConfig(
            host=host,
            port=port,
            mode=self.client_config.mode,
            security=self.client_config.security,
            credentials=self.client_config.credentials,
            compression=self.client_config.compression,
            channel_options=self.client_config.channel_options,
        )

    def _get_or_create_channel(self, module_address: str, module_port: int) -> grpc.aio.Channel:
        """Return a shared, ref-counted gRPC channel to the target module.

        Each target is acquired once per instance and released in :meth:`close_all_channels`.

        Args:
            module_address: Module host.
            module_port: Module port.

        Returns:
            Async gRPC channel.
        """
        config = self._channel_config(module_address, module_port)
        key = GrpcClientWrapper.channel_cache_key(config)
        held = self._pool_keys.get(key)
        if held is not None and self._channel_cache.get(key) is held:
            self._channel = held
            self._channel_cache_key = key
            return held
        if held is not None:
            self._stale_channels.append((key, held))
        channel = self._init_channel(config)
        self._pool_keys[key] = channel
        return channel

    async def close_all_channels(self) -> None:
        """Release refs on all pooled gRPC channels."""
        for key, channel in [*self._pool_keys.items(), *self._stale_channels]:
            await GrpcClientWrapper.release_cached_channel(key, channel)
        self._pool_keys.clear()
        self._stale_channels.clear()

    async def close(self) -> None:
        """Release all pooled gRPC channels."""
        await self.close_all_channels()
        if self._gateway_backend is not None:
            await self._gateway_backend.close_channel()

    def dial_consumer_stream(
        self,
        address: str,
    ) -> tuple[gateway_service_pb2_grpc.GatewayServiceStub, Callable[[], Awaitable[None]]]:
        """Open (or reuse) a shared channel to a consumer's GatewayService.

        Every dial takes its own channel ref, released by the returned callable.

        Args:
            address: ``host:port`` of the consumer's GatewayService.

        Returns:
            ``(stub, release_channel)`` — await ``release_channel()`` when done.

        Raises:
            InvalidConsumerAddressError: If ``address`` is not ``host:port``.
        """
        err = GatewayValidator.validate_address(address, "address")
        if err is not None:
            raise InvalidConsumerAddressError(err)
        host, _, port_str = address.partition(":")
        channel = self._init_channel(self._channel_config(host, int(port_str)))
        stub = self._get_or_create_stub(gateway_service_pb2_grpc.GatewayServiceStub)
        cache_key = self._channel_cache_key or ""

        async def _release() -> None:
            await GrpcClientWrapper.release_cached_channel(cache_key, channel)

        return stub, _release

    async def evict_consumer_channel(self, address: str) -> None:
        """Force a fresh channel on the next dial to ``address``.

        Drops any cached (possibly wedged) channel so a resume re-dial does not
        reuse a connection left broken by a peer that died; current holders keep
        it until they release. No-op if the address is malformed or nothing is cached.

        Args:
            address: ``host:port`` of the consumer's GatewayService.
        """
        host, _, port_str = address.partition(":")
        if not port_str.isdigit():
            return
        await GrpcClientWrapper.evict_cached_channel(
            GrpcClientWrapper.channel_cache_key(self._channel_config(host, int(port_str)))
        )

    def _create_stub(self, module_address: str, module_port: int) -> module_service_pb2_grpc.ModuleServiceStub:
        """Return a ModuleServiceStub for the target module.

        Args:
            module_address: Module host.
            module_port: Module port.

        Returns:
            ModuleServiceStub.
        """
        self._get_or_create_channel(module_address, module_port)
        return self._get_or_create_stub(module_service_pb2_grpc.ModuleServiceStub)

    async def get_module_schemas(
        self,
        module_address: str,
        module_port: int,
        *,
        module_id: str,
        llm_format: bool = False,
    ) -> dict[str, dict]:
        """Get module schemas via gRPC.

        Args:
            module_address: Target module address
            module_port: Target module port
            module_id: Target module ID (``modules:...``).
            llm_format: Return LLM-friendly format

        Returns:
            Dictionary containing schemas: input, output, setup, secret, cost

        Raises:
            CommunicationServiceError: A schema result holds an ``OperationError``.
            grpc.aio.AioRpcError: A schema RPC fails or passes ``CLIENT_TIMEOUT`` (30 s); sent once, no breaker.
        """
        stub = self._create_stub(module_address, module_port)
        # A unary client call: CLIENT_TIMEOUT bounds each schema read.
        timeout = get_client_settings().timeout

        # Cost always uses llm_format=False — rates/units must come from config.
        input_response, output_response, setup_response, secret_response, cost_response = await asyncio.gather(
            stub.GetModuleInput(
                module_dto_pb2.GetModuleInputRequest(module_id=module_id, llm_format=llm_format), timeout=timeout
            ),
            stub.GetModuleOutput(
                module_dto_pb2.GetModuleOutputRequest(module_id=module_id, llm_format=llm_format), timeout=timeout
            ),
            stub.GetModuleSetup(
                module_dto_pb2.GetModuleSetupRequest(module_id=module_id, llm_format=llm_format), timeout=timeout
            ),
            stub.GetModuleSecret(
                module_dto_pb2.GetModuleSecretRequest(module_id=module_id, llm_format=llm_format), timeout=timeout
            ),
            stub.GetModuleCost(
                module_dto_pb2.GetModuleCostRequest(module_id=module_id, llm_format=False), timeout=timeout
            ),
        )
        for response in (input_response, output_response, setup_response, secret_response, cost_response):
            self.raise_on_error(response.result, CommunicationServiceError)

        logger.debug("Schemas of module %s read from %s:%d", module_id, module_address, module_port)

        return {
            "input": json_format.MessageToDict(input_response.result.input_schema),
            "output": json_format.MessageToDict(output_response.result.output_schema),
            "setup": json_format.MessageToDict(setup_response.result.setup_schema),
            "secret": json_format.MessageToDict(secret_response.result.secret_schema),
            "cost": json_format.MessageToDict(cost_response.result.cost_schema),
        }

    async def get_module_config_schema(
        self,
        module_address: str,
        module_port: int,
        *,
        module_id: str,
        llm_format: bool = False,
    ) -> dict[str, Any]:
        """Get the module's config-setup JSON schema via gRPC (``GetConfigSetupModule``).

        Args:
            module_address: Target module address.
            module_port: Target module port.
            module_id: Target module ID (``modules:...``).
            llm_format: Return the LLM-friendly schema format.

        Returns:
            The config-setup JSON schema (the fields a caller fills at setup/update).

        Raises:
            CommunicationServiceError: The result holds an ``OperationError``.
            grpc.aio.AioRpcError: The RPC fails or passes ``CLIENT_TIMEOUT`` (30 s); sent once, no breaker.
        """
        stub = self._create_stub(module_address, module_port)
        response = await stub.GetConfigSetupModule(
            module_dto_pb2.GetConfigSetupModuleRequest(module_id=module_id, llm_format=llm_format),
            timeout=get_client_settings().timeout,
        )
        self.raise_on_error(response.result, CommunicationServiceError)
        return json_format.MessageToDict(response.result.config_setup_schema)

    async def call_module(  # ruff: ignore[complex-structure, too-many-branches, too-many-locals, too-many-statements]
        self,
        module_address: str,
        module_port: int,
        input_data: dict | struct_pb2.Struct,
        setup_id: str,
        mission_id: str,
        callback: Callable[[struct_pb2.Struct], Awaitable[None]] | None = None,
        metadata: dict[str, str] | None = None,
    ) -> AsyncGenerator[struct_pb2.Struct, None]:
        """Invoke a remote module through its GatewayService and stream output.

        Resilience belts (concurrency cap, per-target breaker, deadline,
        lease of ``call_ttl_s`` renewed by every output read, resume window, CANCEL propagation) come from
        :class:`GatewayM2MSettings`. A dial-back cut before ``stream.end`` is resumed by the target's re-dial
        within ``call_resume_grace_s``; a call that ends cut, reaped or silent past ``call_timeout_s`` cancels its
        target task.

        Args:
            module_address: Target module's gateway host.
            module_port: Target module's gateway port.
            input_data: First input (dict or Struct).
            setup_id: Setup configuration ID.
            mission_id: Mission context ID.
            callback: Optional async callback per output Struct.
            metadata: Optional gRPC metadata for StartStream. Keys are lower-cased; a header gRPC cannot carry
                (illegal key or value characters) is dropped and logged.

        Yields:
            ``google.protobuf.Struct`` per remote output.

        Raises:
            CancelledError: Task cancelled.
            AioRpcError: StartStream failed or passed ``call_timeout_s``.
            RuntimeError: No ``M2MCallRegistry`` or ``gateway_backend_config`` wired, no running parent
                task, an AssociateTask answer without task id or for another parent, or StartStream not accepted.
            M2MAtCapacityError: No slot of ``call_max_concurrent`` (200) freed within ``call_acquire_timeout_s`` (30 s).
            M2MTargetUnavailable: Target's breaker is open, or half-open with its probe in flight.
            TransientServerError: No answer confirmed AssociateTask; no call was started.
            ServerError: AssociateTask answered a final error status; no call was started.
            M2MCallTimeout: No output for ``call_timeout_s`` (120 s); the target task is cancelled.
            RuntimeError: The dial-back ended before ``stream.end`` (cut and not resumed within
                ``call_resume_grace_s``, or reaped after ``call_ttl_s`` with no reader).
            GeneratorExit: The caller closed the stream; a cancelled caller's close cancels the child task.
        """
        if self._m2m_calls is None:
            msg = (
                "call_module needs an M2MCallRegistry wired into GrpcCommunication. "
                "Call GrpcCommunication.set_m2m_call_registry(registry) at process startup "
                "(ModuleServer does this automatically) or pass m2m_calls=… to __init__."
            )
            raise RuntimeError(msg)
        m2m = self._m2m_calls
        m2m_settings = get_gateway_settings().m2m

        if isinstance(input_data, struct_pb2.Struct):
            query = input_data
        else:
            query = struct_pb2.Struct()
            json_format.ParseDict(input_data, query)

        target_key = f"{module_address}:{module_port}"
        timer = StepTimer()
        log_extra = {
            "setup_id": setup_id,
            "mission_id": mission_id,
        }

        task_id = ""
        # Reason of a failure raised below, for the single line that tells it.
        msg = ""
        breaker = m2m.breaker_for(target_key)

        last_mark = "init"
        chunks_seen = 0
        max_qdepth = 0
        gaps_ns: list[int] = []
        last_chunk_ns = 0
        cancel_target = False
        registered = False
        slot_acquired = False
        stub: Any = None

        probe = False
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            try:
                # Half-open lets one probe through; the others fail fast like an open breaker.
                probe = breaker.check()
            except CircuitOpenError as exc:
                msg = f"circuit breaker open for {target_key}"
                raise M2MTargetUnavailable(msg) from exc
            # Every outcome is tagged with the admission epoch: one landing after a state change is ignored.
            epoch = breaker.epoch
            timer.mark("breaker_check")
            last_mark = "breaker_check"

            await m2m.acquire_slot()
            slot_acquired = True
            timer.mark("acquire_slot")
            last_mark = "acquire_slot"

            # The BACKEND mints and registers the sub-task under the running parent, so it is a real
            # task the tool module's CheckResourceAccess accepts. Same steps as CreateCost: check
            # locally, mint one key per call, send it on every attempt, check the answer. The backend
            # derives the sub-task id from the key, so a retry names the same sub-task; a backend
            # without that ignores the key. Fail-closed: without a confirmed task id no call starts.
            if self._gateway_backend is None:
                msg = "gateway_backend_config is required for M2M AssociateTask"
                raise RuntimeError(msg)  # ruff: ignore[raise-within-try]
            parent_task_id = RequestContext.current().get("task_id", "")
            if not parent_task_id:
                msg = "call_module needs a running parent task: AssociateTask requires parent_task_id"
                raise RuntimeError(msg)  # ruff: ignore[raise-within-try]
            idem_key = uuid.uuid4().hex  # idempotency nonce, NOT a task_id (backend mints the id)
            assoc = await self._gateway_backend.exec_grpc_query(
                "AssociateTask",
                gateway_dto_pb2.AssociateTaskRequest(parent_task_id=parent_task_id),
                timeout=m2m_settings.call_associate_timeout_s,
                metadata=(("x-idempotency-key", idem_key),),
            )
            task_id = assoc.task_id
            if not task_id:
                msg = f"backend returned no task_id from AssociateTask (parent={parent_task_id})"
                raise RuntimeError(msg)  # ruff: ignore[raise-within-try]
            # A backend that echoes the parent must echo this one; an older one leaves it empty.
            if assoc.parent_task_id and assoc.parent_task_id != parent_task_id:
                msg = f"AssociateTask under key {idem_key} answered parent {assoc.parent_task_id}, not {parent_task_id}"
                raise RuntimeError(msg)  # ruff: ignore[raise-within-try]
            log_extra["task_id"] = task_id
            timer.mark("associate_task")
            last_mark = "associate_task"

            self._get_or_create_channel(module_address, module_port)
            timer.mark("channel_create")
            last_mark = "channel_create"
            stub = self._get_or_create_stub(gateway_service_pb2_grpc.GatewayServiceStub)
            timer.mark("stub_create")
            last_mark = "stub_create"

            output_queue: asyncio.Queue[struct_pb2.Struct | None] = asyncio.Queue(
                maxsize=m2m_settings.call_queue_maxsize,
            )
            from digitalkin.models.grpc_servers.m2m import _M2MCallEntry

            entry = _M2MCallEntry(
                task_id=task_id,
                query=query,
                output_queue=output_queue,
                expires_at=time.monotonic() + m2m_settings.call_ttl_s,
                target_key=target_key,
                setup_id=setup_id,
                mission_id=mission_id,
                breaker_epoch=epoch,
            )
            m2m.register(entry)
            registered = True
            timer.mark("register")
            last_mark = "register"

            try:  # ruff: ignore[too-many-statements-in-try-clause]
                grpc_metadata: list[tuple[str, str]] = []
                for name, value in (metadata or {}).items():
                    key = name.lower()
                    if key == "x-client-address":
                        continue
                    bad_key = not re.fullmatch(r"[0-9a-z_.-]+", key)
                    if bad_key or not re.fullmatch(r"[ -~]*", value):
                        # The value is never logged: a header is often a credential (Authorization, x-api-key).
                        logger.warning(
                            "Header %r not sent to %s: gRPC cannot carry its %s",
                            name,
                            target_key,
                            "name" if bad_key else "value",
                            extra=log_extra,
                        )
                        continue
                    grpc_metadata.append((key, value))
                grpc_metadata.append(("x-client-address", m2m.effective_advertise_address()))

                try:
                    # The target's answer is the first output the call waits for: same deadline.
                    start_resp = await stub.StartStream(
                        gateway_dto_pb2.StartStreamRequest(task_id=task_id, setup_id=setup_id, mission_id=mission_id),
                        metadata=tuple(grpc_metadata),
                        timeout=m2m_settings.call_timeout_s,
                    )
                except grpc.aio.AioRpcError as exc:
                    breaker.record_failure(epoch)
                    msg = f"StartStream answered [{exc.code().name}] {exc.details() or 'no details'}"
                    raise
                timer.mark("start_stream")
                last_mark = "start_stream"

                if not start_resp.accepted:
                    breaker.record_failure(epoch)
                    msg = f"target {target_key} rejected StartStream task_id={task_id}"
                    raise RuntimeError(msg)
                # The only line that ties the tool's task, in ``extra``, to its caller's.
                logger.info("Call of task %s to %s accepted", parent_task_id, target_key, extra=log_extra)
                logger.debug("Query sent to %s: %s", target_key, DebugValue(query), extra=log_extra)

                first_seen = False
                error_observed = False
                last_output: struct_pb2.Struct | None = None
                while True:
                    try:
                        item = await asyncio.wait_for(
                            output_queue.get(),
                            timeout=m2m_settings.call_timeout_s,
                        )
                    except TimeoutError as exc:
                        breaker.record_failure(epoch)
                        # The target went silent but may still run: nobody reads its output any more.
                        cancel_target = True
                        msg = (
                            f"call_module timed out after {m2m_settings.call_timeout_s}s "
                            f"waiting for output target={target_key} task_id={task_id}"
                        )
                        raise M2MCallTimeout(msg) from exc

                    # Sliding lease: a call is only reaped once nobody has read it for ``call_ttl_s``.
                    entry.expires_at = time.monotonic() + m2m_settings.call_ttl_s
                    if item is None:
                        # Neither stream.end nor a fatal error came: the call did not finish. The sweeper already
                        # charged a call it reaped (unregistered); a cut no re-dial resumed is charged here.
                        reaped = m2m.get(task_id) is not entry
                        if not reaped:
                            breaker.record_failure(epoch)
                        # The target may still run: nobody reads its output any more.
                        cancel_target = True
                        msg = (
                            f"call to {target_key} "
                            f"{'reaped past its TTL' if reaped else 'cut and not resumed'} before stream.end "
                            f"task_id={task_id}"
                        )
                        raise RuntimeError(msg)

                    kind = StreamFrame.classify(item)
                    if isinstance(kind, StreamHeartbeatOutput | StreamStartOutput):
                        # Liveness / the target's seeded opener: callers and metrics never see them.
                        continue

                    now_ns = time.perf_counter_ns()
                    chunks_seen += 1
                    depth = output_queue.qsize()
                    max_qdepth = max(max_qdepth, depth)
                    if not first_seen:
                        timer.mark("first_output")
                        last_mark = "first_output"
                        first_seen = True
                    else:
                        gaps_ns.append(now_ns - last_chunk_ns)
                    last_chunk_ns = now_ns

                    if isinstance(kind, StreamErrorOutput) and kind.fatal:
                        error_observed = True
                        # Charged before the yield: a caller that stops at the error never resumes this generator.
                        breaker.record_failure(epoch)
                        logger.debug(
                            "Call to %s answered a fatal error as output %d: %s",
                            target_key,
                            chunks_seen,
                            DebugValue(item),
                            extra=log_extra,
                        )
                    if not isinstance(kind, EndOfStreamOutput):
                        last_output = item
                    if callback:
                        await callback(item)
                    yield item
                    if error_observed or isinstance(kind, EndOfStreamOutput):
                        break

                if not error_observed:
                    breaker.record_success(epoch)
                timer.mark("stream_end")
                last_mark = "stream_end"

                logger.debug(
                    "Call to %s done in %.0f ms: %d outputs, at most %d queued; steps %s; last output %s",
                    target_key,
                    timer.total_ms(),
                    chunks_seen,
                    max_qdepth,
                    timer.format_steps(),
                    DebugValue(last_output),
                    extra=log_extra,
                )
                if gaps_ns:
                    gaps_ns.sort()
                    logger.debug(
                        "Longest wait between two outputs of %s: %.0f ms (p95 %.0f ms)",
                        target_key,
                        gaps_ns[-1] / 1e6,
                        gaps_ns[int(0.95 * (len(gaps_ns) - 1))] / 1e6,
                        extra=log_extra,
                    )

            except asyncio.CancelledError:
                cancel_target = True
                raise
            except GeneratorExit:
                # A caller cancelled while it handles an output closes this generator instead of cancelling it.
                # Python 3.10 cannot tell a cancelled caller from a plain close: the child is left running there.
                current = asyncio.current_task()
                cancel_target = sys.version_info >= (3, 11) and current is not None and current.cancelling() > 0
                raise
            finally:
                if cancel_target and stub is not None and task_id:
                    sig_t0 = time.perf_counter_ns()
                    sig_failure: Exception | None = None
                    try:
                        await asyncio.wait_for(
                            stub.SendSignal(
                                gateway_dto_pb2.SendSignalRequest(
                                    cancel=gateway_messages_pb2.CancelSignal(task_id=task_id),
                                ),
                            ),
                            timeout=m2m_settings.call_cancel_signal_timeout_s,
                        )
                    except (TimeoutError, grpc.aio.AioRpcError, Exception) as exc:
                        sig_failure = exc
                    sig_ms = (time.perf_counter_ns() - sig_t0) / 1e6
                    if sig_failure is None:
                        logger.debug(
                            "Cancel of task %s received by %s in %.0f ms", task_id, target_key, sig_ms, extra=log_extra
                        )
                    else:
                        logger.warning(
                            "Cancel of task %s not confirmed by %s after %.0f ms, the task may still run: %s",
                            task_id,
                            target_key,
                            sig_ms,
                            type(sig_failure).__name__,
                            extra=log_extra,
                        )
                        DebugValue.tell_failure(sig_failure)

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "Call to %s failed after %.0f ms (last step done: %s, %d outputs received, circuit %s): %s",
                target_key,
                timer.elapsed_now_ms(),
                last_mark,
                chunks_seen,
                breaker.state.name,
                DebugValue.visible(msg or type(exc).__name__),
                extra=log_extra,
            )
            DebugValue.tell_failure(exc)
            raise
        finally:
            if probe:
                # A probe that ended without an outcome (cancelled, failed before the target) frees the slot.
                breaker.release_probe(epoch)
            if registered:
                m2m.unregister(task_id)
            if slot_acquired:
                m2m.release_slot()
