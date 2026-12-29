"""Client wrapper to ease channel creation with specific ClientConfig.

Includes per-service circuit breaker protection: when a downstream service
fails repeatedly, subsequent calls fail fast with a ``ServerError`` (``TransientServerError``
for a unary query) instead of waiting for the full timeout. This prevents cascade failure
amplification across the mesh.
"""

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from pathlib import Path
from typing import Any, ClassVar

import grpc
import grpc.aio

from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import (
    CircuitOpenError,
    PermissionDeniedError,
    ServerError,
    TransientServerError,
)
from digitalkin.grpc_servers.interceptors.permission import (
    PermissionClientInterceptor,
    PermissionStreamClientInterceptor,
)
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext, RequestIdClientInterceptor
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.utils.channel import SecurityMode


class GrpcClientWrapper:
    """gRPC client shared by the different services.

    Subclasses should set the service_name class attribute to identify
    the gRPC service in logs (e.g., "SetupService", "RegistryService").

    Channels are cached at the class level and ref-counted. gRPC HTTP/2
    channels natively multiplex concurrent streams on a single connection,
    so sharing a channel across tasks is safe and efficient.
    """

    stub: Any
    service_name: str = "UnknownService"  # Override in subclasses for better logging
    # True on a client whose callers log every failed query at a visible level: here it is logged at debug only.
    caller_logs_failure: bool = False
    # True on a client whose callers log what an open circuit kept back: here it is logged at debug only.
    caller_logs_open_circuit: bool = False
    _channel: grpc.aio.Channel | None = None
    _channel_cache_key: str | None = None
    _channel_cache: ClassVar[dict[str, grpc.aio.Channel]] = {}
    _ref_counts: ClassVar[dict[str, int]] = {}
    _evicted_refs: ClassVar[dict[grpc.aio.Channel, int]] = {}
    _stub_cache: ClassVar[dict[tuple[str, type], Any]] = {}
    _service_refs: ClassVar[dict[str, int]] = {}

    _RETRYABLE_CODES: ClassVar[set[grpc.StatusCode]] = {
        grpc.StatusCode.UNAVAILABLE,
        grpc.StatusCode.INTERNAL,
        grpc.StatusCode.DEADLINE_EXCEEDED,
    }

    # True: ``timeout`` is one budget for the whole call (every attempt and backoff included), not a
    # fresh deadline per attempt. A subclass whose calls must not outlive their deadline sets it.
    _SHARED_DEADLINE: ClassVar[bool] = False

    # Codes that count toward opening the circuit (service-health failures).
    # Application-level codes (NOT_FOUND, INVALID_ARGUMENT, …) mean the service
    # responded, so they never trip the breaker. RESOURCE_EXHAUSTED is one of them:
    # the storage service answers it for a deterministic quota refusal.
    _CIRCUIT_FAILURE_CODES: ClassVar[set[grpc.StatusCode]] = _RETRYABLE_CODES | {grpc.StatusCode.UNKNOWN}

    @classmethod
    def _failure_level(cls, code: grpc.StatusCode) -> int:
        """Level of the log of a failed call.

        Args:
            code: Final status of the call.

        Returns:
            DEBUG for a lookup miss, ERROR when the service failed, WARNING when it refused the request.
        """
        if code == grpc.StatusCode.NOT_FOUND:
            return logging.DEBUG
        return logging.ERROR if code in cls._CIRCUIT_FAILURE_CODES else logging.WARNING

    @staticmethod
    def _build_channel_credentials(config: ClientConfig) -> grpc.ChannelCredentials | None:
        """Build SSL channel credentials from config if secure mode.

        Args:
            config: Client configuration with security and credential settings.

        Returns:
            Channel credentials for secure mode, None for insecure.
        """
        if config.security != SecurityMode.SECURE or config.credentials is None:
            return None
        root_certificates = Path(config.credentials.root_cert_path).read_bytes()
        private_key = None
        certificate_chain = None
        if config.credentials.client_cert_path is not None and config.credentials.client_key_path is not None:
            private_key = Path(config.credentials.client_key_path).read_bytes()
            certificate_chain = Path(config.credentials.client_cert_path).read_bytes()
        return grpc.ssl_channel_credentials(
            root_certificates=root_certificates,
            certificate_chain=certificate_chain,
            private_key=private_key,
        )

    @staticmethod
    def channel_cache_key(config: ClientConfig) -> str:
        """Return the channel cache key for a config.

        Args:
            config: Client configuration for the channel.

        Returns:
            ``address:security:compression``.
        """
        return f"{config.address}:{config.security.value}:{config.compression.value}"

    def _init_channel(self, config: ClientConfig) -> grpc.aio.Channel:
        """Get or create a cached async gRPC channel.

        Channels are keyed by (address, security, compression) and ref-counted.
        Multiple instances sharing the same config reuse one HTTP/2 connection.
        Holders are also counted per ``service_name``, which scopes the breaker.

        Args:
            config: Client configuration for the channel.

        Returns:
            An async gRPC channel (may be shared with other instances).
        """
        GrpcClientWrapper._service_refs[self.service_name] = (
            GrpcClientWrapper._service_refs.get(self.service_name, 0) + 1
        )
        cache_key = GrpcClientWrapper.channel_cache_key(config)
        if cache_key in GrpcClientWrapper._channel_cache:
            GrpcClientWrapper._ref_counts[cache_key] += 1
            channel = GrpcClientWrapper._channel_cache[cache_key]
            self._channel = channel
            self._channel_cache_key = cache_key
            return channel

        credentials = self._build_channel_credentials(config)
        grpc_compression = config.compression.to_grpc()
        interceptors = [
            *RequestIdClientInterceptor.for_every_call(),
            PermissionClientInterceptor(),
            PermissionStreamClientInterceptor(),
        ]
        if credentials is not None:
            channel = grpc.aio.secure_channel(
                config.address,
                credentials,
                options=config.grpc_options,
                compression=grpc_compression,
                interceptors=interceptors,
            )
        else:
            channel = grpc.aio.insecure_channel(
                config.address,
                options=config.grpc_options,
                compression=grpc_compression,
                interceptors=interceptors,
            )
        GrpcClientWrapper._channel_cache[cache_key] = channel
        GrpcClientWrapper._ref_counts[cache_key] = 1
        self._channel = channel
        self._channel_cache_key = cache_key
        return channel

    def _get_or_create_stub(self, stub_class: type) -> Any:
        """Get a cached stub or create one for the current channel.

        Stubs are stateless wrappers — same class on same channel is identical.
        Caching avoids per-request object allocation.

        Args:
            stub_class: gRPC stub class (e.g., StorageServiceStub).

        Returns:
            Cached or newly created stub instance.
        """
        cache_key = self._channel_cache_key
        if cache_key is not None:
            key = (cache_key, stub_class)
            cached = GrpcClientWrapper._stub_cache.get(key)
            if cached is not None:
                return cached
            stub = stub_class(self._channel)
            GrpcClientWrapper._stub_cache[key] = stub
            return stub
        return stub_class(self._channel)

    async def close(self) -> None:
        """Release this instance's gRPC channel ref. Subclasses override to release extra resources."""
        await self.close_channel()

    async def close_channel(self) -> None:
        """Release this instance's ref on the cached channel.

        The underlying channel is only closed when the last ref is released.
        The service's circuit breaker is removed with it, unless another
        holder of the same ``service_name`` (on another channel) still serves the service.
        """
        if self._channel is None:
            return
        if self._channel_cache_key is None:
            await self._channel.close()
        else:
            refs = GrpcClientWrapper._service_refs.pop(self.service_name, 1) - 1
            if refs:
                GrpcClientWrapper._service_refs[self.service_name] = refs
            closed = await GrpcClientWrapper.release_cached_channel(self._channel_cache_key, self._channel)
            if closed and not refs:
                CircuitBreaker.remove(self.service_name)
        self._channel = None

    @classmethod
    async def release_cached_channel(cls, key: str, channel: grpc.aio.Channel) -> bool:
        """Release one ref on ``channel`` and close it when the last ref is released.

        The ref is matched by channel identity: a holder of a channel that was evicted
        (and replaced under the same key) never decrements the replacement's refcount.

        Args:
            key: Channel cache key the channel was acquired under.
            channel: The channel the caller holds.

        Returns:
            True when this released the last ref and the channel was closed.
        """
        if cls._channel_cache.get(key) is channel:
            cls._ref_counts[key] -= 1
            if cls._ref_counts[key] > 0:
                return False
            cls._ref_counts.pop(key, None)
            cls._channel_cache.pop(key, None)
            cls._stub_cache = {k: v for k, v in cls._stub_cache.items() if k[0] != key}
        elif channel in cls._evicted_refs:
            cls._evicted_refs[channel] -= 1
            if cls._evicted_refs[channel] > 0:
                return False
            del cls._evicted_refs[channel]
        await channel.close()
        return True

    @classmethod
    async def evict_cached_channel(cls, key: str) -> None:
        """Drop a cached channel so the next dial to ``key`` opens a fresh connection.

        A channel left cached after a peer died can be wedged mid-reconnect, so a resume
        must not reuse it. Current holders keep the evicted channel until they release it;
        it is closed on their last release. A missing key is a no-op.

        Args:
            key: Channel cache key to evict.
        """
        channel = cls._channel_cache.pop(key, None)
        refs = cls._ref_counts.pop(key, 0)
        cls._stub_cache = {k: v for k, v in cls._stub_cache.items() if k[0] != key}
        if channel is None:
            return
        logger.debug("gRPC channel %s replaced at its next use, %d clients still hold the old one", key, refs)
        if refs > 0:
            cls._evicted_refs[channel] = refs
        else:
            await channel.close()

    @classmethod
    async def close_all_cached_channels(cls) -> None:
        """Close all cached channels, reset cache, and clear circuit breakers.

        Intended for server shutdown to ensure clean resource release.
        Clears circuit breaker singletons to prevent unbounded growth
        from dynamically discovered services.
        """
        for channel in [*cls._channel_cache.values(), *cls._evicted_refs]:
            await channel.close()
        cls._channel_cache.clear()
        cls._ref_counts.clear()
        cls._evicted_refs.clear()
        cls._stub_cache.clear()
        cls._service_refs.clear()
        CircuitBreaker.clear_all()

    def _tell_call(self, query_endpoint: str, request: Any, response: Any, started: float | None) -> None:
        """Tell at debug what a call sent and, once answered, what it received. The metadata is never shown.

        Args:
            query_endpoint: rpc name.
            request: What was sent.
            response: What came back, None when the call failed (its failure has its own line).
            started: ``time.perf_counter()`` at the start; None when debug was off or the call was not sent.
        """
        if response is None:
            logger.debug(
                "Request of the failed gRPC call %s.%s: %s",
                self.service_name,
                query_endpoint,
                DebugValue(request),
                extra=RequestContext.current(),
            )
        elif started is not None:
            logger.debug(
                "gRPC call %s.%s done in %.0f ms: sent %s, received %s",
                self.service_name,
                query_endpoint,
                (time.perf_counter() - started) * 1000,
                DebugValue(request),
                DebugValue(response),
                extra=RequestContext.current(),
            )

    async def exec_grpc_query(  # ruff: ignore[complex-structure, too-many-branches, too-many-locals, too-many-statements]
        self,
        query_endpoint: str,
        request: Any,
        timeout: float | None = None,  # ruff: ignore[async-function-with-timeout]  # gRPC deadline, not an asyncio timeout
        metadata: tuple[tuple[str, str], ...] | None = None,
        *,
        retry: bool = True,
    ) -> Any:
        """Execute a gRPC query with circuit breaker protection and retry.

        The circuit breaker is per-service (keyed on ``service_name``).
        When the circuit is OPEN, calls fail immediately with ``TransientServerError``
        — no network round-trip, no timeout wait. The breaker counts one outcome per call, not per attempt.

        Retries on transient errors (UNAVAILABLE, INTERNAL, DEADLINE_EXCEEDED)
        with exponential backoff. Retry count and backoff base are configurable
        via CLIENT_MAX_RETRIES (defaults to 2) and CLIENT_BACKOFF_BASE_MS (defaults to 50 ms).

        Arguments:
            query_endpoint: rpc query name (e.g., "GetSetup", "CreateSetupVersion")
            request: gRPC protobuf request object
            timeout: Deadline of each attempt, in seconds. ``None`` applies CLIENT_TIMEOUT (defaults to 30 s).
            metadata: Optional gRPC metadata pairs; the same metadata is sent on every retry attempt.
                Without an ``x-idempotency-key`` among them, one is minted for this call: a resend
                the server already applied is recognised by a backend that reads it. A caller that
                sends the same write again later (a parked cost) passes its own.
            retry: Resend on a transient status. False sends the call once: for a write the backend
                cannot recognise as a resend.

        Returns:
            gRPC protobuf response object.

        Raises:
            PermissionDeniedError: The peer answered PERMISSION_DENIED (counted as an answer by the breaker).
            TransientServerError: The circuit is open, or every attempt ended on a retryable status.
            ServerError: The peer answered any other status, final for this request.
        """
        rpc_method = getattr(self.stub, query_endpoint, None)
        if rpc_method is None:
            # M3: validate the method before claiming the half-open probe lock,
            # so a missing method can't escape cb.check() and wedge the breaker.
            msg = f"[gRPC-client:{self.service_name}] RPC method '{query_endpoint}' not found on stub"
            logger.error("gRPC call %s.%s failed: the service has no such method", self.service_name, query_endpoint)
            raise ServerError(msg)

        cb = CircuitBreaker.get_or_create(self.service_name)
        try:
            probe = cb.check()
        except CircuitOpenError as e:
            error_msg = f"[gRPC-client:{self.service_name}.{query_endpoint}] {e}"
            e.repeated = not cb.first_refusal(query_endpoint)
            logger.log(
                logging.WARNING
                if not (e.repeated or self.caller_logs_failure or self.caller_logs_open_circuit)
                else logging.DEBUG,
                "gRPC call %s.%s not sent: %s; the next ones of this run are told at debug until the service answers",
                self.service_name,
                query_endpoint,
                DebugValue.visible(e),
            )
            self._tell_call(query_endpoint, request, None, None)
            raise TransientServerError(error_msg) from e
        epoch = cb.epoch
        started = time.perf_counter() if DebugValue.enabled() else None

        if metadata is None or all(key != "x-idempotency-key" for key, _ in metadata):
            metadata = (*(metadata or ()), ("x-idempotency-key", uuid.uuid4().hex))
        client_settings = get_client_settings()
        eff_timeout = timeout if timeout is not None else client_settings.timeout
        max_retries = client_settings.max_retries if retry else 0
        backoff_base_ms = client_settings.backoff_base_ms
        backoff_delays = tuple(backoff_base_ms / 1000 * (2**i) for i in range(max_retries))
        deadline = time.monotonic() + eff_timeout if self._SHARED_DEADLINE and eff_timeout is not None else None
        last_error: grpc.RpcError | None = None

        try:
            for attempt in range(max_retries + 1):
                if attempt > 0:
                    await asyncio.sleep(backoff_delays[attempt - 1])
                attempt_timeout = eff_timeout if deadline is None else deadline - time.monotonic()
                if attempt_timeout is not None and attempt_timeout <= 0 and last_error is not None:
                    logger.debug(
                        "gRPC call %s.%s not retried: its deadline of %g s is spent",
                        self.service_name,
                        query_endpoint,
                        eff_timeout,
                    )
                    cb.record_failure(epoch)
                    break  # the budget is spent: surface the last transport error

                try:
                    response = await rpc_method(request, timeout=attempt_timeout, metadata=metadata)
                except PermissionDeniedError:
                    cb.record_success(epoch)  # the peer answered
                    self._tell_call(query_endpoint, request, None, started)
                    raise
                except grpc.RpcError as e:
                    last_error = e
                    if e.code() in self._RETRYABLE_CODES and attempt < max_retries:
                        logger.warning(
                            "gRPC call %s.%s failed: [%s], attempt %d of %d, retrying in %.0f ms",
                            self.service_name,
                            query_endpoint,
                            e.code().name,
                            attempt + 1,
                            max_retries + 1,
                            backoff_delays[attempt] * 1000,
                        )
                        logger.debug("Text of the failed attempt %d: %s", attempt + 1, DebugValue(e.details()))
                        continue
                    if e.code() in self._CIRCUIT_FAILURE_CODES:
                        cb.record_failure(epoch)
                    else:
                        cb.record_success(epoch)
                    break
                else:
                    cb.record_success(epoch)
                    self._tell_call(query_endpoint, request, response, started)
                    return response

            if last_error is None:
                msg = f"[gRPC-client:{self.service_name}.{query_endpoint}] Retry loop exited without response or error"
                raise ServerError(msg)
            status_code = last_error.code().name
            details = last_error.details()
            retried = last_error.code() in self._RETRYABLE_CODES
            suffix = f" (after {max_retries + 1} attempts)" if retried else ""

            logger.log(
                logging.DEBUG if self.caller_logs_failure else self._failure_level(last_error.code()),
                "gRPC call %s.%s failed: [%s] %s",
                self.service_name,
                query_endpoint,
                status_code,
                DebugValue.visible(details),
            )
            self._tell_call(query_endpoint, request, None, started)
            error_msg = f"[gRPC-client:{self.service_name}.{query_endpoint}] [{status_code}] {details}{suffix}"
            raise (TransientServerError if retried else ServerError)(error_msg) from last_error
        finally:
            # Free the half-open probe this call holds if the loop never resolved it (e.g. CancelledError
            # mid-call or backoff); a call that is not the probe leaves the slot to the probe in flight.
            if probe:
                cb.release_probe(epoch)

    async def exec_grpc_stream(  # ruff: ignore[complex-structure, too-many-branches, too-many-statements]
        self,
        query_endpoint: str,
        rpc_method: Callable[..., Any],
        request: Any,
        timeout: float | None = None,  # ruff: ignore[async-function-with-timeout]  # gRPC deadline, not an asyncio timeout
        metadata: tuple[tuple[str, str], ...] | None = None,
    ) -> AsyncGenerator[Any, None]:
        """Run a server-streaming RPC with circuit breaker protection and pre-first-frame retry.

        The call is retried on transient errors only while no frame was yielded: once the
        first frame is out, an error ends the stream with ``ServerError`` (the caller already
        holds part of the result). The first frame proves the service alive and counts as a
        success in the breaker; a stream that fails later counts as a failure. The gRPC call is
        cancelled in ``finally``, so closing the generator (``aclosing``), an error or a task
        cancel releases it.

        Arguments:
            query_endpoint: rpc name, for logs and error messages.
            rpc_method: the stub's server-streaming method.
            request: gRPC protobuf request object.
            timeout: Deadline of the whole stream in seconds. ``None`` applies the client default.
            metadata: Optional gRPC metadata pairs.

        Yields:
            The response frames, in order.

        Raises:
            ServerError: Circuit open, or gRPC error with status code and details.
        """
        cb = CircuitBreaker.get_or_create(self.service_name)
        try:
            probe = cb.check()
        except CircuitOpenError as e:
            error_msg = f"[gRPC-client:{self.service_name}.{query_endpoint}] {e}"
            e.repeated = not cb.first_refusal(query_endpoint)
            logger.log(
                logging.WARNING if not (e.repeated or self.caller_logs_open_circuit) else logging.DEBUG,
                "gRPC call %s.%s not sent: %s; the next ones of this run are told at debug until the service answers",
                self.service_name,
                query_endpoint,
                DebugValue.visible(e),
            )
            raise ServerError(error_msg) from e
        epoch = cb.epoch
        began = time.perf_counter() if DebugValue.enabled() else None

        client_settings = get_client_settings()
        eff_timeout = timeout if timeout is not None else client_settings.timeout
        max_retries = client_settings.max_retries
        backoff_base_ms = client_settings.backoff_base_ms
        deadline = time.monotonic() + eff_timeout if self._SHARED_DEADLINE and eff_timeout is not None else None
        last_error: grpc.RpcError | None = None
        try:
            for attempt in range(max_retries + 1):
                if attempt > 0:
                    await asyncio.sleep(backoff_base_ms / 1000 * (2 ** (attempt - 1)))
                attempt_timeout = eff_timeout if deadline is None else deadline - time.monotonic()
                if (
                    attempt_timeout is not None
                    and deadline is not None
                    and attempt_timeout <= 0
                    and last_error is not None
                ):
                    logger.debug(
                        "gRPC call %s.%s not retried: its deadline of %g s is spent",
                        self.service_name,
                        query_endpoint,
                        eff_timeout,
                    )
                    cb.record_failure(epoch)
                    error_msg = (
                        f"[gRPC-client:{self.service_name}.{query_endpoint}] "
                        f"[{last_error.code().name}] {last_error.details()}"
                    )
                    logger.error(
                        "gRPC call %s.%s failed: [%s] %s",
                        self.service_name,
                        query_endpoint,
                        last_error.code().name,
                        DebugValue.visible(last_error.details()),
                    )
                    self._tell_call(query_endpoint, request, None, began)
                    raise ServerError(error_msg) from last_error
                call = rpc_method(request, timeout=attempt_timeout, metadata=metadata)
                started = False
                frames = 0
                try:
                    async for frame in call:
                        if not started:
                            cb.record_success(epoch)
                        started = True
                        frames += 1
                        yield frame
                except grpc.RpcError as e:
                    last_error = e
                    if not started and e.code() in self._RETRYABLE_CODES and attempt < max_retries:
                        logger.warning(
                            "gRPC call %s.%s failed: [%s], attempt %d of %d, retrying",
                            self.service_name,
                            query_endpoint,
                            e.code().name,
                            attempt + 1,
                            max_retries + 1,
                        )
                        logger.debug("Text of the failed attempt %d: %s", attempt + 1, DebugValue(e.details()))
                        continue
                    if e.code() in self._CIRCUIT_FAILURE_CODES:
                        cb.record_failure(epoch)
                    elif not started:
                        cb.record_success(epoch)
                    error_msg = f"[gRPC-client:{self.service_name}.{query_endpoint}] [{e.code().name}] {e.details()}"
                    logger.log(
                        self._failure_level(e.code()),
                        "gRPC call %s.%s failed: [%s] %s",
                        self.service_name,
                        query_endpoint,
                        e.code().name,
                        DebugValue.visible(e.details()),
                    )
                    self._tell_call(query_endpoint, request, None, began)
                    raise ServerError(error_msg) from e
                finally:
                    if not call.done():
                        call.cancel()
                if not started:
                    cb.record_success(epoch)
                self._tell_call(query_endpoint, request, f"{frames} messages", began)
                return
        finally:
            if probe:
                cb.release_probe(epoch)

    async def exec_grpc_client_stream(
        self,
        query_endpoint: str,
        rpc_method: Callable[..., Any],
        requests: AsyncIterator[Any],
        timeout: float | None = None,  # ruff: ignore[async-function-with-timeout]  # gRPC deadline, not an asyncio timeout
        metadata: tuple[tuple[str, str], ...] | None = None,
    ) -> Any:
        """Run a client-streaming RPC with circuit breaker protection and no retry.

        The request iterator is consumed by the first attempt, so a failed upload is never
        replayed here: the caller restarts it (the idempotency key makes that safe).

        Arguments:
            query_endpoint: rpc name, for logs and error messages.
            rpc_method: the stub's client-streaming method.
            requests: async iterator of request frames.
            timeout: Deadline of the whole call in seconds. ``None`` applies the client default.
            metadata: Optional gRPC metadata pairs.

        Returns:
            gRPC protobuf response object.

        Raises:
            ServerError: Circuit open, or gRPC error with status code and details.
        """
        cb = CircuitBreaker.get_or_create(self.service_name)
        try:
            probe = cb.check()
        except CircuitOpenError as e:
            error_msg = f"[gRPC-client:{self.service_name}.{query_endpoint}] {e}"
            e.repeated = not cb.first_refusal(query_endpoint)
            logger.log(
                logging.WARNING if not (e.repeated or self.caller_logs_open_circuit) else logging.DEBUG,
                "gRPC call %s.%s not sent: %s; the next ones of this run are told at debug until the service answers",
                self.service_name,
                query_endpoint,
                DebugValue.visible(e),
            )
            raise ServerError(error_msg) from e
        epoch = cb.epoch
        began = time.perf_counter() if DebugValue.enabled() else None

        eff_timeout = timeout if timeout is not None else get_client_settings().timeout
        try:
            response = await rpc_method(requests, timeout=eff_timeout, metadata=metadata)
        except grpc.RpcError as e:
            if e.code() in self._CIRCUIT_FAILURE_CODES:
                cb.record_failure(epoch)
            else:
                cb.record_success(epoch)
            error_msg = f"[gRPC-client:{self.service_name}.{query_endpoint}] [{e.code().name}] {e.details()}"
            logger.log(
                self._failure_level(e.code()),
                "gRPC call %s.%s failed: [%s] %s",
                self.service_name,
                query_endpoint,
                e.code().name,
                DebugValue.visible(e.details()),
            )
            raise ServerError(error_msg) from e
        else:
            cb.record_success(epoch)
            self._tell_call(query_endpoint, "a stream of messages", response, began)
            return response
        finally:
            if probe:
                cb.release_probe(epoch)
