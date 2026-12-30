"""Client-side permission middleware for gRPC service-data access.

Two cross-cutting interceptors, one per call shape (a channel registers an interceptor under the
first shape it implements): any call a backend rejects with ``PERMISSION_DENIED`` surfaces as
:class:`PermissionDeniedError`, so callers never handle permission per service. A server-streaming
call raises it from the response iterator, on the read that meets the status. Attached on every
channel, they cover all data services and module-to-module calls uniformly.

The interceptor *returns* a terminal denied call rather than raising: raising a
non-``AioRpcError`` from an aio interceptor leaks into the intercepted call's
``__del__`` (grpc only swallows ``AioRpcError``/``CancelledError`` there), so we
mirror grpc's own ``UnaryUnaryCallResponse`` pattern and raise from ``__await__``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import grpc
import grpc.aio

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.logger import logger

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable


class _DeniedUnaryUnaryCall(grpc.aio.UnaryUnaryCall):
    """A finished unary call that raises ``PermissionDeniedError`` when awaited."""

    def __init__(self, method: str, details: str) -> None:
        self._message = f"[{method}] {details or 'permission denied'}"
        self._details = details

    def cancel(self) -> bool:  # ruff: ignore[no-self-use]
        return False

    def cancelled(self) -> bool:  # ruff: ignore[no-self-use]
        return False

    def done(self) -> bool:  # ruff: ignore[no-self-use]
        return True

    def add_done_callback(self, unused_callback: Any) -> None:
        """No-op: the call is already finished.

        Args:
            unused_callback: Ignored; present to satisfy the call interface.
        """

    def time_remaining(self) -> float | None:  # ruff: ignore[no-self-use]
        return None

    async def initial_metadata(self) -> grpc.aio.Metadata:  # ruff: ignore[no-self-use]
        return grpc.aio.Metadata()

    async def trailing_metadata(self) -> grpc.aio.Metadata:  # ruff: ignore[no-self-use]
        return grpc.aio.Metadata()

    async def code(self) -> grpc.StatusCode:  # ruff: ignore[no-self-use]
        return grpc.StatusCode.PERMISSION_DENIED

    async def details(self) -> str:
        return self._details

    async def debug_error_string(self) -> None:  # ruff: ignore[no-self-use]
        return None

    async def wait_for_connection(self) -> None:
        """No-op: the call already resolved to a permission denial."""

    def __await__(self) -> Any:
        raise PermissionDeniedError(self._message)
        yield  # unreachable; marks this method a generator so it is awaitable


class PermissionClientInterceptor(grpc.aio.UnaryUnaryClientInterceptor):
    """Map a ``PERMISSION_DENIED`` unary reply to ``PermissionDeniedError``."""

    async def intercept_unary_unary(  # ruff: ignore[no-self-use]
        self,
        continuation: Callable[[grpc.aio.ClientCallDetails, Any], Awaitable[Any]],
        client_call_details: grpc.aio.ClientCallDetails,
        request: Any,
    ) -> Any:
        """Return a denied call on PERMISSION_DENIED, else pass the real call through.

        Args:
            continuation: Downstream call continuation.
            client_call_details: Original call details.
            request: Request message.

        Returns:
            The downstream call (a failed one raises its own error when the caller awaits it), or a terminal call
            raising PermissionDeniedError on await.
        """
        call = await continuation(client_call_details, request)
        # Awaiting the call, not ``call.code()``: a call grpc refuses before starting (an illegal metadata key)
        # never gets a status, but its await raises the error.
        try:
            await call
        except Exception as exc:
            if not isinstance(exc, grpc.aio.AioRpcError) or exc.code() != grpc.StatusCode.PERMISSION_DENIED:
                # The caller awaits the same call and gets the same error.
                # TODO(validate): CLIENT-REFUSED-CALL-SURFACES a call grpc refuses before starting fails its caller
                logger.debug("[VALIDATE CLIENT-REFUSED-CALL-SURFACES] call failed in the interceptor: %r", exc)
                return call
            method = client_call_details.method
            method_name = method.decode() if isinstance(method, bytes) else method
            details = exc.details() or ""
            logger.warning("permission denied on %s: %s", method_name, details)
            return _DeniedUnaryUnaryCall(method_name, details)
        return call


class PermissionStreamClientInterceptor(grpc.aio.UnaryStreamClientInterceptor):
    """Map a ``PERMISSION_DENIED`` status of a server-streaming call to ``PermissionDeniedError``.

    A channel registers an interceptor under the first call shape it implements, so the stream
    shape is a class of its own.
    """

    async def intercept_unary_stream(  # ruff: ignore[no-self-use]
        self,
        continuation: Callable[[grpc.aio.ClientCallDetails, Any], Awaitable[Any]],
        client_call_details: grpc.aio.ClientCallDetails,
        request: Any,
    ) -> AsyncIterator[Any]:
        """Re-raise a PERMISSION_DENIED status of the stream as ``PermissionDeniedError``.

        Args:
            continuation: Downstream call continuation.
            client_call_details: Original call details.
            request: Request message.

        Returns:
            The frames of the downstream call; closing the iterator cancels it.

        Raises:
            PermissionDeniedError: From the iterator, when the stream ends in PERMISSION_DENIED.
        """
        call = await continuation(client_call_details, request)

        async def frames() -> AsyncIterator[Any]:
            try:
                async for frame in call:
                    yield frame
            except grpc.aio.AioRpcError as e:
                if e.code() != grpc.StatusCode.PERMISSION_DENIED:
                    raise
                method = client_call_details.method
                method_name = method.decode() if isinstance(method, bytes) else method
                logger.warning("permission denied on %s: %s", method_name, e.details() or "")
                # TODO(validate): PERM-STREAM a PERMISSION_DENIED server-stream surfaces as PermissionDeniedError
                logger.info("[VALIDATE PERM-STREAM] %s stream denied -> PermissionDeniedError", method_name)
                msg = f"[{method_name}] {e.details() or 'permission denied'}"
                raise PermissionDeniedError(msg) from e
            finally:
                call.cancel()

        return frames()
