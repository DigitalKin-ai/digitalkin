"""Shared error handling utilities for gRPC services."""

from collections.abc import AsyncGenerator, Iterable
from contextlib import asynccontextmanager
from typing import Any

import grpc
from pydantic import ValidationError

from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import (
    OperationRefusedError,
    PermissionDeniedError,
    ServerError,
    TransientServerError,
)
from digitalkin.logger import logger


class GrpcErrorHandlerMixin:
    """Mixin class providing common gRPC error handling functionality.

    Attributes:
        failed_call_as_service_error: Raise ``service_error_class`` for a failed call too, instead
            of ``ServerError``, for a client whose methods document their own error class only.
    """

    failed_call_as_service_error: bool = False

    @staticmethod
    def raise_on_error(result: Any, service_error_class: type[Exception]) -> None:
        """Raise when a ``<Domain>Result`` outcome holds an ``OperationError``.

        Args:
            result: A ``<Domain>Result`` message (``oneof outcome`` with an ``error`` branch).
            service_error_class: Exception raised with the error code and message.

        Raises:
            service_error_class: When the outcome is an ``OperationError``.
        """
        if result.WhichOneof("outcome") == "error":
            msg = f"{result.identifier}: {result.error.code} {result.error.message}"
            raise service_error_class(msg) from OperationRefusedError(result.error.code, msg)

    @staticmethod
    def successful_results(
        operation: str, results: Iterable[Any], *, by_id: bool = False, offset: int = 0
    ) -> list[Any]:
        """Keep the ``<Domain>Result`` items of a bulk response that hold an item.

        Every item holding an ``OperationError`` is dropped and logged with its error code. The message of the
        error may quote a user, and an identifier may be the name a user gave: both are logged at debug only.

        Args:
            operation: RPC name, for the log line.
            results: The ``results`` of a list or batch response.
            by_id: The service identifies these results by id, never by name: a dropped one is logged by its
                identifier instead of its rank.
            offset: How many results of the listing come before these, so that a rank is unique over its pages.

        Returns:
            The results whose outcome is not an ``OperationError``, in order.
        """
        kept = []
        for rank, result in enumerate(results, offset + 1):
            if result.WhichOneof("outcome") == "error":
                logger.warning(
                    "Result %s of %s dropped: [%s]",
                    result.identifier if by_id else "#" + str(rank),
                    operation,
                    result.error.code,
                )
                logger.debug("Dropped result of %s: %s", operation, DebugValue(result))
                continue
            kept.append(result)
        return kept

    @asynccontextmanager
    async def handle_grpc_errors(  # ruff: ignore[complex-structure, too-many-branches]
        self,
        operation: str,
        service_error_class: type[Exception] | None = None,
        subject: str | None = "",
    ) -> AsyncGenerator[Any, Any]:
        """Handle gRPC errors for the given operation.

        A ``ServerError`` is not logged here, nor a service error it caused: ``GrpcClientWrapper`` already logged the
        failed call. Any other error the service itself raises (``service_error_class``) and an unexpected one are,
        an in-band refusal by its code only.

        Args:
            operation: Name of the operation being performed.
            service_error_class: Optional specific service exception class to raise.
                                If not provided, uses the generic ServerError.
            subject: Id of what the operation is about, for the log line. None when the caller logs every
                failure itself.

        Yields:
            Context for the operation.

        Raises:
            PermissionDeniedError: Re-raised as-is so the authz status is never masked.
            TransientServerError: No answer confirmed the call, unless ``failed_call_as_service_error`` is set.
            ServerError: For gRPC-related errors, unless ``failed_call_as_service_error`` is set.
            service_error_class: For service-specific errors if provided.
        """
        if service_error_class is None:
            service_error_class = ServerError
        called = f"{operation} of {subject}" if subject else operation

        try:
            yield
        except PermissionDeniedError:
            raise
        except TransientServerError as e:
            # Kept apart from a refusal: the caller may resend the call, a write only under the same key.
            msg = f"gRPC {operation} failed: {e}"
            raise (service_error_class if self.failed_call_as_service_error else TransientServerError)(msg) from e
        except service_error_class as e:
            # Re-raise service-specific errors as-is
            msg = f"{service_error_class.__name__} in {operation}: {e}"
            if subject is None:
                pass  # logged by the caller
            elif isinstance(e.__cause__, OperationRefusedError):
                logger.warning("%s refused: [%s]", called, e.__cause__.code)
                DebugValue.tell_failure(e)
            elif isinstance(e.__cause__, ValidationError):
                logger.warning(
                    "%s failed on invalid data: %s",
                    called,
                    DebugValue.refusals(e.__cause__),
                )
                DebugValue.tell_failure(e)
            elif e.__cause__ is None:
                logger.warning("%s failed: %s", called, DebugValue.visible(e))
                DebugValue.tell_failure(e)
            elif not isinstance(e.__cause__, ServerError | grpc.RpcError):
                # The text of a converted error quotes its cause, which may hold the data refused.
                logger.warning("%s failed on %s", called, type(e.__cause__).__name__)
                DebugValue.tell_failure(e)
            raise service_error_class(msg) from e
        except ServerError as e:
            # Handle gRPC server errors
            msg = f"gRPC {operation} failed: {e}"
            if self.failed_call_as_service_error:
                raise service_error_class(msg) from e
            raise ServerError(msg) from e
        except Exception as e:
            # Handle unexpected errors
            msg = f"Unexpected error in {operation}: {e}"
            if subject is not None:
                # Not at the top: digitalkin.modules imports the services.
                from digitalkin.modules.tool_error import ToolError

                logger.error("%s failed on an unexpected error", called, exc_info=ToolError.redact_exception(e))
            raise service_error_class(msg) from e
