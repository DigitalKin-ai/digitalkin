"""Utility protocols for SDK-provided functionality.

These protocols are automatically available to all modules and don't need to be
explicitly included in module output unions.
"""

from datetime import datetime, timezone
from typing import Any, ClassVar, Literal

from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel, Field, ValidationError

from digitalkin.logger import logger
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.base_types import DataTrigger
from digitalkin.models.module.module import ModuleCodeModel


class UtilityProtocol(DataTrigger):
    """Base class for SDK-provided utility protocols.

    All SDK utility protocols inherit from this class to enable:
    - Easy identification of SDK vs user-defined protocols
    - Auto-injection capability
    - Consistent behavior across the SDK
    """

    @classmethod
    def protocols(cls) -> set[str]:
        """Name the SDK utility protocols (``stream.*``, ``healthcheck_*``), which never reach a model.

        Returns:
            The ``protocol`` value of every utility input and output.
        """
        return {sub.model_fields["protocol"].default for sub in cls.__subclasses__()}

    def to_struct(self) -> struct_pb2.Struct:
        """Wire Struct ``{"root": {...}}`` of a gateway-built sentinel, without ``created_at``.

        Returns:
            The sentinel as a ``StreamRequest``/``StreamResponse`` data Struct.
        """
        data = struct_pb2.Struct()
        data.update({"root": self.model_dump(mode="json", exclude={"created_at"})})
        return data


class StreamStartOutput(UtilityProtocol):
    """First entry of every stream, seeded by the gateway at ``StartStream``."""

    protocol: Literal["stream.start"] = "stream.start"
    task_id: str
    mission_id: str
    setup_id: str
    started_at: str = Field(default_factory=lambda: datetime.now(tz=timezone.utc).isoformat())


class EndOfStreamOutput(UtilityProtocol):
    """Signal that the stream has ended."""

    protocol: Literal["stream.end"] = "stream.end"


class StreamErrorOutput(UtilityProtocol):
    """Failure event; ``fatal`` is always followed by ``stream.end``."""

    protocol: Literal["stream.error"] = "stream.error"
    code: StreamErrorCode
    message: str
    fatal: bool = True

    def failure_text(self) -> str:
        """Agent-facing text of the error.

        Returns:
            ``[CODE] message``.
        """
        code = self.code.value if isinstance(self.code, StreamErrorCode) else self.code
        return f"[{code}] {self.message}"


class StreamCancelledOutput(UtilityProtocol):
    """Signal that the task was cancelled; always followed by ``stream.end``."""

    protocol: Literal["stream.cancelled"] = "stream.cancelled"
    reason: str = "cancelled"

    def failure_text(self) -> str:
        """Agent-facing text of the cancellation.

        Returns:
            ``[CANCELLED] reason``.
        """
        return f"[CANCELLED] {self.reason or 'cancelled'}"


class StreamHeartbeatOutput(UtilityProtocol):
    """Liveness beat from a module that is running but silent; consumers ignore it."""

    protocol: Literal["stream.heartbeat"] = "stream.heartbeat"


class StreamInitHandshake(UtilityProtocol):
    """First dial-back ``StreamRequest``: the consumer answers with its query."""

    protocol: Literal["stream.init"] = "stream.init"


class StreamResumeHandshake(UtilityProtocol):
    """First re-dial ``StreamRequest``: the consumer answers with its cursor in ``seq``."""

    protocol: Literal["stream.resume"] = "stream.resume"


class HealthcheckPingInput(UtilityProtocol):
    """Input for healthcheck ping request."""

    protocol: Literal["healthcheck_ping"] = "healthcheck_ping"


class HealthcheckPingOutput(UtilityProtocol):
    """Output for healthcheck ping response.

    Simple alive check that returns "pong" status.
    """

    protocol: Literal["healthcheck_ping"] = "healthcheck_ping"
    status: Literal["pong"] = "pong"
    latency_ms: float | None = Field(
        default=None,
        description="Round-trip latency in milliseconds",
    )


class ServiceHealthStatus(BaseModel):
    """Health status of a single service."""

    name: str = Field(..., description="Name of the service")
    status: Literal["healthy", "unhealthy", "unknown"] = Field(
        ...,
        description="Health status of the service",
    )
    message: str | None = Field(
        default=None,
        description="Optional message about the service status",
    )


class HealthcheckServicesInput(UtilityProtocol):
    """Input for healthcheck services request."""

    protocol: Literal["healthcheck_services"] = "healthcheck_services"


class HealthcheckServicesOutput(UtilityProtocol):
    """Output for healthcheck services response.

    Reports the health status of all configured services.
    """

    protocol: Literal["healthcheck_services"] = "healthcheck_services"
    services: list[ServiceHealthStatus] = Field(
        ...,
        description="List of service health statuses",
    )
    overall_status: Literal["healthy", "degraded", "unhealthy"] = Field(
        ...,
        description="Overall health status based on all services",
    )


class HealthcheckStatusInput(UtilityProtocol):
    """Input for healthcheck status request."""

    protocol: Literal["healthcheck_status"] = "healthcheck_status"


class HealthcheckStatusOutput(UtilityProtocol):
    """Output for healthcheck status response.

    Comprehensive module status including uptime, active jobs, and metadata.
    """

    protocol: Literal["healthcheck_status"] = "healthcheck_status"
    module_name: str = Field(..., description="Name of the module")
    module_status: str = Field(..., description="Current status of the module")
    uptime_seconds: float | None = Field(
        default=None,
        description="Module uptime in seconds",
    )
    active_jobs: int = Field(
        default=0,
        description="Number of currently active jobs",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Additional metadata about the module",
    )


class StreamFrame:
    """Single parser of gateway stream frames: ``stream.*`` sentinel, module failure or domain frame."""

    _sentinels: ClassVar[dict[str, type[UtilityProtocol]]] = {
        "stream.start": StreamStartOutput,
        "stream.end": EndOfStreamOutput,
        "stream.error": StreamErrorOutput,
        "stream.cancelled": StreamCancelledOutput,
        "stream.heartbeat": StreamHeartbeatOutput,
        "stream.init": StreamInitHandshake,
        "stream.resume": StreamResumeHandshake,
    }

    @classmethod
    def classify(
        cls, frame: dict[str, Any] | struct_pb2.Struct
    ) -> UtilityProtocol | ModuleCodeModel | dict[str, Any] | struct_pb2.Struct:
        """Parse one frame; only sentinels and failures are converted, domain frames come back as given.

        A sentinel or failure that does not validate (a code from a newer peer) is logged and built
        unvalidated (a missing required field set to ``""``), so it is never mistaken for a domain frame.

        Args:
            frame: A frame as a ``MessageToDict`` dict or as the wire Struct.

        Returns:
            The sentinel model, the ``ModuleCodeModel`` of a failure frame, or ``frame`` unchanged.
        """
        model: type[UtilityProtocol | ModuleCodeModel] | None = None
        data: dict[str, Any] = {}
        if isinstance(frame, struct_pb2.Struct):
            root_value = frame.fields.get("root")
            if root_value is None:
                code_value = frame.fields.get("code")
                if code_value is not None and code_value.WhichOneof("kind") == "string_value":
                    model, data = ModuleCodeModel, json_format.MessageToDict(frame)
            else:
                protocol_value = root_value.struct_value.fields.get("protocol")
                if protocol_value is not None and protocol_value.string_value in cls._sentinels:
                    model = cls._sentinels[protocol_value.string_value]
                    data = json_format.MessageToDict(root_value.struct_value)
        else:
            root = frame.get("root")
            if root is None and isinstance(frame.get("code"), str):
                model, data = ModuleCodeModel, frame
            elif isinstance(root, dict) and root.get("protocol") in cls._sentinels:
                model, data = cls._sentinels[root["protocol"]], root
        if model is None:
            return frame
        try:
            return model.model_validate(data)
        except ValidationError as exc:
            # TODO(validate): STREAM-FRAME-SCHEMA every peer's stream.* sentinels and failure frames validate
            logger.warning(
                "[VALIDATE STREAM-FRAME-SCHEMA] Malformed %s frame kept unvalidated: %s frame=%s",
                model.__name__,
                exc,
                data,
            )
            missing = [name for name, field in model.model_fields.items() if field.is_required() and name not in data]
            return model.model_construct(**{**dict.fromkeys(missing, ""), **data})


class UtilityRegistry:
    """Registry for SDK-provided built-in triggers.

    Example:
        builtin_triggers = UtilityRegistry.get_builtin_triggers()
    """

    _builtin_triggers: ClassVar[tuple | None] = None

    @classmethod
    def get_builtin_triggers(cls) -> tuple:
        """Get all SDK-provided built-in trigger handlers.

        Uses lazy loading to avoid circular imports with the modules package.

        Returns:
            Tuple of TriggerHandler subclasses for built-in functionality.
        """
        if cls._builtin_triggers is None:
            from digitalkin.modules.triggers.healthcheck_ping_trigger import (
                HealthcheckPingTrigger,
            )  # Lazy import to avoid circular dependency
            from digitalkin.modules.triggers.healthcheck_services_trigger import (
                HealthcheckServicesTrigger,
            )  # Lazy import to avoid circular dependency
            from digitalkin.modules.triggers.healthcheck_status_trigger import (
                HealthcheckStatusTrigger,
            )  # Lazy import to avoid circular dependency

            cls._builtin_triggers = (
                HealthcheckPingTrigger,
                HealthcheckServicesTrigger,
                HealthcheckStatusTrigger,
            )
        return cls._builtin_triggers
