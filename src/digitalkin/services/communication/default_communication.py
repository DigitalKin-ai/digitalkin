"""Default communication implementation (local, for testing)."""

from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Any

from typing_extensions import deprecated

from digitalkin.logger import logger
from digitalkin.services.communication.communication_strategy import CommunicationStrategy


@deprecated(
    "DefaultCommunication is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcCommunication)"
)
class DefaultCommunication(CommunicationStrategy):
    """Deprecated: no longer kept equal to the communication service; use GrpcCommunication.

    Default communication strategy (local implementation).

    This implementation is primarily for testing and development.
    For production, use GrpcCommunication to connect to remote modules.
    """

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
    ) -> None:
        """Initialize the default communication service.

        Args:
            mission_id: Mission identifier
            setup_id: Setup identifier
            setup_version_id: Setup version identifier
        """
        super().__init__(mission_id, setup_id, setup_version_id)
        logger.debug("Initialized DefaultCommunication (local)")

    async def get_module_schemas(  # Default stub implementation; self available for subclass overrides # ruff: ignore[no-self-use]
        self,
        module_address: str,
        module_port: int,
        *,
        module_id: str,
        llm_format: bool = False,
    ) -> dict[str, dict]:
        """Get module schemas (local implementation returns empty schemas).

        Args:
            module_address: Target module address
            module_port: Target module port
            module_id: Target module ID
            llm_format: Return LLM-friendly format

        Returns:
            Empty input, output, setup, secret and cost schemas, the keys GrpcCommunication answers.
        """
        # TODO(validate): LOCAL-SCHEMAS-COST local mode answers an empty "cost" schema like gRPC mode
        logger.debug(
            "[VALIDATE LOCAL-SCHEMAS-COST] DefaultCommunication.get_module_schemas called for %s "
            "(%s:%d, llm_format=%s) — returns empty input/output/setup/secret/cost",
            module_id,
            module_address,
            module_port,
            llm_format,
        )
        return {
            "input": {},
            "output": {},
            "setup": {},
            "secret": {},
            "cost": {},
        }

    async def call_module(  # Default stub: no-op for local mode  # ruff: ignore[no-self-use]
        self,
        module_address: str,
        module_port: int,
        input_data: dict | Any,  # ruff: ignore[unused-method-argument]
        setup_id: str,
        mission_id: str,
        callback: Callable[[Any], Awaitable[None]] | None = None,  # ruff: ignore[unused-method-argument]
        metadata: dict[str, str] | None = None,  # ruff: ignore[unused-method-argument]
    ) -> AsyncGenerator[Any, None]:
        """No-op stub for local-mode tests. Yields nothing.

        Use :class:`GrpcCommunication` for real M2M calls through the
        target module's GatewayService dial-back BiDi.

        Args:
            module_address: Ignored.
            module_port: Ignored.
            input_data: Ignored.
            setup_id: Ignored.
            mission_id: Ignored.
            callback: Ignored.
            metadata: Ignored.

        Yields:
            Nothing.
        """
        logger.debug(
            "DefaultCommunication.call_module is a local-mode no-op",
            extra={
                "module_address": module_address,
                "module_port": module_port,
                "setup_id": setup_id,
                "mission_id": mission_id,
            },
        )
        if False:
            yield None

    async def close(self) -> None:
        """No-op for local communication."""
