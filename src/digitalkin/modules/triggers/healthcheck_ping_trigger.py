"""Healthcheck ping trigger - simple alive check."""

from datetime import UTC, datetime, timezone
from typing import Any, ClassVar, Literal

from digitalkin.logger import logger
from digitalkin.mixins import BaseMixin
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.module_types import DataModel
from digitalkin.models.module.utility import (
    HealthcheckPingInput,
    HealthcheckPingOutput,
)
from digitalkin.modules.trigger_handler import TriggerHandler


class HealthcheckPingTrigger(TriggerHandler, BaseMixin):
    """Handler for simple ping healthcheck.

    Responds immediately with "pong" status to verify the module is responsive; ``latency_ms`` is the time from
    the handler's creation in ``prepare()`` to ``handle()``.
    """

    protocol: Literal["healthcheck_ping"] = "healthcheck_ping"
    description: ClassVar[str] = "Simple ping healthcheck that responds with pong status."
    input_format = HealthcheckPingInput
    _request_time: datetime

    def __init__(self, context: ModuleContext) -> None:
        """Initialize the handler."""
        super().__init__(context)
        # UTC instants: two readings in the module's zone subtract as wall times, off by the DST shift.
        self._request_time = datetime.now(tz=UTC)

    async def handle(
        self,
        input_data: HealthcheckPingInput,  # Healthcheck needs no input data # ruff: ignore[unused-method-argument]
        setup_data: Any,  # Module-agnostic setup; healthcheck ignores it # ruff: ignore[unused-method-argument]
        context: ModuleContext,
    ) -> None:
        """Handle ping healthcheck request.

        Args:
            input_data: The input trigger data (unused for healthcheck).
            setup_data: The setup configuration (unused for healthcheck).
            context: The module context.
        """
        latency_ms = (datetime.now(tz=UTC) - self._request_time).total_seconds() * 1000
        # TODO(validate): HEALTHCHECK-PING-UTC-LATENCY latency_ms is the elapsed time, also across a DST change
        logger.info(
            "[VALIDATE HEALTHCHECK-PING-UTC-LATENCY] healthcheck_ping latency %.1f ms from UTC instants",
            latency_ms,
            extra=context.session.current_ids(),
        )
        # TODO(validate): HEALTHCHECK-ROOT-ENVELOPE healthcheck frames reach the caller as {"root": {"protocol": ...}}
        logger.info(
            "[VALIDATE HEALTHCHECK-ROOT-ENVELOPE] healthcheck_ping output sent under root",
            extra=context.session.current_ids(),
        )
        await context.callbacks.send_message(
            DataModel[HealthcheckPingOutput](root=HealthcheckPingOutput(latency_ms=latency_ms))
        )
