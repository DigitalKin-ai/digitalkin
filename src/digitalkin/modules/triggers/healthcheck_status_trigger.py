"""Healthcheck status trigger - comprehensive module status."""

import time
from typing import Any, ClassVar, Literal

from digitalkin.logger import logger
from digitalkin.mixins import BaseMixin
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.module_types import DataModel
from digitalkin.models.module.utility import (
    HealthcheckStatusInput,
    HealthcheckStatusOutput,
)
from digitalkin.modules.trigger_handler import TriggerHandler


class HealthcheckStatusTrigger(TriggerHandler, BaseMixin):
    """Handler for comprehensive status healthcheck.

    Reports uptime since this class was imported and the task's ids; ``module_status`` is always ``RUNNING`` and
    ``active_jobs`` always 1.
    """

    protocol: Literal["healthcheck_status"] = "healthcheck_status"
    description: ClassVar[str] = "Comprehensive status healthcheck with uptime, active jobs, and metadata."
    input_format = HealthcheckStatusInput
    _start_time: ClassVar[float] = time.time()

    def __init__(self, context: ModuleContext) -> None:
        """Initialize the handler."""
        super().__init__(context)

    async def handle(
        self,
        input_data: HealthcheckStatusInput,  # Healthcheck needs no input data # ruff: ignore[unused-method-argument]
        setup_data: Any,  # Module-agnostic setup; healthcheck ignores it # ruff: ignore[unused-method-argument]
        context: ModuleContext,
    ) -> None:
        """Handle status healthcheck request.

        Args:
            input_data: The input trigger data (unused for healthcheck).
            setup_data: The setup configuration (unused for healthcheck).
            context: The module context.
        """
        # TODO(validate): HEALTHCHECK-ROOT-ENVELOPE healthcheck frames reach the caller as {"root": {"protocol": ...}}
        logger.info(
            "[VALIDATE HEALTHCHECK-ROOT-ENVELOPE] healthcheck_status output sent under root",
            extra=context.session.current_ids(),
        )
        # TODO(validate): HEALTHCHECK-MODULE-NAME module_name is the module's name, no longer its setup id
        logger.info(
            "[VALIDATE HEALTHCHECK-MODULE-NAME] healthcheck_status reports module_name %s",
            context.metadata.name,
            extra=context.session.current_ids(),
        )
        await context.callbacks.send_message(
            DataModel[HealthcheckStatusOutput](
                root=HealthcheckStatusOutput(
                    module_name=context.metadata.name,
                    module_status="RUNNING",
                    uptime_seconds=time.time() - self._start_time,
                    active_jobs=1,
                    metadata={
                        "job_id": context.session.job_id,
                        "mission_id": context.session.mission_id,
                        "setup_version_id": context.session.setup_version_id,
                    },
                )
            )
        )
