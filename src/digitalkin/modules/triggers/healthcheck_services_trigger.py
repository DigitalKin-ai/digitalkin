"""Healthcheck services trigger - reports service health."""

from typing import Any, ClassVar, Literal

from digitalkin.logger import logger
from digitalkin.mixins import BaseMixin
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.module_types import DataModel
from digitalkin.models.module.utility import (
    HealthcheckServicesInput,
    HealthcheckServicesOutput,
    ServiceHealthStatus,
)
from digitalkin.modules.trigger_handler import TriggerHandler


class HealthcheckServicesTrigger(TriggerHandler, BaseMixin):
    """Handler for services healthcheck.

    Lists the nine context services, healthy when wired and unknown when None; no service is probed.
    """

    protocol: Literal["healthcheck_services"] = "healthcheck_services"
    description: ClassVar[str] = "Reports health status of all configured services."
    input_format = HealthcheckServicesInput

    def __init__(self, context: ModuleContext) -> None:
        """Initialize the handler."""
        super().__init__(context)

    async def handle(  # ruff: ignore[no-self-use]
        self,
        input_data: HealthcheckServicesInput,  # Healthcheck needs no input data # ruff: ignore[unused-method-argument]
        setup_data: Any,  # Module-agnostic setup; healthcheck ignores it # ruff: ignore[unused-method-argument]
        context: ModuleContext,
    ) -> None:
        """Handle services healthcheck request.

        Args:
            input_data: The input trigger data (unused for healthcheck).
            setup_data: The setup configuration (unused for healthcheck).
            context: The module context.
        """
        services = {
            "storage": context.storage,
            "cost": context.cost,
            "filesystem": context.filesystem,
            "graph": context.graph.port,
            "registry": context.registry,
            "identity": context.identity,
            "knowledge": context.knowledge,
            "communication": context.communication,
            "user_profile": context.user_profile,
            "secret": context.secret,
        }
        services_status: list[ServiceHealthStatus] = []

        for name, service in services.items():
            if service is not None:
                services_status.append(ServiceHealthStatus(name=name, status="healthy"))
            else:
                services_status.append(ServiceHealthStatus(name=name, status="unknown", message="Not configured"))

        # Determine overall status
        healthy_count = sum(1 for s in services_status if s.status == "healthy")
        if healthy_count == len(services_status):
            overall_status = "healthy"
        elif healthy_count > 0:
            overall_status = "degraded"
        else:
            overall_status = "unhealthy"

        # TODO(validate): HEALTHCHECK-SERVICES-ALL identity, communication, secret and graph are listed and graded
        logger.info(
            "[VALIDATE HEALTHCHECK-SERVICES-ALL] healthcheck_services graded %s: %s",
            overall_status,
            services_status,
            extra=context.session.current_ids(),
        )
        # TODO(validate): HEALTHCHECK-ROOT-ENVELOPE healthcheck frames reach the caller as {"root": {"protocol": ...}}
        logger.info(
            "[VALIDATE HEALTHCHECK-ROOT-ENVELOPE] healthcheck_services output sent under root",
            extra=context.session.current_ids(),
        )
        await context.callbacks.send_message(
            DataModel[HealthcheckServicesOutput](
                root=HealthcheckServicesOutput(
                    services=services_status,
                    overall_status=overall_status,  # type: ignore[arg-type]  # String value matches Literal at runtime
                )
            )
        )
