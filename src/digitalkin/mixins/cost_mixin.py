"""Cost Mixin to ease trigger deveolpment."""

from typing import Literal

from digitalkin.grpc_servers.exceptions import ServerError
from digitalkin.logger import logger
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.services.cost.cost_strategy import CostData
from digitalkin.services.cost.exceptions import CostServiceError


class CostMixin:
    """Mixin providing cost tracking operations through the cost strategy.

    This mixin wraps cost strategy calls to provide a cleaner API
    for cost tracking in trigger handlers. Cost failures are non-critical
    and never crash tasks.
    """

    @staticmethod
    async def add_cost(context: ModuleContext, name: str, cost_config_name: str, quantity: float) -> None:
        """Add a cost entry using the cost strategy.

        Args:
            context: Module context containing the cost strategy.
            name: Name/identifier for this cost entry.
            cost_config_name: Name of the cost configuration to use.
            quantity: Quantity of units consumed.
        """
        try:
            await context.cost.add(name, cost_config_name, quantity)
        except (CostServiceError, ServerError) as error:
            # The strategy logged the cost it did not record, with its key and its reason.
            logger.debug("Cost %r not recorded: %s", name, type(error).__name__, extra=context.session.current_ids())
        except Exception as error:
            # Not at the top: digitalkin.modules imports the mixins.
            from digitalkin.modules.tool_error import ToolError

            logger.error(
                "Cost %r (config %r, quantity %s) could not be recorded",
                name,
                cost_config_name,
                quantity,
                exc_info=ToolError.redact_exception(error),
                extra=context.session.current_ids(),
            )

    @staticmethod
    async def get_cost(context: ModuleContext, name: str) -> list[CostData]:
        """Get cost entries for a specific name.

        Args:
            context: Module context containing the cost strategy.
            name: Name/identifier to get costs for.

        Returns:
            List of cost data entries, empty on failure.
        """
        try:
            return await context.cost.get(name)
        except Exception as error:
            # Not at the top: digitalkin.modules imports the mixins.
            from digitalkin.modules.tool_error import ToolError

            logger.warning(
                "Cost %r could not be read, an empty list is returned",
                name,
                exc_info=ToolError.redact_exception(error),
                extra=context.session.current_ids(),
            )
            return []

    @staticmethod
    async def get_costs(
        context: ModuleContext,
        names: list[str] | None = None,
        cost_types: list[
            Literal[
                "TOKEN_INPUT",
                "TOKEN_OUTPUT",
                "API_CALL",
                "STORAGE",
                "TIME",
                "OTHER",
            ]
        ]
        | None = None,
    ) -> list[CostData]:
        """Get filtered cost entries.

        Args:
            context: Module context containing the cost strategy.
            names: Optional list of names to filter by.
            cost_types: Optional list of cost types to filter by.

        Returns:
            List of filtered cost data entries, empty on failure.
        """
        try:
            return await context.cost.get_filtered(names, cost_types)
        except Exception as error:
            # Not at the top: digitalkin.modules imports the mixins.
            from digitalkin.modules.tool_error import ToolError

            logger.warning(
                "Costs could not be read (names %s, types %s), an empty list is returned",
                names,
                cost_types,
                exc_info=ToolError.redact_exception(error),
                extra=context.session.current_ids(),
            )
            return []
