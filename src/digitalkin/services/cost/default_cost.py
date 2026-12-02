"""Default cost."""

import math
from typing import Literal

from typing_extensions import deprecated

from digitalkin.logger import logger
from digitalkin.models.services.cost import AmountLimit, CostType, QuantityLimit
from digitalkin.services.cost.cost_strategy import (
    CostConfig,
    CostData,
    CostStrategy,
)
from digitalkin.services.cost.exceptions import CostServiceError


@deprecated(
    "DefaultCost is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcCost)"
)
class DefaultCost(CostStrategy):
    """Deprecated: no longer kept equal to the cost service; use GrpcCost.

    Default cost strategy.
    """

    def __init__(self, mission_id: str, setup_id: str, setup_version_id: str, config: dict[str, CostConfig]) -> None:
        """Initialize the strategy.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version this strategy is associated with
            config: The configuration dictionary for the cost
        """
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id)
        self.config = config
        self.db: dict[str, list[CostData]] = {}
        self._limits: dict[str, QuantityLimit | AmountLimit] = {}
        self._accumulated: dict[str, float] = {}

    async def set_limits(self, limits: list[QuantityLimit | AmountLimit]) -> None:
        """Set the limits ``check_limit`` reads for this session.

        Nothing in the SDK calls ``check_limit``: no admission refuses work past a limit. A module that wants a limit
        enforced calls it before spending.

        Args:
            limits: The limits, one per cost config name; ``add`` never drops a cost past one.
        """
        self._limits = {limit.name: limit for limit in limits}
        self._accumulated = {}

    async def check_limit(self, cost_config_name: str, quantity: float) -> bool:
        """Check if adding this cost would exceed any limits.

        Args:
            cost_config_name: Name of the cost config.
            quantity: Quantity to add.

        Returns:
            True if within limits, False if would exceed.
        """
        limit = self._limits.get(cost_config_name)
        if limit is None:
            return True

        cost_config = self.config.get(cost_config_name)
        if cost_config is None:
            return True

        if limit.limit_type == "quantity":
            current = self._accumulated.get(f"{cost_config_name}_quantity", 0)
            return current + quantity <= limit.max_value

        current = self._accumulated.get(f"{cost_config_name}_amount", 0)
        projected = cost_config.rate * quantity
        return current + projected <= limit.max_value

    async def add(
        self,
        name: str,
        cost_config_name: str,
        quantity: float,
    ) -> None:
        """Create a new record in the cost database.

        Args:
            name: The name of the cost
            cost_config_name: The name of the cost config
            quantity: The quantity of the cost

        Raises:
            CostServiceError: If the quantity is negative or not finite, the config is unknown, or the
                mission already holds a cost of that name.
        """
        # The CostService refuses a quantity that is negative or not finite (CreateCostRequest rules).
        if not math.isfinite(quantity) or quantity < 0:
            msg = f"Cost {name} refused: quantity {quantity} is not a finite number >= 0"
            # TODO(validate): COST-LOCAL-RULES DefaultCost refuses what the CostService refuses
            logger.error("[VALIDATE COST-LOCAL-RULES] %s", msg)
            raise CostServiceError(msg)
        cost_config = self.config.get(cost_config_name)
        if cost_config is None:
            msg = f"Cost config {cost_config_name} not found in the configuration."
            logger.error(msg)
            raise CostServiceError(msg)
        cost_data = CostData.model_validate({
            "name": name,
            "cost": cost_config.rate * quantity,
            "unit": cost_config.unit,
            "cost_type": CostType[cost_config.cost_type],
            "mission_id": self.mission_id,
            "rate": cost_config.rate,
            "quantity": quantity,
            "setup_version_id": self.setup_version_id,
        })
        if cost_data.mission_id not in self.db:
            self.db[cost_data.mission_id] = []
        if cost_data.name in [cost.name for cost in self.db[cost_data.mission_id]]:
            msg = f"Cost with name {cost_data.name} already exists in mission {cost_data.mission_id}"
            logger.error(msg)
            raise CostServiceError(msg)
        self.db[cost_data.mission_id].append(cost_data)
        # Recorded usage counts against the limits check_limit reads.
        self._accumulated[f"{cost_config_name}_quantity"] = (
            self._accumulated.get(f"{cost_config_name}_quantity", 0) + quantity
        )
        self._accumulated[f"{cost_config_name}_amount"] = (
            self._accumulated.get(f"{cost_config_name}_amount", 0) + cost_data.cost
        )
        # TODO(validate): COST-USAGE-ACCUMULATED a recorded cost consumes the limit of its config
        logger.debug("[VALIDATE COST-USAGE-ACCUMULATED] %s usage: %s", cost_config_name, self._accumulated)
        limit = self._limits.get(cost_config_name)
        if limit is not None and self._accumulated[f"{cost_config_name}_{limit.limit_type}"] > limit.max_value:
            # A cost already spent is recorded whatever its limit: dropping it would under-bill. The SDK enforces
            # no limit: a module that wants one calls check_limit before spending.
            # TODO(validate): COST-LIMIT-PASSED a cost past its limit is recorded and reported, never dropped
            logger.warning(
                "[VALIDATE COST-LIMIT-PASSED] cost %s recorded past the %s limit of %s: %s > %s",
                cost_data.name,
                limit.limit_type,
                cost_config_name,
                self._accumulated[f"{cost_config_name}_{limit.limit_type}"],
                limit.max_value,
                extra={"mission_id": self.mission_id},
            )

    async def get(self, name: str) -> list[CostData]:
        """Get the costs of the mission with this name.

        Args:
            name: The name of the cost

        Returns:
            list[CostData]: The matching costs, empty when the mission has none.
        """
        return await self.get_filtered(names=[name])

    async def get_filtered(
        self,
        names: list[str] | None = None,
        cost_types: list[Literal["TOKEN_INPUT", "TOKEN_OUTPUT", "API_CALL", "STORAGE", "TIME", "OTHER"]] | None = None,
    ) -> list[CostData]:
        """Get the costs of the mission matching every given filter, like ``ListCosts``.

        An absent or empty filter does not constrain.

        Args:
            names: The names of the costs
            cost_types: The types of the costs

        Returns:
            list[CostData]: The matching costs, empty when the mission has none.
        """
        costs = [
            cost
            for cost in self.db.get(self.mission_id, [])
            if (not names or cost.name in names) and (not cost_types or cost.cost_type.name in cost_types)
        ]
        logger.info(
            "default costs AND-filtered: names=%s types=%s matched=%d",
            names,
            cost_types,
            len(costs),
        )
        return costs

    async def get_cost_config(self) -> list[CostConfig]:
        """Get cost configuration from in-memory config.

        Returns:
            List of CostConfig objects from the config dictionary.
        """
        return list(self.config.values())

    async def set_cost_config(self, configs: list[CostConfig]) -> bool:
        """Store cost configuration in memory.

        Args:
            configs: List of CostConfig objects to store.

        Returns:
            True if successfully stored.

        Raises:
            CostServiceError: The configuration breaks a CostService rule (duplicated name, rate not finite > 0).
        """
        names = [config.cost_name for config in configs]
        if len(set(names)) != len(names) or not all(math.isfinite(c.rate) and c.rate > 0 for c in configs):
            msg = f"Cost configuration refused: names must be unique and rates finite > 0: {configs}"
            # TODO(validate): COST-LOCAL-RULES DefaultCost refuses what the CostService refuses
            logger.error("[VALIDATE COST-LOCAL-RULES] %s", msg)
            raise CostServiceError(msg)
        self.config = {config.cost_name: config for config in configs}
        logger.debug("Cost configs stored in memory: %s", self.config)
        return True
