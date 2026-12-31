"""This module contains the abstract base class for cost strategies."""

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel

from digitalkin.models.services.cost import AmountLimit, CostType, QuantityLimit
from digitalkin.services.base_strategy import BaseStrategy

if TYPE_CHECKING:
    from digitalkin.core.task_manager.redis.redis_outbox import RedisOutbox


class CostConfig(BaseModel):
    """Pydantic model that defines a cost configuration.

    :param cost_name: Name of the cost (unique identifier in the service).
    :param cost_type: The type/category of the cost.
    :param description: A short description of the cost.
    :param unit: The unit of measurement (e.g. token, call, MB).
    :param rate: The cost per unit (e.g. dollars per token).
    """

    cost_name: str
    cost_type: Literal["TOKEN_INPUT", "TOKEN_OUTPUT", "API_CALL", "STORAGE", "TIME", "OTHER"]
    description: str | None = None
    unit: str
    rate: float


class CostData(BaseModel):
    """Data model for cost operations."""

    cost: float
    mission_id: str
    name: str
    cost_type: CostType
    unit: str
    rate: float
    setup_version_id: str
    quantity: float


class CostStrategy(BaseStrategy, ABC):
    """Abstract base class for cost strategies.

    Attributes:
        outbox: Durable copy of the costs a strategy parks, set by the job manager when Redis is available.
    """

    outbox: "RedisOutbox | None" = None

    @abstractmethod
    async def set_limits(self, limits: list[QuantityLimit | AmountLimit]) -> None:
        """Set the limits ``check_limit`` reads for this session.

        Nothing in the SDK calls ``check_limit``: no admission refuses work past a limit. A module that wants
        a limit enforced calls it before spending. ``add`` records every cost, one past its limit too: the
        spend already happened, dropping it would under-bill.

        Args:
            limits: The limits, one per cost config name.
        """

    @abstractmethod
    async def check_limit(self, cost_config_name: str, quantity: float) -> bool:
        """Check if adding this cost would exceed any limits.

        Args:
            cost_config_name: Name of the cost config.
            quantity: Quantity to add.

        Returns:
            True if within limits, False if would exceed.
        """

    @abstractmethod
    async def add(
        self,
        name: str,
        cost_config_name: str,
        quantity: float,
    ) -> None:
        """Register a new cost, once: a strategy backed by a service may park a cost no answer confirmed.

        An implementation logs, at error level, the name, quantity and config of a cost it does not record, before
        raising ``CostServiceError`` or ``ServerError``: ``CostMixin`` tells those two errors at debug level only.

        Args:
            name: Name of the cost.
            cost_config_name: Name of the cost config it is billed under.
            quantity: Quantity to add.

        Raises:
            CostServiceError: The cost is refused.
            ServerError: The service answered a final error status.
        """

    async def flush(self) -> None:
        """Send the costs parked for a later resend; called before the run's ``stream.end``.

        A strategy that parks nothing has nothing to send.
        """

    async def recover(self) -> None:
        """Resend the costs a stopped process left in the outbox; called once at server start.

        Only the costs of a task still live can be billed: a backend that authenticates the task refuses the
        others, which are kept for manual billing. A strategy that parks nothing has nothing to recover.
        """

    @abstractmethod
    async def get(
        self,
        name: str,
    ) -> list[CostData]:
        """Get a cost."""

    @abstractmethod
    async def get_filtered(
        self,
        names: list[str] | None = None,
        cost_types: list[Literal["TOKEN_INPUT", "TOKEN_OUTPUT", "API_CALL", "STORAGE", "TIME", "OTHER"]] | None = None,
    ) -> list[CostData]:
        """Get the costs of the mission matching every given filter; an absent or empty filter does not constrain."""

    @abstractmethod
    async def get_cost_config(self) -> list[CostConfig]:
        """Get cost configuration for the current setup version.

        Horizon does not implement it (``UNIMPLEMENTED``).

        Returns:
            List of CostConfig objects from the database.
        """

    @abstractmethod
    async def set_cost_config(self, configs: list[CostConfig]) -> bool:
        """Store cost configuration for the current setup version.

        Horizon does not implement it (``UNIMPLEMENTED``).

        Args:
            configs: List of CostConfig objects to store.

        Returns:
            True if successfully stored.
        """
