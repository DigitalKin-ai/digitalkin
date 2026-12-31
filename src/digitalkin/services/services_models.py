"""This module contains the strategy models for the services."""

from typing import Generic, TypeVar

from pydantic import BaseModel

from digitalkin.logger import logger
from digitalkin.models.services.services import ServicesMode
from digitalkin.services.communication import CommunicationStrategy
from digitalkin.services.cost import CostStrategy
from digitalkin.services.filesystem import FilesystemStrategy
from digitalkin.services.graph import GraphStrategy
from digitalkin.services.identity import IdentityStrategy
from digitalkin.services.knowledge import KnowledgeStrategy
from digitalkin.services.registry import RegistryStrategy
from digitalkin.services.secret import SecretStrategy
from digitalkin.services.storage import StorageStrategy
from digitalkin.services.task_manager.task_manager_strategy import TaskManagerStrategy
from digitalkin.services.user_profile import UserProfileStrategy

# Define type variables
T = TypeVar(
    "T",
    bound=CommunicationStrategy
    | CostStrategy
    | FilesystemStrategy
    | GraphStrategy
    | IdentityStrategy
    | KnowledgeStrategy
    | RegistryStrategy
    | SecretStrategy
    | StorageStrategy
    | UserProfileStrategy
    | TaskManagerStrategy,
)


class ServicesStrategy(BaseModel, Generic[T]):
    """Service class describing the available services in a Module with local and remote attributes.

    Attributes:
        local: type
        remote: type
    """

    local: type[T]
    remote: type[T]

    def __getitem__(self, mode: str) -> type[T]:
        """Get the service strategy based on the mode.

        Args:
            mode (str): The mode to get the strategy for.

        Returns:
            The strategy based on the mode; the local one, logged, for an unknown mode.
        """
        modes: dict[str, type[T]] = {ServicesMode.LOCAL.value: self.local, ServicesMode.REMOTE.value: self.remote}
        if mode not in modes:
            logger.error("Services mode %r unknown, the local service is used: expected %s", mode, " or ".join(modes))
            return self.local
        return modes[mode]
