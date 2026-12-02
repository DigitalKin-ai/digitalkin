"""Default secret implementation."""

from typing import Any

from typing_extensions import deprecated

from digitalkin.logger import logger
from digitalkin.services.secret.secret_strategy import SecretStrategy


@deprecated(
    "DefaultSecret is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcSecret)"
)
class DefaultSecret(SecretStrategy):
    """Deprecated: no longer kept equal to the secret service; use GrpcSecret.

    Default secret strategy with in-memory storage.
    """

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
    ) -> None:
        """Initialize the strategy.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup
            setup_version_id: The ID of the setup version
        """
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id)
        self.db: dict[str, dict[str, str]] = {}

    async def get_secret(self) -> dict[str, Any] | None:
        """Get the secret for this setup from in-memory storage.

        Returns:
            Secret values, or None if not found.
        """
        if self.setup_id not in self.db:
            logger.warning("No secret found for setup_id: %s", self.setup_id)
            return None
        return self.db[self.setup_id]

    def add_secret(self, secret_data: dict[str, str]) -> None:
        """Add a secret to the in-memory database (helper for testing).

        The secret service answers a flat object of strings, each value decrypted on its own, so
        only that shape is accepted: a module meets the production shape from its first local run.

        Args:
            secret_data: Secret values by key, every key and value a string.

        Raises:
            ValueError: If secret_data is not a dict of strings (a number, a bool, None, a list or a nested object).
        """
        # Types only, never the values: they are secrets.
        refused = (
            {
                key: type(value).__name__
                for key, value in secret_data.items()
                if not isinstance(key, str) or not isinstance(value, str)
            }
            if isinstance(secret_data, dict)
            else type(secret_data).__name__
        )
        if refused:
            # TODO(validate): LOCAL-SECRET-STRINGS add_secret refuses what the service never answers: non-string values
            logger.warning("[VALIDATE LOCAL-SECRET-STRINGS] secret of %s refused: %s", self.setup_id, refused)
            msg = f"A secret is a flat dict of strings, as the secret service answers it; refused: {refused}"
            raise ValueError(msg)
        self.db[self.setup_id] = secret_data
