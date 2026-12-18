"""Default user profile implementation."""

from typing import Any, Literal

from typing_extensions import deprecated

from digitalkin.logger import logger
from digitalkin.services.user_profile.user_profile_strategy import UserProfileStrategy


@deprecated(
    "DefaultUserProfile is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcUserProfile)"
)
class DefaultUserProfile(UserProfileStrategy):
    """Deprecated: no longer kept equal to the user profile service; use GrpcUserProfile.

    Default user profile strategy with in-memory storage.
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
        self.db: dict[str, dict[str, Any]] = {}

    async def get_user_profile(self) -> dict[str, Any] | None:
        """Get user profile from in-memory storage.

        Local mode has no cost backend totalling the mission, so ``mission_cost`` is 0.0
        unless the stored profile carries one.

        Returns:
            A copy of the stored profile plus ``mission_cost``, or None if not found.
        """
        if self.mission_id not in self.db:
            logger.warning("No user profile found for mission_id: %s", self.mission_id)
            return None

        profile = {"mission_cost": 0.0, **self.db[self.mission_id]}
        # TODO(validate): LOCAL-PROFILE-MISSION-COST local mode answers mission_cost next to the profile like gRPC mode
        logger.debug(
            "[VALIDATE LOCAL-PROFILE-MISSION-COST] Retrieved user profile for mission_id: %s (mission_cost=%s)",
            self.mission_id,
            profile["mission_cost"],
        )
        return profile

    async def check_resource_access(  # ruff: ignore[no-self-use]
        self,
        # ruff: ignore[unused-method-argument]
        resource: Literal["setup_id", "module_id", "mission_id", "storage_id", "file_id"],
        # ruff: ignore[unused-method-argument]
        resource_id: str,
    ) -> bool:
        """Local strategy: grant access (no access backend in local mode).

        Args:
            resource: The resource kind.
            resource_id: The resource identifier.

        Returns:
            True.
        """
        return True

    def add_user_profile(self, user_profile_data: dict[str, Any]) -> None:
        """Add a user profile to the in-memory database (helper for testing).

        Args:
            user_profile_data: Dictionary containing user profile data
        """
        self.db[self.mission_id] = user_profile_data
        logger.debug("Added user profile for mission_id: %s", self.mission_id)
