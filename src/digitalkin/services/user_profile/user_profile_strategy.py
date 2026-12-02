"""This module contains the abstract base class for UserProfile strategies."""

from abc import ABC, abstractmethod
from typing import Any, Literal

from agentic_mesh_protocol.common.v1 import common_enums_pb2

from digitalkin.services.base_strategy import BaseStrategy


class UserProfileStrategy(BaseStrategy, ABC):
    """Abstract base class for UserProfile strategies."""

    _caller_role: int | None = None

    async def caller_role(self) -> int:
        """Return the caller's organization role, read once from the profile and cached per job.

        The profile's ``org_role`` is server-derived (never from input). An absent profile,
        a scheduled run or an unknown claim count as ``ORG_MEMBER``, as the proto says.

        Returns:
            A ``common.v1.OrgRole`` value: ``ORG_ADMIN`` or ``ORG_MEMBER``.

        Raises:
            UserProfileServiceError: If the service call fails.
        """
        if self._caller_role is None:
            profile = await self.get_user_profile()
            if profile is None:
                return common_enums_pb2.ORG_MEMBER
            role = profile.get("org_role", common_enums_pb2.ORG_ROLE_UNSPECIFIED)
            if isinstance(role, str):
                role = common_enums_pb2.OrgRole.Value(role)
            self._caller_role = role or common_enums_pb2.ORG_MEMBER
        return self._caller_role

    @abstractmethod
    async def get_user_profile(self) -> dict[str, Any] | None:
        """Get user profile data.

        The returned dict carries the profile fields (``org_role`` included, as the
        ``OrgRole`` name) plus ``mission_cost``: the total the mission has accumulated so
        far, in the same unit as the cost service. ``caller_role()`` reads ``org_role``.

        Returns:
            User profile data, or None if not found.

        Raises:
            UserProfileServiceError: If the service call fails (not for missing profiles).
        """

    @abstractmethod
    async def check_resource_access(
        self,
        resource: Literal["setup_id", "module_id", "mission_id", "storage_id", "file_id"],
        resource_id: str,
    ) -> bool:
        """Check whether the caller may access a resource.

        Args:
            resource: The resource kind, named after the ``CheckResourceAccessRequest.resource`` oneof field.
            resource_id: The resource identifier (e.g. the setup_id).

        Returns:
            True if access is granted, False otherwise.

        Raises:
            ResourceNotFoundError: The service holds no such resource (a ``UserProfileServiceError``).
            UserProfileServiceError: If the service call fails.
        """
