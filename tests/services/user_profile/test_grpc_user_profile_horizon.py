"""GrpcUserProfile.check_resource_access against Horizon's NOT_FOUND answer.

Horizon's access service raises ResourceNotFoundError for a record it does not hold and for an id that is
not a plain ``table:id`` (``access.service.ts`` loadOwnership), answered with the ``NOT_FOUND`` status
(``user-profile/index.ts:183-185``). That is no verdict on access: the client raises its own
ResourceNotFoundError (a LookupError), which ModuleServicer reads as a missing setup.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

import pytest
from tests.services.user_profile.user_profile_backend import UserProfileBackend

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.user_profile import GrpcUserProfile
from digitalkin.services.user_profile.exceptions import ResourceNotFoundError, UserProfileServiceError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(20)]


@pytest.fixture
async def stage(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[tuple[GrpcUserProfile, UserProfileBackend]]:
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
    get_client_settings.cache_clear()
    async with UserProfileBackend() as backend:
        client = GrpcUserProfile("missions:m", "setups:s", "setup_versions:v", backend.config())
        yield client, backend
        await client.close()
    await GrpcClientWrapper.close_all_cached_channels()


@pytest.mark.security
class TestNotFoundIsNotAVerdict:
    @pytest.mark.parametrize(
        ("kind", "resource_id", "absent"),
        [
            pytest.param("setup_id", "setups:deleted", True, id="unknown-setup"),
            pytest.param("storage_id", "storage:bucket/", False, id="id-horizon-cannot-read"),
        ],
    )
    async def test_a_resource_the_backend_does_not_hold_is_a_lookup_error(
        self, stage: tuple[GrpcUserProfile, UserProfileBackend], kind: str, resource_id: str, *, absent: bool
    ) -> None:
        profile, backend = stage
        backend.grants = {(kind, resource_id)}
        if absent:
            backend.absent = {(kind, resource_id)}

        with pytest.raises(
            ResourceNotFoundError, match=rf"^{kind} {re.escape(resource_id)} not found: Resource not found: "
        ):
            await profile.check_resource_access(kind, resource_id)  # type: ignore[arg-type]

        assert isinstance(ResourceNotFoundError(""), (LookupError, UserProfileServiceError))
        # An answer, not a fault: one call, no retry.
        assert len(backend.named("CheckResourceAccess")) == 1
