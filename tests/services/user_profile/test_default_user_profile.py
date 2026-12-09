"""DefaultUserProfile: the in-memory user-profile strategy, keyed by mission.

What the remote strategy returns for the same calls is held to the protocol in
``test_grpc_user_profile.py``; this file pins the local semantics and the one contract of the
strategy interface the local store has to honour too (``mission_cost``).
"""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import pytest

from digitalkin.services.user_profile.default_user_profile import DefaultUserProfile

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(10)]


class Profiles:
    """Reads an answer as the strategy contract defines it: the profile fields plus ``mission_cost``."""

    @staticmethod
    def fields(fetched: dict[str, Any] | None) -> dict[str, Any] | None:
        """The profile fields of an answer, without the ``mission_cost`` the contract adds to them."""
        return None if fetched is None else {key: value for key, value in fetched.items() if key != "mission_cost"}


@pytest.mark.unit
class TestDefaultUserProfile:
    """``get_user_profile`` answers with the profile stored for the strategy's own mission, or None.

    The answers are compared on their profile fields: the contract adds ``mission_cost`` to them.
    """

    async def test_a_mission_without_profile_reads_none_and_says_which_mission(self) -> None:
        profile = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        profile.db["missions:beta"] = {"user_id": "users:bob"}

        with patch("digitalkin.services.user_profile.default_user_profile.logger") as log:
            assert await profile.get_user_profile() is None

        assert [call.args for call in log.warning.call_args_list] == [
            ("No user profile found for mission_id: %s", "missions:alpha")
        ]

    async def test_the_stored_profile_is_read_back_whole(self) -> None:
        profile = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        stored = {
            "user_id": "users:ada",
            "email": "ada@example.org",
            "credits": [{"source": "plan", "total": 9007199254740993, "remaining": 0.5}],
            "subscription": {"tier": "pro", "status": "active"},
        }

        profile.add_user_profile(stored)

        assert Profiles.fields(await profile.get_user_profile()) == {
            "user_id": "users:ada",
            "email": "ada@example.org",
            "credits": [{"source": "plan", "total": 9007199254740993, "remaining": 0.5}],
            "subscription": {"tier": "pro", "status": "active"},
        }

    async def test_an_empty_profile_is_a_profile_not_a_missing_one(self) -> None:
        profile = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")

        profile.add_user_profile({})

        assert Profiles.fields(await profile.get_user_profile()) == {}

    async def test_a_second_profile_replaces_the_first_instead_of_merging(self) -> None:
        profile = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        profile.add_user_profile({"user_id": "users:ada", "locale": "en-GB"})

        profile.add_user_profile({"user_id": "users:ada"})

        assert Profiles.fields(await profile.get_user_profile()) == {"user_id": "users:ada"}

    async def test_mission_cost_is_zero_unless_the_stored_profile_carries_one_and_the_store_is_untouched(
        self,
    ) -> None:
        """Local mode has no cost backend totalling the mission: 0.0, or what the stored profile seeds."""
        fresh = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        seeded = DefaultUserProfile("missions:beta", "setups:alpha", "setup_versions:alpha-1")
        stored = {"user_id": "users:ada"}
        fresh.add_user_profile(stored)
        seeded.add_user_profile({"user_id": "users:bob", "mission_cost": 12.25})

        assert [(await fresh.get_user_profile()), (await seeded.get_user_profile()), stored] == [
            {"user_id": "users:ada", "mission_cost": 0.0},
            {"user_id": "users:bob", "mission_cost": 12.25},
            {"user_id": "users:ada"},
        ]

    async def test_strategies_sharing_one_store_read_the_profile_of_their_own_mission(self) -> None:
        """The mission selects the profile; the setup and its version do not."""
        alpha = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        same_mission = DefaultUserProfile("missions:alpha", "setups:beta", "setup_versions:beta-4")
        near_miss = DefaultUserProfile("missions:alpha-2", "setups:alpha", "setup_versions:alpha-1")
        beta = DefaultUserProfile("missions:beta", "setups:alpha", "setup_versions:alpha-1")
        same_mission.db = near_miss.db = beta.db = alpha.db

        beta.add_user_profile({"user_id": "users:bob"})
        alpha.add_user_profile({"user_id": "users:ada"})

        assert [
            Profiles.fields(await strategy.get_user_profile()) for strategy in (alpha, same_mission, near_miss, beta)
        ] == [
            {"user_id": "users:ada"},
            {"user_id": "users:ada"},
            None,
            {"user_id": "users:bob"},
        ]


@pytest.mark.parity
class TestParityWithStrategyContract:
    """What ``UserProfileStrategy`` promises whatever the implementation, as the remote strategy delivers it."""

    async def test_the_returned_profile_carries_mission_cost(self) -> None:
        """Contract: "The returned dict carries the profile fields plus ``mission_cost``"."""
        profile = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        profile.add_user_profile({"user_id": "users:ada", "email": "ada@example.org"})

        fetched = await profile.get_user_profile()

        assert fetched is not None
        assert isinstance(fetched.get("mission_cost"), float)
        assert fetched["email"] == "ada@example.org"

    @pytest.mark.parametrize(
        ("kind", "resource_id"),
        [
            ("setup_id", "setups:not-mine"),
            ("module_id", "modules:unknown"),
            ("mission_id", "missions:beta"),
            ("storage_id", "storage:elsewhere"),
            ("file_id", ""),
        ],
    )
    async def test_local_mode_has_no_access_backend_and_grants_every_resource(
        self, kind: str, resource_id: str
    ) -> None:
        """Documented: "Local strategy: grant access (no access backend in local mode)"."""
        profile = DefaultUserProfile("missions:alpha", "setups:alpha", "setup_versions:alpha-1")

        assert await profile.check_resource_access(kind, resource_id) is True  # type: ignore[arg-type]
