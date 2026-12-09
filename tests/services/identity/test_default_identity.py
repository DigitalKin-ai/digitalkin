"""DefaultIdentity: the stub identity strategy used in local and in remote mode.

The strategy has no backend and no state; what can break is the constant it answers with and the
ids ``ServicesConfig.init_strategy`` hands it positionally.
"""

from __future__ import annotations

import pytest

from digitalkin.services.identity.default_identity import DefaultIdentity

pytestmark = [pytest.mark.comp_services, pytest.mark.unit, pytest.mark.timeout(10)]


@pytest.mark.unit
class TestDefaultIdentity:
    """One constant identity, whatever the mission."""

    @pytest.mark.parametrize(
        ("mission_id", "setup_id", "setup_version_id"),
        [
            ("missions:alpha", "setups:alpha", "setup_versions:alpha-1"),
            ("missions:beta", "setups:beta", "setup_versions:beta-9"),
            ("", "", ""),
        ],
    )
    async def test_the_identity_is_the_same_constant_for_every_mission(
        self, mission_id: str, setup_id: str, setup_version_id: str
    ) -> None:
        identity = DefaultIdentity(mission_id, setup_id, setup_version_id)

        assert await identity.get_identity() == "default_identity"

    async def test_positional_ids_land_on_the_attribute_of_their_name(self) -> None:
        """``init_strategy`` calls ``strategy_class(mission_id, setup_id, setup_version_id)``."""
        identity = DefaultIdentity("missions:alpha", "setups:beta", "setup_versions:gamma-3")

        assert (identity.mission_id, identity.setup_id, identity.setup_version_id) == (
            "missions:alpha",
            "setups:beta",
            "setup_versions:gamma-3",
        )

    async def test_a_strategy_closed_twice_by_task_cleanups_keeps_answering(self) -> None:
        """``ModuleContext.cleanup`` closes identity with every task; in remote mode it is still this class."""
        identity = DefaultIdentity("missions:alpha", "setups:alpha", "setup_versions:alpha-1")

        assert await identity.close() is None
        assert await identity.close() is None

        assert await identity.get_identity() == "default_identity"
