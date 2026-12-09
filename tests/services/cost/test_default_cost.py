"""DefaultCost: the in-memory cost strategy, and how far it stands in for the CostService.

The parity class runs one scenario against ``DefaultCost`` and against ``GrpcCost`` talking to the
protocol-validating backend of ``cost_backend``: a module developed in local mode must read the
same costs, and be refused the same writes, once it runs in remote mode.
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

import pytest
from tests.services.cost.cost_backend import CostBackend

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.services.cost import CostType
from digitalkin.services.cost.cost_strategy import CostConfig, CostData, CostStrategy
from digitalkin.services.cost.default_cost import DefaultCost
from digitalkin.services.cost.exceptions import CostServiceError
from digitalkin.services.cost.grpc_cost import GrpcCost

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(30)]


class Ledger:
    """Ids, configurations and factories shared by the tests."""

    MISSION = "missions:alpha"
    OTHER_MISSION = "missions:beta"
    SETUP = "setups:alpha"
    VERSION = "setup_versions:alpha-2"

    @staticmethod
    def configs() -> dict[str, CostConfig]:
        return {
            "llm_in": CostConfig(cost_name="llm_in", cost_type="TOKEN_INPUT", unit="tokens", rate=0.000003),
            "search": CostConfig(cost_name="search", cost_type="API_CALL", unit="calls", rate=0.005),
            "gpu": CostConfig(cost_name="gpu", cost_type="TIME", unit="hours", rate=1.75),
            "misc": CostConfig(cost_name="misc", cost_type="OTHER", unit="units", rate=0.1),
        }

    @staticmethod
    def local(mission_id: str = "missions:alpha") -> DefaultCost:
        return DefaultCost(mission_id, Ledger.SETUP, Ledger.VERSION, Ledger.configs())

    @staticmethod
    async def scenario(cost: CostStrategy) -> dict[str, list[CostData]]:
        """Record five costs, then read them through every kind of filter.

        Returns:
            Each read, keyed by a label.
        """
        for name, config_name, quantity in [
            ("prompt", "llm_in", 1234.0),
            ("lookup", "search", 3.0),
            ("train", "gpu", 1 / 3),
            ("retry", "search", 0.0),
            ("tâche ✓", "misc", 0.3),
        ]:
            await cost.add(name, config_name, quantity)
        return {
            "everything": await cost.get_filtered(),
            "empty filters": await cost.get_filtered(names=[], cost_types=[]),
            "by name": await cost.get("lookup"),
            "unknown name": await cost.get("lookups"),
            "by names": await cost.get_filtered(names=["train", "ghost", "prompt"]),
            "by types": await cost.get_filtered(cost_types=["API_CALL", "OTHER"]),
            "names and types": await cost.get_filtered(names=["retry", "prompt", "train"], cost_types=["API_CALL"]),
            "disjoint": await cost.get_filtered(names=["prompt"], cost_types=["TIME"]),
        }


@pytest.mark.unit
class TestRecording:
    """``add`` stores ``rate * quantity`` under the ids of the strategy, priced by the current configuration."""

    async def test_a_cost_carries_the_config_and_the_ids_of_the_strategy(self) -> None:
        cost = Ledger.local()

        await cost.add("train", "gpu", 1 / 3)
        await cost.add("prompt", "llm_in", 1234.0)

        assert await cost.get_filtered() == [
            CostData(
                cost=1.75 * (1 / 3),
                mission_id=Ledger.MISSION,
                name="train",
                cost_type=CostType.TIME,
                unit="hours",
                rate=1.75,
                setup_version_id=Ledger.VERSION,
                quantity=1 / 3,
            ),
            CostData(
                cost=0.000003 * 1234.0,
                mission_id=Ledger.MISSION,
                name="prompt",
                cost_type=CostType.TOKEN_INPUT,
                unit="tokens",
                rate=0.000003,
                setup_version_id=Ledger.VERSION,
                quantity=1234.0,
            ),
        ]

    async def test_a_new_configuration_replaces_the_old_one_for_later_costs_only(self) -> None:
        """``set_cost_config`` replaces the whole configuration; costs already recorded keep their price."""
        cost = Ledger.local()
        await cost.add("before", "gpu", 2.0)

        assert (
            await cost.set_cost_config([
                CostConfig(cost_name="gpu", cost_type="TIME", unit="minutes", rate=0.05),
                CostConfig(cost_name="embed", cost_type="TOKEN_INPUT", unit="tokens", rate=0.5),
            ])
            is True
        )
        await cost.add("after", "gpu", 2.0)
        await cost.add("vector", "embed", 4.0)
        with pytest.raises(CostServiceError, match=r"^Cost config search not found in the configuration\.$"):
            await cost.add("lookup", "search", 1.0)

        assert [(found.name, found.cost, found.unit) for found in await cost.get_filtered()] == [
            ("before", 3.5, "hours"),
            ("after", 0.1, "minutes"),
            ("vector", 2.0, "tokens"),
        ]
        assert [(config.cost_name, config.rate) for config in await cost.get_cost_config()] == [
            ("gpu", 0.05),
            ("embed", 0.5),
        ]


@pytest.mark.validation
class TestRefusals:
    """A cost that cannot be priced, or whose name is taken, is refused and leaves the store as it was."""

    @pytest.mark.parametrize("config_name", ["llm", "LLM_IN", "llm_in ", "", "ghost"])
    async def test_a_config_name_that_is_not_an_exact_key_is_refused_and_stores_nothing(self, config_name: str) -> None:
        cost = Ledger.local()
        await cost.add("kept", "search", 2.0)

        with pytest.raises(CostServiceError) as refusal:
            await cost.add("prompt", config_name, 10.0)

        assert str(refusal.value) == f"Cost config {config_name} not found in the configuration."
        assert [(found.name, found.quantity) for found in await cost.get_filtered()] == [("kept", 2.0)]

    async def test_a_name_already_recorded_in_the_mission_is_refused_and_the_first_cost_kept(self) -> None:
        cost = Ledger.local()
        await cost.add("lookup", "search", 2.0)
        await cost.add("other", "search", 5.0)

        with pytest.raises(CostServiceError) as refusal:
            await cost.add("lookup", "gpu", 9.0)

        assert str(refusal.value) == f"Cost with name lookup already exists in mission {Ledger.MISSION}"
        assert [(found.name, found.quantity, found.cost_type) for found in await cost.get_filtered()] == [
            ("lookup", 2.0, CostType.API_CALL),
            ("other", 5.0, CostType.API_CALL),
        ]


@pytest.mark.security
class TestMissionIsolation:
    """Costs are scoped to the mission of the strategy, whoever else writes to the same store."""

    async def test_missions_sharing_one_store_keep_their_costs_apart(self) -> None:
        """Two strategies over the same store: the uniqueness of a name and every read are per mission."""
        alpha = Ledger.local(Ledger.MISSION)
        beta = Ledger.local(Ledger.OTHER_MISSION)
        beta.db = alpha.db

        await alpha.add("lookup", "search", 2.0)
        await beta.add("lookup", "search", 7.0)
        await beta.add("train", "gpu", 1.0)

        assert [(found.mission_id, found.name, found.quantity) for found in await alpha.get_filtered()] == [
            (Ledger.MISSION, "lookup", 2.0)
        ]
        assert [(found.mission_id, found.name, found.quantity) for found in await beta.get("lookup")] == [
            (Ledger.OTHER_MISSION, "lookup", 7.0)
        ]
        assert await alpha.get("train") == []


@pytest.mark.regression
@pytest.mark.edge_case
class TestReads:
    """``get_filtered`` AND-combines its filters; an absent or empty filter does not constrain."""

    @pytest.mark.parametrize(
        ("names", "cost_types", "returned"),
        [
            (None, None, ["a", "b", "c", "d", "e"]),
            ([], [], ["a", "b", "c", "d", "e"]),
            ([], ["TIME"], ["c", "e"]),
            (["e", "zz", "b"], None, ["b", "e"]),
            (["e", "zz", "b"], [], ["b", "e"]),
            (None, ["OTHER", "API_CALL"], ["b", "d"]),
            (["a", "b", "c"], ["TIME", "API_CALL"], ["b", "c"]),
            (["a"], ["TIME"], []),
            (["A"], None, []),
        ],
    )
    async def test_filters_select_by_exact_name_and_type_name_in_recording_order(
        self, names: list[str] | None, cost_types: list[Any] | None, returned: list[str]
    ) -> None:
        cost = Ledger.local()
        for name, config_name in [("a", "llm_in"), ("b", "search"), ("c", "gpu"), ("d", "misc"), ("e", "gpu")]:
            await cost.add(name, config_name, 1.0)

        assert [found.name for found in await cost.get_filtered(names=names, cost_types=cost_types)] == returned

    async def test_a_name_selects_the_costs_of_exactly_that_name(self) -> None:
        """Names are exact keys: no prefix, substring or case-folded match; ``Call`` is another cost than ``call``."""
        cost = Ledger.local()
        for name in ("caller", "call", "cal", "Call", "recall"):
            await cost.add(name, "search", 1.0)

        assert [found.name for found in await cost.get("call")] == ["call"]
        assert [found.name for found in await cost.get_filtered(names=["cal", "Call"])] == ["cal", "Call"]

    async def test_a_mission_without_any_cost_reads_empty_through_every_entry_point(self) -> None:
        cost = Ledger.local()

        assert await cost.get_filtered() == []
        assert await cost.get_filtered(names=["a"], cost_types=["TIME"]) == []
        assert await cost.get("a") == []


@pytest.mark.parity
@pytest.mark.grpc
class TestParityWithCostService:
    """What ``DefaultCost`` answers is what ``GrpcCost`` answers against a protocol-validating backend."""

    @pytest.fixture
    async def remote(self) -> AsyncIterator[GrpcCost]:
        async with CostBackend() as backend:
            client = GrpcCost(Ledger.MISSION, Ledger.SETUP, Ledger.VERSION, Ledger.configs(), backend.config())
            yield client
            await client.close()
        await GrpcClientWrapper.close_all_cached_channels()

    async def test_the_same_scenario_reads_the_same_costs_in_both_modes(self, remote: GrpcCost) -> None:
        local_reads = await Ledger.scenario(Ledger.local())
        remote_reads = await Ledger.scenario(remote)

        assert {label: [found.name for found in found_costs] for label, found_costs in local_reads.items()} == {
            "everything": ["prompt", "lookup", "train", "retry", "tâche ✓"],
            "empty filters": ["prompt", "lookup", "train", "retry", "tâche ✓"],
            "by name": ["lookup"],
            "unknown name": [],
            "by names": ["prompt", "train"],
            "by types": ["lookup", "retry", "tâche ✓"],
            "names and types": ["retry"],
            "disjoint": [],
        }
        assert local_reads == remote_reads

    async def test_the_stored_configuration_reads_the_same_in_both_modes(self, remote: GrpcCost) -> None:
        configs = [
            CostConfig(cost_name="gpu", cost_type="TIME", description="GPU hours", unit="hours", rate=1.75),
            CostConfig(cost_name="embed", cost_type="TOKEN_INPUT", description="Embeddings", unit="tokens", rate=5e-7),
        ]
        local = Ledger.local()

        assert await local.set_cost_config(configs) is await remote.set_cost_config(configs) is True

        assert await local.get_cost_config() == await remote.get_cost_config() == configs

    async def test_later_costs_are_priced_by_the_configuration_last_stored_in_both_modes(
        self, remote: GrpcCost
    ) -> None:
        """``DefaultCost`` re-prices from the stored configuration; ``GrpcCost`` must not refuse what it just stored."""
        configs = [
            CostConfig(cost_name="gpu", cost_type="TIME", description="GPU", unit="minutes", rate=0.05),
            CostConfig(cost_name="embed", cost_type="TOKEN_INPUT", description="Embeddings", unit="tokens", rate=0.5),
        ]
        local = Ledger.local()

        for cost in (local, remote):
            await cost.set_cost_config(configs)
            await cost.add("after", "gpu", 2.0)
            await cost.add("vector", "embed", 4.0)

        assert [(found.name, found.cost, found.unit) for found in await remote.get_filtered()] == [
            (found.name, found.cost, found.unit) for found in await local.get_filtered()
        ]
        assert [(found.name, found.cost, found.unit) for found in await local.get_filtered()] == [
            ("after", 0.1, "minutes"),
            ("vector", 2.0, "tokens"),
        ]

    async def test_a_configuration_without_description_reads_the_same_in_both_modes(self, remote: GrpcCost) -> None:
        configs = [CostConfig(cost_name="gpu", cost_type="TIME", unit="hours", rate=1.75)]
        local = Ledger.local()
        await local.set_cost_config(configs)
        await remote.set_cost_config(configs)

        assert await local.get_cost_config() == await remote.get_cost_config()

    @pytest.mark.parametrize("quantity", [-0.5, math.nan, math.inf])
    async def test_a_quantity_the_service_refuses_is_refused_locally_too(
        self, remote: GrpcCost, quantity: float
    ) -> None:
        with pytest.raises(Exception, match=r"INVALID_ARGUMENT"):
            await remote.add("refund", "search", quantity)
        local = Ledger.local()

        with pytest.raises(CostServiceError):
            await local.add("refund", "search", quantity)

        assert await local.get_filtered() == []

    @pytest.mark.parametrize(
        "configs",
        [
            [CostConfig(cost_name="free", cost_type="OTHER", unit="u", rate=0.0)],
            [
                CostConfig(cost_name="twin", cost_type="TIME", unit="h", rate=1.0),
                CostConfig(cost_name="twin", cost_type="OTHER", unit="u", rate=2.0),
            ],
        ],
        ids=["zero-rate", "duplicated-name"],
    )
    async def test_a_configuration_the_service_refuses_is_refused_locally_too(
        self, remote: GrpcCost, configs: list[CostConfig]
    ) -> None:
        with pytest.raises(Exception, match=r"INVALID_ARGUMENT"):
            await remote.set_cost_config(configs)
        local = Ledger.local()

        with pytest.raises(CostServiceError):
            await local.set_cost_config(configs)

        assert await local.get_cost_config() == list(Ledger.configs().values())
