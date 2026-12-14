"""Cost strategies under concurrent and high-volume use.

The gRPC tests interleave real calls of several strategies over the one pooled channel they share,
against the protocol-validating backend of ``cost_backend``; the outcome is checked cost by cost,
not by counting.
"""

from __future__ import annotations

import asyncio
import math
import time
from itertools import starmap
from typing import TYPE_CHECKING

import pytest
from tests.services.cost.cost_backend import CostBackend

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.services.cost.cost_strategy import CostConfig
from digitalkin.services.cost.default_cost import DefaultCost
from digitalkin.services.cost.exceptions import CostServiceError
from digitalkin.services.cost.grpc_cost import GrpcCost

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(60)]


class Load:
    """Ids and configurations shared by the tests."""

    SETUP = "setups:load"
    VERSION = "setup_versions:load-1"
    MISSIONS = ("missions:north", "missions:south", "missions:east", "missions:west")

    @staticmethod
    def configs() -> dict[str, CostConfig]:
        return {
            "llm_in": CostConfig(cost_name="llm_in", cost_type="TOKEN_INPUT", unit="tokens", rate=0.000003),
            "llm_out": CostConfig(cost_name="llm_out", cost_type="TOKEN_OUTPUT", unit="tokens", rate=0.000015),
            "search": CostConfig(cost_name="search", cost_type="API_CALL", unit="calls", rate=0.005),
            "blob": CostConfig(cost_name="blob", cost_type="STORAGE", unit="GB", rate=0.023),
        }


@pytest.fixture
async def backend() -> AsyncIterator[CostBackend]:
    async with CostBackend() as running:
        yield running
    await GrpcClientWrapper.close_all_cached_channels()


@pytest.fixture
async def clients(backend: CostBackend) -> AsyncIterator[dict[str, GrpcCost]]:
    """One strategy per mission; all of them share one pooled channel to the backend.

    Yields:
        The strategies, keyed by mission id.
    """
    strategies = {
        mission_id: GrpcCost(mission_id, Load.SETUP, Load.VERSION, Load.configs(), backend.config())
        for mission_id in Load.MISSIONS
    }
    yield strategies
    for strategy in strategies.values():
        await strategy.close()


@pytest.mark.concurrency
@pytest.mark.grpc
class TestConcurrentRecording:
    """Calls of several strategies interleaved on one channel never mix missions, lose or repeat a cost."""

    async def test_interleaved_writers_record_each_cost_once_under_its_own_mission(
        self, backend: CostBackend, clients: dict[str, GrpcCost]
    ) -> None:
        """96 writes in flight at once (the backend validates each one, about 40 ms apiece)."""
        config_names = list(Load.configs())
        writes = [
            (mission_id, f"{mission_id}/{rank:03d}", config_names[rank % 4], rank + index / 8)
            for rank in range(24)
            for index, mission_id in enumerate(Load.MISSIONS)
        ]

        await asyncio.gather(
            *(
                clients[mission_id].add(name, config_name, quantity)
                for mission_id, name, config_name, quantity in writes
            )
        )

        assert len({strategy._channel for strategy in clients.values()}) == 1
        for mission_id in Load.MISSIONS:
            assert sorted(
                (recorded.name, recorded.quantity, recorded.cost, recorded.unit)
                for recorded in backend.costs(mission_id)
            ) == sorted(
                (name, quantity, Load.configs()[config_name].rate * quantity, Load.configs()[config_name].unit)
                for owner, name, config_name, quantity in writes
                if owner == mission_id
            )

    async def test_listings_running_together_each_read_their_whole_page_sequence(
        self, backend: CostBackend, clients: dict[str, GrpcCost]
    ) -> None:
        """Paged listings of one strategy and of its neighbours overlap; each keeps its own offset."""
        for index, mission_id in enumerate(Load.MISSIONS):
            for rank in range(230):
                backend.seed(
                    mission_id,
                    setup_version_id=Load.VERSION,
                    name=f"{mission_id}/{rank:03d}",
                    cost=1.0,
                    quantity=rank + index / 8,
                    rate=1.0,
                    unit="calls",
                    type="TIME" if rank % 2 else "API_CALL",
                )
        north = clients["missions:north"]

        everything, odd, one, *neighbours = await asyncio.gather(
            north.get_filtered(),
            north.get_filtered(cost_types=["TIME"]),
            north.get("missions:north/117"),
            *(clients[mission_id].get_filtered() for mission_id in Load.MISSIONS[1:]),
        )

        assert [found.name for found in everything] == [f"missions:north/{rank:03d}" for rank in range(230)]
        assert [found.name for found in odd] == [f"missions:north/{rank:03d}" for rank in range(1, 230, 2)]
        assert [(found.name, found.quantity) for found in one] == [("missions:north/117", 117.0)]
        for index, listing in enumerate(neighbours, start=1):
            assert [(found.mission_id, found.quantity) for found in listing] == [
                (Load.MISSIONS[index], rank + index / 8) for rank in range(230)
            ]


@pytest.mark.stress
class TestDefaultCostUnderLoad:
    """The in-memory store stays exact at volume."""

    async def test_a_burst_repeating_names_keeps_the_first_cost_of_each_name(self) -> None:
        """2000 writes over 500 names: the 1500 repeats are refused one by one and change nothing."""
        cost = DefaultCost(Load.MISSIONS[0], Load.SETUP, Load.VERSION, Load.configs())
        config_names = list(Load.configs())
        writes = [(f"cost-{rank % 500:03d}", config_names[rank % 4], rank * 0.75) for rank in range(2000)]

        outcomes = await asyncio.gather(*starmap(cost.add, writes), return_exceptions=True)

        assert [type(outcome) for outcome in outcomes] == [type(None)] * 500 + [CostServiceError] * 1500
        stored = await cost.get_filtered()
        assert [(found.name, found.quantity, found.cost_type.name) for found in stored] == [
            (name, quantity, Load.configs()[config_name].cost_type) for name, config_name, quantity in writes[:500]
        ]
        assert math.fsum(found.cost for found in stored) == math.fsum(
            Load.configs()[config_name].rate * quantity for _, config_name, quantity in writes[:500]
        )

    async def test_ten_missions_writing_the_same_names_into_one_store_read_only_their_own(self) -> None:
        missions = [f"missions:tenant-{index}" for index in range(10)]
        strategies = [DefaultCost(mission_id, Load.SETUP, Load.VERSION, Load.configs()) for mission_id in missions]
        for strategy in strategies[1:]:
            strategy.db = strategies[0].db

        await asyncio.gather(
            *(
                strategy.add(f"cost-{rank:03d}", "search", index * 1000.0 + rank)
                for rank in range(100)
                for index, strategy in enumerate(strategies)
            )
        )

        for index, strategy in enumerate(strategies):
            assert [(found.mission_id, found.name, found.quantity) for found in await strategy.get_filtered()] == [
                (missions[index], f"cost-{rank:03d}", index * 1000.0 + rank) for rank in range(100)
            ]


@pytest.mark.performance
class TestReadBudget:
    """Reading stays cheap once a mission holds thousands of costs."""

    async def test_a_filter_over_five_thousand_costs_answers_within_two_seconds(self) -> None:
        """1250 wanted names against 5000 costs takes about 0.2 s; the budget leaves room for a loaded runner."""
        cost = DefaultCost(Load.MISSIONS[0], Load.SETUP, Load.VERSION, Load.configs())
        config_names = list(Load.configs())
        for rank in range(5000):
            await cost.add(f"cost-{rank:04d}", config_names[rank % 4], float(rank))
        wanted = [f"cost-{rank:04d}" for rank in range(0, 5000, 4)]

        started = time.perf_counter()
        found = await cost.get_filtered(names=wanted, cost_types=["TOKEN_INPUT", "STORAGE"])
        elapsed = time.perf_counter() - started

        assert [each.name for each in found] == wanted
        assert elapsed < 2.0
