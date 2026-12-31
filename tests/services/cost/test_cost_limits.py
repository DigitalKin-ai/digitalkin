"""Cost limits: ``set_limits`` then ``check_limit``, on both cost strategies.

``DefaultCost`` and ``GrpcCost`` each carry their own copy of the limit logic, so every test runs on
both; the gRPC one talks to the protocol-validating backend of ``cost_backend``. Usage is only ever
produced by ``add``: no test writes the accumulated counters by hand.
"""

from __future__ import annotations

import logging
import math
from typing import TYPE_CHECKING

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from tests.services.cost.cost_backend import CostBackend

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.cost import AmountLimit, CostTypeEnum, QuantityLimit
from digitalkin.models.settings.utils.channel import ControlFlow, SecurityMode
from digitalkin.services.cost.cost_strategy import CostConfig, CostStrategy
from digitalkin.services.cost.default_cost import DefaultCost
from digitalkin.services.cost.exceptions import CostServiceError
from digitalkin.services.cost.grpc_cost import GrpcCost

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(30)]


class Budget:
    """Ids, configurations and limit factories shared by the tests."""

    MISSION = "missions:alpha"
    SETUP = "setups:alpha"
    VERSION = "setup_versions:alpha-2"

    @staticmethod
    def configs(api_rate: float = 0.25) -> dict[str, CostConfig]:
        """``api`` costs 0.25 per call (exact in binary), ``llm`` is priced per token, ``free`` costs nothing."""
        return {
            "llm": CostConfig(cost_name="llm", cost_type="TOKEN_INPUT", unit="tokens", rate=0.000003),
            "api": CostConfig(cost_name="api", cost_type="API_CALL", unit="calls", rate=api_rate),
            "free": CostConfig(cost_name="free", cost_type="OTHER", unit="units", rate=0.0),
        }

    @staticmethod
    def quantity(name: str, max_value: float) -> QuantityLimit:
        return QuantityLimit(name=name, type=CostTypeEnum.API_CALL, max_value=max_value)

    @staticmethod
    def amount(name: str, max_value: float) -> AmountLimit:
        return AmountLimit(name=name, type=CostTypeEnum.API_CALL, max_value=max_value)


@pytest.fixture(params=["default", "grpc"])
async def cost(request: pytest.FixtureRequest) -> AsyncIterator[CostStrategy]:
    """Each cost strategy in turn; the gRPC one records through a live backend.

    Yields:
        The strategy under test.
    """
    if request.param == "default":
        yield DefaultCost(Budget.MISSION, Budget.SETUP, Budget.VERSION, Budget.configs())
        return
    async with CostBackend() as backend:
        client = GrpcCost(Budget.MISSION, Budget.SETUP, Budget.VERSION, Budget.configs(), backend.config())
        yield client
        await client.close()
    await GrpcClientWrapper.close_all_cached_channels()


@pytest.mark.edge_case
class TestLimitDecision:
    """A quantity limit bounds the units, an amount limit bounds ``rate * quantity``; the bound is inclusive."""

    @pytest.mark.parametrize(
        ("limit", "config_name", "quantity", "within"),
        [
            pytest.param(Budget.quantity("api", 100.0), "api", 100.0, True, id="quantity-at-the-limit"),
            pytest.param(
                Budget.quantity("api", 100.0), "api", math.nextafter(100.0, math.inf), False, id="quantity-one-ulp-over"
            ),
            pytest.param(Budget.quantity("api", 10.0), "api", 20.0, False, id="quantity-limit-ignores-the-rate"),
            pytest.param(Budget.quantity("api", 0.0), "api", 0.0, True, id="quantity-zero-budget-zero-usage"),
            pytest.param(Budget.quantity("api", 0.0), "api", 5e-324, False, id="quantity-zero-budget-any-usage"),
            pytest.param(Budget.amount("api", 25.0), "api", 100.0, True, id="amount-at-the-limit"),
            pytest.param(Budget.amount("api", 25.0), "api", 100.5, False, id="amount-over"),
            pytest.param(Budget.amount("api", 25.0), "api", 50.0, True, id="amount-limit-prices-with-the-rate"),
            pytest.param(Budget.amount("free", 0.0), "free", 1e12, True, id="amount-of-a-free-cost-is-zero"),
            pytest.param(Budget.quantity("free", 5.0), "free", 6.0, False, id="quantity-of-a-free-cost-still-counts"),
        ],
    )
    async def test_the_limit_kind_decides_what_is_compared_to_the_bound(
        self, cost: CostStrategy, limit: QuantityLimit | AmountLimit, config_name: str, quantity: float, within: bool
    ) -> None:
        await cost.set_limits([limit])

        assert await cost.check_limit(config_name, quantity) is within

    async def test_a_limit_naming_a_config_this_setup_does_not_price_still_allows_what_fits(
        self, cost: CostStrategy
    ) -> None:
        """Limits come with the invocation, the configuration with the setup version: their names need not match."""
        await cost.set_limits([Budget.quantity("embed", 10.0), Budget.quantity("api", 10.0)])

        assert [await cost.check_limit("embed", 10.0), await cost.check_limit("api", 11.0)] == [True, False]


@pytest.mark.unit
class TestLimitBookkeeping:
    """A limit constrains the config it names; ``set_limits`` replaces the limits; what ``add`` recorded counts."""

    async def test_without_limits_any_quantity_is_within(self, cost: CostStrategy) -> None:
        assert await cost.check_limit("api", 1e300) is True

    async def test_each_config_answers_to_its_own_limit_whatever_their_order(self, cost: CostStrategy) -> None:
        await cost.set_limits([Budget.quantity("llm", 1e12), Budget.amount("free", 0.0), Budget.quantity("api", 10.0)])

        assert [
            await cost.check_limit("llm", 1e12),
            await cost.check_limit("api", 10.0),
            await cost.check_limit("api", 11.0),
            await cost.check_limit("free", 1e15),
        ] == [True, True, False, True]

    async def test_a_new_list_of_limits_replaces_the_previous_one(self, cost: CostStrategy) -> None:
        await cost.set_limits([Budget.quantity("api", 10.0), Budget.quantity("llm", 100.0)])
        assert await cost.check_limit("api", 11.0) is False

        await cost.set_limits([Budget.quantity("llm", 5.0)])

        assert [await cost.check_limit("api", 11.0), await cost.check_limit("llm", 6.0)] == [True, False]

        await cost.set_limits([])

        assert await cost.check_limit("llm", 6.0) is True


@pytest.mark.contract
class TestLimitEnforcement:
    """``set_limits``: "limits: List of CostLimit objects to enforce"; what ``add`` recorded counts against them."""

    @pytest.mark.parametrize(
        ("limit", "fits", "exceeds"),
        [
            pytest.param(Budget.quantity("api", 100.0), 40.0, 40.5, id="quantity"),
            pytest.param(Budget.amount("api", 25.0), 40.0, 40.5, id="amount"),
        ],
    )
    async def test_a_recorded_cost_consumes_the_limit_of_its_config_only(
        self, cost: CostStrategy, limit: QuantityLimit | AmountLimit, fits: float, exceeds: float
    ) -> None:
        """``check_limit``: "check if adding this cost would exceed any limits".

        60 calls are recorded (15.0 at 0.25 each): 40 more reach the bound exactly, 40.5 pass it.
        """
        await cost.set_limits([limit])
        await cost.add("first batch", "api", 60.0)
        await cost.add("unrelated", "llm", 1e9)

        assert await cost.check_limit("api", fits) is True
        assert await cost.check_limit("api", exceeds) is False

    @pytest.mark.parametrize(
        "limit",
        [
            pytest.param(Budget.quantity("api", 10.0), id="quantity"),
            pytest.param(Budget.amount("api", 2.5), id="amount"),
        ],
    )
    async def test_a_cost_past_its_limit_is_recorded_reported_and_check_limit_turns_false(
        self, cost: CostStrategy, limit: QuantityLimit | AmountLimit, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The spend already happened: dropping it would under-bill. The SDK never calls ``check_limit`` itself.

        6 calls fit (1.5 at 0.25 each); 6 more make 12 (3.0), past the limit.
        """
        await cost.set_limits([limit])
        await cost.add("first", "api", 6.0)

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            await cost.add("second", "api", 6.0)
            await cost.add("third", "api", 1.0)
        await cost.add("unrelated", "llm", 1e9)

        assert [(found.name, found.quantity) for found in await cost.get_filtered()] == [
            ("first", 6.0),
            ("second", 6.0),
            ("third", 1.0),
            ("unrelated", 1e9),
        ]
        # Told by the cost that passes the limit, not by every cost after it.
        passed = [record for record in caplog.records if "recorded past the" in record.getMessage()]
        assert len(passed) == 1
        assert passed[0].levelno == logging.WARNING
        assert passed[0].getMessage().startswith(f"Cost second recorded past the {limit.limit_type} limit of api: ")
        assert await cost.check_limit("api", 0.0) is False
        assert await cost.check_limit("llm", 1.0) is True


@pytest.mark.property
class TestLimitProperties:
    """Invariants of the decision that hold for any bound, rate and quantity."""

    @settings(max_examples=150, deadline=None)
    @given(
        remote=st.booleans(),
        by_amount=st.booleans(),
        max_value=st.floats(min_value=0, max_value=1e15),
        rate=st.floats(min_value=0, max_value=1e6),
        low=st.floats(min_value=0, max_value=1e15),
        extra=st.floats(min_value=0, max_value=1e15),
    )
    async def test_what_fits_keeps_fitting_when_the_quantity_shrinks(
        self, remote: bool, by_amount: bool, max_value: float, rate: float, low: float, extra: float
    ) -> None:
        if remote:
            cost: CostStrategy = GrpcCost(
                Budget.MISSION,
                Budget.SETUP,
                Budget.VERSION,
                Budget.configs(rate),
                ClientConfig(host="127.0.0.1", port=1, mode=ControlFlow.ASYNC, security=SecurityMode.INSECURE),
            )
        else:
            cost = DefaultCost(Budget.MISSION, Budget.SETUP, Budget.VERSION, Budget.configs(rate))
        await cost.set_limits([Budget.amount("api", max_value) if by_amount else Budget.quantity("api", max_value)])

        assert await cost.check_limit("api", 0.0) is True
        if await cost.check_limit("api", low + extra):
            assert await cost.check_limit("api", low) is True
        await cost.close()
