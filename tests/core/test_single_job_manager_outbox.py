"""SingleJobManager and the cost outbox.

Contract (``single_job_manager.py``): every task's cost strategy keeps its parked costs in the manager's
``RedisOutbox``; ``start()`` resends, in the background, what a stopped process left there; ``stop()``
cancels a recovery still running, leaving its costs in the outbox.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.services.cost import DefaultCost
from tests.core.runner_harness import RunnerStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    async with RunnerStack.open(monkeypatch) as opened:
        # A real module declares its cost configs; the recovery builds its cost strategy from them.
        monkeypatch.setitem(opened.job_manager.module_class.services_config._configs, "cost", {"config": {}})
        yield opened


@pytest.mark.lifecycle
class TestCostOutboxWiring:
    async def test_every_task_s_cost_strategy_keeps_its_parked_costs_in_the_manager_s_outbox(
        self, stack: RunnerStack
    ) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "done")

        stack.script = script
        await stack.run("t-1", setup.id)
        await stack.run("t-2", setup.id)
        await stack.wait_task("t-1")
        await stack.wait_task("t-2")

        assert [module.context.cost.outbox for module in stack.modules] == [stack.job_manager._outbox] * 2

    async def test_start_recovers_the_outbox_through_the_module_s_cost_strategy(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen: list[Any] = []

        async def recover(self: DefaultCost) -> None:
            await asyncio.sleep(0)
            seen.append(self.outbox)

        monkeypatch.setattr(DefaultCost, "recover", recover)

        await stack.job_manager.start()
        assert stack.job_manager._recovery is not None
        await stack.job_manager._recovery

        assert seen == [stack.job_manager._outbox]

    async def test_stop_cancels_a_recovery_still_running(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        entered = asyncio.Event()
        cancelled: list[bool] = []

        async def recover(self: DefaultCost) -> None:
            entered.set()
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise

        monkeypatch.setattr(DefaultCost, "recover", recover)
        await stack.job_manager.start()
        await entered.wait()

        await stack.job_manager.stop()

        assert cancelled == [True]
        assert stack.job_manager._recovery is not None
        assert stack.job_manager._recovery.cancelled()
