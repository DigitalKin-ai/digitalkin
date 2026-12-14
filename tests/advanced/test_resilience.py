"""``Bulkhead``: per-service concurrency limit with a bounded wait.

Contract (``core/resilience/bulkhead.py``, ``docs/operations.md`` "Capacity model"): each service gets its own
slots, ``DIGITALKIN_BULKHEAD_{SERVICE}_MAX`` or else ``DIGITALKIN_BULKHEAD_DEFAULT_MAX``; a caller that finds
them all taken waits up to ``DIGITALKIN_BULKHEAD_TIMEOUT`` and then gets ``BulkheadFullError``; one instance per
service id, so "a failing/slow service cannot starve others".

Every test holds slots with real concurrent tasks parked on events: occupancy is observed, never written.
"""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING

import pytest
from pydantic import ValidationError

from digitalkin.core.exceptions import BulkheadFullError
from digitalkin.core.resilience.bulkhead import Bulkhead
from tests.advanced.cross_cutting_support import Settings, Waiter

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(15)]


@pytest.fixture(autouse=True)
def _fresh_bulkheads() -> Iterator[None]:
    Bulkhead.clear_all()
    yield
    Bulkhead.clear_all()


class Occupants:
    """Real callers parked inside a bulkhead until the test lets them out."""

    def __init__(self, bulkhead: Bulkhead) -> None:
        self.bulkhead = bulkhead
        self.inside: list[int] = []
        self.entered: list[int] = []
        self.peak = 0
        self.leave = asyncio.Event()
        self.tasks: list[asyncio.Task[None]] = []

    async def _occupy(self, name: int) -> None:
        async with self.bulkhead:
            self.inside.append(name)
            self.entered.append(name)
            self.peak = max(self.peak, len(self.inside))
            try:
                await self.leave.wait()
            finally:
                self.inside.remove(name)

    def enter(self, count: int) -> None:
        start = len(self.tasks)
        self.tasks += [asyncio.create_task(self._occupy(start + index)) for index in range(count)]

    async def holding(self, count: int) -> None:
        await Waiter.until(lambda: len(self.inside) == count, what=f"{count} callers inside the bulkhead")
        # Give callers still queued a chance to barge in if the limit were not enforced.
        for _ in range(5):
            await asyncio.sleep(0)

    async def release(self) -> list[BaseException | None]:
        self.leave.set()
        return await asyncio.gather(*self.tasks, return_exceptions=True)


@pytest.mark.concurrency
class TestBulkheadLimit:
    """The limit is exact: that many callers run together, the rest wait their turn."""

    async def test_exactly_the_limit_runs_together_and_the_rest_wait(self, monkeypatch: pytest.MonkeyPatch) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_STORAGE_MAX": "3", "DIGITALKIN_BULKHEAD_TIMEOUT": "5"})
        bulkhead = Bulkhead.for_service("storage")
        callers = Occupants(bulkhead)

        callers.enter(8)
        await callers.holding(3)

        assert (len(callers.inside), bulkhead.active, bulkhead.available) == (3, 3, 0)
        assert await callers.release() == [None] * 8
        assert callers.peak == 3
        assert sorted(callers.entered) == list(range(8))
        assert (bulkhead.active, bulkhead.available) == (0, 3)

    async def test_waiter_enters_as_soon_as_a_slot_is_freed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_STORAGE_MAX": "1", "DIGITALKIN_BULKHEAD_TIMEOUT": "5"})
        bulkhead = Bulkhead.for_service("storage")
        order: list[str] = []
        holder_inside, holder_leave = asyncio.Event(), asyncio.Event()

        async def holder() -> None:
            async with bulkhead:
                holder_inside.set()
                await holder_leave.wait()
                order.append("holder left")

        async def waiter() -> None:
            async with bulkhead:
                order.append("waiter entered")

        first = asyncio.create_task(holder())
        await holder_inside.wait()
        second = asyncio.create_task(waiter())
        await asyncio.sleep(0.05)
        assert order == [], "the waiter entered a full bulkhead"
        holder_leave.set()
        await asyncio.gather(first, second)

        assert order == ["holder left", "waiter entered"]
        assert (bulkhead.active, bulkhead.available) == (0, 1)

    async def test_slot_is_given_back_when_the_call_raises_or_is_cancelled(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_STORAGE_MAX": "1", "DIGITALKIN_BULKHEAD_TIMEOUT": "0.05"})
        bulkhead = Bulkhead.for_service("storage")
        failure = RuntimeError("backend exploded")

        with pytest.raises(RuntimeError) as raised:
            async with bulkhead:
                raise failure
        assert raised.value is failure
        assert (bulkhead.active, bulkhead.available) == (0, 1)

        callers = Occupants(bulkhead)
        callers.enter(1)
        await callers.holding(1)
        callers.tasks[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await callers.tasks[0]
        assert (bulkhead.active, bulkhead.available) == (0, 1)

        # With a 50 ms timeout, a leaked slot would turn this into BulkheadFullError.
        async with bulkhead:
            assert (bulkhead.active, bulkhead.available) == (1, 0)

    async def test_full_service_does_not_take_slots_from_another(self, monkeypatch: pytest.MonkeyPatch) -> None:
        Settings.apply(
            monkeypatch,
            {
                "DIGITALKIN_BULKHEAD_STORAGE_MAX": "1",
                "DIGITALKIN_BULKHEAD_REGISTRY_MAX": "1",
                "DIGITALKIN_BULKHEAD_TIMEOUT": "0.05",
            },
        )
        storage, registry = Bulkhead.for_service("storage"), Bulkhead.for_service("registry")
        assert Bulkhead.for_service("storage") is storage
        assert registry is not storage
        stuck = Occupants(storage)
        stuck.enter(1)
        await stuck.holding(1)

        with pytest.raises(BulkheadFullError, match=r"^Bulkhead full for storage: 1/1 active, waited 0\.05s$"):
            async with storage:
                pytest.fail("entered a full bulkhead")
        async with registry:
            assert (registry.active, storage.active) == (1, 1)

        assert await stuck.release() == [None]
        assert (storage.available, registry.available) == (1, 1)


@pytest.mark.edge_case
class TestBulkheadTimeout:
    """A caller that cannot get a slot gives up after the timeout and leaves the bulkhead as it found it."""

    async def test_full_bulkhead_refuses_after_the_timeout_and_reports_the_occupancy(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_BILLING_MAX": "2", "DIGITALKIN_BULKHEAD_TIMEOUT": "0.2"})
        bulkhead = Bulkhead.for_service("billing")
        callers = Occupants(bulkhead)
        callers.enter(2)
        await callers.holding(2)
        started = time.monotonic()

        with pytest.raises(BulkheadFullError) as raised:
            async with bulkhead:
                pytest.fail("entered a full bulkhead")

        waited = time.monotonic() - started
        assert str(raised.value) == "Bulkhead full for billing: 2/2 active, waited 0.2s"
        assert 0.18 <= waited < 2.0, f"gave up after {waited:.3f}s for a 0.2s timeout"
        assert (bulkhead.active, bulkhead.available) == (2, 0)
        assert await callers.release() == [None, None]
        assert (bulkhead.active, bulkhead.available) == (0, 2)

    async def test_timed_out_waiters_do_not_consume_slots(self, monkeypatch: pytest.MonkeyPatch) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_BILLING_MAX": "2", "DIGITALKIN_BULKHEAD_TIMEOUT": "0.05"})
        bulkhead = Bulkhead.for_service("billing")
        first = Occupants(bulkhead)
        first.enter(2)
        await first.holding(2)

        for _ in range(3):
            with pytest.raises(BulkheadFullError):
                async with bulkhead:
                    pytest.fail("entered a full bulkhead")
        assert await first.release() == [None, None]

        # Both slots are back, no more and no fewer: two new callers hold together, a third does not get in.
        second = Occupants(bulkhead)
        second.enter(2)
        await second.holding(2)
        assert (bulkhead.active, bulkhead.available) == (2, 0)
        with pytest.raises(BulkheadFullError, match="2/2 active"):
            async with bulkhead:
                pytest.fail("entered a full bulkhead")
        assert await second.release() == [None, None]
        assert second.peak == 2

    async def test_cancelled_waiter_does_not_consume_a_slot(self, monkeypatch: pytest.MonkeyPatch) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_BILLING_MAX": "1", "DIGITALKIN_BULKHEAD_TIMEOUT": "5"})
        bulkhead = Bulkhead.for_service("billing")
        holder = Occupants(bulkhead)
        holder.enter(1)
        await holder.holding(1)
        waiters = Occupants(bulkhead)
        waiters.enter(2)
        await asyncio.sleep(0.01)

        waiters.tasks[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiters.tasks[0]
        assert await holder.release() == [None]

        # The freed slot goes to the waiter that is still there, not to the one that left.
        await waiters.holding(1)
        assert waiters.entered == [1]
        assert (bulkhead.active, bulkhead.available) == (1, 0)
        waiters.leave.set()
        await waiters.tasks[1]
        assert (bulkhead.active, bulkhead.available) == (0, 1)


@pytest.mark.validation
class TestBulkheadConfiguration:
    """Limits come from the environment: a per-service override, else the default."""

    def test_override_applies_to_the_named_service_only(self, monkeypatch: pytest.MonkeyPatch) -> None:
        Settings.apply(
            monkeypatch,
            {
                "DIGITALKIN_BULKHEAD_DEFAULT_MAX": "7",
                "DIGITALKIN_BULKHEAD_STORAGE_MAX": "2",
                "DIGITALKIN_BULKHEAD_USER_PROFILE_MAX": "4",
            },
        )

        limits = {
            name: Bulkhead.for_service(name).available
            for name in ("registry", "storage", "storage_replica", "user_profile", "Storage")
        }

        assert limits == {"registry": 7, "storage": 2, "storage_replica": 7, "user_profile": 4, "Storage": 2}

    @pytest.mark.parametrize("value", ["0", "-3", "many"])
    def test_invalid_override_is_refused_and_registers_nothing(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_DEFAULT_MAX": "7", "DIGITALKIN_BULKHEAD_STORAGE_MAX": value})

        with pytest.raises(ValidationError):
            Bulkhead.for_service("storage")

        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_STORAGE_MAX": "3"})
        assert Bulkhead.for_service("storage").available == 3

    def test_remove_drops_one_service_and_its_next_use_rereads_the_environment(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_STORAGE_MAX": "2", "DIGITALKIN_BULKHEAD_REGISTRY_MAX": "5"})
        storage, registry = Bulkhead.for_service("storage"), Bulkhead.for_service("registry")
        Settings.apply(monkeypatch, {"DIGITALKIN_BULKHEAD_STORAGE_MAX": "6", "DIGITALKIN_BULKHEAD_REGISTRY_MAX": "9"})

        # A live instance keeps the limit it was created with.
        assert Bulkhead.for_service("storage") is storage
        assert storage.available == 2
        Bulkhead.remove("storage")
        Bulkhead.remove("never-created")

        assert Bulkhead.for_service("storage") is not storage
        assert Bulkhead.for_service("storage").available == 6
        assert Bulkhead.for_service("registry") is registry
        assert registry.available == 5
