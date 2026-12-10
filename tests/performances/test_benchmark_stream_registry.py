"""Gateway session table at scale: the cost of a ``StreamRegistry`` operation does not grow with live sessions.

Contract (``grpc_servers/stream_registry.py``): sessions live in "a local bounded LRU cache", "No Redis I/O on
register/unregister"; capacity is ``DIGITALKIN_GATEWAY_MAX_STREAMS`` (20 000 by default) and a registration at
capacity is refused, never evicting a live session. Every ``StartStream`` and every ``Stream`` of the gateway goes
through ``get`` and ``register``, so a scan of the table would make each new stream slower as the gateway fills.

Wall-clock numbers are only written to ``DIGITALKIN_AGUI_BENCH_OUT``; what is asserted is the ratio between a
nearly empty table and one holding 15 000 sessions, in the same process, and the exact outcome of every operation.
Capacity rules at small sizes are covered in ``tests/gateway/test_stream_registry.py``.
"""

from __future__ import annotations

import logging
import statistics
import time
from typing import TYPE_CHECKING

import pytest
from tests.performances.perf_support import Bench

from digitalkin.grpc_servers.stream_registry import StreamRegistry
from digitalkin.grpc_servers.stream_session import StreamSession

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = [pytest.mark.comp_gateway, pytest.mark.performance, pytest.mark.timeout(60)]


@pytest.fixture(autouse=True)
def _production_log_level() -> Iterator[None]:
    """Run at INFO like a deployed gateway: at DEBUG the formatter of each register line is the measurement."""
    dk_logger = logging.getLogger("digitalkin")
    previous = dk_logger.level
    dk_logger.setLevel(logging.INFO)
    yield
    dk_logger.setLevel(previous)


class Churn:
    """Streams that open and close on top of the sessions already live, one at a time, timed per operation."""

    @staticmethod
    async def measure(registry: StreamRegistry, looked_up: list[str], count: int, tag: str) -> dict[str, list[int]]:
        """Open, look up, miss and close ``count`` streams while the live sessions stay registered.

        Lookups cycle over the same number of live sessions whatever the table size, so the CPU cache serves both
        measurements alike and only the size of the table differs.

        Returns:
            The cost in ns of each operation, by operation.
        """
        clock = time.perf_counter_ns
        samples: dict[str, list[int]] = {"register": [], "get": [], "get_missing": [], "unregister": []}
        for index in range(count):
            session = StreamSession(task_id=f"{tag}-{index}")
            start = clock()
            accepted = await registry.register(session)
            samples["register"].append(clock() - start)
            # Look up a session that was already there, not the one just added.
            old = looked_up[index % len(looked_up)]
            start = clock()
            found = registry.get(old)
            samples["get"].append(clock() - start)
            start = clock()
            missing = registry.get(f"never-{tag}-{index}")
            samples["get_missing"].append(clock() - start)
            start = clock()
            removed = await registry.unregister(session.task_id)
            samples["unregister"].append(clock() - start)
            assert (accepted, found is not None and found.task_id == old, missing, removed) == (
                True,
                True,
                None,
                session,
            )
        return samples


@pytest.mark.performance
@pytest.mark.stress
class TestRegistryCostAtScale:
    """Each operation costs the same with 10 and with 15 000 live sessions."""

    async def test_register_get_and_unregister_cost_does_not_grow_with_live_sessions(self) -> None:
        registry = StreamRegistry()
        base = [f"live-{index:05d}" for index in range(15_000)]
        for task_id in base[:10]:
            assert await registry.register(StreamSession(task_id=task_id)) is True
        await Churn.measure(registry, base[:10], 300, "warmup")
        small = await Churn.measure(registry, base[:10], 3000, "small")

        for task_id in base[10:]:
            assert await registry.register(StreamSession(task_id=task_id)) is True
        # Ten sessions spread over the table, the last one registered among them.
        large = await Churn.measure(registry, [*base[1500::1500], base[0]], 3000, "large")

        ratios = {op: statistics.median(large[op]) / statistics.median(small[op]) for op in small}
        Bench.save("STREAM_REGISTRY", {f"{op}_ratio_15000_vs_10": ratio for op, ratio in ratios.items()})
        assert {op: ratio < 3 for op, ratio in ratios.items()} == dict.fromkeys(small, True), ratios
        # The churn left the 15 000 sessions exactly as they were.
        assert registry.active_count == 15_000
        assert [registry.get(task_id).task_id for task_id in (base[0], base[7_777], base[-1])] == [  # type: ignore[union-attr]
            base[0],
            base[7_777],
            base[-1],
        ]
