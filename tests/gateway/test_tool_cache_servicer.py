"""Per-setup tool cache of ``ModuleServicer`` (TTL, capacity, singleflight) and its hand-over to a module.

The servicer is allocated without its constructor (which needs Redis and CLI args); every method under
test is the real one, running on the two dicts it owns.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from digitalkin.grpc_servers import module_servicer
from digitalkin.grpc_servers.module_servicer import ModuleServicer
from digitalkin.models.module.tool_cache import ToolCache, ToolModuleInfo
from digitalkin.utils.package_discover import ModuleDiscoverer
from tests.mocks.modules import SimpleMockModule

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(15)]


class _Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def monotonic(self) -> float:
        return self.now


class _Tools:
    @staticmethod
    def info(setup_id: str) -> ToolModuleInfo:
        return ToolModuleInfo(
            module_id=f"modules:{setup_id}",
            module_type="tool_module",
            address="tool.internal",
            port=50055,
            setup_id=setup_id,
            tool_name=f"Tool {setup_id}",
        )

    @staticmethod
    def cache(*setup_ids: str) -> ToolCache:
        cache = ToolCache()
        for setup_id in setup_ids:
            cache.add(_Tools.info(setup_id))
        return cache


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    clock = _Clock()
    monkeypatch.setattr(module_servicer, "time", SimpleNamespace(monotonic=clock.monotonic))
    return clock


@pytest.fixture
def servicer(monkeypatch: pytest.MonkeyPatch, clock: _Clock) -> ModuleServicer:
    monkeypatch.setenv("DIGITALKIN_GATEWAY_QUEUE_TOOLKIT_CACHE_TTL_S", "100")
    monkeypatch.setenv("DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX", "3")
    servicer = ModuleServicer.__new__(ModuleServicer)
    servicer._tool_cache_by_setup = {}
    servicer._tool_cache_inflight = {}
    return servicer


@pytest.mark.edge_case
class TestTtlAndCapacity:
    def test_an_entry_is_served_until_its_own_ttl_elapses_then_dropped(
        self, servicer: ModuleServicer, clock: _Clock
    ) -> None:
        early, late = _Tools.cache("setups:tool-a"), _Tools.cache("setups:tool-b")
        servicer.set_tool_cache("setups:early", early)
        clock.now = 1050.0
        servicer.set_tool_cache("setups:late", late)

        clock.now = 1099.999
        just_before = (servicer.get_tool_cache("setups:early"), servicer.get_tool_cache("setups:late"))
        clock.now = 1100.0
        at_expiry = (servicer.get_tool_cache("setups:early"), servicer.get_tool_cache("setups:late"))

        assert just_before[0] is early
        assert just_before[1] is late
        assert at_expiry[0] is None
        assert at_expiry[1] is late
        assert list(servicer._tool_cache_by_setup) == ["setups:late"]
        assert servicer.get_tool_cache("setups:never-set") is None

    def test_setting_an_entry_again_restarts_its_ttl(self, servicer: ModuleServicer, clock: _Clock) -> None:
        first, second = _Tools.cache("setups:tool-a"), _Tools.cache("setups:tool-b")
        servicer.set_tool_cache("setups:s", first)
        clock.now = 1090.0
        servicer.set_tool_cache("setups:s", second)

        clock.now = 1189.0

        assert servicer.get_tool_cache("setups:s") is second

    def test_at_capacity_the_oldest_inserted_setup_is_evicted_and_the_cache_never_grows_past_the_limit(
        self, servicer: ModuleServicer
    ) -> None:
        caches = {f"setups:s{n}": _Tools.cache(f"setups:tool-{n}") for n in range(5)}
        for setup_id in ("setups:s0", "setups:s1", "setups:s2"):
            servicer.set_tool_cache(setup_id, caches[setup_id])
        # A read is not an insertion: s0 stays the oldest.
        assert servicer.get_tool_cache("setups:s0") is caches["setups:s0"]

        servicer.set_tool_cache("setups:s3", caches["setups:s3"])
        servicer.set_tool_cache("setups:s4", caches["setups:s4"])

        assert {setup_id: servicer.get_tool_cache(setup_id) for setup_id in caches} == {
            "setups:s0": None,
            "setups:s1": None,
            "setups:s2": caches["setups:s2"],
            "setups:s3": caches["setups:s3"],
            "setups:s4": caches["setups:s4"],
        }

    async def test_an_unresolved_build_takes_no_slot_so_it_evicts_no_cached_setup(
        self, servicer: ModuleServicer
    ) -> None:
        """The cache holds 3 setups: an unresolved build must not push a real one out."""
        cached = {f"setups:s{n}": _Tools.cache(f"setups:tool-{n}") for n in range(3)}
        for setup_id, cache in cached.items():
            servicer.set_tool_cache(setup_id, cache)

        nothing = await servicer.get_or_build_tool_cache("setups:none", TestSingleflightBuild._Builder(None))

        assert nothing is None
        assert {setup_id: servicer.get_tool_cache(setup_id) for setup_id in cached} == cached
        assert list(servicer._tool_cache_by_setup) == list(cached)

    def test_invalidation_drops_every_setup_so_the_next_lookup_misses(self, servicer: ModuleServicer) -> None:
        servicer.set_tool_cache("setups:s0", _Tools.cache("setups:tool-0"))
        servicer.set_tool_cache("setups:s1", _Tools.cache("setups:tool-1"))

        servicer.invalidate_tool_cache()
        servicer.invalidate_tool_cache()

        assert (servicer.get_tool_cache("setups:s0"), servicer.get_tool_cache("setups:s1")) == (None, None)


@pytest.mark.concurrency
class TestSingleflightBuild:
    class _Builder:
        """A slow resolver that counts its runs."""

        def __init__(self, result: Any) -> None:
            self.runs = 0
            self._result = result

        async def __call__(self) -> Any:
            self.runs += 1
            await asyncio.sleep(0.02)
            if isinstance(self._result, Exception):
                raise self._result
            return self._result

    async def test_concurrent_misses_of_one_setup_build_once_and_other_setups_build_on_their_own(
        self, servicer: ModuleServicer
    ) -> None:
        alpha, beta = self._Builder(_Tools.cache("setups:tool-a")), self._Builder(_Tools.cache("setups:tool-b"))

        results = await asyncio.gather(
            *(servicer.get_or_build_tool_cache("setups:alpha", alpha) for _ in range(10)),
            servicer.get_or_build_tool_cache("setups:beta", beta),
        )
        again = await servicer.get_or_build_tool_cache("setups:alpha", alpha)

        assert (alpha.runs, beta.runs) == (1, 1)
        assert {id(result) for result in results[:10]} == {id(servicer.get_tool_cache("setups:alpha"))}
        assert list(results[0].declared) == ["setups:tool-a"]
        assert list(results[10].declared) == ["setups:tool-b"]
        assert again is results[0]
        assert servicer._tool_cache_inflight == {}

    async def test_a_failed_build_fails_every_waiter_caches_nothing_and_the_next_call_builds_again(
        self, servicer: ModuleServicer
    ) -> None:
        failing = self._Builder(ConnectionError("registry unreachable"))

        outcomes = await asyncio.gather(
            *(servicer.get_or_build_tool_cache("setups:alpha", failing) for _ in range(4)), return_exceptions=True
        )
        recovered = self._Builder(_Tools.cache("setups:tool-a"))
        rebuilt = await servicer.get_or_build_tool_cache("setups:alpha", recovered)

        assert failing.runs == 1
        assert [(type(outcome), str(outcome)) for outcome in outcomes] == [
            (ConnectionError, "registry unreachable")
        ] * 4
        assert recovered.runs == 1
        assert servicer.get_tool_cache("setups:alpha") is rebuilt
        assert servicer._tool_cache_inflight == {}

    @pytest.mark.parametrize("empty_value", [ToolCache, dict], ids=["empty-tool-cache", "empty-mapping"])
    async def test_an_empty_resolution_is_cached_but_a_none_result_is_not(
        self, servicer: ModuleServicer, empty_value: type
    ) -> None:
        """All tool refs NOT_FOUND is a real observation, kept "regardless of entry count"; ``None`` is not."""
        empty, nothing = self._Builder(empty_value()), self._Builder(None)

        first_empty = await servicer.get_or_build_tool_cache("setups:empty", empty)
        second_empty = await servicer.get_or_build_tool_cache("setups:empty", empty)
        first_none = await servicer.get_or_build_tool_cache("setups:none", nothing)
        second_none = await servicer.get_or_build_tool_cache("setups:none", nothing)

        assert (empty.runs, second_empty is first_empty, first_empty) == (1, True, empty_value())
        assert (nothing.runs, first_none, second_none) == (2, None, None)

    async def test_a_cancelled_leading_build_does_not_leave_the_other_callers_waiting_forever(
        self, servicer: ModuleServicer
    ) -> None:
        """A task cancelled while it resolves tools must not hang the other tasks of the same setup."""
        started = asyncio.Event()

        async def _slow_build() -> ToolCache:
            started.set()
            await asyncio.sleep(30)
            return _Tools.cache("setups:tool-a")

        leader = asyncio.create_task(servicer.get_or_build_tool_cache("setups:alpha", _slow_build))
        await started.wait()
        follower = asyncio.create_task(servicer.get_or_build_tool_cache("setups:alpha", _slow_build))
        await asyncio.sleep(0)
        leader.cancel()

        done, _pending = await asyncio.wait({follower}, timeout=1)
        follower.cancel()
        await asyncio.gather(leader, follower, return_exceptions=True)

        assert follower in done
        assert servicer._tool_cache_inflight == {}

    async def test_a_request_after_an_invalidation_never_gets_a_build_started_before_it(
        self, servicer: ModuleServicer
    ) -> None:
        """Docstring: "Clear tool cache. Next request re-resolves tool definitions" (the setup cache drops its flights)."""
        release = asyncio.Event()

        async def _build_before_the_change() -> ToolCache:
            await release.wait()
            return _Tools.cache("setups:tool-before")

        after_the_change = self._Builder(_Tools.cache("setups:tool-after"))
        before = asyncio.create_task(servicer.get_or_build_tool_cache("setups:alpha", _build_before_the_change))
        await asyncio.sleep(0)

        servicer.invalidate_tool_cache()
        after = asyncio.create_task(servicer.get_or_build_tool_cache("setups:alpha", after_the_change))
        await asyncio.sleep(0)
        release.set()
        await asyncio.gather(before, after)

        assert after_the_change.runs == 1
        assert list(after.result().declared) == ["setups:tool-after"]
        assert list(servicer.get_tool_cache("setups:alpha").declared) == ["setups:tool-after"]

    async def test_an_expired_entry_is_rebuilt(self, servicer: ModuleServicer, clock: _Clock) -> None:
        stale, fresh = self._Builder(_Tools.cache("setups:tool-old")), self._Builder(_Tools.cache("setups:tool-new"))
        await servicer.get_or_build_tool_cache("setups:alpha", stale)

        clock.now += 100.0
        rebuilt = await servicer.get_or_build_tool_cache("setups:alpha", fresh)

        assert (stale.runs, fresh.runs) == (1, 1)
        assert list(rebuilt.declared) == ["setups:tool-new"]


class _ToolModule(SimpleMockModule):
    _builds_tool_cache = True
    triggers_discoverer = ModuleDiscoverer([])


class _PlainModule(SimpleMockModule):
    triggers_discoverer = ModuleDiscoverer([])


class _SetupData:
    """Setup whose tool resolution is observable."""

    def __init__(self) -> None:
        self.builds: list[tuple[Any, Any]] = []
        self.built = _Tools.cache("setups:resolved-per-request")

    async def build_tool_cache(self, registry: Any, communication: Any) -> ToolCache:
        self.builds.append((registry, communication))
        return self.built


@pytest.mark.unit
class TestPrebuiltToolCacheInAModule:
    @staticmethod
    async def _prepare(module_class: type[SimpleMockModule], prebuilt: ToolCache | None) -> tuple[Any, _SetupData]:
        module = module_class(
            job_id="job-1", mission_id="missions:m", setup_id="setups:s", setup_version_id="v1", tool_cache=prebuilt
        )
        setup_data = _SetupData()

        async def _callback(output: Any) -> None:
            await asyncio.sleep(0)

        await module.prepare(setup_data, _callback)  # type: ignore[arg-type]
        return module, setup_data

    @pytest.mark.parametrize("declared", [("setups:tool-a", "setups:tool-b"), ()], ids=["two-tools", "no-tool"])
    async def test_a_prebuilt_cache_skips_the_per_request_resolution_and_is_shared_read_only(
        self, declared: tuple[str, ...]
    ) -> None:
        """Even an empty prebuilt cache counts; the mission gets a view, never the servicer's shared object."""
        prebuilt = _Tools.cache(*declared)

        module, setup_data = await self._prepare(_ToolModule, prebuilt)
        view = module.context.tool_cache
        view.dynamic["setups:loaded-at-runtime"] = _Tools.info("setups:loaded-at-runtime")
        view.declared["setups:injected"] = _Tools.info("setups:injected")

        assert setup_data.builds == []
        assert view is not prebuilt
        assert list(prebuilt.declared) == list(declared)
        assert prebuilt.dynamic == {}
        assert [view.declared[setup_id] is prebuilt.declared[setup_id] for setup_id in declared] == [True] * len(
            declared
        )

    async def test_without_prebuilt_cache_the_module_resolves_its_tools_once_from_its_own_services(self) -> None:
        module, setup_data = await self._prepare(_ToolModule, None)

        assert setup_data.builds == [(module.context.registry, module.context.communication)]
        assert list(module.context.tool_cache.declared) == ["setups:resolved-per-request"]
        assert module.context.tool_cache is not setup_data.built

    async def test_a_module_that_composes_no_tools_resolves_nothing_even_when_handed_a_cache(self) -> None:
        module, setup_data = await self._prepare(_PlainModule, _Tools.cache("setups:tool-a"))

        assert setup_data.builds == []
        assert module.context.tool_cache.entries == {}
