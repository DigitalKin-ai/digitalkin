"""Servicer-level caches: the TTL'd per-setup tool cache, its single-flight build, and invalidation scopes.

The servicer is a real ``ModuleServicer`` (built by ``ServedModule``); time is the servicer module's
own ``time`` swapped for a controlled clock, so TTL assertions sit exactly on the expiry instant.
The invalidation table drives ``ModuleServer._handle_cache_invalidation`` on a real ``ModuleServer``
and reads back every cache a scope may or may not touch.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from typing import TYPE_CHECKING, Any

import grpc
import pytest

from digitalkin.core.resilience.bulkhead import Bulkhead
from digitalkin.grpc_servers import module_servicer as module_servicer_module
from digitalkin.grpc_servers.module_server import ModuleServer
from digitalkin.grpc_servers.module_servicer import ModuleServicer
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.redis import get_redis_settings
from digitalkin.models.settings.server.servicer import get_module_servicer_settings
from digitalkin.services.setup.setup_strategy import SetupVersionData
from digitalkin.utils.env_manager import EnvManager
from tests.grpc_server.grpc_server_support import ProbeModule, ProbeServer, ProbeSetup, RecordingRedis, ServedModule

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.timeout(15)]


class _Clock:
    def __init__(self) -> None:
        self.now = 2_000.0

    def monotonic(self) -> float:
        return self.now


class _Builder:
    """A tool-cache builder that counts its runs and waits on a gate."""

    def __init__(self, result: Any = "tools", error: Exception | None = None) -> None:
        self.runs = 0
        self.gate = asyncio.Event()
        self.gate.set()
        self.result = result
        self.error = error

    async def __call__(self) -> Any:
        self.runs += 1
        run = self.runs
        await self.gate.wait()
        if self.error is not None:
            raise self.error
        return f"{self.result}-{run}" if self.result and isinstance(self.result, str) else self.result


@pytest.fixture
async def servicer(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[ModuleServicer]:
    async with ServedModule(ProbeModule, monkeypatch) as served:
        yield served.servicer


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    fake = _Clock()
    monkeypatch.setattr(module_servicer_module, "time", fake)
    return fake


@pytest.mark.unit
class TestToolCacheTtl:
    async def test_entry_is_served_until_its_ttl_and_gone_exactly_at_it(
        self, servicer: ModuleServicer, clock: _Clock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_QUEUE_TOOLKIT_CACHE_TTL_S", "90")
        get_gateway_settings.cache_clear()
        servicer.set_tool_cache("setups:s1", "v1")
        clock.now += 30
        servicer.set_tool_cache("setups:s2", "v2")

        clock.now += 59.999
        assert (servicer.get_tool_cache("setups:s1"), servicer.get_tool_cache("setups:s2")) == ("v1", "v2")

        clock.now += 0.001
        assert (servicer.get_tool_cache("setups:s1"), servicer.get_tool_cache("setups:s2")) == (None, "v2")
        assert list(servicer._tool_cache_by_setup) == ["setups:s2"]

    async def test_reading_an_entry_does_not_extend_it_and_rewriting_it_does(
        self, servicer: ModuleServicer, clock: _Clock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_QUEUE_TOOLKIT_CACHE_TTL_S", "90")
        get_gateway_settings.cache_clear()
        servicer.set_tool_cache("setups:read", "v")
        servicer.set_tool_cache("setups:rewritten", "v")

        clock.now += 60
        assert servicer.get_tool_cache("setups:read") == "v"
        servicer.set_tool_cache("setups:rewritten", "v2")
        clock.now += 30

        assert servicer.get_tool_cache("setups:read") is None
        assert servicer.get_tool_cache("setups:rewritten") == "v2"

    async def test_full_cache_evicts_the_oldest_entry_only(
        self, servicer: ModuleServicer, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_MODULE_SERVICER_SETUP_CACHE_MAX", "2")
        get_module_servicer_settings.cache_clear()

        for setup_id in ("setups:s1", "setups:s2", "setups:s3"):
            servicer.set_tool_cache(setup_id, setup_id.upper())

        assert [servicer.get_tool_cache(s) for s in ("setups:s1", "setups:s2", "setups:s3")] == [
            None,
            "SETUPS:S2",
            "SETUPS:S3",
        ]

    async def test_bulk_invalidation_drops_live_entries_and_unknown_keys_stay_misses(
        self, servicer: ModuleServicer
    ) -> None:
        servicer.set_tool_cache("setups:s1", "v1")
        servicer.set_tool_cache("setups:s2", "v2")

        servicer.invalidate_tool_cache()
        servicer.invalidate_tool_cache()

        assert [servicer.get_tool_cache(s) for s in ("setups:s1", "setups:s2", "setups:never")] == [None, None, None]


@pytest.mark.concurrency
class TestToolCacheSingleFlight:
    async def test_concurrent_misses_build_once_per_setup(self, servicer: ModuleServicer) -> None:
        builders = {"setups:a": _Builder("a"), "setups:b": _Builder("b")}
        for builder in builders.values():
            builder.gate.clear()

        callers = [
            asyncio.create_task(servicer.get_or_build_tool_cache(setup_id, builders[setup_id]))
            for setup_id in ("setups:a", "setups:b", "setups:a", "setups:a", "setups:b")
        ]
        await asyncio.sleep(0.01)
        for builder in builders.values():
            builder.gate.set()

        assert await asyncio.gather(*callers) == ["a-1", "b-1", "a-1", "a-1", "b-1"]
        assert (builders["setups:a"].runs, builders["setups:b"].runs) == (1, 1)
        assert await servicer.get_or_build_tool_cache("setups:a", builders["setups:a"]) == "a-1"
        assert builders["setups:a"].runs == 1

    async def test_built_value_expires_with_the_ttl_and_is_rebuilt(
        self, servicer: ModuleServicer, clock: _Clock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_GATEWAY_QUEUE_TOOLKIT_CACHE_TTL_S", "90")
        get_gateway_settings.cache_clear()
        builder = _Builder("tools")

        first = await servicer.get_or_build_tool_cache("setups:a", builder)
        clock.now += 90
        second = await servicer.get_or_build_tool_cache("setups:a", builder)

        assert (first, second) == ("tools-1", "tools-2")

    @pytest.mark.parametrize("empty", [[], {}, 0, ""], ids=["list", "dict", "zero", "str"])
    async def test_an_empty_build_result_is_a_cached_observation(self, servicer: ModuleServicer, empty: Any) -> None:
        """All tool refs NOT_FOUND gives an empty result: it is served from the cache, not rebuilt per request."""
        builder = _Builder(empty)

        results = [await servicer.get_or_build_tool_cache("setups:a", builder) for _ in range(3)]

        assert results == [empty] * 3
        assert builder.runs == 1

    async def test_a_none_build_result_is_returned_but_not_cached(self, servicer: ModuleServicer) -> None:
        builder = _Builder(None)

        assert [await servicer.get_or_build_tool_cache("setups:a", builder) for _ in range(2)] == [None, None]
        assert builder.runs == 2

    async def test_failed_build_reaches_every_waiter_and_the_next_caller_builds_again(
        self, servicer: ModuleServicer
    ) -> None:
        builder = _Builder("tools", error=ConnectionError("registry down"))
        builder.gate.clear()
        callers = [asyncio.create_task(servicer.get_or_build_tool_cache("setups:a", builder)) for _ in range(3)]
        await asyncio.sleep(0.01)

        builder.gate.set()
        outcomes = await asyncio.gather(*callers, return_exceptions=True)

        assert [(type(o), str(o)) for o in outcomes] == [(ConnectionError, "registry down")] * 3
        assert builder.runs == 1
        builder.error = None
        assert await servicer.get_or_build_tool_cache("setups:a", builder) == "tools-2"

    async def test_cancelling_the_building_caller_does_not_strand_the_waiters(self, servicer: ModuleServicer) -> None:
        builder = _Builder("tools")
        builder.gate.clear()
        leader = asyncio.create_task(servicer.get_or_build_tool_cache("setups:a", builder))
        await asyncio.sleep(0.01)
        waiter = asyncio.create_task(servicer.get_or_build_tool_cache("setups:a", builder))
        await asyncio.sleep(0.01)

        leader.cancel()
        builder.gate.set()
        done, _pending = await asyncio.wait({waiter}, timeout=1.0)
        waiter.cancel()

        assert done == {waiter}, "waiter never returned after the builder task was cancelled"


@pytest.mark.lifecycle
class TestServicerShutdown:
    async def test_shutdown_closes_redis_once_and_drops_every_servicer_cache(self, servicer: ModuleServicer) -> None:
        servicer._cache_setup("setups:a", SetupVersionData.model_construct(id="v", setup_id="setups:a", content={}))
        servicer.set_tool_cache("setups:a", "tools")
        clean_model = await ProbeSetup.get_clean_model(config_fields=True, hidden_fields=False)

        await servicer.shutdown()

        assert servicer._redis_client.closed == 1
        assert (servicer._setup_cache, servicer.get_tool_cache("setups:a")) == ({}, None)
        assert await ProbeSetup.get_clean_model(config_fields=True, hidden_fields=False) is not clean_model

    async def test_registry_and_communication_clients_are_built_once_and_the_registry_one_is_released(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every task asks the servicer for these clients: a second client per task would hold its own channel ref."""
        module_class = type(
            "ClientsProbeModule",
            (ProbeModule,),
            {
                "services_config_params": {
                    **ProbeModule.services_config_params,
                    "registry": {"client_config": ProbeServer.config(50074)},
                    "communication": {"client_config": ProbeServer.config(50075)},
                }
            },
        )
        async with ServedModule(module_class, monkeypatch) as served:
            servicer = served.servicer
            registry = servicer._get_registry()
            communication = servicer._get_communication()
            again = (servicer._get_registry(), servicer._get_communication())
            channel = registry._channel

            await servicer.shutdown()
            state = channel.get_state()
            await GrpcClientWrapper.close_all_cached_channels()

        assert again[0] is registry
        assert again[1] is communication
        assert state == grpc.ChannelConnectivity.SHUTDOWN

    async def test_shutdown_releases_the_remote_setup_and_access_check_clients(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(sys, "argv", ["module"])
        monkeypatch.setenv("SERVICE_MODE", "remote")
        monkeypatch.setenv("DIGITALKIN_REDIS_URL", "redis://127.0.0.1:1/0")
        monkeypatch.setenv("DIGITALKIN_MODULE_ID", "modules:probe")
        get_module_settings.cache_clear()
        get_redis_settings.cache_clear()
        EnvManager.reset()
        module_class = type(
            "RemoteProbeModule",
            (ProbeModule,),
            {
                "services_config_params": {
                    **ProbeModule.services_config_params,
                    "user_profile": {"client_config": ProbeServer.config(50072)},
                }
            },
        )
        servicer = ModuleServicer(module_class)
        servicer._redis_client = RecordingRedis()
        servicer.setup.__post_init__(ProbeServer.config(50073))
        channels = (servicer.setup._channel, servicer.user_profile._channel)

        await servicer.shutdown()
        states = tuple(channel.get_state() for channel in channels)
        await GrpcClientWrapper.close_all_cached_channels()
        EnvManager.reset()

        assert states == (grpc.ChannelConnectivity.SHUTDOWN, grpc.ChannelConnectivity.SHUTDOWN)
        assert channels[0] is not channels[1]


class _Caches:
    """Seeds every cache an invalidation scope can reach and reports which ones survived."""

    def __init__(self, server: ModuleServer, servicer: ModuleServicer) -> None:
        self.server = server
        self.servicer = servicer
        self.shared: dict[str, Any] = {}
        self.clean_model: Any = None
        self.channel: Any = None
        self.breaker: Any = None
        self.bulkhead: Any = None

    async def seed(self) -> None:
        for setup_id in ("setups:a", "setups:b"):
            self.servicer._cache_setup(
                setup_id, SetupVersionData.model_construct(id=f"v:{setup_id}", setup_id=setup_id, content={})
            )
            self.servicer.set_tool_cache(setup_id, f"tools:{setup_id}")
            self.servicer._setup_inflight[setup_id] = asyncio.get_running_loop().create_future()
        ProbeModule._shared["warm"] = True
        self.shared = ProbeModule._shared
        self.clean_model = await ProbeSetup.get_clean_model(config_fields=True, hidden_fields=False)
        wrapper = GrpcClientWrapper()
        self.channel = wrapper._init_channel(ProbeServer.config(50071))
        self.breaker = CircuitBreaker.get_or_create("StorageService")
        self.bulkhead = Bulkhead.for_service("StorageService")

    async def surviving(self) -> set[str]:
        alive = set()
        for setup_id in ("a", "b"):
            if f"setups:{setup_id}" in self.servicer._setup_cache:
                alive.add(f"setup:{setup_id}")
            if f"setups:{setup_id}" in self.servicer._setup_inflight:
                alive.add(f"inflight:{setup_id}")
            if self.servicer.get_tool_cache(f"setups:{setup_id}") is not None:
                alive.add(f"tools:{setup_id}")
        if ProbeModule._shared is self.shared:
            alive.add("shared")
        if await ProbeSetup.get_clean_model(config_fields=True, hidden_fields=False) is self.clean_model:
            alive.add("models")
        if self.channel.get_state() != grpc.ChannelConnectivity.SHUTDOWN:
            alive.add("channels")
        if CircuitBreaker.get_or_create("StorageService") is self.breaker:
            alive.add("breakers")
        if Bulkhead.for_service("StorageService") is self.bulkhead:
            alive.add("bulkheads")
        return alive


@pytest.fixture
async def caches(servicer: ModuleServicer) -> AsyncIterator[_Caches]:
    server = ModuleServer(ProbeModule)
    server.module_servicer = servicer
    seeded = _Caches(server, servicer)
    await seeded.seed()
    yield seeded
    await GrpcClientWrapper.close_all_cached_channels()
    Bulkhead.clear_all()
    ProbeModule.clear_shared()


@pytest.mark.contract
class TestInvalidationScopes:
    """``SETUP`` and ``TOOLS`` are scoped to one setup id; ``ALL`` is the only full wipe."""

    EVERYTHING = frozenset({
        "setup:a", "setup:b", "inflight:a", "inflight:b", "tools:a", "tools:b",
        "shared", "models", "channels", "breakers", "bulkheads",
    })  # fmt: skip

    @pytest.mark.parametrize(
        ("scope", "setup_id", "dropped"),
        [
            ("SETUP", "setups:a", {"setup:a", "inflight:a"}),
            ("TOOLS", "setups:a", {"tools:a"}),
            ("SETUP", "", set()),
            ("TOOLS", "", set()),
            ("SETUP", "setups:unknown", set()),
            ("SHARED", "setups:a", {"shared"}),
            ("MODELS", "setups:a", {"models"}),
            ("CHANNELS", "", {"channels", "breakers", "bulkheads"}),
            ("ALL", "setups:a", set(EVERYTHING)),
            ("ALL", "", set(EVERYTHING)),
            ("setup", "setups:a", set()),
            ("EVERYTHING", "", set()),
            ("", "setups:a", set()),
        ],
    )
    async def test_scope_drops_exactly_what_it_names(
        self, caches: _Caches, scope: str, setup_id: str, dropped: set[str]
    ) -> None:
        await caches.server._handle_cache_invalidation(scope, setup_id)

        assert await caches.surviving() == self.EVERYTHING - dropped

    @pytest.mark.parametrize("scope", ["SETUP", "TOOLS"])
    async def test_scoped_invalidation_without_a_setup_id_is_reported_as_skipped(
        self, caches: _Caches, caplog: pytest.LogCaptureFixture, scope: str
    ) -> None:
        """``SETUP`` and ``TOOLS`` "require a setup_id — without one they log a warning and skip"."""
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await caches.server._handle_cache_invalidation(scope, "")

        assert [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING] == [
            f"{scope} invalidation received without setup_id — skipping (scoped-only policy)"
        ]
        assert await caches.surviving() == self.EVERYTHING

    async def test_shared_invalidation_leaves_the_old_dict_to_the_tasks_holding_it(self, caches: _Caches) -> None:
        held = caches.shared

        await caches.server._handle_cache_invalidation("SHARED")

        assert held == {"warm": True}
        assert ProbeModule._shared == {}

    async def test_scopes_are_no_ops_before_the_servicer_exists(self, caches: _Caches) -> None:
        caches.server.module_servicer = None

        for scope in ("SETUP", "TOOLS"):
            await caches.server._handle_cache_invalidation(scope, "setups:a")

        assert await caches.surviving() == self.EVERYTHING
