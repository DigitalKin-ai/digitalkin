"""Cache invalidation protocol, from the gateway signal down to each cache.

Contract (``docs/gateway_protocol.md``, "Signals"): ``invalidate`` is a server-wide operation routed to the
SDK's cache handler; it does not affect in-flight tasks; ``SETUP`` and ``TOOLS`` are scoped to one setup,
read from the caller's ``x-setup-id`` header, and skipped with a warning without it; ``ALL`` is the only
full wipe. The gateway also fans the invalidation out on ``signal_ch:_global_`` so peer replicas apply it,
tagged with its origin so the emitting process does not apply it twice.

Covers ``SetupModel._clean_model_cache`` (bound + clear), ``BaseModule.clear_shared``, the ``Bulkhead``
registry bound, ``ModuleServicer`` invalidation, ``ModuleServer._handle_cache_invalidation`` and
``GatewayServicer.SendSignal(invalidate)`` with the real ``SharedRedisListener`` on fakeredis. Every cache
is the production one, observed through its public reads (a stale setup is a stale ``resolve_setup``).
"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.gateway.v1 import gateway_dto_pb2, gateway_enums_pb2, gateway_messages_pb2
from pydantic import Field
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.common import ModuleFactory
from digitalkin.core.resilience.bulkhead import Bulkhead
from digitalkin.core.task_manager.redis.redis_idempotency import RedisIdempotency
from digitalkin.core.task_manager.redis.redis_signal import SharedRedisListener
from digitalkin.grpc_servers.gateway_servicer import GatewayServicer
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.module_server import ModuleServer
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.core.redis import ClaimResult
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.module_types import SetupModel
from tests.core.runner_harness import RunnerStack, ScriptSetup

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]

_ALL_CACHES = frozenset({"setup:a", "setup:b", "tools:a", "tools:b", "shared", "models", "channels"})


@pytest.fixture(autouse=True)
def _isolated_class_caches() -> Iterator[None]:
    """Park every process-wide cache for the test and put it back after.

    ``ALL`` and ``CHANNELS`` really close the cached gRPC channels: without this, a channel another test of
    the same process still holds would be closed under it.
    """
    registries: list[dict[Any, Any]] = [
        SetupModel._clean_model_cache,
        Bulkhead._instances,
        CircuitBreaker._instances,
        GrpcClientWrapper._channel_cache,
        GrpcClientWrapper._ref_counts,
        GrpcClientWrapper._evicted_refs,
        GrpcClientWrapper._stub_cache,
    ]
    parked = [dict(registry) for registry in registries]
    for registry in registries:
        registry.clear()
    yield
    for registry, saved in zip(registries, parked, strict=True):
        registry.clear()
        registry.update(saved)


class _Process:
    """A served module with every cache warm and its backend already moved on, so staleness is visible."""

    def __init__(self, stack: RunnerStack) -> None:
        self.stack = stack
        self.server = ModuleServer(stack.module_class)
        self.server.module_servicer = stack.servicer
        self.handled: list[tuple[str, str]] = []
        self.gateway = GatewayServicer(redis_client=stack.redis, cache_handler=self.handle)  # type: ignore[arg-type]
        listener = SharedRedisListener.singleton_or_none()
        assert listener is not None
        self.listener = listener
        listener.set_cache_invalidator(self.handle)
        self.fetches: list[str] = []
        self.a_id = ""
        self.b_id = ""
        self.old_shared: dict[str, Any] = {}
        self.old_model: type | None = None
        self.old_bulkhead: Bulkhead | None = None
        self.old_breaker: CircuitBreaker | None = None
        self.old_channel: grpc.aio.Channel | None = None
        self.channel_key = ""

    async def handle(self, scope: str, setup_id: str = "") -> None:
        self.handled.append((scope, setup_id))
        await self.server._handle_cache_invalidation(scope, setup_id)

    async def warm(self) -> None:
        servicer = self.stack.servicer
        real_get_setup = servicer.setup.get_setup

        async def get_setup(setup_dict: dict[str, Any]) -> Any:
            self.fetches.append(setup_dict["setup_id"])
            return await real_get_setup(setup_dict)

        servicer.setup.get_setup = get_setup  # type: ignore[method-assign]
        a = await self.stack.create_setup("a", {"label": "a-old"})
        b = await self.stack.create_setup("b", {"label": "b-old"})
        self.a_id, self.b_id = a.id, b.id
        for setup_id in (a.id, b.id):
            assert (await servicer.resolve_setup(setup_id, "missions:m1")).content["label"].endswith("-old")
            await servicer.setup.update_setup({"setup_id": setup_id, "name": "n", "content": {"label": "new"}})
            servicer.set_tool_cache(setup_id, f"tools-of-{setup_id}")
        self.stack.module_class.clear_shared()
        self.old_shared = self.stack.module_class._shared
        self.old_shared["warm"] = True
        self.old_model = await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True)
        self.old_bulkhead = Bulkhead.for_service("svc-warm")
        self.old_breaker = CircuitBreaker.get_or_create("svc-warm")
        # A real cached channel; nothing listens there and nothing is sent, the cache entry is what matters.
        config = ClientConfig(host="127.0.0.1", port=1)
        self.old_channel = GrpcClientWrapper()._init_channel(config)
        self.channel_key = GrpcClientWrapper.channel_cache_key(config)
        self.fetches.clear()

    async def cleared(self) -> set[str]:
        """Names of the caches that no longer answer with what was warmed.

        Returns:
            A subset of ``_ALL_CACHES``.
        """
        servicer = self.stack.servicer
        out: set[str] = set()
        for name, setup_id in (("a", self.a_id), ("b", self.b_id)):
            if servicer.get_tool_cache(setup_id) is None:
                out.add(f"tools:{name}")
            else:
                assert servicer.get_tool_cache(setup_id) == f"tools-of-{setup_id}"
            label = (await servicer.resolve_setup(setup_id, "missions:m1")).content["label"]
            if label == "new":
                out.add(f"setup:{name}")
        fresh_instance = ModuleFactory.create_module_instance(self.stack.module_class, "j", "m", "s", "v")
        if fresh_instance.context.shared is not self.old_shared:
            assert fresh_instance.context.shared == {}
            out.add("shared")
        if await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True) is not self.old_model:
            out.add("models")
        assert self.old_channel is not None
        channel_gone = GrpcClientWrapper._channel_cache.get(self.channel_key) is not self.old_channel
        bulkhead_gone = Bulkhead.for_service("svc-warm") is not self.old_bulkhead
        breaker_gone = CircuitBreaker.get_or_create("svc-warm") is not self.old_breaker
        assert channel_gone == bulkhead_gone == breaker_gone, "channels, bulkheads and breakers go together"
        if channel_gone:
            # Closed, not merely forgotten: a channel dropped from the cache while open leaks its connection.
            assert self.old_channel.get_state() is grpc.ChannelConnectivity.SHUTDOWN
            assert GrpcClientWrapper._channel_cache == {}
            assert GrpcClientWrapper._ref_counts == {}
            out.add("channels")
        else:
            assert self.old_channel.get_state() is not grpc.ChannelConnectivity.SHUTDOWN
            assert GrpcClientWrapper._ref_counts == {self.channel_key: 1}
        return out


@pytest.fixture
async def process(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Process]:
    async with RunnerStack.open(monkeypatch) as stack:
        opened = _Process(stack)
        await opened.warm()
        try:
            yield opened
        finally:
            await GrpcClientWrapper.close_all_cached_channels()


def _invalidate(scope: str) -> gateway_dto_pb2.SendSignalRequest:
    return gateway_dto_pb2.SendSignalRequest(
        invalidate=gateway_messages_pb2.InvalidateSignal(scope=gateway_enums_pb2.CacheScope.Value(scope)),
    )


async def _listener_received(process: _Process, count: int) -> None:
    while process.listener._counters["received"] < count:  # ruff: ignore[async-busy-wait]
        await asyncio.sleep(0.01)


@pytest.mark.unit
class TestCleanModelCache:
    """``SetupModel.get_clean_model`` memoises per (class, flags), bounded, and can be cleared."""

    async def test_same_key_returns_the_cached_class_and_each_flag_pair_has_its_own(self) -> None:
        runtime = await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True)
        config = await ScriptSetup.get_clean_model(config_fields=True, hidden_fields=False)

        assert await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True) is runtime
        assert await ScriptSetup.get_clean_model(config_fields=True, hidden_fields=False) is config
        assert runtime is not config
        assert set(SetupModel._clean_model_cache) == {(ScriptSetup, False, True), (ScriptSetup, True, False)}

    async def test_forced_build_is_fresh_and_does_not_replace_the_cached_class(self) -> None:
        cached = await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True)

        forced = await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True, force=True)

        assert forced is not cached
        assert await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True) is cached
        assert len(SetupModel._clean_model_cache) == 1

    async def test_bound_evicts_the_oldest_entry_only_and_never_overshoots(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(SetupModel, "_CLEAN_MODEL_CACHE_MAX", 3)
        classes = [
            type(f"Setup{i}", (SetupModel,), {"__annotations__": {"n": int}, "n": Field(default=i)}) for i in range(5)
        ]
        built = []
        sizes = []
        for cls in classes:
            built.append(await cls.get_clean_model(config_fields=False, hidden_fields=True))
            sizes.append(len(SetupModel._clean_model_cache))

        assert sizes == [1, 2, 3, 3, 3]
        assert [key[0] for key in SetupModel._clean_model_cache] == classes[2:]
        # Survivors are still served from the cache; the evicted ones are rebuilt as new classes.
        assert await classes[4].get_clean_model(config_fields=False, hidden_fields=True) is built[4]
        assert await classes[3].get_clean_model(config_fields=False, hidden_fields=True) is built[3]
        assert await classes[0].get_clean_model(config_fields=False, hidden_fields=True) is not built[0]
        assert len(SetupModel._clean_model_cache) == 3

    async def test_clear_makes_the_next_request_build_a_new_class(self) -> None:
        cached = await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True)

        SetupModel.clear_clean_model_cache()

        assert SetupModel._clean_model_cache == {}
        rebuilt = await ScriptSetup.get_clean_model(config_fields=False, hidden_fields=True)
        assert rebuilt is not cached
        assert rebuilt(label="x").label == "x"


@pytest.mark.unit
class TestSharedCacheSwap:
    """``BaseModule.clear_shared`` swaps the dict: running tasks keep theirs, new instances start empty."""

    async def test_running_instance_keeps_its_data_and_new_instance_starts_empty(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with RunnerStack.open(monkeypatch) as stack:
            stack.module_class.clear_shared()
            running = ModuleFactory.create_module_instance(stack.module_class, "job-old", "m", "s", "v")
            running.context.shared["model"] = "loaded-weights"

            stack.module_class.clear_shared()
            fresh = ModuleFactory.create_module_instance(stack.module_class, "job-new", "m", "s", "v")
            fresh.context.shared["model"] = "reloaded"

            assert running.context.shared == {"model": "loaded-weights"}
            assert fresh.context.shared == {"model": "reloaded"}
            assert fresh.context.shared is not running.context.shared
            later = ModuleFactory.create_module_instance(stack.module_class, "job-later", "m", "s", "v")
            assert later.context.shared is fresh.context.shared, "instances of one generation do share"


@pytest.mark.edge_case
class TestBulkheadRegistryBound:
    """``Bulkhead._instances`` is a bounded singleton registry."""

    def test_same_service_gets_the_same_bulkhead_until_removed(self) -> None:
        storage = Bulkhead.for_service("storage")
        registry = Bulkhead.for_service("registry")

        assert Bulkhead.for_service("storage") is storage
        Bulkhead.remove("storage")
        Bulkhead.remove("never-created")

        assert Bulkhead.for_service("registry") is registry
        assert Bulkhead.for_service("storage") is not storage
        assert sorted(Bulkhead._instances) == ["registry", "storage"]

    def test_bound_evicts_the_oldest_service_only(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(Bulkhead, "_MAX_INSTANCES", 3)
        made = {name: Bulkhead.for_service(name) for name in ("s1", "s2", "s3")}

        # A hit on a full registry evicts nothing.
        assert Bulkhead.for_service("s1") is made["s1"]
        assert list(Bulkhead._instances) == ["s1", "s2", "s3"]

        Bulkhead.for_service("s4")

        assert list(Bulkhead._instances) == ["s2", "s3", "s4"]
        assert Bulkhead.for_service("s2") is made["s2"]
        assert Bulkhead.for_service("s3") is made["s3"]

    def test_clear_all_drops_every_service(self) -> None:
        first = Bulkhead.for_service("a")
        Bulkhead.for_service("b")

        Bulkhead.clear_all()

        assert Bulkhead._instances == {}
        assert Bulkhead.for_service("a") is not first


@pytest.mark.unit
class TestServicerInvalidation:
    """``ModuleServicer`` caches: a hit serves the old answer, an invalidation makes the next read fetch."""

    async def test_cached_setup_is_served_stale_until_invalidated_then_fetched_once(self, process: _Process) -> None:
        servicer = process.stack.servicer

        stale = await servicer.resolve_setup(process.b_id, "missions:m1")
        assert stale.content == {"label": "b-old"}
        assert process.fetches == [], "a cache hit must not reach the backend"

        servicer.invalidate_setup_cache()
        fresh = await servicer.resolve_setup(process.b_id, "missions:m1")
        again = await servicer.resolve_setup(process.b_id, "missions:m1")

        assert fresh.content == {"label": "new"}
        assert again is fresh
        assert process.fetches == [process.b_id]
        assert servicer.get_tool_cache(process.b_id) == f"tools-of-{process.b_id}", "tool cache is a separate cache"

    async def test_tool_cache_invalidation_drops_every_setup_and_leaves_the_setup_cache(
        self, process: _Process
    ) -> None:
        process.stack.servicer.invalidate_tool_cache()

        assert await process.cleared() == {"tools:a", "tools:b"}
        assert process.fetches == []


@pytest.mark.contract
class TestScopeDispatch:
    """``ModuleServer._handle_cache_invalidation``: exactly the caches of the scope, nothing else."""

    @pytest.mark.parametrize(
        ("scope", "target", "expected"),
        [
            ("ALL", "", _ALL_CACHES),
            ("ALL", "a", _ALL_CACHES),
            ("SETUP", "a", {"setup:a"}),
            ("SETUP", "b", {"setup:b"}),
            ("TOOLS", "b", {"tools:b"}),
            ("SHARED", "a", {"shared"}),
            ("MODELS", "a", {"models"}),
            ("CHANNELS", "a", {"channels"}),
            ("SETUP", "", set()),
            ("TOOLS", "", set()),
            ("SETUP", "unknown", set()),
            ("CACHE_SCOPE_UNSPECIFIED", "a", set()),
            ("INVALIDATE_ALL", "a", set()),
            ("all", "a", set()),
            ("", "a", set()),
        ],
    )
    async def test_scope_clears_exactly_its_caches(
        self, process: _Process, scope: str, target: str, expected: set[str]
    ) -> None:
        setup_id = {"a": process.a_id, "b": process.b_id}.get(target, target)

        await process.server._handle_cache_invalidation(scope, setup_id)

        assert await process.cleared() == set(expected)

    @pytest.mark.parametrize("scope", ["SETUP", "TOOLS"])
    async def test_scoped_invalidation_without_a_setup_id_warns_instead_of_wiping(
        self, process: _Process, caplog: pytest.LogCaptureFixture, scope: str
    ) -> None:
        with caplog.at_level("WARNING"):
            await process.server._handle_cache_invalidation(scope)

        warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        assert warnings == [f"{scope} invalidation received without setup_id — skipping (scoped-only policy)"]

    @pytest.mark.parametrize("scope", ["ALL", "SETUP", "TOOLS"])
    async def test_server_without_a_servicer_yet_still_handles_the_scope(self, process: _Process, scope: str) -> None:
        """An invalidation can arrive between server construction and servicer registration."""
        process.server.module_servicer = None

        await process.server._handle_cache_invalidation(scope, process.a_id)

        assert await process.cleared() == ({"shared", "models", "channels"} if scope == "ALL" else set())

    async def test_invalidation_does_not_disturb_a_running_task(self, process: _Process) -> None:
        stack = process.stack
        in_handler = asyncio.Event()
        proceed = asyncio.Event()
        seen: dict[str, Any] = {}

        async def script(_input: Any, setup_data: Any, context: Any) -> None:
            context.shared["task-data"] = "kept"
            in_handler.set()
            await proceed.wait()
            seen["shared"] = dict(context.shared)
            seen["label"] = setup_data.label
            await stack.emit(context, "finished")

        stack.script = script
        await stack.run("t-inflight", process.a_id)
        await in_handler.wait()

        await process.server._handle_cache_invalidation("ALL")
        proceed.set()
        await stack.wait_task("t-inflight")

        assert seen == {"shared": {"warm": True, "task-data": "kept"}, "label": "a-old"}
        assert await stack.redis.protocols("t-inflight") == ["script_out", "<eos>"]

    @pytest.mark.parametrize("scope", ["SETUP", "ALL"])
    async def test_resolve_after_invalidation_does_not_join_a_fetch_started_before_it(
        self, process: _Process, scope: str
    ) -> None:
        """A fetch in flight read the backend before the edit: joining it would serve the stale setup again."""
        servicer = process.stack.servicer
        servicer.invalidate_setup_cache()
        recorded_get_setup = servicer.setup.get_setup
        read_done = asyncio.Event()
        release = asyncio.Event()

        async def get_setup(setup_dict: dict[str, Any]) -> Any:
            # A remote read is a snapshot; ``DefaultSetup`` hands out its live record, so copy it here.
            data = (await recorded_get_setup(setup_dict)).model_copy(deep=True)
            if not read_done.is_set():
                read_done.set()
                await release.wait()
            return data

        servicer.setup.get_setup = get_setup  # type: ignore[method-assign]
        before = asyncio.create_task(servicer.resolve_setup(process.a_id, "missions:m1"))
        await read_done.wait()
        await servicer.setup.update_setup({"setup_id": process.a_id, "name": "n", "content": {"label": "edited"}})

        await process.server._handle_cache_invalidation(scope, process.a_id)
        after = asyncio.create_task(servicer.resolve_setup(process.a_id, "missions:m1"))
        await asyncio.sleep(0.01)
        release.set()

        assert (await before).content == {"label": "new"}
        assert (await after).content == {"label": "edited"}
        assert process.fetches == [process.a_id, process.a_id]

    @pytest.mark.parametrize("scope", ["SETUP", "ALL"])
    async def test_fetch_started_before_invalidation_does_not_repopulate_the_cache(
        self, process: _Process, scope: str
    ) -> None:
        servicer = process.stack.servicer
        servicer.invalidate_setup_cache()
        recorded_get_setup = servicer.setup.get_setup
        read_done = asyncio.Event()
        release = asyncio.Event()

        async def get_setup(setup_dict: dict[str, Any]) -> Any:
            data = (await recorded_get_setup(setup_dict)).model_copy(deep=True)
            if not read_done.is_set():
                read_done.set()
                await release.wait()
            return data

        servicer.setup.get_setup = get_setup  # type: ignore[method-assign]
        before = asyncio.create_task(servicer.resolve_setup(process.a_id, "missions:m1"))
        await read_done.wait()
        await servicer.setup.update_setup({"setup_id": process.a_id, "name": "n", "content": {"label": "edited"}})
        await process.server._handle_cache_invalidation(scope, process.a_id)
        release.set()
        await before

        assert (await servicer.resolve_setup(process.a_id, "missions:m1")).content == {"label": "edited"}


@pytest.mark.grpc
class TestSendSignalInvalidate:
    """``GatewayServicer.SendSignal(invalidate=...)``: local handler, then fan-out to peers."""

    @pytest.mark.parametrize(
        ("scope", "expected"),
        [
            ("ALL", _ALL_CACHES),
            ("CHANNELS", {"channels"}),
            ("MODELS", {"models"}),
            ("SETUP", {"setup:b"}),
            ("TOOLS", {"tools:b"}),
            ("SHARED", {"shared"}),
            ("CACHE_SCOPE_UNSPECIFIED", set()),
        ],
    )
    async def test_scope_is_applied_locally_with_the_callers_setup_id_and_published_to_peers(
        self, process: _Process, scope: str, expected: set[str]
    ) -> None:
        peer = process.stack.redis.pubsub()
        await peer.subscribe("signal_ch:_global_")
        token = RequestContext.bind(task_id="", setup_id=process.b_id, mission_id="missions:caller")
        try:
            response = await process.gateway.SendSignal(_invalidate(scope), None)
        finally:
            RequestContext.reset(token)

        assert (response.success, response.task_id) == (True, "")
        assert process.handled == [(scope, process.b_id)]
        assert await process.cleared() == set(expected)
        message = None
        while message is None:
            message = await peer.get_message(ignore_subscribe_messages=True, timeout=1.0)
        payload = json.loads(message["data"])
        assert set(payload) == {"action", "setup_id", "published_at_ns", "origin"}
        assert payload["action"] == f"invalidate_{scope.lower()}"
        assert payload["setup_id"] == process.b_id
        assert payload["origin"] == SharedRedisListener.PROCESS_ID
        assert isinstance(payload["published_at_ns"], int)
        await peer.aclose()

    async def test_scoped_signal_without_x_setup_id_wipes_nothing(self, process: _Process) -> None:
        response = await process.gateway.SendSignal(_invalidate("SETUP"), None)

        assert response.success is True
        assert process.handled == [("SETUP", "")]
        assert await process.cleared() == set()

    async def test_own_fan_out_is_not_applied_a_second_time(self, process: _Process) -> None:
        token = RequestContext.bind(setup_id=process.a_id)
        try:
            await process.gateway.SendSignal(_invalidate("SETUP"), None)
        finally:
            RequestContext.reset(token)
        await _listener_received(process, 1)
        await asyncio.sleep(0.02)

        assert process.handled == [("SETUP", process.a_id)]

    async def test_gateway_without_a_local_handler_still_tells_the_peers(self, process: _Process) -> None:
        relay = GatewayServicer(redis_client=process.stack.redis, cache_handler=None)  # type: ignore[arg-type]
        peer = process.stack.redis.pubsub()
        await peer.subscribe("signal_ch:_global_")

        response = await relay.SendSignal(_invalidate("ALL"), None)

        assert response.success is True
        message = None
        while message is None:
            message = await peer.get_message(ignore_subscribe_messages=True, timeout=1.0)
        assert json.loads(message["data"])["action"] == "invalidate_all"
        assert process.handled == []
        assert await process.cleared() == set()
        await peer.aclose()

    async def test_cancel_signal_cancels_its_task_and_touches_no_cache(self, process: _Process) -> None:
        """The other branch of ``SendSignal``: a cancel is a per-task signal, never a cache operation."""
        stack = process.stack
        running = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "started")
            running.set()
            await asyncio.sleep(30)

        stack.script = script
        claim = await RedisIdempotency(stack.redis).claim("t-cancel", "replica-1", "missions:m1")  # type: ignore[arg-type]
        await stack.run("t-cancel", process.a_id)
        await running.wait()
        peer = stack.redis.pubsub()
        await peer.subscribe("signal_ch:_global_")
        request = gateway_dto_pb2.SendSignalRequest(cancel=gateway_messages_pb2.CancelSignal(task_id="t-cancel"))
        token = RequestContext.bind(task_id="t-cancel", setup_id=process.a_id, mission_id="missions:m1")
        try:
            response = await process.gateway.SendSignal(request, None)
        finally:
            RequestContext.reset(token)
        await stack.wait_task("t-cancel")

        assert claim == ClaimResult.CLAIMED
        assert (response.success, response.task_id) == (True, "t-cancel")
        assert await stack.redis.protocols("t-cancel") == ["script_out", "stream.cancelled", "<eos>"]
        assert process.handled == []
        assert await process.cleared() == set()
        assert await peer.get_message(ignore_subscribe_messages=True, timeout=0.05) is None
        await peer.aclose()

    async def test_failed_fan_out_keeps_the_local_invalidation_and_still_succeeds(self, process: _Process) -> None:
        process.stack.redis.failures["publish"] = RedisConnectionError("pub/sub down")
        token = RequestContext.bind(setup_id=process.a_id)
        try:
            response = await process.gateway.SendSignal(_invalidate("TOOLS"), None)
        finally:
            RequestContext.reset(token)

        assert response.success is True
        assert await process.cleared() == {"tools:a"}


@pytest.mark.wire
class TestPeerInvalidation:
    """Messages another replica (or anything else) publishes on ``signal_ch:_global_``."""

    async def _publish(self, process: _Process, payload: Any) -> None:
        raw = payload if isinstance(payload, str | bytes) else json.dumps(payload)
        await process.stack.redis.raw.publish("signal_ch:_global_", raw)

    @pytest.mark.parametrize(
        ("action", "target", "expected"),
        [
            ("invalidate_setup", "a", {"setup:a"}),
            ("invalidate_tools", "b", {"tools:b"}),
            ("invalidate_all", "", _ALL_CACHES),
            ("invalidate_shared", "", {"shared"}),
            ("invalidate_setup", "", set()),
            ("invalidate_everything", "a", set()),
        ],
    )
    async def test_peer_message_is_applied_like_a_local_signal(
        self, process: _Process, action: str, target: str, expected: set[str]
    ) -> None:
        setup_id = {"a": process.a_id, "b": process.b_id}.get(target, target)
        payload = {"action": action, "setup_id": setup_id, "published_at_ns": 1, "origin": "another-replica"}

        await self._publish(process, payload)
        await _listener_received(process, 1)
        await asyncio.sleep(0.02)

        assert process.handled == [(action.removeprefix("invalidate_").upper(), setup_id)]
        assert await process.cleared() == set(expected)

    async def test_peer_message_without_origin_or_setup_id_is_still_applied(self, process: _Process) -> None:
        """An older replica sends neither field: no origin means "not mine", no setup_id means none."""
        await self._publish(process, {"action": "invalidate_models"})
        await _listener_received(process, 1)
        await asyncio.sleep(0.02)

        assert process.handled == [("MODELS", "")]
        assert await process.cleared() == {"models"}

    async def test_unusable_messages_are_skipped_and_the_next_valid_one_is_applied(self, process: _Process) -> None:
        await self._publish(process, "not json at all")
        await self._publish(process, {"action": "cancel"})
        await self._publish(process, {"action": "resume", "setup_id": process.b_id})
        await self._publish(process, {"action": "invalidate_tools", "setup_id": process.a_id, "origin": "peer"})
        while process.handled == []:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.01)

        assert process.handled == [("TOOLS", process.a_id)]
        assert await process.cleared() == {"tools:a"}
        assert process.listener._counters["restarts"] == 0

    @pytest.mark.parametrize(
        "raw",
        [b"\xff\xfe", "[1, 2]", "null", '"invalidate_all"', '{"action": 5}', '{"action": null}'],
        ids=["not-utf8", "json-array", "json-null", "json-string", "numeric-action", "null-action"],
    )
    async def test_malformed_message_does_not_cost_the_listener_its_subscription(
        self, process: _Process, raw: str | bytes
    ) -> None:
        """``_parse_message`` promises ``None`` for "not a usable ``signal_ch:`` payload", not an exception."""
        await self._publish(process, raw)
        await self._publish(process, {"action": "invalidate_tools", "setup_id": process.a_id, "origin": "peer"})
        deadline = asyncio.get_running_loop().time() + 0.4
        while process.handled == [] and asyncio.get_running_loop().time() < deadline:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.01)

        assert process.listener._counters["restarts"] == 0
        assert process.handled == [("TOOLS", process.a_id)]

    async def test_identical_message_replayed_is_applied_once_and_a_new_one_again(self, process: _Process) -> None:
        raw = json.dumps({
            "action": "invalidate_setup",
            "setup_id": process.a_id,
            "origin": "peer",
            "published_at_ns": 7,
        })
        newer = json.dumps({
            "action": "invalidate_setup",
            "setup_id": process.a_id,
            "origin": "peer",
            "published_at_ns": 8,
        })

        await self._publish(process, raw)
        await self._publish(process, raw)
        await self._publish(process, newer)
        while len(process.handled) < 2:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)

        assert process.handled == [("SETUP", process.a_id), ("SETUP", process.a_id)]
        assert process.listener._counters["deduped"] == 1
