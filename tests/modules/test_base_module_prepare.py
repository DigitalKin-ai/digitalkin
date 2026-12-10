"""``BaseModule.prepare()`` on a real module: what it wires, in which order, and that it runs once.

The dial-back orchestrator calls ``prepare(setup_data, callback)`` to pay the ``initialize()`` cost off the
critical path; the later ``start()`` must find everything in place and build nothing twice. A real
``ArchetypeModule`` / ``ToolModule`` with real handlers and LOCAL services is prepared here
(``tests/modules/_test_base_module.py``); the sink is the only fake.
"""

from pathlib import Path
from typing import Any

import pytest
from tests.modules._test_base_module import LcAlphaInput, LcHarness, LcSetup, LcSink, LcToolSetup

from digitalkin.models.module.loaded_tools import LOADED_TOOLS_STORAGE_CONFIG
from digitalkin.models.module.module import ModuleStatus
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.tool_cache import ToolCache, ToolModuleInfo
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.archetype_module import ArchetypeModule
from digitalkin.modules.tool_module import ToolModule
from digitalkin.modules.trigger_handler import TriggerHandler

pytestmark = [pytest.mark.comp_modules, pytest.mark.timeout(15)]


@pytest.fixture(autouse=True)
def _isolated_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` reads and writes ``<mission>_local_storage.json`` in the working directory."""
    monkeypatch.chdir(tmp_path)


class LcTools:
    """Tool fixtures."""

    @staticmethod
    def info(setup_id: str) -> ToolModuleInfo:
        """A resolved tool.

        Returns:
            The tool info.
        """
        return ToolModuleInfo(module_id="modules:search", setup_id=setup_id, tool_name="Search")

    @staticmethod
    def loading_module(base: type[BaseModule], seen: list[Any]) -> type[BaseModule]:
        """A module that can load tools at runtime: live peer, real registry, ``loaded_tools`` collection.

        Its ``lc_beta`` handler loads ``setups:loaded`` the way ``load_manager`` does (resolve, then
        persist); ``initialize()`` appends the mission and the two cache layers it finds to ``seen``.

        Returns:
            The module class.
        """

        def records(module: BaseModule, setup_data: Any) -> None:
            cache = module.context.tool_cache
            seen.append((module.context.session.mission_id, sorted(cache.declared), sorted(cache.dynamic)))

        async def loads(handler: Any, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
            assert await context.resolve_tool("setups:loaded") is not None
            assert await context.persist_loaded_tool("setups:loaded") is True

        return LcHarness.module_cls(
            base,
            initialize=records,
            handlers={"lc_beta": loads},
            setup=LcToolSetup,
            strategies={"communication": LcHarness.peer_communication()},
            params={"storage": {"config": {**LOADED_TOOLS_STORAGE_CONFIG}}},
        )


@pytest.mark.lifecycle
class TestPrepareSteps:
    """Callback, tool cache, ``initialize()``, handlers: each step finds the previous ones done."""

    async def test_initialize_runs_with_the_callback_and_the_mission_tool_cache_and_before_the_handlers(self) -> None:
        """An archetype given a pre-resolved cache works on a mission view of it, never on the shared object."""
        seen: dict[str, Any] = {}

        def records(module: BaseModule, setup_data: Any) -> None:
            seen["callback"] = module.context.callbacks.send_message
            seen["declared"] = dict(module.context.tool_cache.declared)
            seen["handlers"] = dict(module.trigger_handlers)
            seen["setup"] = setup_data

        module_cls = LcHarness.module_cls(ArchetypeModule, initialize=records)
        shared = ToolCache(declared={"setups:tool-b": LcTools.info("setups:tool-b")})
        module = LcHarness.instance(module_cls, tool_cache=shared)
        setup = LcSetup(resolved_tools={"setups:stale": LcTools.info("setups:stale")})
        sink = LcSink()

        await module.prepare(setup, sink)

        assert seen["callback"] is sink
        assert seen["declared"] == shared.declared
        assert seen["handlers"] == {}
        assert seen["setup"] is setup
        view = module.context.tool_cache
        assert view is not shared
        assert view.declared == shared.declared
        view.declared["setups:mission-only"] = LcTools.info("setups:mission-only")
        view.dynamic["setups:loaded"] = LcTools.info("setups:loaded")
        assert sorted(shared.declared) == ["setups:tool-b"]
        assert shared.dynamic == {}
        # The pre-resolved cache replaced the per-request resolution: the setup was not walked again.
        assert sorted(setup.resolved_tools) == ["setups:stale"]

    async def test_an_archetype_without_a_given_cache_resolves_its_setup(self) -> None:
        """With a registry and a communication service every build re-resolves: stale entries are dropped."""
        module_cls = LcHarness.module_cls(ArchetypeModule)
        module = LcHarness.instance(module_cls)
        before = module.context.tool_cache
        setup = LcSetup(resolved_tools={"setups:stale": LcTools.info("setups:stale")})

        await module.prepare(setup, LcSink())

        assert setup.resolved_tools == {}
        assert module.context.tool_cache is not before
        assert module.context.tool_cache.entries == {}

    async def test_an_archetype_resolves_the_tools_its_setup_selects_from_the_live_peer(self) -> None:
        """The selection reaches the registry and the peer's published schema; ``initialize()`` finds the result.

        The peer is asked once, the stale entry the setup carried is gone and an unselected setup of the
        same module stays out. The cache keeps the peer's whole catalogue, whatever the selection enables.
        """
        seen: list[Any] = []
        module_cls = LcTools.loading_module(ArchetypeModule, seen)
        module = LcHarness.instance(module_cls)
        await LcHarness.publish(module.context.registry, "setups:search", "setups:unselected")
        setup = LcToolSetup(
            search=[{"setup_id": "setups:search", "triggers": {"lc_alpha": True}}],
            resolved_tools={"setups:stale": LcTools.info("setups:stale")},
        )

        await module.prepare(setup, LcSink())

        assert seen == [("missions:lc-1", ["setups:search"], [])]
        resolved = module.context.tool_cache.declared["setups:search"]
        assert (resolved.module_id, resolved.address, resolved.port) == ("modules:lc-tool", "10.0.0.5", 50055)
        assert sorted(tool.name for tool in resolved.tools) == ["lc_alpha", "lc_beta"]
        assert sorted(setup.resolved_tools) == ["setups:search"]
        assert type(module.context.communication).calls == [("10.0.0.5", 50055, "modules:lc-tool", True)]

    async def test_tools_loaded_in_an_earlier_turn_are_back_before_initialize(self) -> None:
        """Every message builds a new instance: the mission's loaded tools must be there when toolkits are built.

        Turn one loads a tool from its handler; turn two is a fresh instance of the same mission and a
        third instance belongs to another mission, which must not inherit the load.
        """
        seen: list[Any] = []
        module_cls = LcTools.loading_module(ArchetypeModule, seen)
        setup = LcToolSetup(search=[{"setup_id": "setups:search", "triggers": {"lc_alpha": True}}])
        first = LcHarness.instance(module_cls)
        await LcHarness.publish(first.context.registry, "setups:search", "setups:loaded")
        sink = LcSink()
        await first.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), setup, sink)
        assert sink.labels() == ["stream.end"]

        second = LcHarness.instance(module_cls)
        await second.prepare(setup, LcSink())
        other = LcHarness.instance(module_cls, mission_id="missions:lc-other")
        await other.prepare(setup, LcSink())

        assert seen == [
            ("missions:lc-1", ["setups:search"], []),
            ("missions:lc-1", ["setups:search"], ["setups:loaded"]),
            ("missions:lc-other", ["setups:search"], []),
        ]
        restored = second.context.tool_cache.dynamic["setups:loaded"]
        assert (restored.tool_name, restored.module_id) == ("Tool setups:loaded", "modules:lc-tool")
        assert sorted(tool.name for tool in restored.tools) == ["lc_alpha", "lc_beta"]
        assert second.context.tool_cache.get("setups:loaded") is restored

    @pytest.mark.parametrize("base", [ToolModule, BaseModule])
    async def test_a_module_that_composes_no_tool_resolves_nothing(self, base: type[BaseModule]) -> None:
        """Neither its setup's selection nor a tool persisted for the mission costs it a registry or peer call."""
        seen: list[Any] = []
        module_cls = LcTools.loading_module(base, seen)
        loader = LcHarness.instance(module_cls)
        await LcHarness.publish(loader.context.registry, "setups:search", "setups:loaded")
        assert await loader.context.persist_loaded_tool("setups:loaded") is True
        module = LcHarness.instance(module_cls)
        before = module.context.tool_cache
        setup = LcToolSetup(
            search=[{"setup_id": "setups:search", "triggers": {"lc_alpha": True}}],
            resolved_tools={"setups:stale": LcTools.info("setups:stale")},
        )

        await module.prepare(setup, LcSink())

        assert module.context.tool_cache is before
        assert seen == [("missions:lc-1", [], [])]
        assert sorted(setup.resolved_tools) == ["setups:stale"]
        assert type(module.context.communication).calls == []
        assert module_cls.journal == ["initialize"]

    async def test_one_handler_instance_per_registered_class_built_with_the_module_context(self) -> None:
        contexts: list[ModuleContext] = []
        module_cls = LcHarness.module_cls(ArchetypeModule)

        class ContextKeeper(TriggerHandler):
            protocol = "lc_alpha"
            input_format = LcAlphaInput

            def __init__(self, context: ModuleContext) -> None:
                super().__init__(context)
                contexts.append(context)

            async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
                """Never dispatched: the first ``lc_alpha`` handler matches."""

        module_cls.register(ContextKeeper)
        module_cls.register(ContextKeeper)
        module = LcHarness.instance(module_cls)

        await module.prepare(LcSetup(), LcSink())

        assert contexts == [module.context]
        assert sorted(type(handler).__name__ for handler in module.trigger_handlers["lc_alpha"]) == [
            "ContextKeeper",
            "LcHandler",
        ]
        assert [type(handler) for handler in module.trigger_handlers["lc_beta"]] == [
            module_cls.handler_classes["lc_beta"]
        ]


@pytest.mark.idempotency
class TestPrepareOnce:
    """A second ``prepare`` (the one ``start`` makes) is a no-op; a failed one is not remembered."""

    async def test_second_call_changes_nothing_not_even_the_callback(self) -> None:
        module_cls = LcHarness.module_cls(ArchetypeModule)
        module = LcHarness.instance(module_cls)
        first_sink, second_sink = LcSink(), LcSink()
        setup = LcSetup()

        await module.prepare(setup, first_sink)
        handlers = module.trigger_handlers
        instances = {protocol: tuple(built) for protocol, built in handlers.items()}
        tool_cache = module.context.tool_cache
        await module.prepare(LcSetup(name="other"), second_sink)

        assert module_cls.journal == ["initialize"]
        assert module.trigger_handlers is handlers
        assert all(module.trigger_handlers[protocol] == built for protocol, built in instances.items())
        assert all(
            ours is theirs
            for protocol, built in instances.items()
            for ours, theirs in zip(module.trigger_handlers[protocol], built, strict=True)
        )
        assert module.context.tool_cache is tool_cache
        assert module.context.callbacks.send_message is first_sink

    async def test_start_after_prepare_runs_on_what_prepare_built(self) -> None:
        module_cls = LcHarness.module_cls(ArchetypeModule)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        setup = LcSetup()
        await module.prepare(setup, sink)
        (prepared_handler,) = module.trigger_handlers["lc_beta"]

        await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta", "count": 3}}), setup, sink)

        assert module_cls.journal == [
            "initialize",
            "handle:lc_beta",
            "send:lc_beta",
            "flush:lc_beta",
            "cleanup",
            "flush:lc_beta",
            "flush:lc_alpha",
            "send:stream.end",
        ]
        assert module.trigger_handlers["lc_beta"] == (prepared_handler,)
        assert sink.sent[0].root.total == 6
        assert module.status == ModuleStatus.STOPPED

    async def test_start_without_prepare_prepares_exactly_once(self) -> None:
        module_cls = LcHarness.module_cls(ArchetypeModule)
        module = LcHarness.instance(module_cls)
        sink = LcSink()

        await module.start(
            module_cls.create_input_model({"root": {"protocol": "lc_beta", "count": 3}}), LcSetup(), sink
        )

        assert module_cls.journal.count("initialize") == 1
        assert sink.labels() == ["lc_beta", "stream.end"]

    async def test_a_failed_initialize_propagates_and_the_next_prepare_starts_over(self) -> None:
        """The caller converts the error to ``stream.error``; nothing half-built passes for prepared."""
        failures = [ConnectionError("vector index unreachable")]

        def fails_once(module: BaseModule, setup_data: Any) -> None:
            if failures:
                raise failures.pop()

        module_cls = LcHarness.module_cls(ArchetypeModule, initialize=fails_once)
        module = LcHarness.instance(module_cls)
        sink = LcSink()

        with pytest.raises(ConnectionError, match=r"^vector index unreachable$"):
            await module.prepare(LcSetup(), sink)

        assert module.trigger_handlers == {}
        assert module.status == ModuleStatus.CREATED
        assert sink.sent == []

        await module.prepare(LcSetup(), sink)

        assert module_cls.journal == ["initialize", "initialize"]
        assert set(module.trigger_handlers) >= {"lc_alpha", "lc_beta"}

    async def test_a_handler_that_cannot_be_built_fails_prepare_after_initialize(self) -> None:
        module_cls = LcHarness.module_cls(ToolModule)
        attempts: list[int] = []

        class NeedsWarmup(TriggerHandler):
            protocol = "lc_alpha"
            input_format = LcAlphaInput

            def __init__(self, context: ModuleContext) -> None:
                super().__init__(context)
                attempts.append(len(attempts))
                if len(attempts) == 1:
                    msg = "model weights missing"
                    raise FileNotFoundError(msg)

            async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
                """Never dispatched."""

        module_cls.register(NeedsWarmup)
        module = LcHarness.instance(module_cls)

        with pytest.raises(FileNotFoundError, match="model weights missing"):
            await module.prepare(LcSetup(), LcSink())
        assert module.trigger_handlers == {}

        sink = LcSink()
        await module.start(
            module_cls.create_input_model({"root": {"protocol": "lc_beta", "count": 1}}), LcSetup(), sink
        )

        assert attempts == [0, 1]
        assert module_cls.journal.count("initialize") == 2
        assert sink.labels() == ["lc_beta", "stream.end"]
