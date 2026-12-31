"""ServicesConfig: which strategy a module gets, with which arguments, and who closes it.

Every strategy is built by the real ``init_strategy``. Where a test has to see a ``close()``, the
strategy is a subclass of the real ``Default*`` class that records the call; the per-task cleanup
runs through a real ``ModuleContext``.
"""

from __future__ import annotations

import asyncio
import re
import tempfile
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.services.storage import ChatHistory, MissionRecord
from digitalkin.models.settings.utils.channel import ControlFlow, SecurityMode
from digitalkin.services.communication import DefaultCommunication, GrpcCommunication
from digitalkin.services.cost import DefaultCost, GrpcCost
from digitalkin.services.filesystem import DefaultFilesystem, GrpcFilesystem
from digitalkin.services.graph import DefaultGraph, GrpcGraph
from digitalkin.services.identity import DefaultIdentity
from digitalkin.services.knowledge import DefaultKnowledge, GrpcKnowledge
from digitalkin.services.registry import DefaultRegistry, GrpcRegistry
from digitalkin.services.secret import DefaultSecret, GrpcSecret
from digitalkin.services.services_config import ServicesConfig
from digitalkin.services.services_models import ServicesStrategy
from digitalkin.services.storage import DefaultStorage, GrpcStorage
from digitalkin.services.task_manager.task_manager_strategy import TaskManagerStrategy
from digitalkin.services.user_profile import DefaultUserProfile, GrpcUserProfile
from digitalkin.utils.env_manager import EnvManager

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(20)]


class Wiring:
    """Ids, client configs and the documented strategy table (docs/module_authoring.md)."""

    IDS = ("missions:alpha", "setups:beta", "setup_versions:gamma-3")
    OTHER_IDS = ("missions:other", "setups:other", "setup_versions:other-1")
    TABLE = (
        ("storage", DefaultStorage, GrpcStorage),
        ("cost", DefaultCost, GrpcCost),
        ("registry", DefaultRegistry, GrpcRegistry),
        ("filesystem", DefaultFilesystem, GrpcFilesystem),
        ("graph", DefaultGraph, GrpcGraph),
        ("identity", DefaultIdentity, DefaultIdentity),
        ("communication", DefaultCommunication, GrpcCommunication),
        ("knowledge", DefaultKnowledge, GrpcKnowledge),
        ("user_profile", DefaultUserProfile, GrpcUserProfile),
        ("secret", DefaultSecret, GrpcSecret),
    )

    @staticmethod
    def client(port: int) -> ClientConfig:
        """A loopback client config; channels are lazy, nothing is dialled."""
        return ClientConfig(host="127.0.0.1", port=port, mode=ControlFlow.ASYNC, security=SecurityMode.INSECURE)

    @staticmethod
    def params(**services: dict[str, Any]) -> dict[str, Any]:
        """Module params with the ``cost`` config every module has to declare."""
        return {"cost": {"config": {}}, **services}

    @staticmethod
    def dialled(strategy: Any) -> str:
        """Channel key of the backend a remote strategy talks to."""
        if isinstance(strategy, GrpcCommunication):
            return GrpcClientWrapper.channel_cache_key(strategy.client_config)
        return strategy._channel_cache_key


class CloseLedger:
    """Subclasses of the real ``Default*`` strategies that record their ``close()`` calls.

    Attributes:
        closed: Service names, one entry per ``close()`` call, in call order.
        failing: Service names whose ``close()`` raises after being recorded.
    """

    def __init__(self) -> None:
        self.closed: list[str] = []
        self.failing: set[str] = set()

    def strategies(self) -> dict[str, ServicesStrategy]:
        """One recording strategy per service name, used for both modes."""
        ledger = self
        table = {}
        for name, base, _remote in Wiring.TABLE:

            async def close(_strategy: Any, service: str = name) -> None:
                await asyncio.sleep(0)
                ledger.closed.append(service)
                if service in ledger.failing:
                    msg = f"{service} close failed"
                    raise RuntimeError(msg)

            recording = type(f"Recording{base.__name__}", (base,), {"close": close})
            table[name] = ServicesStrategy(local=recording, remote=recording)
        return table

    def task_manager(self) -> TaskManagerStrategy:
        """The job manager's shared signal transport; its ``close()`` is recorded as ``task_manager``."""
        ledger = self

        class RecordingTaskManager(TaskManagerStrategy):
            async def send_signal(self, task_id: str, data: dict[str, Any]) -> dict[str, Any]:
                return data

            async def close(self) -> None:
                ledger.closed.append("task_manager")

        return RecordingTaskManager()

    def context(self, config: ServicesConfig, ids: tuple[str, str, str], **extra: Any) -> ModuleContext:
        """A real ``ModuleContext`` holding one strategy per service, built as ``BaseModule`` builds it."""
        return ModuleContext(
            **{name: config.init_strategy(name, *ids) for name in sorted(ServicesConfig.valid_strategy_names())},
            session={"job_id": "jobs:1", "mission_id": ids[0], "setup_id": ids[1], "setup_version_id": ids[2]},
            **extra,
        )


@pytest.fixture(autouse=True)
def _scratch_and_env_client(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Send ``DefaultFilesystem``/``DefaultStorage`` files to the test's tmp dir and pin the env client config."""
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(EnvManager, "_client_config", Wiring.client(50990))


@pytest.mark.smoke
class TestStrategyTable:
    """The documented table: one implementation per service and per mode, built with the task's ids."""

    @pytest.mark.parametrize(("name", "local", "remote"), Wiring.TABLE, ids=[row[0] for row in Wiring.TABLE])
    @pytest.mark.parametrize("mode", [ServicesMode.LOCAL, ServicesMode.REMOTE])
    async def test_each_service_resolves_to_its_documented_class_and_carries_the_ids(
        self, name: str, local: type, remote: type, mode: ServicesMode
    ) -> None:
        config = ServicesConfig(services_config_params=Wiring.params(), mode=mode)
        expected = local if mode == ServicesMode.LOCAL else remote

        strategy = config.init_strategy(name, *Wiring.IDS)

        assert {
            "storage": config.storage,
            "cost": config.cost,
            "registry": config.registry,
            "filesystem": config.filesystem,
            "graph": config.graph,
            "identity": config.identity,
            "communication": config.communication,
            "knowledge": config.knowledge,
            "user_profile": config.user_profile,
            "secret": config.secret,
        }[name] is expected
        assert type(strategy) is expected
        assert (strategy.mission_id, strategy.setup_id, strategy.setup_version_id) == Wiring.IDS
        await strategy.close()

    def test_the_valid_names_are_the_ten_documented_services(self) -> None:
        assert ServicesConfig.valid_strategy_names() == {row[0] for row in Wiring.TABLE}


@pytest.mark.validation
class TestOverridesAndRefusals:
    """Overrides replace one service; names, modes and arguments outside the contract are refused."""

    async def test_an_override_replaces_its_service_in_both_modes_and_nothing_else(self) -> None:
        ledger = CloseLedger()
        recording = ledger.strategies()
        overrides = {
            "identity": ServicesStrategy(local=recording["identity"].local, remote=DefaultIdentity),
            "secret": None,
            "telemetry": recording["cost"],
        }

        local = ServicesConfig(overrides, Wiring.params(), ServicesMode.LOCAL)
        remote = ServicesConfig(overrides, Wiring.params(), ServicesMode.REMOTE)

        assert type(local.init_strategy("identity", *Wiring.IDS)) is recording["identity"].local
        assert type(remote.init_strategy("identity", *Wiring.IDS)) is DefaultIdentity
        assert (local.secret, remote.secret) == (DefaultSecret, GrpcSecret)
        assert (local.cost, remote.cost) == (DefaultCost, GrpcCost)
        with pytest.raises(ValueError, match=r"^Strategy telemetry not found in ServicesConfig\.$"):
            local.init_strategy("telemetry", *Wiring.IDS)

    @pytest.mark.parametrize("name", ["", "costs", "Cost", "task_manager", "setup"])
    def test_a_name_outside_the_ten_services_is_refused(self, name: str) -> None:
        """``task_manager`` and ``setup`` are context attributes but live outside ``ServicesConfig``."""
        config = ServicesConfig(services_config_params=Wiring.params())

        with pytest.raises(ValueError, match=rf"^Strategy {re.escape(name)} not found in ServicesConfig\.$"):
            config.init_strategy(name, *Wiring.IDS)

    @pytest.mark.parametrize("mode", [ServicesMode.LOCAL, ServicesMode.REMOTE])
    @pytest.mark.parametrize("params", [{}, {"cost": None}, {"cost": {}}], ids=["absent", "none", "empty"])
    async def test_a_module_without_cost_config_fails_on_the_missing_config_argument(
        self, mode: ServicesMode, params: dict[str, Any]
    ) -> None:
        """Documented pitfall: "Strategy construction fails with a missing ``config`` argument"."""
        config = ServicesConfig(services_config_params=params, mode=mode)

        with pytest.raises(TypeError, match=r"missing 1 required positional argument: 'config'"):
            config.init_strategy("cost", *Wiring.IDS)

    def test_a_bare_config_is_local_and_its_storage_holds_the_mission_collection(self) -> None:
        """No argument at all: local mode, and storage still gets a ``config`` (the SDK-owned ``mission``)."""
        config = ServicesConfig()

        storage = config.init_strategy("storage", *Wiring.IDS)

        assert (config.mode, type(storage)) == (ServicesMode.LOCAL, DefaultStorage)
        assert storage.config == {"mission": MissionRecord}

    def test_params_reach_the_constructor_as_keyword_arguments_after_the_three_ids(self) -> None:
        cost_config: dict[str, Any] = {}
        config = ServicesConfig(
            services_config_params={
                "cost": {"config": cost_config},
                "storage": {"storage_file_path": "custom_store"},
                "identity": {"realm": "eu"},
            }
        )

        assert config.init_strategy("cost", *Wiring.IDS).config is cost_config
        assert config.init_strategy("storage", *Wiring.IDS).storage_file_path == "missions:alpha_custom_store.json"
        with pytest.raises(TypeError, match=r"unexpected keyword argument 'realm'"):
            config.init_strategy("identity", *Wiring.IDS)

    def test_an_unknown_mode_falls_back_to_the_local_class_and_says_so(self) -> None:
        strategy = ServicesStrategy(local=DefaultCost, remote=GrpcCost)

        with patch("digitalkin.services.services_models.logger") as log:
            resolved = [strategy["remote"], strategy["hybrid"], strategy["REMOTE"], strategy["local"]]

        assert resolved == [GrpcCost, DefaultCost, DefaultCost, DefaultCost]
        assert [call.args[1] for call in log.error.call_args_list] == ["hybrid", "REMOTE"]


@pytest.mark.unit
class TestSingletonCache:
    """``registry``, ``communication`` and ``knowledge`` carry no per-request id: one instance per config, a new one otherwise."""

    @pytest.mark.parametrize(("name", "local", "_remote"), Wiring.TABLE, ids=[row[0] for row in Wiring.TABLE])
    def test_only_the_stateless_services_are_shared_between_two_tasks(
        self, name: str, local: type, _remote: type
    ) -> None:
        config = ServicesConfig(services_config_params=Wiring.params())

        first = config.init_strategy(name, *Wiring.IDS)
        second = config.init_strategy(name, *Wiring.OTHER_IDS)

        assert (first is second) is (name in {"registry", "communication", "knowledge"})
        assert type(second) is local
        if first is not second:
            assert (second.mission_id, second.setup_id, second.setup_version_id) == Wiring.OTHER_IDS
            assert (first.mission_id, first.setup_id, first.setup_version_id) == Wiring.IDS

    def test_two_configs_never_share_a_singleton(self) -> None:
        """The cache belongs to the config instance: two modules keep separate registries."""
        one = ServicesConfig(services_config_params=Wiring.params())
        two = ServicesConfig(services_config_params=Wiring.params())

        assert one.init_strategy("registry", *Wiring.IDS) is not two.init_strategy("registry", *Wiring.IDS)
        assert one.init_strategy("registry", *Wiring.OTHER_IDS) is one.init_strategy("registry", *Wiring.IDS)


@pytest.mark.edge_case
class TestDerivedParams:
    """Params ``ServicesConfig`` derives: the ``mission`` collection and the secret's client config."""

    def test_the_mission_collection_joins_the_module_collections_without_touching_the_module_params(
        self,
    ) -> None:
        module_collections = {"chat_history": ChatHistory}
        params = {"storage": {"config": module_collections, "storage_file_path": "store"}}

        config = ServicesConfig(services_config_params=params)

        assert config.get_strategy_config("storage") == {
            "config": {"mission": MissionRecord, "chat_history": ChatHistory},
            "storage_file_path": "store",
        }
        assert params == {"storage": {"config": {"chat_history": ChatHistory}, "storage_file_path": "store"}}
        assert module_collections == {"chat_history": ChatHistory}
        assert config.init_strategy("storage", *Wiring.IDS).config == {
            "mission": MissionRecord,
            "chat_history": ChatHistory,
        }

    def test_a_module_collection_named_mission_wins_over_the_sdk_one(self) -> None:
        config = ServicesConfig(services_config_params={"storage": {"config": {"mission": ChatHistory}}})

        assert config.get_strategy_config("storage")["config"] == {"mission": ChatHistory}

    async def test_a_secret_without_params_dials_the_user_profile_backend(self) -> None:
        """Documented: "``secret`` reuses the ``user_profile`` params when it has none"."""
        profile_backend = Wiring.client(50991)
        config = ServicesConfig(
            services_config_params=Wiring.params(user_profile={"client_config": profile_backend}, secret={}),
            mode=ServicesMode.REMOTE,
        )

        secret = config.init_strategy("secret", *Wiring.IDS)
        profile = config.init_strategy("user_profile", *Wiring.IDS)

        assert Wiring.dialled(secret) == Wiring.dialled(profile) == "127.0.0.1:50991:insecure:gzip"
        assert secret._channel is profile._channel
        await secret.close()
        await profile.close()

    async def test_a_secret_with_its_own_params_keeps_them(self) -> None:
        config = ServicesConfig(
            services_config_params=Wiring.params(
                user_profile={"client_config": Wiring.client(50991)}, secret={"client_config": Wiring.client(50992)}
            ),
            mode=ServicesMode.REMOTE,
        )

        secret = config.init_strategy("secret", *Wiring.IDS)
        profile = config.init_strategy("user_profile", *Wiring.IDS)

        assert (Wiring.dialled(secret), Wiring.dialled(profile)) == (
            "127.0.0.1:50992:insecure:gzip",
            "127.0.0.1:50991:insecure:gzip",
        )
        await secret.close()
        await profile.close()

    def test_user_profile_params_do_not_reach_the_local_secret_when_there_are_none(self) -> None:
        config = ServicesConfig(services_config_params=Wiring.params())

        assert config.get_strategy_config("secret") == {}
        assert type(config.init_strategy("secret", *Wiring.IDS)) is DefaultSecret


@pytest.mark.grpc
class TestRemoteWiring:
    """Remote strategies dial the client config of their params, else the one of the environment."""

    @pytest.mark.parametrize("name", ["storage", "cost", "registry", "filesystem", "user_profile", "secret"])
    async def test_params_win_over_the_environment_for_that_service_only(self, name: str) -> None:
        """Params beat the environment.

        Documented: "Remote strategies get ``client_config`` from ``CLIENT_CHANNEL_*`` unless
        ``services_config_params`` provides one".
        """
        params = Wiring.params()
        params[name] = {**(params.get(name) or {}), "client_config": Wiring.client(50993)}
        config = ServicesConfig(services_config_params=params, mode=ServicesMode.REMOTE)
        others = sorted({"storage", "cost", "registry", "filesystem", "user_profile"} - {name})

        own = config.init_strategy(name, *Wiring.IDS)
        rest = [config.init_strategy(other, *Wiring.IDS) for other in others]

        assert Wiring.dialled(own) == "127.0.0.1:50993:insecure:gzip"
        assert [Wiring.dialled(strategy) for strategy in rest] == ["127.0.0.1:50990:insecure:gzip"] * len(rest)
        for strategy in (own, *rest):
            await strategy.close()

    def test_the_environment_config_is_injected_per_call_without_being_stored_in_the_params(self) -> None:
        config = ServicesConfig(services_config_params=Wiring.params(), mode=ServicesMode.REMOTE)

        communication = config.init_strategy("communication", *Wiring.IDS)

        assert communication.client_config is EnvManager.client_config()
        assert "client_config" not in config.get_strategy_config("communication")
        assert config.get_strategy_config("cost") == {"config": {}}

    @pytest.mark.parametrize(
        ("profile_params", "backend"),
        [
            ({"client_config": Wiring.client(50991)}, "127.0.0.1:50991:insecure:gzip"),
            ({}, "127.0.0.1:50990:insecure:gzip"),
        ],
        ids=["user-profile-backend", "environment-backend"],
    )
    async def test_remote_communication_dials_associate_task_on_the_user_profile_backend(
        self, profile_params: dict[str, Any], backend: str
    ) -> None:
        """AssociateTask is served by the services provider behind ``user_profile``, else by the environment's."""
        config = ServicesConfig(
            services_config_params=Wiring.params(user_profile=profile_params), mode=ServicesMode.REMOTE
        )

        communication = config.init_strategy("communication", *Wiring.IDS)

        assert communication._gateway_backend is not None
        assert communication._gateway_backend._channel_cache_key == backend
        await communication.close()

    async def test_a_module_own_associate_task_backend_wins_over_the_derived_one(self) -> None:
        """The user_profile backend is only a default: a module naming its own backend keeps it, as with ``client_config``."""
        config = ServicesConfig(
            services_config_params=Wiring.params(
                communication={"gateway_backend_config": Wiring.client(50994)},
                user_profile={"client_config": Wiring.client(50991)},
            ),
            mode=ServicesMode.REMOTE,
        )

        communication = config.init_strategy("communication", *Wiring.IDS)

        assert communication._gateway_backend is not None
        assert communication._gateway_backend._channel_cache_key == "127.0.0.1:50994:insecure:gzip"
        await communication.close()

    def test_local_communication_gets_no_backend_argument(self) -> None:
        config = ServicesConfig(services_config_params=Wiring.params(user_profile={}), mode=ServicesMode.LOCAL)

        assert config.get_strategy_config("communication") == {}
        assert type(config.init_strategy("communication", *Wiring.IDS)) is DefaultCommunication

    def test_building_a_remote_config_leaves_the_module_params_untouched(self) -> None:
        """The module's ``services_config_params`` is a class attribute shared by every config built from it."""
        communication_params: dict[str, Any] = {"m2m_calls": None}
        first = Wiring.params(communication=communication_params, user_profile={"client_config": Wiring.client(50991)})
        second = Wiring.params(communication=communication_params, user_profile={"client_config": Wiring.client(50992)})

        ServicesConfig(services_config_params=first, mode=ServicesMode.REMOTE)
        rebuilt = ServicesConfig(services_config_params=second, mode=ServicesMode.REMOTE)

        assert communication_params == {"m2m_calls": None}
        assert rebuilt.get_strategy_config("communication")["gateway_backend_config"].port == 50992


@pytest.mark.lifecycle
class TestClosing:
    """Singletons are closed by ``update_mode``; everything else by the ``ModuleContext`` that owns it."""

    async def test_update_mode_closes_each_cached_singleton_once_and_serves_fresh_ones(self) -> None:
        ledger = CloseLedger()
        config = ServicesConfig(ledger.strategies(), Wiring.params(), ServicesMode.LOCAL)
        registry = config.init_strategy("registry", *Wiring.IDS)
        config.init_strategy("registry", *Wiring.OTHER_IDS)
        config.init_strategy("cost", *Wiring.IDS)

        await config.update_mode(ServicesMode.LOCAL)

        assert ledger.closed == ["registry"]
        assert config.init_strategy("registry", *Wiring.IDS) is not registry

        await config.update_mode(ServicesMode.LOCAL)
        await config.update_mode(ServicesMode.LOCAL)

        assert ledger.closed == ["registry", "registry"]

    async def test_a_singleton_failing_to_close_does_not_keep_the_other_one_open(self) -> None:
        ledger = CloseLedger()
        ledger.failing = {"registry", "communication"}
        config = ServicesConfig(ledger.strategies(), Wiring.params(), ServicesMode.LOCAL)
        stale = [config.init_strategy(name, *Wiring.IDS) for name in ("registry", "communication")]

        with patch("digitalkin.services.services_config.logger") as log:
            await config.update_mode(ServicesMode.LOCAL)

        assert sorted(ledger.closed) == ["communication", "registry"]
        assert sorted(call.args for call in log.error.call_args_list) == [
            ("Failed to close the shared %s service: its channel may stay open", "communication"),
            ("Failed to close the shared %s service: its channel may stay open", "registry"),
        ]
        assert [
            config.init_strategy(name, *Wiring.IDS) is old for name, old in zip(("registry", "communication"), stale)
        ] == [
            False,
            False,
        ]

    async def test_update_mode_switches_the_class_served_for_every_service(self) -> None:
        config = ServicesConfig(services_config_params=Wiring.params(), mode=ServicesMode.LOCAL)
        local_registry = config.init_strategy("registry", *Wiring.IDS)

        await config.update_mode(ServicesMode.REMOTE)

        remote_registry = config.init_strategy("registry", *Wiring.IDS)
        assert (type(local_registry), type(remote_registry)) == (DefaultRegistry, GrpcRegistry)
        assert [config.cost, config.secret, config.identity] == [GrpcCost, GrpcSecret, DefaultIdentity]
        await remote_registry.close()

    @pytest.mark.parametrize(
        ("built", "switched"),
        [(ServicesMode.REMOTE, ServicesMode.LOCAL), (ServicesMode.LOCAL, ServicesMode.REMOTE)],
        ids=["remote-to-local", "local-to-remote"],
    )
    async def test_after_update_mode_communication_is_built_like_in_a_config_created_in_that_mode(
        self, built: ServicesMode, switched: ServicesMode
    ) -> None:
        config = ServicesConfig(services_config_params=Wiring.params(), mode=built)
        reference = ServicesConfig(services_config_params=Wiring.params(), mode=switched)

        await config.update_mode(switched)

        assert sorted(config.get_strategy_config("communication")) == sorted(
            reference.get_strategy_config("communication")
        )
        assert type(config.init_strategy("communication", *Wiring.IDS)) is type(
            reference.init_strategy("communication", *Wiring.IDS)
        )

    async def test_a_task_cleanup_closes_what_the_task_owns_and_spares_the_shared_singletons(self) -> None:
        """The pipeline of ``BaseModule``: strategies from ``init_strategy``, ``borrowed`` from the config."""
        ledger = CloseLedger()
        config = ServicesConfig(ledger.strategies(), Wiring.params(), ServicesMode.LOCAL)
        signals = ledger.task_manager()
        first = ledger.context(config, Wiring.IDS, borrowed=config._stateless_strategies, task_manager=signals)
        second = ledger.context(config, Wiring.OTHER_IDS, borrowed=config._stateless_strategies, task_manager=signals)

        await first.cleanup()

        assert sorted(ledger.closed) == ["cost", "filesystem", "graph", "identity", "secret", "storage", "user_profile"]
        assert second.registry is first.registry
        assert second.communication is first.communication
        assert second.knowledge is first.knowledge

        await second.cleanup()
        await config.update_mode(ServicesMode.LOCAL)

        assert sorted(ledger.closed) == sorted(
            2 * ["cost", "filesystem", "graph", "identity", "secret", "storage", "user_profile"]
            + ["communication", "knowledge", "registry"]
        )

    async def test_one_strategy_failing_to_close_does_not_leak_the_others(self) -> None:
        ledger = CloseLedger()
        ledger.failing = {"cost", "storage"}
        config = ServicesConfig(ledger.strategies(), Wiring.params(), ServicesMode.LOCAL)
        context = ledger.context(config, Wiring.IDS, borrowed=config._stateless_strategies)

        with patch("digitalkin.models.module.module_context.logger") as log:
            await context.cleanup()

        assert sorted(ledger.closed) == ["cost", "filesystem", "graph", "identity", "secret", "storage", "user_profile"]
        assert sorted(call.args for call in log.error.call_args_list) == [
            ("Failed to close service %s (%s)", "cost", "RecordingDefaultCost"),
            ("Failed to close service %s (%s)", "storage", "RecordingDefaultStorage"),
        ]

    async def test_a_context_borrowing_nothing_closes_all_nine_services_but_never_the_task_manager(self) -> None:
        """``task_manager`` belongs to the job manager: a task cleanup closing it would cut every other task off."""
        ledger = CloseLedger()
        config = ServicesConfig(ledger.strategies(), Wiring.params(), ServicesMode.LOCAL)
        context = ledger.context(config, Wiring.IDS, task_manager=ledger.task_manager())

        await context.cleanup()

        assert sorted(ledger.closed) == sorted(row[0] for row in Wiring.TABLE)
