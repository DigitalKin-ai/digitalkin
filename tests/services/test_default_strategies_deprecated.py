"""The local ``Default*`` strategies are deprecated: building one warns, REMOTE mode builds none of them."""

import tempfile
import warnings
from pathlib import Path

import pytest

from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.utils.channel import ControlFlow, SecurityMode
from digitalkin.services.communication import DefaultCommunication
from digitalkin.services.cost import DefaultCost
from digitalkin.services.filesystem import DefaultFilesystem
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.secret import DefaultSecret
from digitalkin.services.services_config import ServicesConfig
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.storage import DefaultStorage
from digitalkin.services.user_profile import DefaultUserProfile
from digitalkin.utils.env_manager import EnvManager

pytestmark = [pytest.mark.comp_services, pytest.mark.unit]


@pytest.fixture(autouse=True)
def _scratch_and_env_client(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Keep local files in the test's tmp dir and pin a loopback client config (channels are lazy)."""
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        EnvManager,
        "_client_config",
        ClientConfig(host="127.0.0.1", port=50990, mode=ControlFlow.ASYNC, security=SecurityMode.INSECURE),
    )


class TestDefaultStrategiesDeprecated:
    IDS = ("missions:m1", "setups:s1", "setup_versions:v1")

    @pytest.mark.parametrize(
        ("strategy", "remote", "args"),
        [
            (DefaultCommunication, "GrpcCommunication", IDS),
            (DefaultCost, "GrpcCost", (*IDS, {})),
            (DefaultFilesystem, "GrpcFilesystem", IDS),
            (DefaultRegistry, "GrpcRegistry", IDS),
            (DefaultSecret, "GrpcSecret", IDS),
            (DefaultSetup, "GrpcSetup", ()),
            (DefaultStorage, "GrpcStorage", (*IDS, {})),
            (DefaultUserProfile, "GrpcUserProfile", IDS),
        ],
        ids=["communication", "cost", "filesystem", "registry", "secret", "setup", "storage", "user_profile"],
    )
    def test_building_warns_and_names_the_remote_strategy(self, strategy: type, remote: str, args: tuple) -> None:
        with pytest.warns(DeprecationWarning, match=rf"^{strategy.__name__} is deprecated: .*\({remote}\)$") as caught:
            strategy(*args)

        assert len(caught) == 1

    @pytest.mark.parametrize("name", sorted(ServicesConfig.valid_strategy_names()))
    async def test_remote_mode_builds_no_deprecated_strategy(self, name: str) -> None:
        config = ServicesConfig(services_config_params={"cost": {"config": {}}}, mode=ServicesMode.REMOTE)

        with warnings.catch_warnings():
            warnings.filterwarnings("error", r"Default\w+ is deprecated", DeprecationWarning)
            strategy = config.init_strategy(name, *self.IDS)

        await strategy.close()
