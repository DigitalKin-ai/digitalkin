"""Environment-driven module configuration: services mode, client config, credentials, boot check.

Contract: ``docs/environment_variables.md`` ("What a module gets for free", "Refusing to boot
without the required variables") and the ``EnvManager`` docstrings.
"""

from pathlib import Path

import pytest
from pydantic import AliasChoices, Field, SecretStr, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

from digitalkin.grpc_servers.exceptions import ConfigurationError, SecurityError
from digitalkin.models.services.services import ServicesMode
from digitalkin.models.settings.certificate import get_certificate_settings
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.module import get_module_settings
from digitalkin.models.settings.server.server import get_server_settings
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.services_config import ServicesConfig
from digitalkin.utils.env_manager import EnvManager
from digitalkin.utils.env_template import EnvTemplate

pytestmark = [pytest.mark.comp_utils]


class ModuleEnvManager(EnvManager):
    """A module's own manager, as ``docs/environment_variables.md`` tells authors to write one."""


class Volume:
    """A certificate directory holding only the named files."""

    @staticmethod
    def make(directory: Path, *names: str) -> Path:
        """Create ``directory`` with one file per name.

        Args:
            directory: Directory to create.
            names: File names to write.

        Returns:
            The directory.
        """
        directory.mkdir(parents=True, exist_ok=True)
        for name in names:
            (directory / name).write_text(name)
        return directory


@pytest.fixture
def client_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    """Start from an environment that names no client, certificate or mode variable.

    Returns:
        The monkeypatch to set variables with.
    """
    import os

    for name in list(os.environ):
        if name.startswith(("CLIENT_", "SERVER_", "CERTIFICATE_")) or name == "SERVICE_MODE":
            monkeypatch.delenv(name)
    monkeypatch.setattr("sys.argv", ["module"])
    get_client_settings.cache_clear()
    get_server_settings.cache_clear()
    get_certificate_settings.cache_clear()
    get_module_settings.cache_clear()
    EnvManager.reset()
    return monkeypatch


@pytest.mark.unit
@pytest.mark.usefixtures("client_env")
class TestServicesMode:
    """The launch flag wins over ``SERVICE_MODE``; an unknown flag value falls through to it."""

    @pytest.mark.parametrize(
        ("argv", "env", "expected"),
        [
            pytest.param(["module"], None, ServicesMode.REMOTE, id="nothing-set-defaults-to-remote"),
            pytest.param(["module"], "local", ServicesMode.LOCAL, id="env-only"),
            pytest.param(["module", "-d", "LOCAL"], "remote", ServicesMode.LOCAL, id="flag-local-beats-env-remote"),
            pytest.param(["module", "-d", "REMOTE"], "local", ServicesMode.REMOTE, id="flag-remote-beats-env-local"),
            pytest.param(["module", "-d", "local"], None, ServicesMode.LOCAL, id="flag-is-case-insensitive"),
            pytest.param(["module", "--dev-mode", "Local"], "remote", ServicesMode.LOCAL, id="long-flag"),
            pytest.param(["module", "--dev-mode=LOCAL"], "remote", ServicesMode.LOCAL, id="long-flag-equals"),
            pytest.param(
                ["module", "--port", "50055", "-v", "-d", "LOCAL", "extra"],
                "remote",
                ServicesMode.LOCAL,
                id="flag-among-arguments-of-other-parsers",
            ),
            pytest.param(["module", "-d", "bogus"], "local", ServicesMode.LOCAL, id="unknown-flag-falls-to-env"),
            pytest.param(["module", "-d", "bogus"], None, ServicesMode.REMOTE, id="unknown-flag-falls-to-default"),
        ],
    )
    def test_resolution_order(
        self, monkeypatch: pytest.MonkeyPatch, argv: list[str], env: str | None, expected: ServicesMode
    ) -> None:
        monkeypatch.setattr("sys.argv", argv)
        if env is not None:
            monkeypatch.setenv("SERVICE_MODE", env)
        get_module_settings.cache_clear()

        assert EnvManager.services_mode() is expected
        assert ModuleEnvManager.services_mode() is expected


@pytest.mark.unit
class TestClientConfig:
    """One ``ClientConfig`` per process, built from ``CLIENT_*``."""

    def test_reads_the_client_channel_variables(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        client_env.setenv("CLIENT_CHANNEL_HOST", "services-provider")
        client_env.setenv("CLIENT_CHANNEL_PORT", "50151")
        # A populated volume must be ignored in insecure mode.
        client_env.setenv(
            "CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME",
            str(Volume.make(tmp_path, "ca.crt", "client.key", "client.crt")),
        )

        config = EnvManager.client_config()

        assert (config.host, config.port, config.address) == ("services-provider", 50151, "services-provider:50151")
        assert config.security == SecurityMode.INSECURE
        assert config.credentials is None

    def test_is_built_once_and_survives_an_environment_change_until_reset(self, client_env: pytest.MonkeyPatch) -> None:
        client_env.setenv("CLIENT_CHANNEL_HOST", "first-host")
        first = EnvManager.client_config()

        client_env.setenv("CLIENT_CHANNEL_HOST", "second-host")
        get_client_settings.cache_clear()

        assert EnvManager.client_config() is first
        assert EnvManager.client_config().host == "first-host"

        EnvManager.reset()
        rebuilt = EnvManager.client_config()

        assert rebuilt is not first
        assert rebuilt.host == "second-host"
        assert EnvManager.client_config() is rebuilt

    def test_a_module_subclass_shares_the_process_wide_config(self, client_env: pytest.MonkeyPatch) -> None:
        """Built through the subclass first: a ``cls``-bound cache would give the base its own copy."""
        client_env.setenv("CLIENT_CHANNEL_HOST", "shared-host")

        from_subclass = ModuleEnvManager.client_config()

        assert EnvManager.client_config() is from_subclass
        ModuleEnvManager.reset()
        assert EnvManager.client_config() is not from_subclass


@pytest.mark.security
class TestClientCredentials:
    """Secure mode: explicit paths, else the services-provider volume; a missing file fails closed."""

    def test_without_mtls_only_the_root_ca_is_used_even_when_a_client_pair_exists(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        volume = Volume.make(tmp_path / "sp", "ca.crt", "client.key", "client.crt")
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))
        # The server volume holds another CA: the client must not read it.
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(Volume.make(tmp_path / "own", "ca.crt")))

        config = EnvManager.client_config()

        assert config.security == SecurityMode.SECURE
        assert config.credentials is not None
        assert config.credentials.root_cert_path == volume / "ca.crt"
        assert (config.credentials.client_key_path, config.credentials.client_cert_path) == (None, None)

    def test_mtls_presents_the_client_pair(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        volume = Volume.make(tmp_path, "ca.crt", "client.crt", "client.key", "server.key", "server.crt")
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CLIENT_CHANNEL_MTLS", "true")
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))

        credentials = EnvManager.client_config().credentials

        assert credentials is not None
        assert credentials.root_cert_path == volume / "ca.crt"
        assert credentials.client_key_path == volume / "client.key"
        assert credentials.client_cert_path == volume / "client.crt"

    @pytest.mark.parametrize(
        ("present", "mtls", "message"),
        [
            pytest.param((), "false", "Missing ca.crt", id="empty-volume"),
            pytest.param(("client.key", "client.crt"), "false", "Missing ca.crt", id="pair-without-ca"),
            pytest.param(("client.key", "client.crt"), "true", "Missing ca.crt", id="mtls-pair-without-ca"),
            pytest.param(("ca.crt", "client.key"), "true", "Missing client.key or client.crt", id="mtls-no-cert"),
            pytest.param(("ca.crt", "client.crt"), "true", "Missing client.key or client.crt", id="mtls-no-key"),
            pytest.param(("ca.crt",), "true", "Missing client.key or client.crt", id="mtls-ca-only"),
        ],
    )
    def test_a_missing_file_fails_closed_and_caches_nothing(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, present: tuple[str, ...], mtls: str, message: str
    ) -> None:
        volume = Volume.make(tmp_path, *present)
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CLIENT_CHANNEL_MTLS", mtls)
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))

        with pytest.raises(SecurityError, match=message):
            EnvManager.client_config()
        assert EnvManager._client_config is None

        # Once the files are there the next call succeeds: the failure left no half-built config behind.
        Volume.make(tmp_path, "ca.crt", "client.key", "client.crt")
        credentials = EnvManager.client_config().credentials
        assert credentials is not None
        assert credentials.root_cert_path == volume / "ca.crt"

    def test_explicit_paths_win_over_a_populated_volume(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        explicit = Volume.make(tmp_path / "explicit", "root.pem", "me.key", "me.pem")
        volume = Volume.make(tmp_path / "volume", "ca.crt", "client.key", "client.crt")
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CLIENT_CHANNEL_MTLS", "true")
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__ROOT_CERT_PATH", str(explicit / "root.pem"))
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__KEY_PATH", str(explicit / "me.key"))
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__CERT_PATH", str(explicit / "me.pem"))
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))

        credentials = EnvManager.client_config().credentials

        assert credentials is not None
        assert credentials.root_cert_path == explicit / "root.pem"
        assert credentials.client_key_path == explicit / "me.key"
        assert credentials.client_cert_path == explicit / "me.pem"

    def test_explicit_path_to_a_missing_file_is_refused(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__ROOT_CERT_PATH", str(tmp_path / "absent.pem"))
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(Volume.make(tmp_path / "v", "ca.crt")))

        with pytest.raises(SecurityError, match="File not found"):
            EnvManager.client_config()
        assert EnvManager._client_config is None

    @pytest.mark.parametrize("mtls", ["false", "true"])
    def test_explicit_pair_without_a_root_never_yields_a_config_without_a_ca(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, mtls: str
    ) -> None:
        """Key and certificate name no root of trust: the CA still has to come from the volume, or nothing starts."""
        explicit = Volume.make(tmp_path / "explicit", "me.key", "me.pem")
        volume = Volume.make(tmp_path / "volume", "client.key", "client.crt")
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CLIENT_CHANNEL_MTLS", mtls)
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__KEY_PATH", str(explicit / "me.key"))
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__CERT_PATH", str(explicit / "me.pem"))
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))

        with pytest.raises(SecurityError, match=r"Missing ca\.crt"):
            EnvManager.client_config()
        assert EnvManager._client_config is None

        (volume / "ca.crt").write_text("ca")
        credentials = EnvManager.client_config().credentials
        assert credentials is not None
        assert credentials.root_cert_path == volume / "ca.crt"

    @pytest.mark.xfail(
        strict=True,
        reason="BUG: CLIENT_CHANNEL_CREDENTIALS__KEY_PATH / __CERT_PATH are ignored unless __ROOT_CERT_PATH is set "
        "too: under mTLS the module presents the volume's client pair (or refuses to start when the volume has none), "
        "although docs/environment_variables.md says credentials come from the explicit paths when set",
    )
    def test_explicit_pair_is_presented_even_without_an_explicit_root(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        explicit = Volume.make(tmp_path / "explicit", "me.key", "me.pem")
        # The volume holds another identity: presenting it would authenticate the module as someone else.
        volume = Volume.make(tmp_path / "volume", "ca.crt", "client.key", "client.crt")
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CLIENT_CHANNEL_MTLS", "true")
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__KEY_PATH", str(explicit / "me.key"))
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__CERT_PATH", str(explicit / "me.pem"))
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))

        credentials = EnvManager.client_config().credentials

        assert credentials is not None
        assert (credentials.client_key_path, credentials.client_cert_path) == (explicit / "me.key", explicit / "me.pem")
        assert credentials.root_cert_path == volume / "ca.crt"

    @pytest.mark.xfail(
        strict=True,
        reason="BUG: once CLIENT_CHANNEL_CREDENTIALS__ROOT_CERT_PATH is set the volume is never consulted, so "
        "CLIENT_CHANNEL_MTLS=true yields a config with no client key and certificate: the module dials without the "
        "identity mutual TLS needs and nothing is raised at startup",
    )
    def test_mtls_with_only_an_explicit_root_still_presents_the_volume_pair(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        explicit = Volume.make(tmp_path / "explicit", "root.pem")
        volume = Volume.make(tmp_path / "volume", "client.key", "client.crt", "ca.crt")
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CLIENT_CHANNEL_MTLS", "true")
        client_env.setenv("CLIENT_CHANNEL_CREDENTIALS__ROOT_CERT_PATH", str(explicit / "root.pem"))
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))

        credentials = EnvManager.client_config().credentials

        assert credentials is not None
        assert credentials.root_cert_path == explicit / "root.pem"
        assert (credentials.client_key_path, credentials.client_cert_path) == (
            volume / "client.key",
            volume / "client.crt",
        )


@pytest.mark.contract
class TestServicesConfigInjection:
    """Remote strategies receive the environment's client config unless one was registered.

    Async because building a remote strategy opens a ``grpc.aio`` channel, which
    needs a running event loop.
    """

    async def test_remote_strategy_dials_the_environment_address(self, client_env: pytest.MonkeyPatch) -> None:
        client_env.setenv("CLIENT_CHANNEL_HOST", "services-provider")
        client_env.setenv("CLIENT_CHANNEL_PORT", "50177")

        config = ServicesConfig(mode=ServicesMode.REMOTE)
        user_profile = config.init_strategy("user_profile", "mission", "setup", "version")

        try:
            assert user_profile._channel_cache_key is not None
            assert "services-provider:50177" in user_profile._channel_cache_key
        finally:
            await user_profile.close()

    async def test_registered_client_config_wins_for_that_service_only(self, client_env: pytest.MonkeyPatch) -> None:
        client_env.setenv("CLIENT_CHANNEL_HOST", "services-provider")
        client_env.setenv("CLIENT_CHANNEL_PORT", "50177")
        explicit = EnvManager.client_config().model_copy(update={"host": "explicit-host", "port": 50999})

        config = ServicesConfig(
            services_config_params={"user_profile": {"client_config": explicit}},
            mode=ServicesMode.REMOTE,
        )
        user_profile = config.init_strategy("user_profile", "mission", "setup", "version")
        filesystem = config.init_strategy("filesystem", "mission", "setup", "version")

        try:
            assert user_profile._channel_cache_key is not None
            assert "explicit-host:50999" in user_profile._channel_cache_key
            assert "services-provider" not in user_profile._channel_cache_key
            assert filesystem._channel_cache_key is not None
            assert "services-provider:50177" in filesystem._channel_cache_key
        finally:
            await user_profile.close()
            await filesystem.close()

    def test_local_strategy_never_builds_the_client_config(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """Secure mode over an empty volume: building the config would raise, so local mode must not ask."""
        client_env.setenv("CLIENT_CHANNEL_SECURITY", "secure")
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(tmp_path))

        config = ServicesConfig(mode=ServicesMode.LOCAL)
        identity = config.init_strategy("identity", "mission", "setup", "version")

        assert type(identity).__name__ == "DefaultIdentity"
        assert EnvManager._client_config is None


@pytest.mark.security
class TestServerCredentials:
    """Explicit pair, else ``CERTIFICATE_CERT_VOLUME``; the root CA only for mTLS."""

    def test_explicit_pair_wins_over_a_populated_volume(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        explicit = Volume.make(tmp_path / "explicit", "me.key", "me.pem")
        volume = Volume.make(tmp_path / "volume", "server.key", "server.crt", "ca.crt")
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        client_env.setenv("SERVER_CHANNEL_CREDENTIALS__KEY_PATH", str(explicit / "me.key"))
        client_env.setenv("SERVER_CHANNEL_CREDENTIALS__CERT_PATH", str(explicit / "me.pem"))
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path) == (explicit / "me.key", explicit / "me.pem")
        assert credentials.root_cert_path is None

    @pytest.mark.parametrize("named", ["KEY_PATH", "CERT_PATH"])
    def test_half_an_explicit_pair_is_never_mixed_with_the_volume(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, named: str
    ) -> None:
        """A key from one place and a certificate from another would not match: take the volume's pair."""
        explicit = Volume.make(tmp_path / "explicit", "lonely.pem")
        volume = Volume.make(tmp_path / "volume", "server.key", "server.crt")
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        client_env.setenv(f"SERVER_CHANNEL_CREDENTIALS__{named}", str(explicit / "lonely.pem"))
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path) == (volume / "server.key", volume / "server.crt")

    @pytest.mark.parametrize("missing", ["KEY_PATH", "CERT_PATH"])
    def test_explicit_pair_naming_a_missing_file_fails_closed_despite_a_populated_volume(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, missing: str
    ) -> None:
        """A wrong explicit path is an error, not a reason to fall back to whatever the volume holds."""
        explicit = Volume.make(tmp_path / "explicit", "present.pem")
        volume = Volume.make(tmp_path / "volume", "server.key", "server.crt", "ca.crt")
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        for name in ("KEY_PATH", "CERT_PATH"):
            target = explicit / ("absent.pem" if name == missing else "present.pem")
            client_env.setenv(f"SERVER_CHANNEL_CREDENTIALS__{name}", str(target))
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))

        with pytest.raises(SecurityError, match=r"File not found: .*absent\.pem"):
            EnvManager.server_credentials()

    @pytest.mark.parametrize(
        ("mtls", "expects_ca"),
        [
            pytest.param(None, False, id="mtls-unset"),
            pytest.param("false", False, id="mtls-false"),
            pytest.param("true", True, id="mtls-true"),
        ],
    )
    def test_volume_ca_is_returned_only_for_mtls(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, mtls: str | None, expects_ca: bool
    ) -> None:
        """Handing the CA to gRPC turns on client authentication, so it must follow the flag exactly."""
        volume = Volume.make(tmp_path / "own", "server.key", "server.crt", "ca.crt", "client.key")
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        if mtls is not None:
            client_env.setenv("SERVER_CHANNEL_MTLS", mtls)
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))
        # The client volume holds other files: the server must not read it.
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(Volume.make(tmp_path / "sp", "ca.crt")))

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path) == (volume / "server.key", volume / "server.crt")
        assert credentials.root_cert_path == (volume / "ca.crt" if expects_ca else None)

    @pytest.mark.parametrize(
        "present",
        [
            pytest.param((), id="empty"),
            pytest.param(("server.key", "ca.crt"), id="no-certificate"),
            pytest.param(("server.crt", "ca.crt"), id="no-key"),
            pytest.param(("client.key", "client.crt", "ca.crt"), id="client-pair-only"),
        ],
    )
    def test_volume_without_the_server_pair_fails_closed(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, present: tuple[str, ...]
    ) -> None:
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(Volume.make(tmp_path, *present)))

        with pytest.raises(SecurityError, match="Server key or certificate not found"):
            EnvManager.server_credentials()

    def test_is_resolved_on_demand_not_cached(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        first = Volume.make(tmp_path / "first", "server.key", "server.crt")
        second = Volume.make(tmp_path / "second", "server.key", "server.crt")
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(first))
        assert EnvManager.server_credentials().key_path == first / "server.key"

        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(second))
        get_certificate_settings.cache_clear()

        assert EnvManager.server_credentials().key_path == second / "server.key"

    def test_mtls_without_a_ca_fails_closed(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        client_env.setenv("SERVER_CHANNEL_MTLS", "true")
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(Volume.make(tmp_path, "server.key", "server.crt")))

        with pytest.raises(SecurityError):
            EnvManager.server_credentials()

    def test_mtls_with_an_explicit_pair_still_authenticates_clients(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        explicit = Volume.make(tmp_path / "explicit", "me.key", "me.pem")
        volume = Volume.make(tmp_path / "volume", "ca.crt")
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        client_env.setenv("SERVER_CHANNEL_MTLS", "true")
        client_env.setenv("SERVER_CHANNEL_CREDENTIALS__KEY_PATH", str(explicit / "me.key"))
        client_env.setenv("SERVER_CHANNEL_CREDENTIALS__CERT_PATH", str(explicit / "me.pem"))
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path) == (explicit / "me.key", explicit / "me.pem")
        assert credentials.root_cert_path == volume / "ca.crt"

    def test_explicit_root_ca_is_withheld_without_mtls(self, client_env: pytest.MonkeyPatch, tmp_path: Path) -> None:
        explicit = Volume.make(tmp_path, "me.key", "me.pem", "root.pem")
        client_env.setenv("SERVER_CHANNEL_SECURITY", "secure")
        client_env.setenv("SERVER_CHANNEL_CREDENTIALS__KEY_PATH", str(explicit / "me.key"))
        client_env.setenv("SERVER_CHANNEL_CREDENTIALS__CERT_PATH", str(explicit / "me.pem"))
        client_env.setenv("SERVER_CHANNEL_CREDENTIALS__ROOT_CERT_PATH", str(explicit / "root.pem"))

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path) == (explicit / "me.key", explicit / "me.pem")
        assert credentials.root_cert_path is None


@pytest.mark.security
@pytest.mark.validation
class TestSecurityModeValue:
    """``CLIENT_CHANNEL_SECURITY`` / ``SERVER_CHANNEL_SECURITY``: which spellings turn TLS on."""

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("secure", SecurityMode.SECURE),
            ("SECURE", SecurityMode.SECURE),
            ("Secure", SecurityMode.SECURE),
            ("insecure", SecurityMode.INSECURE),
            ("INSECURE", SecurityMode.INSECURE),
        ],
    )
    def test_documented_values_are_read_whatever_their_case(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, value: str, expected: SecurityMode
    ) -> None:
        """An upper-case ``SECURE`` must not fall back to plaintext."""
        volume = Volume.make(tmp_path, "ca.crt", "server.key", "server.crt")
        client_env.setenv("CLIENT_CHANNEL_SECURITY", value)
        client_env.setenv("SERVER_CHANNEL_SECURITY", value)
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))

        config = EnvManager.client_config()

        assert config.security is expected
        assert get_server_settings().channel.security is expected
        if expected is SecurityMode.SECURE:
            assert config.credentials is not None
            assert config.credentials.root_cert_path == volume / "ca.crt"
        else:
            assert config.credentials is None

    @pytest.mark.parametrize("value", ["secured", "tls", "true", "", "secure insecure"])
    @pytest.mark.parametrize("side", ["CLIENT", "SERVER"])
    def test_unknown_value_is_refused_instead_of_read_as_insecure(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, side: str, value: str
    ) -> None:
        volume = Volume.make(tmp_path, "ca.crt", "server.key", "server.crt", "client.key", "client.crt")
        client_env.setenv(f"{side}_CHANNEL_SECURITY", value)
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))

        with pytest.raises((ValidationError, ConfigurationError, SecurityError), match=f"{value}|Unknown security"):
            (get_client_settings if side == "CLIENT" else get_server_settings)()

    @pytest.mark.parametrize("value", [" secure", "SECURE ", "\tSecure\n"])
    @pytest.mark.parametrize("side", ["CLIENT", "SERVER"])
    def test_case_and_surrounding_spaces_are_ignored(
        self, client_env: pytest.MonkeyPatch, tmp_path: Path, side: str, value: str
    ) -> None:
        volume = Volume.make(tmp_path, "ca.crt", "server.key", "server.crt", "client.key", "client.crt")
        client_env.setenv(f"{side}_CHANNEL_SECURITY", value)
        client_env.setenv("CERTIFICATE_SERVICES_PROVIDER_CERT_VOLUME", str(volume))
        client_env.setenv("CERTIFICATE_CERT_VOLUME", str(volume))

        settings = get_client_settings() if side == "CLIENT" else get_server_settings()

        assert settings.channel.security is SecurityMode.SECURE


class ProxySettings(BaseSettings):
    """Prefixed settings mixing required, optional, aliased and secret fields."""

    model_config = SettingsConfigDict(env_prefix="PROBE_PROXY_", case_sensitive=False)

    base_url: str = Field(default="https://proxy.example/", json_schema_extra={"env_required": True})
    optional_note: str = Field(default="")
    api_key: SecretStr = Field(default=SecretStr(""), json_schema_extra={"env_required": True, "env_example": "sk-x"})
    module_id: str = Field(default="", validation_alias="probe_tool_module", json_schema_extra={"env_required": True})
    region: str = Field(default="", json_schema_extra={"env_required": False})
    tenant: str | None = Field(default=None, json_schema_extra={"env_required": True})
    signing_key: SecretStr = Field(default=SecretStr(""), json_schema_extra={"env_required": True})


class StoreSettings(BaseSettings):
    """A second settings class, to check that every instance is inspected in order."""

    model_config = SettingsConfigDict(env_prefix="PROBE_STORE_")

    dsn: str = Field(default="", json_schema_extra={"env_required": True})
    pool: int = Field(default=5, json_schema_extra={"env_required": True})


class InnerSettings(BaseSettings):
    """Settings composed into ``OuterSettings``, as ``ServerSettings.channel`` is."""

    model_config = SettingsConfigDict(env_prefix="PROBE_INNER_")

    key: str = Field(default="", json_schema_extra={"env_required": True})
    size: int = 3


class OuterSettings(BaseSettings):
    """Top-level settings: one required field of its own, one inside the composed class."""

    model_config = SettingsConfigDict(env_prefix="PROBE_OUTER_")

    inner: InnerSettings = Field(default_factory=InnerSettings)
    name: str = Field(default="", json_schema_extra={"env_required": True})


@pytest.fixture
def probe_env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    """Start from an environment that names no ``PROBE_*`` variable.

    Returns:
        The monkeypatch to set variables with.
    """
    import os

    for name in list(os.environ):
        if name.upper().startswith("PROBE_"):
            monkeypatch.delenv(name)
    return monkeypatch


@pytest.mark.validation
class TestUnsetRequired:
    """The boot check: every ``env_required`` variable left empty, by its environment name."""

    def test_nothing_set_reports_every_empty_required_variable_in_declaration_order(
        self, probe_env: pytest.MonkeyPatch
    ) -> None:
        # base_url has a non-empty default, pool too: docs say such a default satisfies the check.
        assert EnvManager.unset_required(StoreSettings(), ProxySettings()) == [
            "PROBE_STORE_DSN",
            "PROBE_PROXY_API_KEY",
            "PROBE_TOOL_MODULE",
            "PROBE_PROXY_TENANT",
            "PROBE_PROXY_SIGNING_KEY",
        ]
        assert EnvManager.unset_required(ProxySettings(), StoreSettings())[-1] == "PROBE_STORE_DSN"

    def test_only_the_variables_still_empty_are_reported(self, probe_env: pytest.MonkeyPatch) -> None:
        probe_env.setenv("PROBE_PROXY_API_KEY", "sk-real")
        probe_env.setenv("PROBE_TOOL_MODULE", "modules:1")
        probe_env.setenv("PROBE_PROXY_BASE_URL", "")
        probe_env.setenv("PROBE_PROXY_OPTIONAL_NOTE", "")
        probe_env.setenv("PROBE_STORE_DSN", "redis://x")

        # A required variable explicitly emptied is reported even though its default was usable.
        assert EnvManager.unset_required(ProxySettings(), StoreSettings()) == [
            "PROBE_PROXY_BASE_URL",
            "PROBE_PROXY_TENANT",
            "PROBE_PROXY_SIGNING_KEY",
        ]

    def test_everything_set_and_no_settings_at_all_report_nothing(self, probe_env: pytest.MonkeyPatch) -> None:
        probe_env.setenv("PROBE_PROXY_API_KEY", "sk-real")
        probe_env.setenv("PROBE_TOOL_MODULE", "modules:1")
        probe_env.setenv("PROBE_PROXY_TENANT", "acme")
        probe_env.setenv("PROBE_PROXY_SIGNING_KEY", "k")
        probe_env.setenv("PROBE_STORE_DSN", "redis://x")

        assert EnvManager.unset_required(ProxySettings(), StoreSettings()) == []
        assert EnvManager.unset_required() == []
        assert ModuleEnvManager.unset_required(StoreSettings()) == []

    def test_the_secret_itself_never_appears_in_the_report(self, probe_env: pytest.MonkeyPatch) -> None:
        probe_env.setenv("PROBE_PROXY_API_KEY", "sk-very-secret")

        report = EnvManager.unset_required(ProxySettings())

        assert "PROBE_PROXY_API_KEY" not in report
        assert all("sk-very-secret" not in name for name in report)

    def test_boot_check_and_minimum_template_name_the_same_variables(self, probe_env: pytest.MonkeyPatch) -> None:
        """``docs/environment_variables.md``: "the boot check and ``.env.minimum`` cannot disagree"."""
        probe_env.setenv("PROBE_PROXY_BASE_URL", "")
        probe_env.setenv("PROBE_STORE_POOL", "5")

        for settings_class, never_empty in ((ProxySettings, set()), (StoreSettings, {"PROBE_STORE_POOL"})):
            template_names = [row[0] for row in EnvTemplate._entries(settings_class, minimum=True)]

            assert EnvManager.unset_required(settings_class()) == [n for n in template_names if n not in never_empty]

    @pytest.mark.usefixtures("client_env")
    def test_composed_settings_are_checked_like_the_minimum_template_lists_them(
        self, probe_env: pytest.MonkeyPatch
    ) -> None:
        template_names = [
            row[0]
            for settings_class in (InnerSettings, OuterSettings)
            for row in EnvTemplate._entries(settings_class, minimum=True)
        ]
        assert template_names == ["PROBE_INNER_KEY", "PROBE_OUTER_NAME"]

        assert sorted(EnvManager.unset_required(OuterSettings())) == template_names
        probe_env.setenv("PROBE_INNER_KEY", "k")
        assert EnvManager.unset_required(OuterSettings()) == ["PROBE_OUTER_NAME"]
        # The SDK's own top-level settings compose their channel the same way.
        assert EnvManager.unset_required(get_server_settings()) == ["SERVER_CHANNEL_ADVERTISE_HOST"]

    def test_zero_and_false_are_values_not_emptiness(self, probe_env: pytest.MonkeyPatch) -> None:
        class Limits(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_LIMITS_")

            retries: int | None = Field(default=None, json_schema_extra={"env_required": True})
            strict: bool | None = Field(default=None, json_schema_extra={"env_required": True})
            label: str | None = Field(default=None, json_schema_extra={"env_required": True})

        assert EnvManager.unset_required(Limits()) == [
            "PROBE_LIMITS_RETRIES",
            "PROBE_LIMITS_STRICT",
            "PROBE_LIMITS_LABEL",
        ]

        probe_env.setenv("PROBE_LIMITS_RETRIES", "0")
        probe_env.setenv("PROBE_LIMITS_STRICT", "false")

        assert EnvManager.unset_required(Limits()) == ["PROBE_LIMITS_LABEL"]

    def test_alias_choices_are_reported_by_a_real_variable_name(self, probe_env: pytest.MonkeyPatch) -> None:
        class Legacy(BaseSettings):
            token: str = Field(
                default="",
                validation_alias=AliasChoices("PROBE_NEW_TOKEN", "PROBE_OLD_TOKEN"),
                json_schema_extra={"env_required": True},
            )

        probe_env.setenv("PROBE_OLD_TOKEN", "t")
        assert EnvManager.unset_required(Legacy()) == []
        probe_env.delenv("PROBE_OLD_TOKEN")

        report = EnvManager.unset_required(Legacy())

        assert len(report) == 1
        assert report[0] in {"PROBE_NEW_TOKEN", "PROBE_OLD_TOKEN"}

    def test_field_with_alias_and_validation_alias_is_reported_under_the_variable_it_reads(
        self, probe_env: pytest.MonkeyPatch
    ) -> None:
        class Both(BaseSettings):
            token: str = Field(
                default="",
                alias="probe_dump_name",
                validation_alias="probe_env_name",
                json_schema_extra={"env_required": True},
            )

        [name] = EnvManager.unset_required(Both())
        probe_env.setenv(name, "t")

        # Following the report must satisfy the check: the name is judged by what the class reads.
        assert Both().token == "t"
        assert EnvManager.unset_required(Both()) == []

    def test_case_sensitive_class_is_reported_under_the_name_it_reads(self, probe_env: pytest.MonkeyPatch) -> None:
        class Exact(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_CS_", case_sensitive=True)

            base_url: str = Field(default="", json_schema_extra={"env_required": True})

        [name] = EnvManager.unset_required(Exact())
        probe_env.setenv(name, "http://proxy")

        assert Exact().base_url == "http://proxy"
        assert EnvManager.unset_required(Exact()) == []
