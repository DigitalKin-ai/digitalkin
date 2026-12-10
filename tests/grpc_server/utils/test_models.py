"""Server channel settings: what the ``SERVER_*`` environment resolves to before a port is opened.

Port range, the address a module announces, where the TLS files come from, and the gRPC channel
arguments. The effect of these settings on a listening server is covered in ``test_base_server.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pydantic
import pytest

from digitalkin.grpc_servers.exceptions import ConfigurationError, SecurityError
from digitalkin.models.settings.certificate import get_certificate_settings
from digitalkin.models.settings.server.grpc import GrpcServerSettings
from digitalkin.models.settings.server.server import ServerSettings, get_server_settings
from digitalkin.models.settings.utils.channel import BaseChannelSettings, ControlFlow, Credentials, SecurityMode
from digitalkin.utils.env_manager import EnvManager

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.validation]


@pytest.mark.edge_case
class TestChannelValues:
    @pytest.mark.parametrize("port", ["1", "50055", "65535"])
    def test_ports_inside_the_tcp_range_are_accepted(self, monkeypatch: pytest.MonkeyPatch, port: str) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_HOST", "module.internal")
        monkeypatch.setenv("SERVER_CHANNEL_PORT", port)

        assert ServerSettings().channel.address == f"module.internal:{port}"

    @pytest.mark.parametrize("port", ["0", "65536", "100000"])
    def test_ports_outside_the_tcp_range_are_refused_naming_the_value(
        self, monkeypatch: pytest.MonkeyPatch, port: str
    ) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_PORT", port)

        with pytest.raises(ConfigurationError, match=f"^Port must be between 1 and 65535, got {port}$"):
            ServerSettings()

    @pytest.mark.parametrize("port", ["-1", "50055.5", "http"])
    def test_values_that_are_not_a_port_number_are_refused(self, monkeypatch: pytest.MonkeyPatch, port: str) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_PORT", port)

        with pytest.raises(pydantic.ValidationError, match="port"):
            ServerSettings()

    @pytest.mark.parametrize(
        ("raw", "mode"),
        [
            ("sync", ControlFlow.SYNC),
            ("SYNC", ControlFlow.SYNC),
            ("async", ControlFlow.ASYNC),
            ("Async", ControlFlow.ASYNC),
        ],
    )
    def test_communication_mode_is_read_case_insensitively(
        self, monkeypatch: pytest.MonkeyPatch, raw: str, mode: ControlFlow
    ) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_COMMUNICATION_MODE", raw)

        assert ServerSettings().channel.communication_mode is mode

    @pytest.mark.parametrize(
        ("advertise", "announced"),
        [
            ({}, ("0.0.0.0", 50057)),  # ruff: ignore[hardcoded-bind-all-interfaces]
            ({"SERVER_CHANNEL_ADVERTISE_HOST": "module.internal"}, ("module.internal", 50057)),
            ({"SERVER_CHANNEL_ADVERTISE_PORT": "15084"}, ("0.0.0.0", 15084)),  # ruff: ignore[hardcoded-bind-all-interfaces]
            (
                {"SERVER_CHANNEL_ADVERTISE_HOST": "4.tcp.eu.ngrok.io", "SERVER_CHANNEL_ADVERTISE_PORT": "15084"},
                ("4.tcp.eu.ngrok.io", 15084),
            ),
            ({"SERVER_CHANNEL_ADVERTISE_HOST": ""}, ("0.0.0.0", 50057)),  # ruff: ignore[hardcoded-bind-all-interfaces]
        ],
        ids=["listening", "host_only", "port_only", "tunnel", "empty_host"],
    )
    def test_announced_address_falls_back_to_the_listening_one_part_by_part(
        self, monkeypatch: pytest.MonkeyPatch, advertise: dict[str, str], announced: tuple[str, int]
    ) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_HOST", "0.0.0.0")  # ruff: ignore[hardcoded-bind-all-interfaces]
        monkeypatch.setenv("SERVER_CHANNEL_PORT", "50057")
        for name, value in advertise.items():
            monkeypatch.setenv(name, value)

        channel = ServerSettings().channel

        assert channel.advertise_address == announced
        assert channel.address == "0.0.0.0:50057"


class _Volume:
    """A certificate directory holding the named files."""

    @staticmethod
    def fill(directory: Path, *names: str) -> Path:
        directory.mkdir(exist_ok=True)
        for name in names:
            (directory / name).write_text(name)
        return directory

    @staticmethod
    def use(monkeypatch: pytest.MonkeyPatch, **env: str) -> None:
        monkeypatch.setenv("SERVER_CHANNEL_SECURITY", "secure")
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        get_server_settings.cache_clear()
        get_certificate_settings.cache_clear()


@pytest.mark.security
class TestServerCredentials:
    """Explicit ``SERVER_CHANNEL_CREDENTIALS__*`` paths, else the ``CERTIFICATE_CERT_VOLUME`` directory."""

    @pytest.mark.parametrize("field", ["key_path", "cert_path", "root_cert_path"])
    def test_a_path_that_does_not_exist_is_refused_naming_the_file(self, tmp_path: Path, field: str) -> None:
        present = _Volume.fill(tmp_path, "server.key", "server.crt", "ca.crt")
        paths = {"key_path": present / "server.key", "cert_path": present / "server.crt", "root_cert_path": None}
        paths[field] = tmp_path / "absent.pem"

        with pytest.raises(SecurityError, match=f"^File not found: {tmp_path / 'absent.pem'}$"):
            Credentials(**paths)

    def test_generic_channel_in_secure_mode_requires_credentials(self) -> None:
        with pytest.raises(ConfigurationError, match=r"^Credentials must be provided when using secure mode$"):
            BaseChannelSettings(security=SecurityMode.SECURE)

    @pytest.mark.parametrize(
        ("files", "mtls", "root"),
        [
            (("server.key", "server.crt", "ca.crt"), "false", None),
            (("server.key", "server.crt", "ca.crt"), "true", "ca.crt"),
            (("server.key", "server.crt"), "false", None),
        ],
        ids=["ca_ignored_without_mtls", "ca_used_under_mtls", "tls_only"],
    )
    def test_volume_supplies_key_and_certificate_and_the_ca_only_under_mtls(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, files: tuple[str, ...], mtls: str, root: str | None
    ) -> None:
        volume = _Volume.fill(tmp_path / "volume", *files)
        _Volume.use(monkeypatch, CERTIFICATE_CERT_VOLUME=str(volume), SERVER_CHANNEL_MTLS=mtls)

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path) == (volume / "server.key", volume / "server.crt")
        assert credentials.root_cert_path == (None if root is None else volume / root)

    def test_mtls_without_the_volume_ca_fails_closed(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        """No ``ca.crt`` under ``SERVER_CHANNEL_MTLS`` must not start TLS without client authentication."""
        volume = _Volume.fill(tmp_path / "volume", "server.key", "server.crt")
        _Volume.use(monkeypatch, CERTIFICATE_CERT_VOLUME=str(volume), SERVER_CHANNEL_MTLS="true")

        with pytest.raises(SecurityError, match=f"^Missing ca.crt in {volume}: "):
            EnvManager.server_credentials()

    @pytest.mark.parametrize(
        "files", [(), ("server.key",), ("server.crt",), ("ca.crt",)], ids=["empty", "key_only", "cert_only", "ca_only"]
    )
    def test_volume_missing_the_key_or_the_certificate_fails_closed(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, files: tuple[str, ...]
    ) -> None:
        volume = _Volume.fill(tmp_path / "volume", *files)
        _Volume.use(monkeypatch, CERTIFICATE_CERT_VOLUME=str(volume))

        assert ServerSettings().channel.security is SecurityMode.SECURE
        with pytest.raises(SecurityError, match=f"^Server key or certificate not found in {volume}$"):
            EnvManager.server_credentials()

    def test_explicit_paths_win_over_the_volume(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        volume = _Volume.fill(tmp_path / "volume", "server.key", "server.crt")
        explicit = _Volume.fill(tmp_path / "explicit", "tls.key", "tls.crt")
        _Volume.use(
            monkeypatch,
            CERTIFICATE_CERT_VOLUME=str(volume),
            SERVER_CHANNEL_CREDENTIALS__KEY_PATH=str(explicit / "tls.key"),
            SERVER_CHANNEL_CREDENTIALS__CERT_PATH=str(explicit / "tls.crt"),
        )

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path, credentials.root_cert_path) == (
            explicit / "tls.key",
            explicit / "tls.crt",
            None,
        )

    def test_half_an_explicit_pair_is_not_mixed_with_the_volume(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        """An explicit key without its certificate: the pair comes whole from the volume."""
        volume = _Volume.fill(tmp_path / "volume", "server.key", "server.crt")
        explicit = _Volume.fill(tmp_path / "explicit", "tls.key")
        _Volume.use(
            monkeypatch,
            CERTIFICATE_CERT_VOLUME=str(volume),
            SERVER_CHANNEL_CREDENTIALS__KEY_PATH=str(explicit / "tls.key"),
        )

        credentials = EnvManager.server_credentials()

        assert (credentials.key_path, credentials.cert_path) == (volume / "server.key", volume / "server.crt")


@pytest.mark.regression
class TestGrpcChannelArguments:
    """grpcio drops a channel argument whose value is not an ``int``: env strings must be converted."""

    def test_arguments_read_from_the_environment_are_integers_in_grpc_order(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH", "1048576")
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_MAX_SEND_MESSAGE_LENGTH", "2097152")
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_KEEPALIVE_TIME", "30000")
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_KEEPALIVE_TIMEOUT", "5000")
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_KEEPALIVE_PERMIT_WITHOUT_CALLS", "false")
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_MAX_PINGS_WITHOUT_DATA", "2")
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_MIN_PING_INTERVAL", "7000")

        options = ServerSettings().grpc.options

        assert options == [
            ("grpc.max_receive_message_length", 1048576),
            ("grpc.max_send_message_length", 2097152),
            ("grpc.keepalive_time_ms", 30000),
            ("grpc.keepalive_timeout_ms", 5000),
            ("grpc.keepalive_permit_without_calls", False),
            ("grpc.http2.max_pings_without_data", 2),
            ("grpc.http2.min_ping_interval_without_data_ms", 7000),
        ]
        assert [type(value) for _, value in options] == [int, int, int, int, bool, int, int]

    def test_default_arguments_allow_100_mib_messages_and_unlimited_pings(self) -> None:
        options = dict(GrpcServerSettings().options)

        assert options["grpc.max_receive_message_length"] == options["grpc.max_send_message_length"] == 100 * 1024**2
        assert options["grpc.http2.max_pings_without_data"] == 0
        assert options["grpc.keepalive_permit_without_calls"] is True
        assert options["grpc.keepalive_timeout_ms"] < options["grpc.keepalive_time_ms"]

    @pytest.mark.parametrize("value", ["-1", "1.5", "big"])
    def test_a_size_that_is_not_a_non_negative_integer_is_refused(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv("SERVER_GRPC_OPTIONS_MAX_RECEIVE_MESSAGE_LENGTH", value)

        with pytest.raises(pydantic.ValidationError):
            GrpcServerSettings()
