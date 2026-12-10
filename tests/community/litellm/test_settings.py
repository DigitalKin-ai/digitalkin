"""LiteLLM proxy settings: the ``LITELLM_*`` names, the secret token and the boot check."""

import pytest
from pydantic import ValidationError

from digitalkin.community.litellm import LiteLLMConfig, LiteLLMSettings, get_litellm_settings
from digitalkin.utils.env_manager import EnvManager

pytestmark = [pytest.mark.comp_community, pytest.mark.validation]

_NAMES = (
    "DIGITALKIN_LITELLM_BASE_URL",
    "DIGITALKIN_LITELLM_API_KEY",
    "LITELLM_BASE_URL",
    "LITELLM_API_KEY",
    "LITELLM_PROMPT_CACHE_TTL",
    "litellm_base_url",
    "litellm_api_key",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _NAMES:
        monkeypatch.delenv(name, raising=False)


@pytest.mark.validation
class TestLiteLLMSettings:
    @pytest.mark.parametrize(
        ("env", "read"),
        [
            ({}, ("", "", "")),
            (
                {"LITELLM_BASE_URL": "https://proxy.test/", "LITELLM_API_KEY": "sk-1"},
                ("https://proxy.test/", "sk-1", ""),
            ),
            (
                {"litellm_base_url": "https://lower.test/", "litellm_api_key": "sk-2"},
                ("https://lower.test/", "sk-2", ""),
            ),
            ({"LITELLM_PROMPT_CACHE_TTL": "1h"}, ("", "", "1h")),
            (
                {"DIGITALKIN_LITELLM_BASE_URL": "https://prefixed.test/", "DIGITALKIN_LITELLM_API_KEY": "sk-3"},
                ("", "", ""),
            ),
        ],
        ids=["nothing-set", "litellm-names", "any-case", "cache-ttl", "prefixed-names-ignored"],
    )
    def test_reads_the_litellm_names_only_and_has_no_placeholder_default(
        self, monkeypatch: pytest.MonkeyPatch, env: dict[str, str], read: tuple[str, str, str]
    ) -> None:
        """The template's ``env_example`` values never become the runtime default: no host gets the token."""
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        settings = LiteLLMSettings()

        assert (settings.base_url, settings.api_key.get_secret_value(), settings.prompt_cache_ttl) == read

    @pytest.mark.parametrize("ttl", ["2h", "5 m", "300", "1H"])
    def test_a_cache_ttl_anthropic_does_not_offer_is_refused(self, monkeypatch: pytest.MonkeyPatch, ttl: str) -> None:
        monkeypatch.setenv("LITELLM_PROMPT_CACHE_TTL", ttl)

        with pytest.raises(ValidationError, match="prompt_cache_ttl"):
            LiteLLMSettings()

    @pytest.mark.security
    def test_the_token_never_shows_in_a_dump(self) -> None:
        settings = LiteLLMSettings(api_key="sk-live-123")  # type: ignore[arg-type]

        assert "sk-live-123" not in "".join((repr(settings), str(settings), settings.model_dump_json()))
        assert settings.api_key.get_secret_value() == "sk-live-123"

    def test_the_factory_reads_the_environment_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LITELLM_BASE_URL", "https://first.test/")
        first = get_litellm_settings()
        monkeypatch.setenv("LITELLM_BASE_URL", "https://second.test/")

        assert (get_litellm_settings() is first, first.base_url) == (True, "https://first.test/")
        get_litellm_settings.cache_clear()
        assert get_litellm_settings().base_url == "https://second.test/"


@pytest.mark.validation
class TestLiteLLMConfig:
    def test_a_config_reads_the_environment_when_built_not_when_imported(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LITELLM_BASE_URL", "https://late.test/")
        monkeypatch.setenv("LITELLM_API_KEY", "late-token")

        config = LiteLLMConfig()

        assert (config.base_url, config.bearer_token, config.timeout) == ("https://late.test/", "late-token", 60)

    @pytest.mark.parametrize("timeout", [0, -5])
    def test_a_timeout_below_one_second_is_refused(self, timeout: int) -> None:
        with pytest.raises(ValidationError, match="timeout"):
            LiteLLMConfig(base_url="https://proxy.test/", bearer_token="t", timeout=timeout)  # ruff: ignore[hardcoded-password-func-arg] - a test token


@pytest.mark.validation
class TestUnsetRequired:
    """``EnvManager.unset_required`` reports the names the module refuses to boot without."""

    @pytest.mark.parametrize(
        ("env", "missing"),
        [
            ({}, ["LITELLM_BASE_URL", "LITELLM_API_KEY"]),
            ({"LITELLM_BASE_URL": "https://llm.test/"}, ["LITELLM_API_KEY"]),
            ({"LITELLM_API_KEY": "token"}, ["LITELLM_BASE_URL"]),
            ({"LITELLM_BASE_URL": "https://llm.test/", "LITELLM_API_KEY": "token"}, []),
            ({"DIGITALKIN_LITELLM_BASE_URL": "https://llm.test/", "LITELLM_API_KEY": "token"}, ["LITELLM_BASE_URL"]),
        ],
        ids=["nothing", "no-key", "no-url", "both", "prefixed-url-does-not-count"],
    )
    def test_reports_each_empty_required_name(
        self, monkeypatch: pytest.MonkeyPatch, env: dict[str, str], missing: list[str]
    ) -> None:
        """The optional cache TTL, empty here, is never reported."""
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        assert EnvManager.unset_required(LiteLLMSettings()) == missing
