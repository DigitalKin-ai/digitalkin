"""Langfuse settings: tracing is opt-in through both keys, read from the ``LANGFUSE_*`` names only."""

import pytest

from digitalkin.community.langfuse import LangfuseSettings, get_langfuse_settings

pytestmark = [pytest.mark.comp_community, pytest.mark.validation]


@pytest.mark.validation
class TestLangfuseSettings:
    @pytest.mark.parametrize(
        ("public_key", "secret_key", "enabled"),
        [("pk-lf-1", "sk-lf-1", True), ("pk-lf-1", "", False), ("", "sk-lf-1", False), ("", "", False)],
        ids=["both", "public-only", "secret-only", "neither"],
    )
    def test_tracing_is_enabled_by_both_keys_only(
        self, monkeypatch: pytest.MonkeyPatch, public_key: str, secret_key: str, enabled: bool
    ) -> None:
        monkeypatch.setenv("LANGFUSE_PUBLIC_KEY", public_key)
        monkeypatch.setenv("LANGFUSE_SECRET_KEY", secret_key)

        assert LangfuseSettings().enabled is enabled

    @pytest.mark.parametrize(
        ("env", "read"),
        [
            ({}, ("", "", "https://cloud.langfuse.com", "development")),
            (
                {
                    "LANGFUSE_PUBLIC_KEY": "pk",
                    "LANGFUSE_SECRET_KEY": "sk",
                    "LANGFUSE_BASE_URL": "https://lf.test",
                    "LANGFUSE_ENVIRONMENT": "production",
                },
                ("pk", "sk", "https://lf.test", "production"),
            ),
            (
                {"langfuse_public_key": "pk", "langfuse_environment": "staging"},
                ("pk", "", "https://cloud.langfuse.com", "staging"),
            ),
            (
                {
                    "DIGITALKIN_LANGFUSE_PUBLIC_KEY": "pk",
                    "DIGITALKIN_LANGFUSE_SECRET_KEY": "sk",
                    "DIGITALKIN_LANGFUSE_ENVIRONMENT": "production",
                },
                ("", "", "https://cloud.langfuse.com", "development"),
            ),
        ],
        ids=["defaults", "langfuse-names", "any-case", "prefixed-names-ignored"],
    )
    def test_reads_the_langfuse_names_only(
        self, monkeypatch: pytest.MonkeyPatch, env: dict[str, str], read: tuple[str, str, str, str]
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        settings = LangfuseSettings()

        assert (
            settings.public_key,
            settings.secret_key.get_secret_value(),
            settings.base_url,
            settings.environment,
        ) == read

    @pytest.mark.security
    def test_the_secret_key_never_shows_in_a_dump(self) -> None:
        settings = LangfuseSettings(public_key="pk-lf-1", secret_key="sk-lf-secret")  # type: ignore[arg-type]  # ruff: ignore[hardcoded-password-func-arg] - a test key

        assert "sk-lf-secret" not in "".join((repr(settings), str(settings), settings.model_dump_json()))

    def test_the_factory_reads_the_environment_once(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LANGFUSE_ENVIRONMENT", "production")
        first = get_langfuse_settings()
        monkeypatch.setenv("LANGFUSE_ENVIRONMENT", "staging")

        assert (get_langfuse_settings() is first, first.environment) == (True, "production")
