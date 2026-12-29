"""Tests for the logging settings read from the environment."""

import logging

import pytest

from digitalkin.models.settings.log import LogFormat, LoggingSettings

pytestmark = [pytest.mark.comp_utils, pytest.mark.unit]


class TestLoggingSettings:
    """Fields, environment reading and name resolution of ``LoggingSettings``."""

    FIELDS = ("level", "module_level", "libs_level", "format", "file_level", "dir", "file")

    @pytest.fixture(autouse=True)
    def _clean_env(self, monkeypatch: pytest.MonkeyPatch) -> None:
        for name in self.FIELDS:
            monkeypatch.delenv(f"DIGITALKIN_LOG_{name.upper()}", raising=False)

    def test_defaults(self) -> None:
        settings = LoggingSettings()

        assert settings.level == "INFO"
        assert settings.module_level is None
        assert settings.libs_level is None
        assert settings.format == "auto"
        assert settings.file_level is None
        assert not settings.dir
        assert not settings.file
        assert settings.problems == []

    @pytest.mark.parametrize("name", FIELDS)
    def test_reads_environment(self, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
        monkeypatch.setenv(f"DIGITALKIN_LOG_{name.upper()}", "value")

        assert LoggingSettings().model_dump()[name] == "value"

    @pytest.mark.parametrize("value", ["debug", "DEBUG", "Debug"])
    def test_level_name_is_case_insensitive(self, value: str) -> None:
        settings = LoggingSettings()

        assert settings.resolve_level("level", value, logging.INFO) == logging.DEBUG
        assert settings.problems == []

    @pytest.mark.parametrize("value", ["", None])
    def test_unset_level_is_the_default_without_problem(self, value: str | None) -> None:
        settings = LoggingSettings()

        assert settings.resolve_level("module_level", value, logging.ERROR) == logging.ERROR
        assert settings.problems == []

    def test_empty_variable_is_unset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_LOG_MODULE_LEVEL", "")
        monkeypatch.setenv("DIGITALKIN_LOG_FORMAT", "")
        settings = LoggingSettings()

        assert settings.resolve_level("module_level", settings.module_level, logging.INFO) == logging.INFO
        assert settings.resolve_format() is LogFormat.AUTO
        assert settings.problems == []

    def test_unknown_level_is_the_default_with_a_problem(self) -> None:
        settings = LoggingSettings()

        assert settings.resolve_level("module_level", "VERBOSE", logging.WARNING) == logging.WARNING
        assert settings.problems == ["DIGITALKIN_LOG_MODULE_LEVEL='VERBOSE' is unknown, using WARNING"]

    @pytest.mark.parametrize("value", ["NOTSET", "notset"])
    def test_notset_is_treated_as_unknown(self, value: str) -> None:
        settings = LoggingSettings()

        assert settings.resolve_level("level", value, logging.INFO) == logging.INFO
        assert settings.problems == [f"DIGITALKIN_LOG_LEVEL='{value}' is unknown, using INFO"]

    @pytest.mark.parametrize(("value", "expected"), [("json", LogFormat.JSON), ("TEXT", LogFormat.TEXT)])
    def test_format_name_is_case_insensitive(
        self, monkeypatch: pytest.MonkeyPatch, value: str, expected: LogFormat
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_LOG_FORMAT", value)
        settings = LoggingSettings()

        assert settings.resolve_format() is expected
        assert settings.problems == []

    def test_unknown_format_is_auto_with_a_problem(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_LOG_FORMAT", "xml")
        settings = LoggingSettings()

        assert settings.resolve_format() is LogFormat.AUTO
        assert settings.problems == ["DIGITALKIN_LOG_FORMAT='xml' is unknown, using auto"]

    def test_problems_are_per_instance(self) -> None:
        LoggingSettings().resolve_level("level", "VERBOSE", logging.INFO)

        assert LoggingSettings().problems == []
