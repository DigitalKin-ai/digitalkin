"""``services_manager`` limits: the ``DIGITALKIN_SERVICES_MANAGER_*`` settings."""

from collections.abc import Iterator

import pytest
from pydantic import ValidationError

from digitalkin.models.settings.services_manager import ServicesManagerSettings, get_services_manager_settings

pytestmark = [pytest.mark.comp_community]

_FIELDS = ("structure_max_chars", "load_page_chars", "text_overlap_chars", "writer_concurrency")


@pytest.fixture(autouse=True)
def _fresh_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Start every test without any of the variables and keep a value a test set out of the cached settings."""
    for field in _FIELDS:
        monkeypatch.delenv(f"DIGITALKIN_SERVICES_MANAGER_{field.upper()}", raising=False)
    get_services_manager_settings.cache_clear()
    yield
    get_services_manager_settings.cache_clear()


@pytest.mark.contract
class TestServicesManagerSettingsNames:
    """The documented defaults, and the one prefix each limit is read under."""

    def test_the_defaults_are_the_documented_ones(self) -> None:
        """docs/changelog/1.0.7.md: 20 000 characters for a map and for a page, 500 of overlap, 4 writers."""
        assert ServicesManagerSettings().model_dump() == {
            "structure_max_chars": 20000,
            "load_page_chars": 20000,
            "text_overlap_chars": 500,
            "writer_concurrency": 4,
        }

    def test_each_limit_reads_its_own_prefixed_variable(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Four different values: a field reading its neighbour's variable would show."""
        values = {"structure_max_chars": 301, "load_page_chars": 502, "text_overlap_chars": 73, "writer_concurrency": 2}
        for field, value in values.items():
            monkeypatch.setenv(f"DIGITALKIN_SERVICES_MANAGER_{field.upper()}", str(value))

        assert get_services_manager_settings().model_dump() == values

    def test_an_unprefixed_or_differently_prefixed_variable_is_ignored(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("LOAD_PAGE_CHARS", "7")
        monkeypatch.setenv("DIGITALKIN_LOAD_PAGE_CHARS", "8")
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE", "9")

        assert ServicesManagerSettings().load_page_chars == 20000

    def test_one_variable_set_leaves_the_other_limits_at_their_defaults(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_WRITER_CONCURRENCY", "9")

        assert ServicesManagerSettings().model_dump() == {
            "structure_max_chars": 20000,
            "load_page_chars": 20000,
            "text_overlap_chars": 500,
            "writer_concurrency": 9,
        }


@pytest.mark.validation
class TestServicesManagerSettingsBounds:
    """A value that would break the reads or the writes is refused at startup, its neighbour accepted."""

    @pytest.mark.parametrize(
        ("name", "value"),
        [
            ("STRUCTURE_MAX_CHARS", "0"),
            ("STRUCTURE_MAX_CHARS", "-1"),
            ("LOAD_PAGE_CHARS", "0"),
            ("LOAD_PAGE_CHARS", "-20000"),
            ("WRITER_CONCURRENCY", "0"),
            ("WRITER_CONCURRENCY", "-4"),
            ("TEXT_OVERLAP_CHARS", "-1"),
            ("LOAD_PAGE_CHARS", "twenty"),
            ("LOAD_PAGE_CHARS", ""),
            ("WRITER_CONCURRENCY", "2.5"),
            ("TEXT_OVERLAP_CHARS", "0.5"),
        ],
    )
    def test_refuses_a_value_that_would_break_the_reads_or_writes(
        self, monkeypatch: pytest.MonkeyPatch, name: str, value: str
    ) -> None:
        """A zero page loops forever, a zero writer limit deadlocks generate: refused at startup."""
        monkeypatch.setenv(f"DIGITALKIN_SERVICES_MANAGER_{name}", value)

        with pytest.raises(ValidationError) as refused:
            ServicesManagerSettings()

        assert [error["loc"] for error in refused.value.errors()] == [(name.lower(),)], "only that limit is refused"

    @pytest.mark.parametrize(
        ("name", "value"),
        [
            ("STRUCTURE_MAX_CHARS", 1),
            ("LOAD_PAGE_CHARS", 1),
            ("WRITER_CONCURRENCY", 1),
            ("TEXT_OVERLAP_CHARS", 0),
            ("TEXT_OVERLAP_CHARS", 1),
            ("LOAD_PAGE_CHARS", 10**9),
        ],
    )
    def test_accepts_the_smallest_value_that_still_works(
        self, monkeypatch: pytest.MonkeyPatch, name: str, value: int
    ) -> None:
        """No overlap is a valid choice; a page, a map budget and a writer limit start at one."""
        monkeypatch.setenv(f"DIGITALKIN_SERVICES_MANAGER_{name}", str(value))

        assert ServicesManagerSettings().model_dump()[name.lower()] == value


@pytest.mark.unit
class TestServicesManagerSettingsCache:
    """The limits are read once per process: the toolkit reads them on every page."""

    def test_the_cached_settings_keep_the_values_read_first_until_the_cache_is_cleared(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "500")
        first = get_services_manager_settings()
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "900")

        assert get_services_manager_settings() is first
        assert get_services_manager_settings().load_page_chars == 500
        get_services_manager_settings.cache_clear()
        assert get_services_manager_settings().load_page_chars == 900

    def test_a_refused_value_is_not_cached_as_a_failure(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "0")
        with pytest.raises(ValidationError):
            get_services_manager_settings()
        monkeypatch.setenv("DIGITALKIN_SERVICES_MANAGER_LOAD_PAGE_CHARS", "300")

        assert get_services_manager_settings().load_page_chars == 300
