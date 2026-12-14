"""The ``.env`` template generator: value rendering, row building, class discovery, CLI.

Contract: ``docs/environment_variables.md`` ("Field markers", "Generating the templates") and the
``EnvTemplate`` docstrings. Nothing in the SDK reads a ``.env`` file: the deployment loads it into the
process environment and pydantic-settings reads the variables. So quoting is judged by readers the
SDK does not own — python-dotenv with its defaults (``load_dotenv``, interpolation on) and a POSIX
shell — and the values are then fed to the settings classes, not compared with what the generator wrote.
"""

import importlib
import inspect
import io
import re
import runpy
import subprocess  # ruff: ignore[suspicious-subprocess-import]
import sys
import textwrap
import warnings
from collections.abc import Callable, Iterator
from enum import Enum
from pathlib import Path
from typing import Any, ClassVar

import pytest
from dotenv import dotenv_values
from hypothesis import assume, given
from hypothesis import strategies as st
from pydantic import AliasChoices, BaseModel, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from digitalkin.utils.env_template import EnvTemplate

pytestmark = [pytest.mark.comp_utils]


class Level(Enum):
    """Enum whose value differs from its name."""

    HIGH = "high-level"


class Tls(BaseModel):
    """Nested model expanded into ``PREFIX__SUBFIELD`` rows."""

    key_path: Path | None = Field(default=None, description="Private key.")
    cert_path: Path | None = None


class Composed(BaseSettings):
    """Settings composed into another class: rendered under its own name only."""

    model_config = SettingsConfigDict(env_prefix="PROBE_COMPOSED_")

    depth: int = 1


class Probe(BaseSettings):
    """One field per row-building decision."""

    model_config = SettingsConfigDict(env_prefix="probe_", env_nested_delimiter="__")

    host: str = Field(default="localhost", description="Where to dial.")
    token: SecretStr = Field(
        default=SecretStr(""),
        description="Bearer token.",
        json_schema_extra={"env_required": True, "env_example": "sk-xxxx"},
    )
    tenant: str = Field(default="", json_schema_extra={"env_required": True})
    workers: int = Field(default=8, description="Machine-dependent.", json_schema_extra={"env_example": ""})
    label: str | None = None
    title: str = Field(default="Untitled mission", json_schema_extra={"env_example": "My title"})
    mode: str = Field(default="remote", validation_alias="probe_service_mode")
    legacy: bool = Field(default=True, alias="probe_legacy_flag")
    tls: Tls | None = Field(default=None, description="Ignored: sub-fields carry their own.")
    composed: Composed = Field(default_factory=Composed)


class Unprefixed(BaseSettings):
    """No static prefix: only aliased fields have a name the template can print."""

    limit: int = 5
    named: int = Field(default=7, validation_alias="PROBE_NAMED_LIMIT")


@pytest.fixture
def settings_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[str, dict[str, str]], str]]:
    """Write importable throwaway packages under ``tmp_path``.

    Yields:
        A function taking a package name and ``{relative path: source}``, returning the package name.
    """
    created: list[str] = []
    monkeypatch.syspath_prepend(str(tmp_path))

    def build(name: str, files: dict[str, str]) -> str:
        created.append(name)
        for relative, source in files.items():
            target = tmp_path / name / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(textwrap.dedent(source), encoding="utf-8")
        return name

    yield build
    for module in [m for m in sys.modules if any(m == name or m.startswith(f"{name}.") for name in created)]:
        del sys.modules[module]


@pytest.mark.unit
class TestRenderValue:
    """A default becomes the text after the ``=``."""

    @pytest.mark.parametrize(
        ("value", "rendered"),
        [
            (None, ""),
            ("", ""),
            (True, "true"),
            (False, "false"),
            (0, "0"),
            (50051, "50051"),
            (0.5, "0.5"),
            (Level.HIGH, "high-level"),
            (SecretStr("redis://user:pw@host:6379/0"), "redis://user:pw@host:6379/0"),
            (SecretStr(""), ""),
            (SecretStr("two words"), "'two words'"),
            (Path("/certificates"), "/certificates"),
            (Path("/my certs/ca.crt"), "'/my certs/ca.crt'"),
            ("plain", "plain"),
            ("[::]", "[::]"),
            ("a\\b", "a\\b"),
            ("Untitled mission", "'Untitled mission'"),
            ("tab\there", "'tab\there'"),
            ("a#b", "'a#b'"),
            ("$HOME", "'$HOME'"),
            ('say "hi"', "'say \"hi\"'"),
            ("it's", '"it\'s"'),
            ('it\'s "a\\b"', '"it\'s \\"a\\\\b\\""'),
        ],
    )
    def test_table(self, value: Any, rendered: str) -> None:
        assert EnvTemplate._render_value(value) == rendered


@pytest.mark.property
class TestQuotingRoundTrip:
    r"""Docstring promise "quoted so env files read it whole and literally", checked with real readers.

    Two shapes have no quoting that every reader takes literally, and are left out on purpose:
    ``${NAME}`` (python-dotenv interpolates it even inside single quotes and has no escape for it)
    and a double-quoted value holding a ``$`` or backtick (a shell needs ``\$`` inside the double
    quotes, python-dotenv keeps that backslash). ``_render_value`` sides with python-dotenv, and
    ``_entries`` writes the second shape commented (``TestNoLiteralQuoting``).
    """

    @staticmethod
    def read_with_dotenv(rendered: str) -> dict[str, str | None]:
        """Parse a three-line env file whose middle value is ``rendered``, as ``load_dotenv`` would.

        Args:
            rendered: The text after ``VALUE=``.

        Returns:
            Everything python-dotenv read, neighbours included.
        """
        return dict(dotenv_values(stream=io.StringIO(f"BEFORE=1\nVALUE={rendered}\nAFTER=2\n")))

    @given(st.text(alphabet=st.characters(exclude_categories=("Cs",)), max_size=12))
    def test_python_dotenv_reads_back_any_text(self, text: str) -> None:
        assume(re.search(r"\$\{[^}]*\}", text) is None)

        assert self.read_with_dotenv(EnvTemplate._render_value(text)) == {"BEFORE": "1", "VALUE": text, "AFTER": "2"}

    @pytest.mark.parametrize(
        "text",
        [
            "sk-xxxx",
            "Untitled mission",
            "a#b # not a comment",
            "pa$$word",
            'say "hi"',
            "it's",
            'it\'s "quoted" \\ and # $x',
            "it's $HOME",
            "it's `echo run`",
            "$HOME alone",
            "line one\nline two",
            "it's\non two lines",
            "trailing\\",
            "C:\\dir\\file",
            "  padded  ",
        ],
    )
    def test_python_dotenv_reads_back_the_values_a_settings_default_may_hold(self, text: str) -> None:
        assert self.read_with_dotenv(EnvTemplate._render_value(text)) == {"BEFORE": "1", "VALUE": text, "AFTER": "2"}

    @pytest.mark.parametrize("text", ["C:\\Program Files\\", "\\\\server\\my share"])
    def test_single_quoted_backslashes_survive_python_dotenv(self, text: str) -> None:
        assert self.read_with_dotenv(EnvTemplate._render_value(text)) == {"BEFORE": "1", "VALUE": text, "AFTER": "2"}

    @pytest.mark.parametrize(
        "text",
        [
            "Untitled mission",
            "a#b",
            "$HOME and ${HOME}",
            'say "hi" to $HOME',
            "it's",
            "it's a # b",
            "`id`  x",
            "C:\\dir\\my file",
            "  padded  ",
        ],
    )
    def test_posix_shell_reads_back_values_that_do_not_mix_a_single_quote_with_an_expansion(
        self, text: str, tmp_path: Path
    ) -> None:
        """``$`` and backticks are literal inside the single quotes the generator picks when it can."""
        assert self.read_with_shell(EnvTemplate._render_value(text), tmp_path) == text

    @staticmethod
    def read_with_shell(rendered: str, directory: Path) -> str:
        """Source an env file holding ``VALUE=<rendered>`` in ``sh`` and print the variable.

        Args:
            rendered: The text after ``VALUE=``.
            directory: Where to write the file.

        Returns:
            The value the shell assigned.
        """
        env_file = directory / "probe.env"
        env_file.write_text(f"VALUE={rendered}\n", encoding="utf-8")
        completed = subprocess.run(  # ruff: ignore[subprocess-without-shell-equals-true]
            ["/bin/sh", "-c", '. "$1"; printf %s "$VALUE"', "sh", str(env_file)],
            capture_output=True,
            text=True,
            check=True,
            env={"HOME": "/expanded-home", "PATH": "/usr/bin:/bin"},
        )
        return completed.stdout


@pytest.mark.security
class TestNoLiteralQuoting:
    """A default no quoting keeps literal under both sh and python-dotenv is written commented, never live."""

    @pytest.mark.parametrize(
        "text",
        [
            "it's $HOME",
            "it's `touch {marker}`",
            "it's $(touch {marker})",
            "C:\\\\server $HOME",
            "trailing $HOME\\",
        ],
        ids=["quote-dollar", "quote-backtick", "quote-subshell", "backslash-pair-dollar", "trailing-backslash-dollar"],
    )
    def test_the_row_is_commented_with_a_note_and_no_reader_runs_or_sets_it(
        self, settings_package: Callable[[str, dict[str, str]], str], tmp_path: Path, text: str
    ) -> None:
        marker = tmp_path / "ran"
        default = text.format(marker=marker)
        package = settings_package(
            "probe_env_literal",
            {
                "__init__.py": f"""
                    from pydantic import Field
                    from pydantic_settings import BaseSettings, SettingsConfigDict
                    class Greeting(BaseSettings):
                        model_config = SettingsConfigDict(env_prefix="PROBE_LIT_")
                        text: str = Field(default={default!r}, description="Greeting.")
                        port: int = 8
                    """
            },
        )
        module = importlib.import_module(package)

        [(name, value, description, commented), _port] = EnvTemplate._entries(module.Greeting, minimum=False)
        rendered = EnvTemplate.render([package])
        env_file = tmp_path / "probe.env"
        env_file.write_text(rendered, encoding="utf-8")
        sourced = subprocess.run(  # ruff: ignore[subprocess-without-shell-equals-true]
            ["/bin/sh", "-c", '. "$1"; printf %s "${PROBE_LIT_TEXT-unset}|$PROBE_LIT_PORT"', "sh", str(env_file)],
            capture_output=True,
            text=True,
            check=True,
            env={"HOME": "/expanded-home", "PATH": "/usr/bin:/bin"},
        ).stdout

        assert (name, value, commented) == ("PROBE_LIT_TEXT", EnvTemplate._render_value(default), True)
        assert description.startswith("Greeting. Commented: no env-file quoting keeps this value literal")
        assert f"#PROBE_LIT_TEXT={value}" in rendered.splitlines()
        assert sourced == "unset|8"
        assert not marker.exists()
        assert dotenv_values(stream=io.StringIO(rendered)) == {"PROBE_LIT_PORT": "8"}

    @pytest.mark.parametrize("text", ["it's", "$HOME alone", "`id`  x", "C:\\\\server", 'say "hi" to $HOME'])
    def test_a_default_some_quoting_keeps_literal_stays_live(self, text: str) -> None:
        class Plain(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_PLAIN_")

            value: str = Field(default=text, description="Kept.")

        assert EnvTemplate._entries(Plain, minimum=False) == [
            ("PROBE_PLAIN_VALUE", EnvTemplate._render_value(text), "Kept.", False)
        ]


@pytest.mark.contract
class TestEntries:
    """One ``(name, value, description, commented)`` row per environment variable."""

    def test_full_rows(self) -> None:
        assert EnvTemplate._entries(Probe, minimum=False) == [
            ("PROBE_HOST", "localhost", "Where to dial.", False),
            # env_example replaces the empty runtime default; the default itself stays empty.
            ("PROBE_TOKEN", "sk-xxxx", "Bearer token.", False),
            # Required and empty: printed uncommented so the deployment sees it must fill it.
            ("PROBE_TENANT", "", "", False),
            # env_example "" hides a machine-computed default behind a comment.
            ("PROBE_WORKERS", "", "Machine-dependent.", True),
            ("PROBE_LABEL", "", "", True),
            ("PROBE_TITLE", "'My title'", "", False),
            # Aliases replace the prefix and are upper-cased.
            ("PROBE_SERVICE_MODE", "remote", "", False),
            ("PROBE_LEGACY_FLAG", "true", "", False),
            ("PROBE_TLS__KEY_PATH", "", "Private key.", True),
            ("PROBE_TLS__CERT_PATH", "", "", True),
        ]
        assert not Probe().token.get_secret_value()
        assert Probe().workers == 8

    def test_minimum_keeps_only_the_required_rows(self) -> None:
        assert EnvTemplate._entries(Probe, minimum=True) == [
            ("PROBE_TOKEN", "sk-xxxx", "Bearer token.", False),
            ("PROBE_TENANT", "", "", False),
        ]
        assert EnvTemplate._entries(Composed, minimum=True) == []

    def test_class_without_a_static_prefix_renders_only_its_aliased_fields(self) -> None:
        assert EnvTemplate._entries(Unprefixed, minimum=False) == [("PROBE_NAMED_LIMIT", "7", "", False)]

    def test_nested_model_is_not_expanded_without_a_delimiter(self) -> None:
        class Flat(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_FLAT_")

            tls: Tls | None = None

        assert EnvTemplate._entries(Flat, minimum=False) == [("PROBE_FLAT_TLS", "", "", True)]

    def test_nested_model_is_found_wherever_it_sits_in_the_union(self) -> None:
        class Unions(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_UNION_", env_nested_delimiter="__")

            middle: int | Tls | None = None
            last: int | str | Tls = 0
            plain: int | str | None = None

        assert EnvTemplate._entries(Unions, minimum=False) == [
            ("PROBE_UNION_MIDDLE__KEY_PATH", "", "Private key.", True),
            ("PROBE_UNION_MIDDLE__CERT_PATH", "", "", True),
            ("PROBE_UNION_LAST__KEY_PATH", "", "Private key.", True),
            ("PROBE_UNION_LAST__CERT_PATH", "", "", True),
            ("PROBE_UNION_PLAIN", "", "", True),
        ]

    def test_alias_choices_are_rendered_under_a_real_variable_name(self) -> None:
        class Legacy(BaseSettings):
            token: str = Field(default="t0", validation_alias=AliasChoices("PROBE_NEW_TOKEN", "PROBE_OLD_TOKEN"))

        rows = EnvTemplate._entries(Legacy, minimum=False)

        assert len(rows) == 1
        assert rows[0][0] in {"PROBE_NEW_TOKEN", "PROBE_OLD_TOKEN"}
        assert rows[0][1:] == ("t0", "", False)

    def test_field_with_alias_and_validation_alias_is_rendered_under_the_variable_it_reads(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class Both(BaseSettings):
            token: str = Field(default="t0", alias="probe_dump_name", validation_alias="probe_env_name")

        for stale in ("PROBE_DUMP_NAME", "PROBE_ENV_NAME"):
            monkeypatch.delenv(stale, raising=False)
        [(name, value, _, commented)] = EnvTemplate._entries(Both, minimum=False)
        monkeypatch.setenv(name, "from-template")

        assert (value, commented) == ("t0", False)
        # The line a deployment copies from the template must reach the field.
        assert Both().token == "from-template"

    def test_case_sensitive_class_is_rendered_under_the_names_it_reads(self, monkeypatch: pytest.MonkeyPatch) -> None:
        class Exact(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_CS_", case_sensitive=True)

            base_url: str = "http://default"

        [(name, value, _, _)] = EnvTemplate._entries(Exact, minimum=False)
        monkeypatch.setenv(name, "http://from-template")

        assert value == "http://default"
        assert Exact().base_url == "http://from-template"

    def test_field_without_a_default_is_commented_out(self) -> None:
        class NoDefault(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_ND_")

            port: int = Field(description="No default.")
            tags: list[str] = Field(default_factory=list)

        assert EnvTemplate._entries(NoDefault, minimum=False) == [
            ("PROBE_ND_PORT", "", "No default.", True),
            ("PROBE_ND_TAGS", "", "", True),
        ]

    def test_non_optional_nested_model_is_expanded_too(self) -> None:
        class Direct(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="PROBE_DIRECT_", env_nested_delimiter="__")

            tls: Tls = Tls()

        assert EnvTemplate._entries(Direct, minimum=False) == [
            ("PROBE_DIRECT_TLS__KEY_PATH", "", "Private key.", True),
            ("PROBE_DIRECT_TLS__CERT_PATH", "", "", True),
        ]


@pytest.mark.unit
class TestSettingsDiscovery:
    """Which classes of the scanned packages are settings declarations."""

    def test_walks_submodules_and_keeps_each_class_once_under_its_declaring_module(
        self, settings_package: Callable[[str, dict[str, str]], str]
    ) -> None:
        package = settings_package(
            "probe_env_pkg",
            {
                "__init__.py": """
                    from pydantic_settings import BaseSettings
                    from probe_env_pkg.b_mod import Beta
                    class Root(BaseSettings):
                        pass
                    """,
                "a_mod.py": """
                    from pydantic import BaseModel
                    from pydantic_settings import BaseSettings
                    from probe_env_pkg.b_mod import Beta
                    class NotSettings(BaseModel):
                        pass
                    class Alpha(BaseSettings):
                        pass
                    ALIAS = Alpha
                    """,
                "b_mod.py": """
                    from pydantic_settings import BaseSettings
                    class Beta(BaseSettings):
                        pass
                    """,
                "deep/__init__.py": "",
                "deep/c_mod.py": """
                    from pydantic_settings import BaseSettings
                    class Gamma(BaseSettings):
                        pass
                    """,
            },
        )

        found = EnvTemplate._settings_classes([package])

        assert [f"{cls.__module__}.{cls.__name__}" for cls in found] == [
            "probe_env_pkg.Root",
            "probe_env_pkg.a_mod.Alpha",
            "probe_env_pkg.b_mod.Beta",
            "probe_env_pkg.deep.c_mod.Gamma",
        ]
        assert BaseSettings not in found

    def test_plain_module_and_several_packages(self, settings_package: Callable[[str, dict[str, str]], str]) -> None:
        package = settings_package(
            "probe_env_two",
            {
                "__init__.py": "",
                "solo.py": """
                    from pydantic_settings import BaseSettings
                    from digitalkin.models.settings.module import ModuleSettings
                    from probe_env_two.other import Other
                    class Solo(BaseSettings):
                        pass
                    SDK = ModuleSettings
                    """,
                "other.py": """
                    from pydantic_settings import BaseSettings
                    class Other(BaseSettings):
                        pass
                    """,
            },
        )

        # The module imports two other settings classes: only the one it declares is its own.
        assert [cls.__name__ for cls in EnvTemplate._settings_classes([f"{package}.solo"])] == ["Solo"]
        # Given twice and overlapping: still one entry per class.
        names = [cls.__name__ for cls in EnvTemplate._settings_classes([f"{package}.solo", package, package])]
        assert names == ["Other", "Solo"]

    def test_unknown_package_is_an_error_not_an_empty_template(self) -> None:
        with pytest.raises(ModuleNotFoundError):
            EnvTemplate._settings_classes(["probe_env_does_not_exist"])

    def test_classes_of_one_module_are_in_alphabetical_order_not_declaration_order(
        self, settings_package: Callable[[str, dict[str, str]], str]
    ) -> None:
        """Frozen: the generated templates of every module follow this order, and their CI checks it."""
        package = settings_package(
            "probe_env_order",
            {
                "__init__.py": "",
                "a_mod.py": """
                    from pydantic_settings import BaseSettings
                    class Zeta(BaseSettings):
                        pass
                    class Alpha(BaseSettings):
                        pass
                    class Mid(BaseSettings):
                        pass
                    """,
                "b_mod.py": """
                    from pydantic_settings import BaseSettings
                    class Before(BaseSettings):
                        pass
                    """,
            },
        )

        assert [cls.__name__ for cls in EnvTemplate._settings_classes([package])] == ["Alpha", "Mid", "Zeta", "Before"]


@pytest.mark.contract
class TestRender:
    """The whole file, character for character."""

    SOURCE: ClassVar[dict[str, str]] = {
        "__init__.py": "",
        "base.py": """
            from pydantic import Field
            from pydantic_settings import BaseSettings, SettingsConfigDict
            class BaseChannel(BaseSettings):
                \"\"\"Base channel, never read under its own prefix.\"\"\"
                model_config = SettingsConfigDict(env_prefix="CHANNEL_")
                host: str = Field(default="[::]", description="Host address")
            """,
        "client.py": """
            from pydantic import Field, SecretStr
            from pydantic_settings import BaseSettings, SettingsConfigDict
            from probe_env_render.base import BaseChannel
            class ClientChannel(BaseChannel):
                \"\"\"Client channel.

                Longer text that must not reach the template.
                \"\"\"
                model_config = SettingsConfigDict(env_prefix="PROBE_CLIENT_")
                host: str = Field(default="localhost", description="Host the client dials", json_schema_extra={"env_required": True})
                secure: bool = False
                name: str = Field(default="My client", description="Display name")
                token: SecretStr = Field(default=SecretStr(""), json_schema_extra={"env_required": True, "env_example": "sk-xxxx"})
                proxy: str | None = Field(default=None, description="Optional proxy")
            class Undocumented(BaseSettings):
                model_config = SettingsConfigDict(env_prefix="PROBE_UNDOC_")
                size: int = 3
            class RuntimePrefixed(BaseSettings):
                \"\"\"Gets its prefix when instantiated: nothing to print.\"\"\"
                limit: int = 5
            """,
    }

    def test_full_template(self, settings_package: Callable[[str, dict[str, str]], str]) -> None:
        package = settings_package("probe_env_render", self.SOURCE)

        assert EnvTemplate.render([package]) == EnvTemplate._HEADER + textwrap.dedent("""
            # ══ ClientChannel ══════════════════════════════════════════════ #
            # Client channel.

            # Host the client dials
            PROBE_CLIENT_HOST=localhost

            PROBE_CLIENT_SECURE=false

            # Display name
            PROBE_CLIENT_NAME='My client'

            PROBE_CLIENT_TOKEN=sk-xxxx

            # Optional proxy
            #PROBE_CLIENT_PROXY=

            # ══ Undocumented ══════════════════════════════════════════════ #

            PROBE_UNDOC_SIZE=3
            """)

    def test_minimum_template(self, settings_package: Callable[[str, dict[str, str]], str]) -> None:
        package = settings_package("probe_env_render", self.SOURCE)

        assert EnvTemplate.render([package], minimum=True) == EnvTemplate._MINIMUM_HEADER + textwrap.dedent("""
            # ══ ClientChannel ══════════════════════════════════════════════ #
            # Client channel.

            # Host the client dials
            PROBE_CLIENT_HOST=localhost

            PROBE_CLIENT_TOKEN=sk-xxxx
            """)

    def test_base_class_scanned_alone_is_rendered(self, settings_package: Callable[[str, dict[str, str]], str]) -> None:
        """The base is dropped because a subclass is in the scan, not because of what it is."""
        package = settings_package("probe_env_render", self.SOURCE)

        assert EnvTemplate.render([f"{package}.base"]) == EnvTemplate._HEADER + textwrap.dedent("""
            # ══ BaseChannel ══════════════════════════════════════════════ #
            # Base channel, never read under its own prefix.

            # Host address
            CHANNEL_HOST=[::]
            """)

    def test_every_line_of_a_multi_line_description_is_a_comment(
        self, settings_package: Callable[[str, dict[str, str]], str]
    ) -> None:
        package = settings_package(
            "probe_env_multiline",
            {
                "__init__.py": """
                    from pydantic import Field
                    from pydantic_settings import BaseSettings, SettingsConfigDict
                    class Proxy(BaseSettings):
                        model_config = SettingsConfigDict(env_prefix="PROBE_ML_")
                        url: str = Field(default="http://proxy", description="Proxy URL.\\nPROBE_ML_TRACE=on logs every call.")
                        debug: bool = False
                    """
            },
        )

        rendered = EnvTemplate.render([package])

        # The second line of the description must not become a variable of the deployment.
        assert dotenv_values(stream=io.StringIO(rendered)) == {
            "PROBE_ML_URL": "http://proxy",
            "PROBE_ML_DEBUG": "false",
        }
        body = rendered.removeprefix(EnvTemplate._HEADER).splitlines()
        assert [line for line in body if line and not line.startswith("#")] == [
            "PROBE_ML_URL=http://proxy",
            "PROBE_ML_DEBUG=false",
        ]
        assert "# PROBE_ML_TRACE=on logs every call." in body

    def test_the_headers_tell_the_two_files_apart(self) -> None:
        assert EnvTemplate._HEADER != EnvTemplate._MINIMUM_HEADER
        for header in (EnvTemplate._HEADER, EnvTemplate._MINIMUM_HEADER):
            assert all(line.startswith("#") for line in header.splitlines())
            assert "task env-template" in header


@pytest.mark.contract
class TestTemplateReadBack:
    """A copied template, loaded into the environment, must give the settings class its own defaults."""

    SOURCE: ClassVar[str] = r'''
        from enum import Enum
        from pathlib import Path
        from pydantic import Field, SecretStr
        from pydantic_settings import BaseSettings, SettingsConfigDict
        class Level(Enum):
            HIGH = "high-level"
        class Tricky(BaseSettings):
            """Defaults that need quoting, next to every scalar type the SDK settings use."""
            model_config = SettingsConfigDict(env_prefix="PROBE_TRICKY_")
            title: str = "Untitled mission"
            comment: str = "a#b # not a comment"
            money: str = "pa$$word"
            quoted: str = 'say "hi"'
            apostrophe: str = "it's"
            everything: str = 'it\'s "quoted" \\ and # $x'
            padded: str = "  padded  "
            volume: Path = Path("/my certs/ca.crt")
            level: Level = Level.HIGH
            secret: SecretStr = SecretStr("two words")
            url: SecretStr = SecretStr("redis://user:p%40ss@host:6379/0")
            flag: bool = True
            off: bool = False
            ratio: float = 0.5
            zero: int = 0
            absent: str | None = None
            computed: int = Field(default=8, json_schema_extra={"env_example": ""})
        class Collections(BaseSettings):
            """Defaults pydantic-settings reads as JSON."""
            model_config = SettingsConfigDict(env_prefix="PROBE_COLL_")
            tags: list[str] = Field(default=["a", "b c"])
            limits: dict[str, int] = Field(default={"rpm": 3})
        '''

    @staticmethod
    def load(rendered: str, monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
        """Put the live assignments of a template into the process environment, as a deployment does.

        Args:
            rendered: Template text.
            monkeypatch: Used to set the variables.

        Returns:
            The variables that were set.
        """
        loaded = {
            name: value for name, value in dotenv_values(stream=io.StringIO(rendered)).items() if value is not None
        }
        for name, value in loaded.items():
            monkeypatch.setenv(name, value)
        return loaded

    def test_scalar_defaults_come_back_through_the_settings_class(
        self, settings_package: Callable[[str, dict[str, str]], str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        package = settings_package("probe_env_readback", {"__init__.py": "", "tricky.py": self.SOURCE})
        tricky = importlib.import_module(f"{package}.tricky")
        defaults = tricky.Tricky().model_dump()

        loaded = self.load(EnvTemplate.render([f"{package}.tricky"]), monkeypatch)

        # Everything with a printable default is live; the two without one stay out of the environment, and so
        # does the one no quoting keeps literal under sh (a single quote next to a $): its field default applies.
        assert sorted(loaded) == sorted([
            *(f"PROBE_TRICKY_{name.upper()}" for name in defaults if name not in {"absent", "computed", "everything"}),
            "PROBE_COLL_LIMITS",
            "PROBE_COLL_TAGS",
        ])
        assert tricky.Tricky().model_dump() == defaults
        assert tricky.Tricky().everything == 'it\'s "quoted" \\ and # $x'
        assert tricky.Tricky().secret.get_secret_value() == "two words"

    def test_collection_defaults_come_back_through_the_settings_class(
        self, settings_package: Callable[[str, dict[str, str]], str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        package = settings_package("probe_env_readback", {"__init__.py": "", "tricky.py": self.SOURCE})
        tricky = importlib.import_module(f"{package}.tricky")
        defaults = tricky.Collections().model_dump()

        loaded = self.load(EnvTemplate.render([f"{package}.tricky"]), monkeypatch)

        assert {"PROBE_COLL_TAGS", "PROBE_COLL_LIMITS"} <= set(loaded)
        assert tricky.Collections().model_dump() == defaults == {"tags": ["a", "b c"], "limits": {"rpm": 3}}

    @pytest.mark.parametrize(
        ("value", "rendered"),
        [
            (["a", "b c"], """'["a","b c"]'"""),
            (("x", 1), """'["x",1]'"""),
            ({"rpm": 3}, """'{"rpm":3}'"""),
            ({"k": ["v"]}, """'{"k":["v"]}'"""),
            ([], "[]"),
            ({}, "{}"),
            (None, ""),
        ],
    )
    def test_collection_and_model_defaults_are_json(self, value: object, rendered: str) -> None:
        assert EnvTemplate._render_value(value) == rendered

    def test_nested_model_default_is_json(self) -> None:
        class Inner(BaseModel):
            a: int = 1
            b: list[str] = ["x"]

        assert EnvTemplate._render_value(Inner()) == """'{"a":1,"b":["x"]}'"""


@pytest.mark.regression
class TestSdkTemplates:
    """The SDK's own settings package, read back as an env file."""

    PACKAGE = "digitalkin.models.settings"

    @staticmethod
    def assignments(rendered: str) -> tuple[dict[str, str], set[str]]:
        """Split a template into its live and commented-out assignments.

        Args:
            rendered: Template text.

        Returns:
            ``({NAME: value}, {commented NAME})``.
        """
        live: dict[str, str] = {}
        commented: set[str] = set()
        for line in rendered.splitlines():
            name, separator, value = line.partition("=")
            if not separator or " " in name:
                continue
            if name.startswith("#"):
                commented.add(name[1:])
            else:
                assert name not in live, f"{name} is declared twice"
                live[name] = value
        return live, commented

    def test_full_template_lines(self) -> None:
        live, commented = self.assignments(EnvTemplate.render([self.PACKAGE]))

        expected = {
            "SERVER_CHANNEL_HOST": "[::]",
            "SERVER_CHANNEL_PORT": "50055",
            "CLIENT_CHANNEL_PORT": "50051",
            "CLIENT_CHANNEL_SECURITY": "insecure",  # enum → value
            "CLIENT_CHANNEL_MTLS": "false",  # bool → lowercase
            "DIGITALKIN_REDIS_URL": "redis://localhost:6379/0",  # SecretStr → value
            "CERTIFICATE_CERT_VOLUME": "/certificates",  # Path
            "SERVICE_MODE": "remote",  # alias, not DIGITALKIN_MODULE_SERVICES_MODE
            "DIGITALKIN_MODULE_ID": "modules:xxx",  # env_example over the empty default
            "SERVER_CHANNEL_ADVERTISE_HOST": "digitalkin-module-host",
        }
        assert {name: live.get(name) for name in expected} == expected
        assert {
            "CLIENT_CHANNEL_CREDENTIALS__ROOT_CERT_PATH",
            "CLIENT_CHANNEL_CREDENTIALS__KEY_PATH",
            "SERVER_CHANNEL_CREDENTIALS__KEY_PATH",
            "SERVER_CHANNEL_CREDENTIALS__CERT_PATH",
            "SERVER_CHANNEL_ADVERTISE_PORT",
        } <= commented
        every_name = set(live) | commented
        # Composed settings, base classes and runtime-prefixed classes have no variable of their own.
        assert (
            not {
                "SERVER_CHANNEL",
                "SERVER_GRPC",
                "CHANNEL_HOST",
                "CHANNEL_PORT",
                "MAX",
                "DIGITALKIN_MODULE_SERVICES_MODE",
            }
            & every_name
        )
        assert not any("PydanticUndefined" in value for value in live.values())

    def test_minimum_template_is_exactly_the_required_variables(self) -> None:
        live, commented = self.assignments(EnvTemplate.render([self.PACKAGE], minimum=True))
        full_live, _ = self.assignments(EnvTemplate.render([self.PACKAGE]))

        assert live == {
            "CLIENT_CHANNEL_HOST": "[::]",
            "CLIENT_CHANNEL_PORT": "50051",
            "DIGITALKIN_MODULE_ID": "modules:xxx",
            "DIGITALKIN_REDIS_URL": "redis://localhost:6379/0",
            "SERVER_CHANNEL_ADVERTISE_HOST": "digitalkin-module-host",
        }
        assert commented == set()
        assert {name: full_live[name] for name in live} == live

    def test_python_dotenv_reads_the_full_template(self) -> None:
        """Every live line must survive the reader pydantic-settings uses."""
        rendered = EnvTemplate.render([self.PACKAGE])
        live, _ = self.assignments(rendered)

        parsed = dotenv_values(stream=io.StringIO(rendered))

        assert set(parsed) == set(live)
        assert parsed["DIGITALKIN_REDIS_URL"] == "redis://localhost:6379/0"
        assert parsed["CLIENT_CHANNEL_MTLS"] == "false"

    def test_full_template_loaded_into_the_environment_gives_every_settings_class_its_defaults(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The whole pipeline: settings classes -> template -> environment -> settings classes.

        Only a variable that shows an ``env_example`` placeholder may differ from its runtime default.
        """
        rendered = EnvTemplate.render([self.PACKAGE])
        live, commented = self.assignments(rendered)
        for name in (*live, *commented):
            monkeypatch.delenv(name, raising=False)
        # BulkheadServiceSettings takes its prefix as a constructor argument: nothing to instantiate bare.
        classes = [c for c in EnvTemplate._settings_classes([self.PACKAGE]) if c.__name__ != "BulkheadServiceSettings"]
        defaults = {settings_class: settings_class().model_dump() for settings_class in classes}

        for name, value in dotenv_values(stream=io.StringIO(rendered)).items():
            monkeypatch.setenv(name, str(value))

        placeholders: dict[str, str] = {}
        for settings_class in classes:
            loaded = settings_class().model_dump()
            for field_name, field in settings_class.model_fields.items():
                if inspect.isclass(field.annotation) and issubclass(field.annotation, BaseSettings):
                    continue  # Composed settings are compared under their own class.
                extra = field.json_schema_extra if isinstance(field.json_schema_extra, dict) else {}
                where = f"{settings_class.__name__}.{field_name}"
                if extra.get("env_example"):
                    placeholders[where] = loaded[field_name]
                    assert loaded[field_name] == extra["env_example"], where
                else:
                    assert loaded[field_name] == defaults[settings_class][field_name], where
        assert len(classes) > 20
        assert placeholders == {
            "ModuleSettings.id": "modules:xxx",
            "ServerChannelSettings.advertise_host": "digitalkin-module-host",
        }

    def test_committed_templates_are_up_to_date(self) -> None:
        root = Path(__file__).resolve().parents[2]

        assert (root / ".env.exemple").read_text() == EnvTemplate.render([self.PACKAGE])
        assert (root / ".env.minimum").read_text() == EnvTemplate.render([self.PACKAGE], minimum=True)


@pytest.mark.unit
class TestMain:
    """The CLI writes the file, or checks it without touching it."""

    PACKAGE = "digitalkin.models.settings"

    def test_writes_the_full_or_the_minimum_template(self, tmp_path: Path) -> None:
        full, minimum = tmp_path / "full.env", tmp_path / "minimum.env"

        assert EnvTemplate.main(["--package", self.PACKAGE, "--output", str(full)]) == 0
        assert EnvTemplate.main(["--package", self.PACKAGE, "--minimum", "--output", str(minimum)]) == 0

        assert full.read_text() == EnvTemplate.render([self.PACKAGE])
        assert minimum.read_text() == EnvTemplate.render([self.PACKAGE], minimum=True)
        assert full.read_text() != minimum.read_text()

    def test_every_package_flag_is_scanned(
        self, tmp_path: Path, settings_package: Callable[[str, dict[str, str]], str]
    ) -> None:
        package = settings_package(
            "probe_env_cli",
            TestRender.SOURCE
            | {"client.py": TestRender.SOURCE["client.py"].replace("probe_env_render", "probe_env_cli")},
        )
        target = tmp_path / "both.env"

        assert EnvTemplate.main(["--package", self.PACKAGE, "--package", package, "--output", str(target)]) == 0

        assert target.read_text() == EnvTemplate.render([self.PACKAGE, package])
        assert "\nPROBE_CLIENT_HOST=localhost\n" in target.read_text()
        assert "\nCLIENT_CHANNEL_PORT=50051\n" in target.read_text()

    def test_check_accepts_only_the_matching_flavour(self, tmp_path: Path) -> None:
        target = tmp_path / ".env.exemple"
        EnvTemplate.main(["--package", self.PACKAGE, "--output", str(target)])
        fresh = target.read_text()

        assert EnvTemplate.main(["--package", self.PACKAGE, "--output", str(target), "--check"]) == 0
        # The same file checked as the minimum template is out of date.
        assert EnvTemplate.main(["--package", self.PACKAGE, "--output", str(target), "--check", "--minimum"]) == 1
        assert target.read_text() == fresh

    def test_check_reports_a_stale_file_and_leaves_it_alone(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        target = tmp_path / ".env.exemple"
        stale = EnvTemplate.render([self.PACKAGE]) + "EXTRA=1\n"
        target.write_text(stale)

        assert EnvTemplate.main(["--package", self.PACKAGE, "--output", str(target), "--check"]) == 1

        assert target.read_text() == stale
        captured = capsys.readouterr()
        assert captured.err == f"{target} is out of date — run `task env-template`.\n"
        assert not captured.out

    @pytest.mark.parametrize(
        "damage",
        [
            pytest.param(lambda text: text.rstrip("\n"), id="final-newline-removed"),
            pytest.param(lambda text: text + "\n", id="blank-line-appended"),
            pytest.param(lambda text: "\n" + text, id="blank-line-prepended"),
            pytest.param(lambda text: text.replace("=false\n", "=false \n", 1), id="trailing-space-on-a-value"),
        ],
    )
    def test_check_compares_the_file_character_for_character(
        self, tmp_path: Path, damage: Callable[[str], str]
    ) -> None:
        """The pre-commit hook rewrites the file whenever ``--check`` would fail: near-equality must not pass."""
        target = tmp_path / ".env.exemple"
        stale = damage(EnvTemplate.render([self.PACKAGE]))
        assert stale != EnvTemplate.render([self.PACKAGE])
        target.write_text(stale)

        assert EnvTemplate.main(["--package", self.PACKAGE, "--output", str(target), "--check"]) == 1
        assert target.read_text() == stale

    @staticmethod
    def run_as_script(argv: list[str], monkeypatch: pytest.MonkeyPatch) -> object:
        """Run ``python -m digitalkin.utils.env_template`` in this process.

        Args:
            argv: Arguments after the program name.
            monkeypatch: Used to set ``sys.argv``.

        Returns:
            The exit status the process would end with.
        """
        monkeypatch.setattr(sys, "argv", ["env_template", *argv])
        with warnings.catch_warnings():
            # runpy warns that the module is already imported; that is the point here.
            warnings.simplefilter("ignore", RuntimeWarning)
            with pytest.raises(SystemExit) as caught:
                runpy.run_module("digitalkin.utils.env_template", run_name="__main__")
        return caught.value.code

    def test_module_entry_point_writes_the_file_and_exits_with_the_status_of_main(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``task env-template-check`` relies on the exit status of ``python -m digitalkin.utils.env_template``."""
        target = tmp_path / ".env.exemple"

        assert self.run_as_script(["--package", self.PACKAGE, "--output", str(target)], monkeypatch) == 0
        assert target.read_text() == EnvTemplate.render([self.PACKAGE])
        assert self.run_as_script(["--package", self.PACKAGE, "--output", str(target), "--check"], monkeypatch) == 0

        target.write_text("STALE=1\n")
        assert self.run_as_script(["--package", self.PACKAGE, "--output", str(target), "--check"], monkeypatch) == 1
        assert target.read_text() == "STALE=1\n"

    def test_check_fails_on_a_missing_file_without_creating_it(self, tmp_path: Path) -> None:
        target = tmp_path / "absent.env"

        assert EnvTemplate.main(["--package", self.PACKAGE, "--output", str(target), "--check"]) == 1
        assert not target.exists()

    def test_package_and_output_are_mandatory(self, tmp_path: Path) -> None:
        for argv in (["--output", str(tmp_path / "x.env")], ["--package", self.PACKAGE]):
            with pytest.raises(SystemExit) as caught:
                EnvTemplate.main(argv)
            assert caught.value.code == 2
        assert list(tmp_path.iterdir()) == []
