"""What the helpers of ``utils`` log: what was refused, dropped or failed, never what a user or a setting holds.

``pr1vate`` stands for content. Each test also reads the line that must stay, so an empty log is no pass.
"""

import asyncio
import functools
import io
import json
import logging
import os
import re
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Annotated, Any

import httpx
import pytest
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from digitalkin.logger import logger
from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.module.utility import HealthcheckPingInput
from digitalkin.models.settings.utils.channel import Credentials
from digitalkin.modules.tool_module import ToolModule
from digitalkin.utils.dynamic_schema import Dynamic, DynamicSchemaResolver
from digitalkin.utils.env_manager import EnvManager
from digitalkin.utils.env_template import EnvTemplate
from digitalkin.utils.json_structure import JsonStructure
from digitalkin.utils.llm_ready_schema import LlmReadySchema
from digitalkin.utils.package_discover import ModuleDiscoverer
from digitalkin.utils.schema_splitter import SchemaSplitter
from digitalkin.utils.setup_content_validator import SetupContentValidator
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_utils, pytest.mark.unit, pytest.mark.security]


class Rendered(io.StringIO):
    """The rendered log, ``LEVEL message`` and tracebacks."""

    @property
    def visible(self) -> list[str]:
        """The lines above debug, tracebacks left out."""
        return [line for line in self.getvalue().splitlines() if line.startswith(("INFO ", "WARNING ", "ERROR "))]


@pytest.fixture
def logged() -> Iterator[Rendered]:
    """Everything the SDK logger renders at debug, tracebacks included, but for the lines that show content on purpose.

    Yields:
        The rendered lines.
    """
    stream = Rendered()
    handler = logging.StreamHandler(stream)
    handler.addFilter(WrittenLog.hides_content)
    handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    previous = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    yield stream
    logger.removeHandler(handler)
    logger.setLevel(previous)


class TestDynamicValues:
    """A fetcher is named by its key; neither its result, its arguments nor its error is shown."""

    @staticmethod
    def _failing(text: str) -> list[str]:
        raise RuntimeError(text)

    async def test_a_result_and_its_awaitable(self, logged: Rendered) -> None:
        async def later() -> str:  # ruff: ignore[unused-async]
            return "pr1vate"

        future = asyncio.get_running_loop().create_future()
        future.set_result("pr1vate")

        values = await DynamicSchemaResolver.resolve({"enum": lambda: future, "examples": later})

        assert values == {"enum": "pr1vate", "examples": "pr1vate"}
        assert "Dynamic value enum resolved in " in logged.getvalue()
        assert logged.visible == []
        assert "pr1vate" not in logged.getvalue()

    async def test_a_failure_is_left_to_the_caller(self, logged: Rendered) -> None:
        fetchers = {"enum": functools.partial(self._failing, "pr1vate"), "examples": lambda: ["a"]}

        result = await DynamicSchemaResolver.resolve_safe(fetchers)

        assert str(result.errors["enum"]) == "pr1vate"
        assert logged.visible == []
        assert "Dynamic value enum not resolved: RuntimeError after " in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_a_setup_field_tells_it_once(self, logged: Rendered) -> None:
        class Setup(SetupModel):
            model: Annotated[str, Dynamic(enum=functools.partial(self._failing, "pr1vate"))] = "a"

        await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert logged.visible == ["WARNING Dynamic values of setup field model could not be resolved: enum (RuntimeError)"]
        assert ", in _failing\n" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_a_refused_request_shows_its_status(self, logged: Rendered) -> None:
        response = httpx.Response(401, request=httpx.Request("GET", "https://api.x/pr1vate"), text="pr1vate")

        class Setup(SetupModel):
            model: Annotated[str, Dynamic(enum=response.raise_for_status)] = "a"

        await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert logged.visible == ["WARNING Dynamic values of setup field model could not be resolved: enum (HTTPStatusError 401)"]
        assert "pr1vate" not in logged.getvalue()

    async def test_one_cause_is_told_once_per_field_without_a_traceback(self, logged: Rendered) -> None:
        """One refused key fails the three values of a model picker, in both schemas sent at registration."""
        response = httpx.Response(401, request=httpx.Request("GET", "https://api.x/pr1vate"), text="pr1vate")
        fetch = response.raise_for_status

        class Setup(SetupModel):
            model: Annotated[str, Dynamic(enum=fetch, default=fetch, **{"ui:options": fetch})] = "a"
            other: Annotated[str, Dynamic(enum=fetch, examples=lambda: ["e"])] = "a"

        class Module(ToolModule):
            setup_format = Setup

        line = "WARNING Dynamic values of setup field model could not be resolved: enum, default, ui:options (HTTPStatusError 401)"
        for _ in range(2):
            await Module.build_registry_schemas()

        fields = [text for text in logged.visible if "Dynamic values of" in text]
        assert fields == [line, "WARNING Dynamic values of setup field other could not be resolved: enum (HTTPStatusError 401)"] * 2

        # Asked again later, by a client: told again.
        await Module.get_setup_format(llm_format=True)
        assert logged.visible.count(line) == 3
        assert "pr1vate" not in "\n".join(logged.visible)

    @pytest.mark.parametrize("error", [httpx.ConnectError("pr1vate"), ConnectionRefusedError("pr1vate"), TimeoutError()])
    async def test_a_connection_error_has_no_traceback(self, logged: Rendered, error: Exception) -> None:
        def fails() -> None:
            raise error

        class Setup(SetupModel):
            model: Annotated[str, Dynamic(enum=fails, default=functools.partial(self._failing, "x"))] = "a"
            other: Annotated[str, Dynamic(enum=fails)] = "a"

        with WrittenLog(logging.INFO) as log:
            await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        first, second = (text for _level, text in log.lines)
        name = type(error).__name__
        assert first.startswith(f"WARNING Dynamic values of setup field model could not be resolved: enum, default ({name}, RuntimeError)\n")
        assert ", in _failing\n" in first
        assert second == f"WARNING Dynamic values of setup field other could not be resolved: enum ({name})"

    async def test_each_distinct_crash_of_a_field_keeps_its_traceback(self, logged: Rendered) -> None:
        def first() -> None:
            raise KeyError("pr1vate a")

        def second() -> None:
            raise KeyError("pr1vate b")

        def third() -> None:
            raise TypeError("pr1vate c")

        class Setup(SetupModel):
            model: Annotated[str, Dynamic(enum=first, default=second, examples=third, title=first)] = "a"

        with WrittenLog() as log:
            await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        [told] = [text for level, text in log.lines if level > logging.DEBUG]
        assert told.startswith(
            "WARNING Dynamic values of setup field model could not be resolved: enum, default, examples, title (KeyError, TypeError)"
        )
        assert [told.count(f", in {name}\n") for name in ("first", "second", "third")] == [1, 1, 1]
        assert "pr1vate" not in told.replace('KeyError("pr1vate', "").replace('TypeError("pr1vate', "")
        assert log.debug.count("Failure in full") == 3
        assert "pr1vate" not in logged.getvalue().replace('Error("pr1vate', "")

    async def test_each_distinct_refusal_of_a_field_is_told_whole_at_debug(self) -> None:
        def refused(path: str) -> None:
            httpx.Response(401, request=httpx.Request("GET", f"https://api.x/{path}")).raise_for_status()

        class Setup(SetupModel):
            model: Annotated[
                str, Dynamic(enum=lambda: refused("one"), default=lambda: refused("two"), title=lambda: refused("two"))
            ] = "a"

        with WrittenLog() as log:
            await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)

        assert log.visible.endswith("enum, default, title (HTTPStatusError 401)")
        assert log.debug.count("Failure in full") == 2
        assert "https://api.x/one" in log.debug
        assert "https://api.x/two" in log.debug

    async def test_another_crash_in_the_second_schema_is_told(self) -> None:
        """The same type is not the same cause."""
        left = iter(("a", "b", "b"))

        def fails() -> None:
            raise KeyError(next(left))

        class Setup(SetupModel):
            model: Annotated[str, Dynamic(enum=fails)] = "a"

        token = SetupModel.unresolved_told.set(set())
        with WrittenLog(logging.INFO) as log:
            for _ in range(3):
                await Setup.get_clean_model(config_fields=True, hidden_fields=False, force=True)
        SetupModel.unresolved_told.reset(token)

        assert len(log.lines) == 2
        assert all(", in fails\n" in text for _level, text in log.lines)

    async def test_the_values_past_the_budget_are_named(self, logged: Rendered) -> None:
        async def hangs() -> None:
            await asyncio.Event().wait()

        result = await DynamicSchemaResolver.resolve_safe({"enum": hangs, "examples": lambda: "x"}, budget=0.05)

        assert isinstance(result.errors["enum"], TimeoutError)
        assert "DEBUG Dynamic values not resolved within 0.05 s: enum\n" in logged.getvalue()
        assert logged.visible == []


class TestSettings:
    """A setting is named, its value is not shown."""

    def test_the_template_shows_no_default(
        self, logged: Rendered, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        (tmp_path / "dk_log_settings.py").write_text(
            "from pydantic_settings import BaseSettings, SettingsConfigDict\n"
            "class S(BaseSettings):\n"
            "    model_config = SettingsConfigDict(env_prefix='S_')\n"
            "    literal: str = \"pr1vate's $x\"\n"
            "    listed: list[str] = ['pr1vate']\n",
            encoding="utf-8",
        )
        monkeypatch.syspath_prepend(str(tmp_path))

        rendered = EnvTemplate.render(["dk_log_settings"])
        sys.modules.pop("dk_log_settings")

        assert rendered.count("pr1vate") == 2
        assert "Commented: no env-file quoting keeps this value literal" in rendered
        assert "pr1vate" not in logged.getvalue()

    def test_an_unset_check_shows_no_value(self, logged: Rendered) -> None:
        class Settings(BaseSettings):
            model_config = SettingsConfigDict(env_prefix="DK_LOG_CONTENT_")
            port: int = Field(default=0, json_schema_extra={"env_required": True})
            key: str = Field(default="", json_schema_extra={"env_required": True})

        assert EnvManager.unset_required(Settings()) == ["DK_LOG_CONTENT_KEY"]
        assert logged.getvalue() == ""

    def test_a_root_ca_without_mtls_is_named_by_its_variable(
        self, logged: Rendered, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class Channel:
            mtls = False
            # Not validated: the files do not exist.
            credentials = Credentials.model_construct(
                key_path="/pr1vate/k", cert_path="/pr1vate/c", root_cert_path="/pr1vate/ca"
            )

        class Server:
            channel = Channel

        monkeypatch.setattr("digitalkin.utils.env_manager.get_server_settings", lambda: Server)

        assert EnvManager.server_credentials().root_cert_path is None
        assert logged.visible == [
            "WARNING SERVER_CHANNEL_CREDENTIALS__ROOT_CERT_PATH is ignored because SERVER_CHANNEL_MTLS is off: clients "
            "are not authenticated; set SERVER_CHANNEL_MTLS=true to require client certificates"
        ]
        assert "pr1vate" not in logged.getvalue()


class TestStructure:
    """Key paths and descriptions are written by the user's agent: a line gives their size only."""

    def test_an_edited_map(self, logged: Rendered) -> None:
        stored = {"pr1vate[0]": "pr1vate one", "pr1vate[1]": "pr1vate two"}

        assert JsonStructure.forget(stored, "pr1vate[0]") == {"pr1vate[0]": "pr1vate two"}
        assert JsonStructure.canonical({"pr1vate": ["x"]}, "pr1vate.0") == "pr1vate[0]"
        assert JsonStructure.resolve({}, ["pr1vate"]) == {}
        assert len(JsonStructure.clip({"pr1vate": "pr1vate" * 100})["pr1vate"]) == 512
        with pytest.raises(ValueError, match="pr1vate"):
            JsonStructure.misplaced({"pr1vate[-1]": "x"}, {}, "pr1vate")
        with pytest.raises(ValueError, match="pr1vate"):
            JsonStructure.nested(["pr1vate[x]"])

        assert logged.getvalue().splitlines() == [
            "DEBUG Structure entry dropped with the element it described: 11 characters",
            "DEBUG Structure description cut from 700 to 512 characters",
        ]


class TestSetupContent:
    """A refused write is told once, without its key, its value nor its path."""

    @pytest.mark.parametrize(
        ("check", "value", "told", "line"),
        [
            (
                SetupContentValidator.reject_unsafe_keys,
                {"pr1vate": {"pr1vate\n": 1}},
                "content key 'pr1vate.pr1vate\\n' must not",
                "Setup content refused: a key of 8 characters holds a control or non-BMP character",
            ),
            (
                SetupContentValidator.reject_escaped_text,
                {"pr1vate": "pr1vate\\n\\n"},
                "the text at 'pr1vate' holds escape sequences",
                "Setup text refused: its line breaks or accents are written out as escape sequences (11 characters)",
            ),
            (
                SetupContentValidator.reject_non_finite_numbers,
                {"pr1vate": float("inf")},
                "content value 'pr1vate' is inf",
                "Setup content refused: it holds a NaN or infinite number",
            ),
        ],
        ids=["key", "escaped", "non-finite"],
    )
    def test_a_refusal(self, logged: Rendered, check: Callable[[Any], Any], value: Any, told: str, line: str) -> None:
        """The caller's error names the path that the log leaves out."""
        with pytest.raises(ValueError, match=re.escape(told)):
            check(value)

        assert logged.visible == [f"WARNING {line}"]
        assert "pr1vate" not in logged.getvalue()

    def test_a_check_against_a_schema(self, logged: Rendered) -> None:
        schema = {
            "type": "object",
            "properties": {
                "choice": {"enum": [1, "pr1vate"]},
                "count": {"type": "integer", "minimum": 1.0},
                "look": {"type": "string", "pattern": "^(?=pr1vate)"},
                "code": {"type": "string", "pattern": r"^\p{L}pr1vate(?=x)"},
                "either": {"anyOf": [{"const": "pr1vate"}, {"type": "null"}]},
            },
            "allOf": [{"if": {}, "then": {}, "else": {"properties": {"x": {"const": "pr1vate"}}}}],
        }

        with pytest.raises(ValueError, match="choice"):
            SetupContentValidator.validate({"choice": True, "count": 5.0, "look": "pr1vate"}, schema)

        assert logged.visible == []
        assert "Pattern of setup field code not checked before the write" in logged.getvalue()
        assert "Conditional clauses of the setup schema (root) not checked before the write: 1" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()


class TestSchemas:
    """A schema is told by the name of its definition, never by its body."""

    SCHEMA = {
        "$defs": {"Node": {"description": "pr1vate", "ui:widget": "pr1vate", "properties": {"n": {"$ref": "#/$defs/Node"}}}},
        "properties": {"root": {"$ref": "#/$defs/Node", "description": "pr1vate", "default": "pr1vate"}},
    }

    def test_an_inlined_schema(self, logged: Rendered) -> None:
        LlmReadySchema.inline_refs(self.SCHEMA)

        assert logged.getvalue() == "DEBUG Schema definition Node refers to itself: not inlined again inside itself\n"

    def test_a_split_schema(self, logged: Rendered) -> None:
        SchemaSplitter.split(self.SCHEMA)

        assert "DEBUG Schema definition Node refers to itself: its ui:* keywords are not repeated" in logged.getvalue()
        assert logged.visible == []
        assert "pr1vate" not in logged.getvalue()


class TestDiscovery:
    """A file is named by its module and the reason; what its code quotes when it fails is not shown."""

    @pytest.fixture
    def package(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
        """An importable package without a module; everything imported from it is forgotten afterwards.

        Yields:
            Its directory.
        """
        folder = tmp_path / "dk_log_pkg"
        folder.mkdir()
        (folder / "__init__.py").write_text("")
        monkeypatch.syspath_prepend(str(tmp_path))
        monkeypatch.setenv("DK_LOG_SECRET", "pr1vate")
        yield folder
        for name in [name for name in sys.modules if name.startswith("dk_log_pkg")]:
            del sys.modules[name]

    @staticmethod
    def _discover() -> dict[str, bool]:
        return ModuleDiscoverer(packages=["dk_log_pkg"]).discover_modules()

    def test_a_file_that_fails_to_import(self, logged: Rendered, package: Path) -> None:
        (package / "a_trigger.py").write_text("import os\nint(os.environ['DK_LOG_SECRET'])\n")

        assert self._discover() == {"dk_log_pkg.a_trigger": False}

        assert logged.visible == ["ERROR Trigger file dk_log_pkg.a_trigger could not be imported: ValueError"]
        assert "int(os.environ['DK_LOG_SECRET'])" in logged.getvalue()
        assert "ValueError" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    def test_a_syntax_error_keeps_its_line(self, logged: Rendered, package: Path) -> None:
        (package / "a_trigger.py").write_text("x = 1\ny = = 2\n")

        assert self._discover() == {"dk_log_pkg.a_trigger": False}
        assert logged.visible == [
            "ERROR Trigger file dk_log_pkg.a_trigger could not be imported: "
            "SyntaxError: invalid syntax (a_trigger.py, line 2)"
        ]

    @pytest.mark.parametrize(
        ("source", "cause"),
        [
            (
                "from pydantic_settings import BaseSettings\n"
                "class S(BaseSettings):\n    dk_log_secret: int\n    dk_log_absent: str\nS()\n",
                "ValidationError: dk_log_secret int_parsing; dk_log_absent missing",
            ),
            (
                "from pydantic import BaseModel\nclass M(BaseModel):\n    x = 1\n",
                "PydanticUserError: model-field-missing-annotation",
            ),
            ("import dk_log_absent\n", "ModuleNotFoundError: No module named 'dk_log_absent'"),
            (
                "from json import dk_absent\n",
                f"ImportError: cannot import name 'dk_absent' from 'json' ({json.__file__})",
            ),
            ("import os\nraise ImportError(os.environ['DK_LOG_SECRET'])\n", "ImportError"),
            ("import os\nraise SyntaxError(os.environ['DK_LOG_SECRET'])\n", "SyntaxError"),
            (
                "import os\ntry:\n    int(os.environ['DK_LOG_SECRET'])\n"
                "except ValueError as e:\n    raise SyntaxError('x') from e\n",
                "SyntaxError",
            ),
            (
                "import os\ntry:\n    int(os.environ['DK_LOG_SECRET'])\n"
                "except ValueError as e:\n    compile('y = = 2', 'made.py', 'exec')\n",
                "SyntaxError: invalid syntax (made.py, line 1)",
            ),
            (
                "class Mute(ImportError):\n    def __str__(self):\n        raise RuntimeError\n"
                "raise Mute(name='dk_log_absent')\n",
                "Mute",
            ),
        ],
        ids=["settings", "model", "module", "name", "own-import", "own-syntax", "syntax-from", "syntax-while", "mute"],
    )
    def test_the_cause_python_or_pydantic_wrote_is_told(
        self, logged: Rendered, package: Path, source: str, cause: str
    ) -> None:
        """The developer corrects a skipped file from this line; a text its own code wrote stays out."""
        (package / "a_trigger.py").write_text(source)

        assert self._discover() == {"dk_log_pkg.a_trigger": False}

        assert logged.visible == [f"ERROR Trigger file dk_log_pkg.a_trigger could not be imported: {cause}"]
        assert 'a_trigger.py", line ' in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    def test_a_package_that_fails_to_import(self, logged: Rendered, package: Path) -> None:
        source = "import os\nraise ImportError(os.environ['DK_LOG_SECRET'])\n"
        (package / "sub").mkdir()
        (package / "sub" / "__init__.py").write_text(source)

        assert self._discover() == {}
        (package / "__init__.py").write_text(source)
        for name in [name for name in sys.modules if name.startswith("dk_log_pkg")]:
            del sys.modules[name]
        os.utime(package / "__init__.py", (1, 1))
        assert self._discover() == {}

        assert logged.visible == [
            "ERROR Package dk_log_pkg.sub could not be imported, none of its triggers is loaded: ImportError",
            "ERROR Package dk_log_pkg could not be imported, none of its triggers is loaded: ImportError",
        ]
        assert logged.getvalue().count("Exception: ImportError") == 2
        assert "pr1vate" not in logged.getvalue()

    @pytest.mark.parametrize("why", ["outside", "too large", "unreadable"])
    def test_a_refused_file_is_told_once(self, logged: Rendered, package: Path, tmp_path: Path, why: str) -> None:
        """The line says what to correct: where the file leads, its size and the limit, or its path."""
        file, target = package / "a_trigger.py", tmp_path / "elsewhere.py"
        if why == "outside":
            target.write_text("#")
            file.symlink_to(target)
            reason = f"it leads to {target.resolve()}, outside its package directory {package.resolve()}"
        elif why == "too large":
            file.write_text("#" * 1048577)
            reason = "1048577 bytes, 1048576 at most (max_file_size)"
        else:
            file.symlink_to(package / "absent.py")
            reason = f"{package.resolve() / 'a_trigger.py'} is not a readable file"

        assert self._discover() == {"dk_log_pkg.a_trigger": False}
        assert logged.getvalue() == f"ERROR Trigger file dk_log_pkg.a_trigger refused: {reason}\n"

    def test_the_input_of_a_run(self, logged: Rendered) -> None:
        trigger = HealthcheckPingInput.model_construct(protocol="pr1vate")

        with pytest.raises(ValueError, match="No handler for protocol"):
            ModuleDiscoverer.get_trigger({}, "pr1vate", trigger)

        assert logged.getvalue() == ""
