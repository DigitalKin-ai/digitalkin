"""Trigger discovery: input guards, the filesystem walk, the handler registry and dispatch.

Contract: ``docs/module_authoring.md`` ("``discover()`` imports every ``*_trigger.py`` file in
``triggers_discoverer.packages``"; "Trigger file not named ``*_trigger.py``: discovery skips it")
and the ``ModuleDiscoverer`` docstrings. Handlers and inputs are real ``TriggerHandler`` and
``DataTrigger`` subclasses; packages are real directories imported from disk.
"""

import logging
import os
import sys
import textwrap
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, ClassVar, Literal

import pytest

from digitalkin.models.module.base_types import DataTrigger
from digitalkin.models.module.utility import HealthcheckPingInput
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.modules.triggers.healthcheck_ping_trigger import HealthcheckPingTrigger
from digitalkin.utils.exceptions import DiscoveryError, UnsafePackageError
from digitalkin.utils.package_discover import ModuleDiscoverer

pytestmark = [pytest.mark.comp_utils]


class MessageInput(DataTrigger):
    """User message."""

    protocol: Literal["message"] = "message"
    text: str = ""


class UrgentMessageInput(DataTrigger):
    """Second input type published under the same protocol."""

    protocol: Literal["message"] = "message"
    deadline: int = 0


class FileInput(DataTrigger):
    """File upload."""

    protocol: Literal["file"] = "file"


class RecordingTrigger(TriggerHandler):
    """Handler that keeps the context it was built with."""

    output_format = MessageInput

    def __init__(self, context: Any) -> None:
        """Keep the context."""
        super().__init__(context)
        self.context = context

    async def handle(self, input_data: Any, setup_data: Any, context: Any) -> None:
        """Do nothing."""


class MessageTrigger(RecordingTrigger):
    """Handles ``MessageInput``."""

    protocol = "message"
    description = "Answer a user message"
    input_format = MessageInput


class UrgentMessageTrigger(RecordingTrigger):
    """Handles ``UrgentMessageInput`` on the same protocol."""

    protocol = "message"
    description = "Answer an urgent message"
    input_format = UrgentMessageInput


class FileTrigger(RecordingTrigger):
    """Handles ``FileInput``; no description."""

    protocol = "file"
    input_format = FileInput


class PackageTree:
    """Throwaway importable packages with names no other test uses."""

    def __init__(self, root: Path) -> None:
        """Write packages under ``root``."""
        self.root = root
        self.names: list[str] = []

    def write(self, name: str, files: dict[str, str]) -> Path:
        """Create package ``name`` holding ``{relative path: source}``.

        Args:
            name: Top-level package name.
            files: Source by path relative to the package directory.

        Returns:
            The package directory.
        """
        self.names.append(name)
        for relative, source in files.items():
            target = self.root / name / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(textwrap.dedent(source), encoding="utf-8")
        return self.root / name

    def counter(self, name: str) -> tuple[str, Callable[[], int]]:
        """Module source that leaves one mark per execution, and the function counting the marks.

        Args:
            name: File name of the mark log.

        Returns:
            ``(source, count)``.
        """
        log = self.root / name
        return f"open({str(log)!r}, 'a').write('x')\n", lambda: len(log.read_text()) if log.exists() else 0

    def imported(self) -> list[str]:
        """Names of the modules of these packages now in ``sys.modules``.

        Returns:
            Sorted dotted names, the packages themselves excluded.
        """
        return sorted(
            module
            for module in sys.modules
            if any(module.startswith(f"{name}.") for name in self.names)
            and not (self.root / module.replace(".", "/") / "__init__.py").exists()
        )


@pytest.fixture
def tree(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[PackageTree]:
    """Importable package factory; everything it imported is forgotten afterwards.

    Yields:
        The factory.
    """
    packages = PackageTree(tmp_path / "site")
    packages.root.mkdir()
    monkeypatch.syspath_prepend(str(packages.root))
    yield packages
    for module in [m for m in sys.modules if any(m == n or m.startswith(f"{n}.") for n in packages.names)]:
        del sys.modules[module]


@pytest.fixture
def registry() -> Iterator[dict[str, list[type[TriggerHandler]]]]:
    """Empty process-wide handler registry, restored afterwards.

    Yields:
        The registry in use during the test.
    """
    original = ModuleDiscoverer._trigger_handlers_cls
    ModuleDiscoverer._trigger_handlers_cls = {}
    yield ModuleDiscoverer._trigger_handlers_cls
    ModuleDiscoverer._trigger_handlers_cls = original


@pytest.mark.validation
class TestInputValidation:
    """Nothing is imported until the package list, the names and the pattern are sane."""

    @pytest.mark.parametrize("packages", [[], None, "triggers", ("triggers",), {"triggers"}])
    def test_packages_must_be_a_non_empty_list(self, packages: Any) -> None:
        with pytest.raises(DiscoveryError, match="Packages must be a non-empty list"):
            ModuleDiscoverer(packages=packages).discover_modules()

    @pytest.mark.parametrize(
        "name",
        [
            "",
            None,
            7,
            "..pkg",
            "pkg..sub",
            "pkg.",
            ".pkg",
            "pkg/sub",
            "pkg\\sub",
            "pkg\x00",
            "in valid",
            "pkg-name",
            "1pkg",
            "pkg.2sub",
            "pkg;import os",
        ],
    )
    def test_unsafe_package_name_is_refused_even_after_a_valid_one(self, name: Any) -> None:
        with pytest.raises(UnsafePackageError):
            ModuleDiscoverer._validate_package_name(name)
        # Through the public entry point, with the bad name last: every name is checked before any import.
        with pytest.raises(UnsafePackageError):
            ModuleDiscoverer(packages=["json", name]).discover_modules()

    @pytest.mark.parametrize("name", ["triggers", "my_module.triggers", "_private.sub_1", "données"])
    def test_well_formed_package_name_is_accepted(self, name: str) -> None:
        ModuleDiscoverer._validate_package_name(name)

    @pytest.mark.parametrize(
        ("pattern", "message"),
        [
            ("", "File pattern must be a non-empty string"),
            (None, "File pattern must be a non-empty string"),
            (7, "File pattern must be a non-empty string"),
            ("../*_trigger.py", "Dangerous pattern detected"),
            # ".." on its own, with no separator next to it: refused by its own rule, not by the "/" one.
            ("..*_trigger.py", "Dangerous pattern detected"),
            ("sub/*_trigger.py", "Dangerous pattern detected"),
            ("**/*.py", "Dangerous pattern detected"),
            ("sub\\*_trigger.py", "Dangerous pattern detected"),
            ("a\x00.py", "Dangerous pattern detected"),
            ("*_trigger", "Pattern must target Python files"),
            ("*_trigger.pyc", "Pattern must target Python files"),
            ("*.py.txt", "Pattern must target Python files"),
            ("*", "Pattern must target Python files"),
        ],
    )
    def test_unsafe_file_pattern_is_refused_before_any_import(
        self, pattern: Any, message: str, tree: PackageTree
    ) -> None:
        tree.write("dk_disc_guard", {"__init__.py": "", "a_trigger.py": "value = 1\n"})
        discoverer = ModuleDiscoverer(packages=["dk_disc_guard"], file_pattern=pattern)

        with pytest.raises(UnsafePackageError, match=message):
            discoverer.discover_modules()
        assert "dk_disc_guard" not in sys.modules

    @pytest.mark.parametrize("pattern", ["*_trigger.py", "module.py", "*.py", "[ab]_?.py"])
    def test_python_file_pattern_is_accepted(self, pattern: str) -> None:
        ModuleDiscoverer(packages=["pkg"], file_pattern=pattern)._validate_file_pattern()


@pytest.mark.security
class TestModulePathGuard:
    """A module file must be a regular file inside the package directory and within the size limit."""

    def test_size_limit_is_inclusive(self, tmp_path: Path) -> None:
        base = tmp_path / "pkg"
        base.mkdir()
        (base / "mod.py").write_text("x" * 10)

        ModuleDiscoverer(packages=["pkg"], max_file_size=10)._validate_module_path(base / "mod.py", base)
        with pytest.raises(UnsafePackageError, match="Module file too large"):
            ModuleDiscoverer(packages=["pkg"], max_file_size=9)._validate_module_path(base / "mod.py", base)

    def test_default_limit_is_one_mebibyte_inclusive(self, tmp_path: Path) -> None:
        """``max_file_size`` defaults to ``1024 * 1024``: a large generated trigger still loads, one byte more does not."""
        base = tmp_path / "pkg"
        base.mkdir()
        (base / "at_limit.py").write_bytes(b"#" * (1024 * 1024))
        (base / "over_limit.py").write_bytes(b"#" * (1024 * 1024 + 1))
        discoverer = ModuleDiscoverer(packages=["pkg"])

        discoverer._validate_module_path(base / "at_limit.py", base)
        with pytest.raises(UnsafePackageError, match="Module file too large"):
            discoverer._validate_module_path(base / "over_limit.py", base)

    def test_file_outside_missing_or_not_a_file_is_refused(self, tmp_path: Path) -> None:
        base = tmp_path / "pkg"
        (base / "sub_dir.py").mkdir(parents=True)
        (tmp_path / "outside.py").write_text("")
        discoverer = ModuleDiscoverer(packages=["pkg"])

        with pytest.raises(UnsafePackageError, match="Path traversal attempt"):
            discoverer._validate_module_path(tmp_path / "outside.py", base)
        with pytest.raises(UnsafePackageError, match="Path traversal attempt"):
            discoverer._validate_module_path(base / ".." / "outside.py", base)
        with pytest.raises(UnsafePackageError, match="Invalid module path"):
            discoverer._validate_module_path(base / "absent.py", base)
        with pytest.raises(UnsafePackageError, match="Invalid module path"):
            discoverer._validate_module_path(base / "sub_dir.py", base)

    def test_symlink_leaving_the_package_is_refused(self, tmp_path: Path) -> None:
        base = tmp_path / "pkg"
        base.mkdir()
        (tmp_path / "secret_trigger.py").write_text("value = 1\n")
        os.symlink(tmp_path / "secret_trigger.py", base / "link_trigger.py")

        with pytest.raises(UnsafePackageError, match="Path traversal attempt"):
            ModuleDiscoverer(packages=["pkg"])._validate_module_path(base / "link_trigger.py", base)

    def test_sibling_directory_sharing_the_name_prefix_is_outside(self, tmp_path: Path) -> None:
        base = tmp_path / "pkg"
        base.mkdir()
        (tmp_path / "pkg_evil").mkdir()
        (tmp_path / "pkg_evil" / "mod.py").write_text("")

        with pytest.raises(UnsafePackageError, match="Path traversal attempt"):
            ModuleDiscoverer(packages=["pkg"])._validate_module_path(tmp_path / "pkg_evil" / "mod.py", base)

    def test_discovery_does_not_execute_a_symlinked_or_oversized_file(self, tree: PackageTree, tmp_path: Path) -> None:
        marked, executions = tree.counter("guard.log")
        package = tree.write(
            "dk_disc_escape",
            {"__init__.py": "", "ok_trigger.py": "value = 1\n", "big_trigger.py": marked + "#" * 2048},
        )
        (tmp_path / "outside_trigger.py").write_text(marked)
        os.symlink(tmp_path / "outside_trigger.py", package / "link_trigger.py")

        results = ModuleDiscoverer(packages=["dk_disc_escape"], max_file_size=1024).discover_modules()

        assert results == {
            "dk_disc_escape.big_trigger": False,
            "dk_disc_escape.link_trigger": False,
            "dk_disc_escape.ok_trigger": True,
        }
        assert executions() == 0
        assert tree.imported() == ["dk_disc_escape.ok_trigger"]

    @pytest.mark.xfail(
        strict=True,
        reason="BUG: pkgutil.walk_packages imports every subpackage before any guard runs, so the __init__.py of a "
        "subpackage that is a symlink to a directory outside the package is executed; only its trigger files are "
        "then refused as a path traversal (an oversized or test-named subpackage __init__ is executed the same way)",
    )
    def test_discovery_does_not_execute_a_subpackage_that_lives_outside_the_package(
        self, tree: PackageTree, tmp_path: Path
    ) -> None:
        marked, executions = tree.counter("subpackage.log")
        package = tree.write("dk_disc_subguard", {"__init__.py": "", "ok_trigger.py": "value = 1\n"})
        outside = tmp_path / "outside_package"
        outside.mkdir()
        (outside / "__init__.py").write_text(marked)
        (outside / "evil_trigger.py").write_text(marked)
        os.symlink(outside, package / "linked", target_is_directory=True)

        results = ModuleDiscoverer(packages=["dk_disc_subguard"]).discover_modules()

        assert results["dk_disc_subguard.ok_trigger"] is True
        assert results.get("dk_disc_subguard.linked.evil_trigger", False) is False
        assert executions() == 0
        assert "dk_disc_subguard.linked" not in sys.modules


@pytest.mark.unit
class TestSafeModuleName:
    """Test files, caches and compiled files are never trigger modules."""

    @pytest.mark.parametrize(
        ("name", "safe"),
        [
            ("pkg.message_trigger", True),
            ("pkg.sub.deep.file_trigger", True),
            ("pkg.test_message_trigger", False),
            ("pkg.message_trigger_test", False),
            ("pkg.conftest", False),
            ("pkg.test_suite.message_trigger", False),
            ("pkg.__pycache__.message_trigger", False),
            ("", False),
            ("pkg..message_trigger", False),
            ("pkg.message-trigger", False),
            ("pkg.1st_trigger", False),
        ],
    )
    def test_table(self, name: str, safe: bool) -> None:
        assert ModuleDiscoverer(packages=["pkg"])._is_safe_module_name(name) is safe

    @pytest.mark.parametrize(
        "name",
        [
            "pkg.latest_trigger",
            "pkg.contest_entry_trigger",
            "smoke_tester.triggers.message_trigger",
            # Only conftest itself is pytest's: conftest_trigger.py is a trigger file like any other.
            "pkg.conftest_trigger",
            # Once refused as containing ".pyd" / ".pyc": a dotted name never holds a file suffix.
            "pkg.pydantic_trigger",
            "pkg.pycharm_trigger",
        ],
    )
    def test_names_that_merely_contain_a_forbidden_pattern_are_safe(self, name: str) -> None:
        assert ModuleDiscoverer(packages=["pkg"])._is_safe_module_name(name) is True


@pytest.mark.contract
class TestDiscovery:
    """``discover_modules`` imports every matching file and reports each module it walked."""

    def test_reports_every_walked_module_and_imports_only_the_matching_ones(self, tree: PackageTree) -> None:
        marked, executions = tree.counter("walk.log")
        tree.write(
            "dk_disc_walk",
            {
                "__init__.py": "",
                "good_trigger.py": "value = 1\n",
                "broken_trigger.py": marked + "raise RuntimeError('boom')\n",
                "helper.py": marked,
                "test_x_trigger.py": marked,
                "notes_trigger.txt": "not python",
                "sub/__init__.py": "",
                "sub/deep_trigger.py": "value = 42\n",
                "sub/util.py": marked,
                "sub/leaf/__init__.py": "",
                "sub/leaf/leaf_trigger.py": "value = 7\n",
            },
        )

        results = ModuleDiscoverer(packages=["dk_disc_walk"]).discover_modules()

        assert results == {
            "dk_disc_walk.broken_trigger": False,
            "dk_disc_walk.good_trigger": True,
            "dk_disc_walk.helper": False,
            "dk_disc_walk.sub.deep_trigger": True,
            "dk_disc_walk.sub.leaf.leaf_trigger": True,
            "dk_disc_walk.sub.util": False,
            "dk_disc_walk.test_x_trigger": False,
        }
        # Only the failing trigger ran (once); it left nothing half-imported behind.
        assert executions() == 1
        assert tree.imported() == [
            "dk_disc_walk.good_trigger",
            "dk_disc_walk.sub.deep_trigger",
            "dk_disc_walk.sub.leaf.leaf_trigger",
        ]
        assert sys.modules["dk_disc_walk.sub.deep_trigger"].value == 42
        assert sys.modules["dk_disc_walk.sub.leaf.leaf_trigger"].__name__ == "dk_disc_walk.sub.leaf.leaf_trigger"

    def test_a_trigger_file_refused_for_its_name_is_logged_by_name(
        self, tree: PackageTree, caplog: pytest.LogCaptureFixture
    ) -> None:
        """CLAUDE.md: a dropped item is logged with its content, so a skipped trigger file is never lost silently.

        The handler sits on the module logger itself: the project logger does not propagate to the root.
        """
        tree.write(
            "dk_disc_skiplog",
            {
                "__init__.py": "",
                "test_x_trigger.py": "value = 1\n",
                "test_suite/__init__.py": "",
                "test_suite/y_trigger.py": "value = 2\n",
            },
        )
        module_logger = logging.getLogger("digitalkin.utils.package_discover")
        module_logger.addHandler(caplog.handler)
        try:
            with caplog.at_level(logging.DEBUG, logger=module_logger.name):
                results = ModuleDiscoverer(packages=["dk_disc_skiplog"]).discover_modules()
        finally:
            module_logger.removeHandler(caplog.handler)

        assert results == {"dk_disc_skiplog.test_suite.y_trigger": False, "dk_disc_skiplog.test_x_trigger": False}
        messages = [record.getMessage() for record in caplog.records]
        for skipped in results:
            assert any(skipped in message for message in messages), skipped
        assert tree.imported() == []

    def test_every_listed_package_is_scanned_and_a_bad_one_does_not_stop_the_others(self, tree: PackageTree) -> None:
        tree.write("dk_disc_first", {"__init__.py": "", "a_trigger.py": "value = 'first'\n"})
        tree.write("dk_disc_broken", {"__init__.py": "raise ImportError('cannot load')\n", "b_trigger.py": ""})
        tree.names.append("dk_disc_solo")
        (tree.root / "dk_disc_solo.py").write_text("value = 'module, not package'\n")
        tree.write("dk_disc_last", {"__init__.py": "", "z_trigger.py": "value = 'last'\n"})

        results = ModuleDiscoverer(
            packages=["dk_disc_first", "dk_disc_missing", "dk_disc_broken", "dk_disc_solo", "dk_disc_last"]
        ).discover_modules()

        assert results == {"dk_disc_first.a_trigger": True, "dk_disc_last.z_trigger": True}
        # Reported in the order the packages were given, which is the order the triggers were imported in.
        assert list(results) == ["dk_disc_first.a_trigger", "dk_disc_last.z_trigger"]
        assert sys.modules["dk_disc_last.z_trigger"].value == "last"
        assert "dk_disc_broken.b_trigger" not in sys.modules

    @pytest.mark.edge_case
    def test_package_that_crashes_on_import_is_not_reported_as_a_package_without_triggers(
        self, tree: PackageTree
    ) -> None:
        """Only an unimportable package (``ImportError``) is skipped: a crash in its own code reaches the caller."""
        marked, executions = tree.counter("crash.log")
        tree.write("dk_disc_before", {"__init__.py": "", "a_trigger.py": marked})
        tree.write("dk_disc_crash", {"__init__.py": "raise RuntimeError('settings missing')\n", "b_trigger.py": marked})
        tree.write("dk_disc_after", {"__init__.py": "", "c_trigger.py": marked})

        with pytest.raises(RuntimeError, match="settings missing"):
            ModuleDiscoverer(packages=["dk_disc_before", "dk_disc_crash", "dk_disc_after"]).discover_modules()

        assert executions() == 1
        assert tree.imported() == ["dk_disc_before.a_trigger"]

    def test_dotted_package_is_scanned_from_its_own_directory(self, tree: PackageTree) -> None:
        tree.write(
            "dk_disc_app",
            {
                "__init__.py": "",
                "root_trigger.py": "value = 0\n",
                "handlers/__init__.py": "",
                "handlers/chat_trigger.py": "value = 1\n",
            },
        )

        results = ModuleDiscoverer(packages=["dk_disc_app.handlers"]).discover_modules()

        assert results == {"dk_disc_app.handlers.chat_trigger": True}
        assert tree.imported() == ["dk_disc_app.handlers.chat_trigger"]

    def test_package_spanning_several_directories_is_walked_in_each_of_them(
        self, tree: PackageTree, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A namespace package has one ``__path__`` entry per directory: triggers of the second one count too."""
        marked, executions = tree.counter("namespace.log")
        tree.names.append("dk_disc_ns")
        portions = {"first_site": "first_trigger", "second_site": "second_trigger", "third_site": "third_trigger"}
        for site, module in portions.items():
            directory = tmp_path / site / "dk_disc_ns"
            directory.mkdir(parents=True)
            (directory / f"{module}.py").write_text(marked + f"value = {site!r}\n")
            (directory / "helper.py").write_text(marked)
            monkeypatch.syspath_prepend(str(tmp_path / site))

        results = ModuleDiscoverer(packages=["dk_disc_ns"]).discover_modules()

        assert results == {
            "dk_disc_ns.first_trigger": True,
            "dk_disc_ns.helper": False,
            "dk_disc_ns.second_trigger": True,
            "dk_disc_ns.third_trigger": True,
        }
        assert executions() == 3
        assert {name: sys.modules[f"dk_disc_ns.{name}"].value for name in portions.values()} == {
            module: site for site, module in portions.items()
        }

    def test_custom_pattern_selects_other_files(self, tree: PackageTree) -> None:
        tree.write(
            "dk_disc_pattern",
            {"__init__.py": "", "a_trigger.py": "", "a_handler.py": "", "handler_b.py": ""},
        )

        results = ModuleDiscoverer(packages=["dk_disc_pattern"], file_pattern="*_handler.py").discover_modules()

        assert results == {
            "dk_disc_pattern.a_handler": True,
            "dk_disc_pattern.a_trigger": False,
            "dk_disc_pattern.handler_b": False,
        }
        assert tree.imported() == ["dk_disc_pattern.a_handler"]

    def test_subpackage_named_after_its_parent_is_discovered(self, tree: PackageTree) -> None:
        tree.write(
            "triggers_dk",
            {
                "__init__.py": "",
                "http_triggers_dk/__init__.py": "",
                "http_triggers_dk/get_trigger.py": "value = 1\n",
            },
        )

        assert ModuleDiscoverer(packages=["triggers_dk"]).discover_modules() == {
            "triggers_dk.http_triggers_dk.get_trigger": True
        }

    def test_trigger_file_whose_name_contains_test_is_imported(self, tree: PackageTree) -> None:
        tree.write("dk_disc_names", {"__init__.py": "", "latest_trigger.py": "value = 1\n"})

        assert ModuleDiscoverer(packages=["dk_disc_names"]).discover_modules() == {"dk_disc_names.latest_trigger": True}


@pytest.mark.idempotency
class TestRediscovery:
    """Discovering again reports the same modules without running them a second time."""

    def test_second_discovery_does_not_re_execute_imported_triggers(self, tree: PackageTree) -> None:
        marked, executions = tree.counter("runs.log")
        tree.write("dk_disc_again", {"__init__.py": "", "a_trigger.py": marked, "b_trigger.py": marked})
        discoverer = ModuleDiscoverer(packages=["dk_disc_again", "dk_disc_again"])

        first = discoverer.discover_modules()
        module = sys.modules["dk_disc_again.a_trigger"]
        second = ModuleDiscoverer(packages=["dk_disc_again"]).discover_modules()

        assert first == second == {"dk_disc_again.a_trigger": True, "dk_disc_again.b_trigger": True}
        assert executions() == 2
        assert sys.modules["dk_disc_again.a_trigger"] is module

    def test_a_trigger_that_failed_is_tried_again(self, tree: PackageTree) -> None:
        marked, executions = tree.counter("retry.log")
        package = tree.write(
            "dk_disc_retry", {"__init__.py": "", "flaky_trigger.py": marked + "raise RuntimeError('x')\n"}
        )
        discoverer = ModuleDiscoverer(packages=["dk_disc_retry"])

        assert discoverer.discover_modules() == {"dk_disc_retry.flaky_trigger": False}
        assert "dk_disc_retry.flaky_trigger" not in sys.modules
        (package / "flaky_trigger.py").write_text(marked + "value = 'fixed'\n")

        assert discoverer.discover_modules() == {"dk_disc_retry.flaky_trigger": True}
        assert executions() == 2
        assert sys.modules["dk_disc_retry.flaky_trigger"].value == "fixed"


@pytest.mark.unit
@pytest.mark.usefixtures("registry")
class TestRegistry:
    """``register_trigger`` and the protocol listing a module publishes."""

    def test_registration_returns_the_class_and_groups_by_protocol_in_order(
        self, registry: dict[str, list[type[TriggerHandler]]]
    ) -> None:
        discoverer = ModuleDiscoverer(packages=["triggers"])

        assert discoverer.register_trigger(FileTrigger) is FileTrigger
        assert discoverer.register_trigger(UrgentMessageTrigger) is UrgentMessageTrigger
        assert discoverer.register_trigger(MessageTrigger) is MessageTrigger

        assert registry == {"file": [FileTrigger], "message": [UrgentMessageTrigger, MessageTrigger]}
        assert str(discoverer) == str(registry)

    def test_protocol_listing_uses_the_first_handler_and_falls_back_to_the_protocol_name(self) -> None:
        discoverer = ModuleDiscoverer(packages=["triggers"])
        for handler in (FileTrigger, UrgentMessageTrigger, MessageTrigger, HealthcheckPingTrigger):
            discoverer.register_trigger(handler)

        assert discoverer.get_registered_protocols_with_info() == {
            "file": "file",
            "message": "Answer an urgent message",
            "healthcheck_ping": HealthcheckPingTrigger.description or "healthcheck_ping",
        }

    def test_utility_protocols_are_left_out_on_request_only(
        self, registry: dict[str, list[type[TriggerHandler]]]
    ) -> None:
        discoverer = ModuleDiscoverer(packages=["triggers"])
        # The SDK handler is registered between two user handlers: position must not decide.
        for handler in (MessageTrigger, HealthcheckPingTrigger, FileTrigger):
            discoverer.register_trigger(handler)
        registry["emptied"] = []

        assert issubclass(HealthcheckPingTrigger.input_format, type(HealthcheckPingInput()))
        assert discoverer.get_registered_protocols_with_info(exclude_utility=True) == {
            "message": "Answer a user message",
            "file": "file",
        }
        assert list(discoverer.get_registered_protocols_with_info(exclude_utility=False)) == [
            "message",
            "healthcheck_ping",
            "file",
        ]

    @pytest.mark.edge_case
    @pytest.mark.parametrize("sdk_first", [False, True])
    def test_protocol_shared_with_a_utility_handler_is_judged_on_the_handler_it_is_described_by(
        self, *, sdk_first: bool
    ) -> None:
        """The handler whose description is published is the one that says whether the protocol is the SDK's."""

        class OwnPingInput(DataTrigger):
            protocol: Literal["healthcheck_ping"] = "healthcheck_ping"
            target: str = ""

        class OwnPingTrigger(RecordingTrigger):
            protocol = "healthcheck_ping"
            input_format = OwnPingInput
            description = "Ping a target of the module"

        discoverer = ModuleDiscoverer(packages=["triggers"])
        ordered = (HealthcheckPingTrigger, OwnPingTrigger) if sdk_first else (OwnPingTrigger, HealthcheckPingTrigger)
        for handler in (MessageTrigger, *ordered):
            discoverer.register_trigger(handler)

        published = ordered[0].description or "healthcheck_ping"
        assert discoverer.get_registered_protocols_with_info() == {
            "message": "Answer a user message",
            "healthcheck_ping": published,
        }
        assert discoverer.get_registered_protocols_with_info(exclude_utility=True) == (
            {"message": "Answer a user message"}
            if sdk_first
            else {"message": "Answer a user message", "healthcheck_ping": "Ping a target of the module"}
        )


@pytest.mark.lifecycle
@pytest.mark.usefixtures("registry")
class TestInitHandlers:
    """One handler instance per registered class, built with the task's context."""

    def test_each_class_is_instantiated_once_with_the_context(self) -> None:
        discoverer = ModuleDiscoverer(packages=["triggers"])
        # The same class registered twice (a trigger file imported under two names) yields one instance.
        for handler in (MessageTrigger, FileTrigger, UrgentMessageTrigger, MessageTrigger):
            discoverer.register_trigger(handler)
        context = object()

        handlers = discoverer.init_handlers(context)  # ty: ignore[invalid-argument-type]

        assert list(handlers) == ["message", "file"]
        assert sorted(type(h).__name__ for h in handlers["message"]) == ["MessageTrigger", "UrgentMessageTrigger"]
        assert [type(h) for h in handlers["file"]] == [FileTrigger]
        assert isinstance(handlers["message"], tuple)
        assert all(h.context is context for group in handlers.values() for h in group)

    def test_every_task_gets_its_own_instances(self) -> None:
        discoverer = ModuleDiscoverer(packages=["triggers"])
        discoverer.register_trigger(MessageTrigger)
        first_context, second_context = object(), object()

        first = discoverer.init_handlers(first_context)  # ty: ignore[invalid-argument-type]
        second = discoverer.init_handlers(second_context)  # ty: ignore[invalid-argument-type]

        assert first["message"][0] is not second["message"][0]
        assert first["message"][0].context is first_context
        assert second["message"][0].context is second_context
        assert ModuleDiscoverer._trigger_handlers_cls == {"message": [MessageTrigger]}

    def test_nothing_registered_gives_no_handlers(self) -> None:
        assert ModuleDiscoverer(packages=["triggers"]).init_handlers(object()) == {}  # ty: ignore[invalid-argument-type]


@pytest.mark.contract
class TestGetTrigger:
    """Dispatch on the input's own protocol, then on its type."""

    def test_handler_is_chosen_by_input_type_among_the_handlers_of_a_protocol(self) -> None:
        message, urgent, file = MessageTrigger(None), UrgentMessageTrigger(None), FileTrigger(None)
        handlers = {"file": (file,), "message": (message, urgent)}

        assert ModuleDiscoverer.get_trigger(handlers, "message", UrgentMessageInput(deadline=3)) is urgent
        assert ModuleDiscoverer.get_trigger(handlers, "message", MessageInput(text="hi")) is message
        assert ModuleDiscoverer.get_trigger(handlers, "file", FileInput()) is file
        # Reversed registration order: the type still decides, not the position.
        reordered = {"message": (urgent, message), "file": (file,)}
        assert ModuleDiscoverer.get_trigger(reordered, "message", MessageInput()) is message

    def test_input_that_subclasses_a_handler_format_goes_to_that_handler(self) -> None:
        """Docs: dispatch "picks the handler whose ``input_format`` matches ``isinstance(root, ...)``"."""

        class ScheduledMessageInput(MessageInput):
            at: int = 0

        message, urgent, file = MessageTrigger(None), UrgentMessageTrigger(None), FileTrigger(None)
        handlers = {"message": (urgent, message), "file": (file,)}

        chosen = ModuleDiscoverer.get_trigger(handlers, "message", ScheduledMessageInput(text="later", at=3))

        assert chosen is message

    def test_the_protocol_argument_is_ignored_in_favour_of_the_input(self) -> None:
        message, file = MessageTrigger(None), FileTrigger(None)
        handlers = {"message": (message,), "file": (file,)}

        assert ModuleDiscoverer.get_trigger(handlers, "file", MessageInput()) is message
        assert ModuleDiscoverer.get_trigger(handlers, "unknown", FileInput()) is file

    def test_unregistered_protocol_names_the_input_protocol(self) -> None:
        handlers = {"message": (MessageTrigger(None),)}

        with pytest.raises(ValueError, match=r"^No handler for protocol 'file'$"):
            ModuleDiscoverer.get_trigger(handlers, "message", FileInput())

    def test_protocol_without_a_handler_for_the_input_type(self) -> None:
        handlers = {"message": (UrgentMessageTrigger(None),), "file": (FileTrigger(None),)}

        with pytest.raises(ValueError, match="No handler for input format") as caught:
            ModuleDiscoverer.get_trigger(handlers, "message", MessageInput())
        assert "MessageInput" in str(caught.value)
        with pytest.raises(ValueError, match="No handler for input format"):
            ModuleDiscoverer.get_trigger({"message": ()}, "message", MessageInput())


@pytest.mark.smoke
@pytest.mark.usefixtures("registry")
class TestDiscoveryToDispatch:
    """A trigger file on disk, registered at import, ends up handling its input."""

    SOURCE: ClassVar[str] = """
        from typing import Literal

        from digitalkin.models.module.base_types import DataTrigger
        from digitalkin.modules.trigger_handler import TriggerHandler
        from digitalkin.utils.package_discover import ModuleDiscoverer


        class EchoInput(DataTrigger):
            protocol: Literal["echo"] = "echo"


        @ModuleDiscoverer(packages=["dk_disc_pipeline"]).register_trigger
        class EchoTrigger(TriggerHandler):
            protocol = "echo"
            description = "Echo the input"
            input_format = EchoInput
            output_format = EchoInput

            def __init__(self, context):
                super().__init__(context)
                self.context = context

            async def handle(self, input_data, setup_data, context):
                return None
        """

    def test_discovered_trigger_is_registered_instantiated_and_dispatched(self, tree: PackageTree) -> None:
        tree.write(
            "dk_disc_pipeline",
            {"__init__.py": "", "echo_trigger.py": self.SOURCE, "echo.py": self.SOURCE.replace('"echo"', '"ignored"')},
        )
        discoverer = ModuleDiscoverer(packages=["dk_disc_pipeline"])

        assert discoverer.discover_modules() == {"dk_disc_pipeline.echo": False, "dk_disc_pipeline.echo_trigger": True}
        # Discovered twice (a second module class in the process): still one handler instance per task.
        discoverer.discover_modules()

        module = sys.modules["dk_disc_pipeline.echo_trigger"]
        assert discoverer.get_registered_protocols_with_info(exclude_utility=True) == {"echo": "Echo the input"}
        context = object()
        handlers = discoverer.init_handlers(context)  # ty: ignore[invalid-argument-type]
        assert list(handlers) == ["echo"]
        assert len(handlers["echo"]) == 1

        chosen = ModuleDiscoverer.get_trigger(handlers, "echo", module.EchoInput())

        assert type(chosen) is module.EchoTrigger
        assert chosen.context is context
