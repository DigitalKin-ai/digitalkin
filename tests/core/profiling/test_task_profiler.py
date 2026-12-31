"""TaskProfiler: one wrapper over VizTracer, Yappi and Pyinstrument around a task.

Contract (class docstring): zero-cost when the mode is NONE; "all exceptions are caught internally —
profiler failure never crashes a task"; output goes to ``output_dir`` as ``{task_id}_{UTC timestamp}``
with the backend's extension (microsecond resolution so two runs of one task do not collide).

The three backends are third-party packages that are not installed in the test environment: they are the
outside boundary and are replaced by small recording modules in ``sys.modules``. ``TaskProfiler`` itself,
the filesystem and the logger are real.
"""

from __future__ import annotations

import datetime as dt
import logging
import re
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from digitalkin.core.profiling import task_profiler
from digitalkin.core.profiling.task_profiler import TaskProfiler
from digitalkin.models.settings.profiling import ProfilerMode

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(10)]

_STAMP = r"\d{8}T\d{12}"


class _Backends:
    """Recording stand-ins for ``viztracer``, ``yappi`` and ``pyinstrument``."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.fail_on: set[str] = set()
        self.yappi_report = "name ncall ttot tsub\nhandle 10 0.5 0.3\nsend 5 0.2 0.1\n"
        backends = self

        def record(name: str, *args: Any) -> None:
            backends.calls.append((name, *args))
            if name in backends.fail_on:
                msg = f"{name} exploded"
                raise RuntimeError(msg)

        class VizTracer:
            def __init__(self, **kwargs: Any) -> None:
                record("viztracer.init", kwargs)

            def start(self) -> None:
                record("viztracer.start")

            def stop(self) -> None:
                record("viztracer.stop")

            def save(self, path: str) -> None:
                record("viztracer.save", path)
                Path(path).write_text('{"traceEvents": []}', encoding="utf-8")

            def parse(self) -> int:
                record("viztracer.parse")
                return 42

        class _Stats:
            def save(self, path: str, type: str) -> None:  # ruff: ignore[builtin-argument-shadowing]
                record("yappi.save", path, type)
                Path(path).write_bytes(b"pstat")

            def sort(self, key: str, order: str) -> _Stats:
                record("yappi.sort", key, order)
                return self

            def print_all(self, out: Any, columns: dict[int, tuple[str, int]]) -> None:
                record("yappi.print_all", columns)
                out.write(backends.yappi_report)

        class Profiler:
            def __init__(self, **kwargs: Any) -> None:
                record("pyinstrument.init", kwargs)

            def start(self) -> None:
                record("pyinstrument.start")

            def stop(self) -> None:
                record("pyinstrument.stop")

            def output_html(self) -> str:
                record("pyinstrument.output_html")
                return "<html>profil é ✓</html>"

            def output_text(self) -> str:
                record("pyinstrument.output_text")
                return "  0.5s handle\n"

        viztracer = ModuleType("viztracer")
        viztracer.VizTracer = VizTracer  # type: ignore[attr-defined]
        yappi = ModuleType("yappi")
        yappi.start = lambda: record("yappi.start")  # type: ignore[attr-defined]
        yappi.stop = lambda: record("yappi.stop")  # type: ignore[attr-defined]
        yappi.get_func_stats = lambda: (record("yappi.get_func_stats"), _Stats())[1]  # type: ignore[attr-defined]
        yappi.clear_stats = lambda: record("yappi.clear_stats")  # type: ignore[attr-defined]
        pyinstrument = ModuleType("pyinstrument")
        pyinstrument.Profiler = Profiler  # type: ignore[attr-defined]
        for module in (viztracer, yappi, pyinstrument):
            monkeypatch.setitem(sys.modules, module.__name__, module)

    def names(self) -> list[str]:
        return [call[0] for call in self.calls]


@pytest.fixture
def backends(monkeypatch: pytest.MonkeyPatch) -> _Backends:
    return _Backends(monkeypatch)


def _messages(caplog: pytest.LogCaptureFixture, level: int = logging.INFO) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= level and r.name.startswith("digitalkin")]


@pytest.mark.unit
class TestNoneMode:
    """Mode NONE is free: no backend, no directory, no log."""

    def test_start_and_stop_touch_neither_a_backend_nor_the_disk(
        self, backends: _Backends, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        out_dir = tmp_path / "profiles"
        profiler = TaskProfiler("task-1", ProfilerMode.NONE, str(out_dir))

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            profiler.start()
            profiler.stop()
            profiler.stop()

        assert backends.calls == []
        assert not out_dir.exists()
        assert _messages(caplog, logging.DEBUG) == []


@pytest.mark.unit
class TestBackends:
    """How each backend is driven and what lands on disk."""

    def test_viztracer_is_started_quiet_then_saved_as_json_under_the_task_name(
        self, backends: _Backends, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        out_dir = tmp_path / "nested" / "profiles"
        profiler = TaskProfiler("task-viz", ProfilerMode.VIZTRACER, str(out_dir))

        profiler.start()
        assert out_dir.is_dir(), "the output directory exists from start(), before anything is saved"
        assert backends.calls == [("viztracer.init", {"output_file": "", "verbose": 0}), ("viztracer.start",)]
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            profiler.stop()

        files = list(out_dir.iterdir())
        assert len(files) == 1
        assert re.fullmatch(rf"task-viz_{_STAMP}\.json", files[0].name)
        assert backends.calls[2:] == [
            ("viztracer.stop",),
            ("viztracer.save", str(files[0])),
            ("viztracer.parse",),
        ]
        assert _messages(caplog) == [f"VizTracer profile saved: {files[0]} (42 events)"]

    def test_yappi_saves_pstats_logs_the_top_functions_and_clears_only_at_stop(
        self, backends: _Backends, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        profiler = TaskProfiler("task-yap", ProfilerMode.YAPPI, str(tmp_path))

        profiler.start()
        # Yappi is process-wide: clearing at start would wipe the stats of a task already running.
        assert backends.names() == ["yappi.start"]
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            profiler.stop()

        files = list(tmp_path.iterdir())
        assert len(files) == 1
        assert re.fullmatch(rf"task-yap_{_STAMP}\.pstats", files[0].name)
        assert backends.calls[1:] == [
            ("yappi.stop",),
            ("yappi.get_func_stats",),
            ("yappi.save", str(files[0]), "pstat"),
            ("yappi.sort", "ttot", "desc"),
            ("yappi.print_all", {0: ("name", 60), 1: ("ncall", 10), 2: ("ttot", 8), 3: ("tsub", 8)}),
            ("yappi.clear_stats",),
        ]
        assert _messages(caplog) == [f"Yappi profile saved: {files[0]}"]
        assert _messages(caplog, logging.DEBUG) == [
            f"Yappi profile saved: {files[0]}",
            "Yappi top functions:\nname ncall ttot tsub\nhandle 10 0.5 0.3\nsend 5 0.2 0.1",
        ]

    def test_yappi_with_no_function_recorded_logs_no_empty_table(
        self, backends: _Backends, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        backends.yappi_report = "  \n"
        profiler = TaskProfiler("task-yap", ProfilerMode.YAPPI, str(tmp_path))
        profiler.start()

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            profiler.stop()

        assert len(_messages(caplog, logging.DEBUG)) == 1
        assert _messages(caplog)[0].startswith("Yappi profile saved: ")
        assert backends.names()[-1] == "yappi.clear_stats"

    def test_pyinstrument_runs_in_async_mode_and_writes_the_html_as_utf8(
        self, backends: _Backends, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        profiler = TaskProfiler("task-pi", ProfilerMode.PYINSTRUMENT, str(tmp_path))

        profiler.start()
        assert backends.calls == [("pyinstrument.init", {"async_mode": "enabled"}), ("pyinstrument.start",)]
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            profiler.stop()

        files = list(tmp_path.iterdir())
        assert len(files) == 1
        assert re.fullmatch(rf"task-pi_{_STAMP}\.html", files[0].name)
        assert files[0].read_bytes() == "<html>profil é ✓</html>".encode()
        assert backends.names()[2] == "pyinstrument.stop"
        assert _messages(caplog) == [f"Pyinstrument profile saved: {files[0]}"]
        assert _messages(caplog, logging.DEBUG) == [
            f"Pyinstrument profile saved: {files[0]}",
            "Pyinstrument summary:\n  0.5s handle\n",
        ]

    @pytest.mark.parametrize("mode", [ProfilerMode.VIZTRACER, ProfilerMode.YAPPI, ProfilerMode.PYINSTRUMENT])
    def test_second_stop_saves_nothing_more(self, backends: _Backends, tmp_path: Path, mode: ProfilerMode) -> None:
        profiler = TaskProfiler("task-twice", mode, str(tmp_path))
        profiler.start()
        profiler.stop()
        calls_after_first_stop = list(backends.calls)

        profiler.stop()

        assert backends.calls == calls_after_first_stop
        assert len(list(tmp_path.iterdir())) == 1

    def test_file_name_carries_the_utc_time_to_the_microsecond_and_the_task_id(
        self, backends: _Backends, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Two tasks stopped in the same microsecond, and one task stopped a microsecond later, all get a file."""
        instants = iter([
            dt.datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=dt.timezone.utc),
            dt.datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=dt.timezone.utc),
            dt.datetime(2026, 1, 2, 3, 4, 5, 7, tzinfo=dt.timezone.utc),
        ])
        asked: list[Any] = []

        class _Clock(dt.datetime):
            @classmethod
            def now(cls, tz: Any = None) -> dt.datetime:
                asked.append(tz)
                return next(instants)

        monkeypatch.setattr(task_profiler.dt, "datetime", _Clock)
        for task_id in ("task-a", "task-b", "task-a"):
            profiler = TaskProfiler(task_id, ProfilerMode.PYINSTRUMENT, str(tmp_path))
            profiler.start()
            profiler.stop()

        assert sorted(p.name for p in tmp_path.iterdir()) == [
            "task-a_20260102T030405000006.html",
            "task-a_20260102T030405000007.html",
            "task-b_20260102T030405000006.html",
        ]
        assert asked == [dt.timezone.utc] * 3, "the stamp is UTC, not the host's local time"


@pytest.mark.edge_case
class TestFailureIsolation:
    """Profiler failure never crashes a task."""

    @pytest.mark.parametrize(
        ("mode", "package"),
        [
            (ProfilerMode.VIZTRACER, "viztracer"),
            (ProfilerMode.YAPPI, "yappi"),
            (ProfilerMode.PYINSTRUMENT, "pyinstrument"),
        ],
    )
    def test_missing_backend_is_a_warning_and_stop_then_writes_nothing(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        mode: ProfilerMode,
        package: str,
    ) -> None:
        monkeypatch.setitem(sys.modules, package, None)
        profiler = TaskProfiler("task-missing", mode, str(tmp_path / "p"))

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            profiler.start()
            profiler.stop()

        assert _messages(caplog, logging.WARNING) == [f"Task not profiled: {mode.value} is not installed"]
        assert list((tmp_path / "p").iterdir()) == []

    @pytest.mark.parametrize(
        ("mode", "failing", "prefix"),
        [
            (ProfilerMode.VIZTRACER, "viztracer.init", "viztracer"),
            (ProfilerMode.VIZTRACER, "viztracer.start", "viztracer"),
            (ProfilerMode.YAPPI, "yappi.start", "yappi"),
            (ProfilerMode.PYINSTRUMENT, "pyinstrument.start", "pyinstrument"),
        ],
    )
    def test_backend_failing_to_start_is_swallowed_and_never_stopped(
        self, backends: _Backends, tmp_path: Path, mode: ProfilerMode, failing: str, prefix: str
    ) -> None:
        backends.fail_on = {failing}
        profiler = TaskProfiler("task-bad-start", mode, str(tmp_path))

        profiler.start()
        profiler.stop()

        assert f"{prefix}.stop" not in backends.names()
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.parametrize(
        ("mode", "failing"),
        [
            (ProfilerMode.VIZTRACER, "viztracer.stop"),
            (ProfilerMode.VIZTRACER, "viztracer.save"),
            (ProfilerMode.YAPPI, "yappi.save"),
            (ProfilerMode.YAPPI, "yappi.print_all"),
            (ProfilerMode.PYINSTRUMENT, "pyinstrument.output_html"),
        ],
    )
    def test_backend_failing_at_stop_is_swallowed_logged_and_not_retried(
        self, backends: _Backends, tmp_path: Path, caplog: pytest.LogCaptureFixture, mode: ProfilerMode, failing: str
    ) -> None:
        profiler = TaskProfiler("task-bad-stop", mode, str(tmp_path))
        profiler.start()
        backends.fail_on = {failing}

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            profiler.stop()
        calls = list(backends.calls)
        profiler.stop()

        assert _messages(caplog, logging.ERROR) == [f"{mode.value} profiling ended with an error"]
        assert caplog.records[-1].task_id == "task-bad-stop"  # type: ignore[attr-defined]
        assert backends.calls == calls, "a failed stop is final: the next stop() does not drive the backend again"

    def test_output_dir_that_cannot_be_created_disables_the_profiler_quietly(
        self, backends: _Backends, tmp_path: Path
    ) -> None:
        blocker = tmp_path / "profiles"
        blocker.write_text("a file sits where the directory should be")
        profiler = TaskProfiler("task-nodir", ProfilerMode.PYINSTRUMENT, str(blocker / "sub"))

        profiler.start()
        profiler.stop()

        assert backends.calls == []
        assert blocker.read_text() == "a file sits where the directory should be"
