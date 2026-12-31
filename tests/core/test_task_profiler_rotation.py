"""Phase 7.C — TaskProfiler rotates profile output files.

Contract: ``_rotate_profiles`` trims the directory "to the most recent ``keep_n`` files by mtime", among
the given suffixes only; ``keep_n <= 0`` disables rotation. ``ProfilingSettings.profiler_keep_n`` is the
"number of recent profile files to keep before rotation" (``DIGITALKIN_PROFILER_KEEP_N``).

Real files with explicit mtimes on a real temporary directory.
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from digitalkin.core.profiling.task_profiler import TaskProfiler
from digitalkin.models.settings.profiling import ProfilerMode, get_profiling_settings

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(10)]

_BASE_MTIME = 1_700_000_000


def _file(directory: Path, name: str, age_rank: int) -> Path:
    """Create ``name`` whose mtime grows with ``age_rank`` (higher is more recent).

    Returns:
        The created path.
    """
    path = directory / name
    path.write_text("x")
    os.utime(path, (_BASE_MTIME + age_rank * 60, _BASE_MTIME + age_rank * 60))
    return path


def _names(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.iterdir())


@pytest.mark.unit
class TestRotation:
    """Which files a rotation deletes."""

    def test_keeps_the_most_recent_by_mtime_whatever_the_names_or_listing_order(self, tmp_path: Path) -> None:
        """Names sort the opposite way to mtimes: a rotation by name or by creation order keeps the wrong ones."""
        _file(tmp_path, "a-newest.html", 7)
        _file(tmp_path, "b.html", 6)
        _file(tmp_path, "z-oldest.html", 1)
        _file(tmp_path, "c.html", 5)
        _file(tmp_path, "y.html", 2)
        _file(tmp_path, "x.html", 3)
        _file(tmp_path, "d.html", 4)

        TaskProfiler._rotate_profiles(str(tmp_path), keep_n=3, suffixes=(".html",))

        assert _names(tmp_path) == ["a-newest.html", "b.html", "c.html"]

    @pytest.mark.parametrize(
        ("count", "keep_n", "survivors"),
        [
            (4, 4, ["f1.html", "f2.html", "f3.html", "f4.html"]),
            (4, 3, ["f2.html", "f3.html", "f4.html"]),
            (4, 5, ["f1.html", "f2.html", "f3.html", "f4.html"]),
            (4, 1, ["f4.html"]),
            (4, 0, ["f1.html", "f2.html", "f3.html", "f4.html"]),
            (4, -1, ["f1.html", "f2.html", "f3.html", "f4.html"]),
            (0, 3, []),
        ],
        ids=["at-limit", "one-over", "under-limit", "keep-one", "zero-disables", "negative-disables", "empty-dir"],
    )
    def test_boundaries_of_keep_n(self, tmp_path: Path, count: int, keep_n: int, survivors: list[str]) -> None:
        for rank in range(1, count + 1):
            _file(tmp_path, f"f{rank}.html", rank)

        TaskProfiler._rotate_profiles(str(tmp_path), keep_n=keep_n, suffixes=(".html",))

        assert _names(tmp_path) == survivors

    def test_other_suffixes_and_directories_are_neither_deleted_nor_counted(self, tmp_path: Path) -> None:
        for rank in range(1, 5):
            _file(tmp_path, f"p{rank}.html", rank)
        # More recent than every .html: if they counted toward keep_n, both kept .html would be deleted.
        _file(tmp_path, "trace.json", 10)
        _file(tmp_path, "stats.pstats", 11)
        _file(tmp_path, "REPORT.HTML", 12)
        _file(tmp_path, "html", 13)
        (tmp_path / "archive.html").mkdir()
        _file(tmp_path / "archive.html", "inner.html", 0)

        TaskProfiler._rotate_profiles(str(tmp_path), keep_n=2, suffixes=(".html",))

        assert _names(tmp_path) == [
            "REPORT.HTML",
            "archive.html",
            "html",
            "p3.html",
            "p4.html",
            "stats.pstats",
            "trace.json",
        ]
        assert _names(tmp_path / "archive.html") == ["inner.html"]

    def test_several_suffixes_share_one_budget(self, tmp_path: Path) -> None:
        _file(tmp_path, "old.html", 1)
        _file(tmp_path, "mid.json", 2)
        _file(tmp_path, "new.html", 3)
        _file(tmp_path, "newest.json", 4)
        _file(tmp_path, "untouched.pstats", 0)

        TaskProfiler._rotate_profiles(str(tmp_path), keep_n=2, suffixes=(".html", ".json"))

        assert _names(tmp_path) == ["new.html", "newest.json", "untouched.pstats"]

    def test_missing_directory_is_not_an_error(self, tmp_path: Path) -> None:
        TaskProfiler._rotate_profiles(str(tmp_path / "never-created"), keep_n=1, suffixes=(".html",))

        assert _names(tmp_path) == []

    def test_file_that_cannot_be_deleted_does_not_stop_the_rotation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for rank in range(1, 5):
            _file(tmp_path, f"f{rank}.html", rank)
        real_unlink = Path.unlink

        def unlink(self: Path, *args: Any, **kwargs: Any) -> None:
            if self.name == "f2.html":
                raise PermissionError(self.name)
            real_unlink(self, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", unlink)

        TaskProfiler._rotate_profiles(str(tmp_path), keep_n=1, suffixes=(".html",))

        assert _names(tmp_path) == ["f2.html", "f4.html"]


def _install_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install minimal ``pyinstrument`` / ``viztracer`` / ``yappi`` stand-ins that write real files."""

    class Profiler:
        def __init__(self, **_kwargs: Any) -> None: ...

        def start(self) -> None: ...

        def stop(self) -> None: ...

        def output_html(self) -> str:
            return "<html>profile</html>"

        def output_text(self) -> str:
            return "summary"

    class VizTracer:
        def __init__(self, **_kwargs: Any) -> None: ...

        def start(self) -> None: ...

        def stop(self) -> None: ...

        def save(self, path: str) -> None:
            Path(path).write_text("{}", encoding="utf-8")

        def parse(self) -> int:
            return 0

    class _YappiStats:
        def save(self, path: str, type: str) -> None:  # ruff: ignore[builtin-argument-shadowing]
            Path(path).write_bytes(b"pstat")

        def sort(self, _key: str, _order: str) -> _YappiStats:
            return self

        def print_all(self, out: Any, columns: Any) -> None: ...

    pyinstrument = ModuleType("pyinstrument")
    pyinstrument.Profiler = Profiler  # type: ignore[attr-defined]
    viztracer = ModuleType("viztracer")
    viztracer.VizTracer = VizTracer  # type: ignore[attr-defined]
    yappi = ModuleType("yappi")
    yappi.start = lambda: None  # type: ignore[attr-defined]
    yappi.stop = lambda: None  # type: ignore[attr-defined]
    yappi.get_func_stats = _YappiStats  # type: ignore[attr-defined]
    yappi.clear_stats = lambda: None  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "pyinstrument", pyinstrument)
    monkeypatch.setitem(sys.modules, "viztracer", viztracer)
    monkeypatch.setitem(sys.modules, "yappi", yappi)


@pytest.mark.lifecycle
class TestRotationOnSave:
    """``TaskProfiler.stop`` applies ``DIGITALKIN_PROFILER_KEEP_N`` to the directory it just wrote into."""

    @pytest.mark.parametrize(
        ("keep_n", "old_survivors"),
        [
            ("3", ["old-4.html", "old-5.html"]),
            ("1", []),
            ("0", ["old-1.html", "old-2.html", "old-3.html", "old-4.html", "old-5.html"]),
        ],
        ids=["keep-3", "keep-1", "disabled"],
    )
    def test_saving_a_pyinstrument_profile_trims_the_older_ones_and_keeps_the_new_one(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keep_n: str, old_survivors: list[str]
    ) -> None:
        _install_backend(monkeypatch)
        for rank in range(1, 6):
            _file(tmp_path, f"old-{rank}.html", rank)
        _file(tmp_path, "trace.json", 0)
        monkeypatch.setenv("DIGITALKIN_PROFILER_KEEP_N", keep_n)
        get_profiling_settings.cache_clear()
        profiler = TaskProfiler(task_id="task-rot", mode=ProfilerMode.PYINSTRUMENT, output_dir=str(tmp_path))

        profiler.start()
        profiler.stop()

        names = _names(tmp_path)
        new = [n for n in names if n.startswith("task-rot_")]
        assert len(new) == 1, "the profile just written is the most recent: it always survives"
        assert [n for n in names if n.startswith("old-")] == old_survivors
        assert "trace.json" in names

    def test_saving_a_viztracer_profile_trims_the_older_ones_too(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _install_backend(monkeypatch)
        for rank in range(1, 6):
            _file(tmp_path, f"old-{rank}.json", rank)
        monkeypatch.setenv("DIGITALKIN_PROFILER_KEEP_N", "3")
        get_profiling_settings.cache_clear()
        profiler = TaskProfiler(task_id="task-rot", mode=ProfilerMode.VIZTRACER, output_dir=str(tmp_path))

        profiler.start()
        profiler.stop()

        names = _names(tmp_path)
        assert [n for n in names if n.startswith("old-")] == ["old-4.json", "old-5.json"]
        assert len(names) == 3

    def test_saving_a_yappi_profile_trims_only_the_older_pstats(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        _install_backend(monkeypatch)
        for rank in range(1, 6):
            _file(tmp_path, f"old-{rank}.pstats", rank)
        _file(tmp_path, "report.html", 0)
        monkeypatch.setenv("DIGITALKIN_PROFILER_KEEP_N", "2")
        get_profiling_settings.cache_clear()
        profiler = TaskProfiler(task_id="task-rot", mode=ProfilerMode.YAPPI, output_dir=str(tmp_path))

        profiler.start()
        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            profiler.stop()

        names = _names(tmp_path)
        new = [n for n in names if n.startswith("task-rot_")]
        assert len(new) == 1
        assert new[0].endswith(".pstats")
        assert [n for n in names if n.startswith("old-")] == ["old-5.pstats"]
        deleted = sorted(Path(r.args[0]).name for r in caplog.records if "Old profile deleted" in r.getMessage())
        assert deleted == ["old-1.pstats", "old-2.pstats", "old-3.pstats", "old-4.pstats"], (
            "each deleted file is logged"
        )
        assert "report.html" in names, "another backend's older profile is neither deleted nor counted"
        assert len(names) == 3
