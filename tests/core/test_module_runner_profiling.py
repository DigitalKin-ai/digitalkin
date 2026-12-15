"""ModuleRunner per-run scaffolding: the profiler it wraps the run in and the request IDs it binds.

Regression guard for P2.4 (profiling config read through ``get_profiling_settings()`` on every ``run``,
not frozen at import) plus the two promises of ``ModuleRunner.run``'s set-up code: the profiler built
before the ``try`` is always stopped, and the IDs bound for "every downstream gRPC call and log record
made during this task" are unbound when the run returns, whatever the outcome.

The profiler is the real ``TaskProfiler`` with a recording subclass patched in; the rest of the stack is
the production one on fakeredis.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, ClassVar

import pytest

from digitalkin.core.profiling.task_profiler import TaskProfiler
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.settings.profiling import ProfilerMode
from tests.core.runner_harness import RunnerStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]


class _RecordingProfiler(TaskProfiler):
    """Real profiler that also records how the runner drove it."""

    built: ClassVar[list[_RecordingProfiler]] = []

    def __init__(self, task_id: str, mode: ProfilerMode, output_dir: str) -> None:
        super().__init__(task_id, mode, output_dir)
        self.calls: list[str] = []
        self.args = (task_id, mode, output_dir)
        _RecordingProfiler.built.append(self)

    def start(self) -> None:
        self.calls.append("start")
        super().start()

    def stop(self) -> None:
        self.calls.append("stop")
        super().stop()


@pytest.fixture
def profilers(monkeypatch: pytest.MonkeyPatch) -> list[_RecordingProfiler]:
    _RecordingProfiler.built = []
    monkeypatch.setattr("digitalkin.core.task_manager.module_runner.TaskProfiler", _RecordingProfiler)
    return _RecordingProfiler.built


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    async with RunnerStack.open(monkeypatch) as opened:
        yield opened


@pytest.mark.regression
class TestProfilerSelection:
    """Which profiler a run gets from ``DIGITALKIN_PROFILER`` / ``DIGITALKIN_PROFILE_OUTPUT_DIR``."""

    @pytest.mark.parametrize(
        ("value", "mode"),
        [
            ("pyinstrument", ProfilerMode.PYINSTRUMENT),
            ("yappi", ProfilerMode.YAPPI),
            ("viztracer", ProfilerMode.VIZTRACER),
            ("none", ProfilerMode.NONE),
            ("cprofile", ProfilerMode.NONE),
            ("", ProfilerMode.NONE),
        ],
    )
    async def test_env_value_selects_the_mode_and_unknown_values_disable_profiling(
        self,
        stack: RunnerStack,
        profilers: list[_RecordingProfiler],
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Any,
        value: str,
        mode: ProfilerMode,
    ) -> None:
        """An unknown backend must not fail the task: the run goes on unprofiled."""
        setup = await stack.create_setup("s", {})
        out_dir = str(tmp_path / "profiles")
        stack.configure(monkeypatch, {"DIGITALKIN_PROFILER": value, "DIGITALKIN_PROFILE_OUTPUT_DIR": out_dir})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "ran")

        stack.script = script
        await stack.run("t-prof", setup.id)
        await stack.wait_task("t-prof")

        assert [p.args for p in profilers] == [("t-prof", mode, out_dir)]
        assert profilers[0].calls == ["start", "stop"]
        assert stack.fatals == []
        assert await stack.redis.protocols("t-prof") == ["script_out", "<eos>"]

    async def test_env_changed_between_two_runs_of_one_runner_is_honoured(
        self,
        stack: RunnerStack,
        profilers: list[_RecordingProfiler],
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Any,
    ) -> None:
        """Under the old import-time global both runs would have been ``NONE``."""
        setup = await stack.create_setup("s", {})
        await stack.run("t-1", setup.id)
        # The yappi run writes a real profile: into tmp_path, never the default ./profiles of the working directory.
        stack.configure(
            monkeypatch, {"DIGITALKIN_PROFILER": "yappi", "DIGITALKIN_PROFILE_OUTPUT_DIR": str(tmp_path / "profiles")}
        )
        await stack.run("t-2", setup.id)
        stack.configure(monkeypatch, {"DIGITALKIN_PROFILER": "none"})
        await stack.run("t-3", setup.id)
        for task_id in ("t-1", "t-2", "t-3"):
            await stack.wait_task(task_id)

        assert [(p.args[0], p.args[1]) for p in profilers] == [
            ("t-1", ProfilerMode.NONE),
            ("t-2", ProfilerMode.YAPPI),
            ("t-3", ProfilerMode.NONE),
        ]
        assert [path.name.split("_")[0] for path in (tmp_path / "profiles").iterdir()] == ["t-2"]


@pytest.mark.lifecycle
class TestProfilerAlwaysStopped:
    """``profiler.stop()`` runs in the ``finally`` of every exit path, once."""

    async def test_stopped_after_a_fatal_before_the_module_exists(
        self, stack: RunnerStack, profilers: list[_RecordingProfiler]
    ) -> None:
        await stack.run("t-fatal", "setups:missing")

        assert [code for code, _ in stack.fatals] == [StreamErrorCode.NOT_FOUND]
        assert [p.calls for p in profilers] == [["start", "stop"]]

    async def test_stopped_when_the_runner_is_cancelled(
        self, stack: RunnerStack, profilers: list[_RecordingProfiler]
    ) -> None:
        setup = await stack.create_setup("s", {})
        entered = asyncio.Event()

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:
            entered.set()
            await asyncio.sleep(30)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        runner = asyncio.create_task(stack.run("t-cancel", setup.id))
        await entered.wait()
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner

        assert [p.calls for p in profilers] == [["start", "stop"]]

    async def test_profiler_covers_the_dispatch_not_the_whole_task(
        self, stack: RunnerStack, profilers: list[_RecordingProfiler]
    ) -> None:
        """``run`` returns once the task is scheduled; the profiler stops there, while the module still runs."""
        setup = await stack.create_setup("s", {})
        release = asyncio.Event()
        calls_seen_by_module: list[list[str]] = []

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            await release.wait()
            calls_seen_by_module.append(list(profilers[0].calls))

        stack.script = script
        await stack.run("t-scope", setup.id)
        assert profilers[0].calls == ["start", "stop"]
        release.set()
        await stack.wait_task("t-scope")

        assert calls_seen_by_module == [["start", "stop"]]
        assert profilers[0].calls == ["start", "stop"]


@pytest.mark.lifecycle
@pytest.mark.concurrency
class TestRequestIdBinding:
    """IDs bound for the duration of the run, and only for it."""

    async def test_ids_are_visible_in_initialize_and_in_the_task_then_restored(self, stack: RunnerStack) -> None:
        await stack.create_setup("decoy", {})
        setup = await stack.create_setup("target", {})
        seen: dict[str, dict[str, str]] = {}

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:  # ruff: ignore[unused-async]
            seen["initialize"] = dict(RequestContext.current())

        async def script(_input: Any, _setup: Any, _context: Any) -> None:  # ruff: ignore[unused-async]
            seen["handle"] = dict(RequestContext.current())

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        stack.script = script
        outer = RequestContext.bind(task_id="outer-task", setup_id="outer-setup", mission_id="outer-mission")
        try:
            await stack.run("t-ids", setup.id, mission_id="missions:ids")
            after = dict(RequestContext.current())
            await stack.wait_task("t-ids")
        finally:
            RequestContext.reset(outer)

        expected = {"task_id": "t-ids", "setup_id": setup.id, "mission_id": "missions:ids"}
        assert {k: seen["initialize"].get(k) for k in expected} == expected
        # The task was created while the IDs were bound: it keeps them after the runner unbound its own.
        assert {k: seen["handle"].get(k) for k in expected} == expected
        assert {k: after.get(k) for k in expected} == {
            "task_id": "outer-task",
            "setup_id": "outer-setup",
            "mission_id": "outer-mission",
        }

    async def test_ids_of_two_interleaved_runs_do_not_bleed_into_each_other(self, stack: RunnerStack) -> None:
        setup_a = await stack.create_setup("a", {})
        setup_b = await stack.create_setup("b", {})
        both_inside = asyncio.Event()
        inside: list[str] = []
        seen: dict[str, dict[str, str]] = {}

        async def on_initialize(_module: Any, context: Any, _setup: Any) -> None:
            inside.append(context.session.job_id)
            if len(inside) == 2:
                both_inside.set()
            await both_inside.wait()
            seen[context.session.job_id] = dict(RequestContext.current())

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        await asyncio.gather(
            stack.run("t-a", setup_a.id, mission_id="missions:a"),
            stack.run("t-b", setup_b.id, mission_id="missions:b"),
        )
        await stack.wait_task("t-a")
        await stack.wait_task("t-b")

        assert (seen["t-a"]["task_id"], seen["t-a"]["setup_id"], seen["t-a"]["mission_id"]) == (
            "t-a",
            setup_a.id,
            "missions:a",
        )
        assert (seen["t-b"]["task_id"], seen["t-b"]["setup_id"], seen["t-b"]["mission_id"]) == (
            "t-b",
            setup_b.id,
            "missions:b",
        )
