"""The ``mission_title`` custom event and the mission record behind it.

The trigger proposes a title through ``AgUiMixin.mission_title``; ``AgUiRunState.title`` reads the
mission record, asks the hook until the mission has a title or its attempts are spent, emits one
``CUSTOM`` frame and records the outcome. It runs as a task beside the run: ``RUN_FINISHED`` waits
for it, ``RUN_ERROR`` and a cancel abort it. The record lives in a backend-shaped storage
(``StructStorage``: payloads cross a protobuf ``Struct``, an absent record is not updatable).
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

import pytest
from pydantic import ValidationError

from digitalkin.mixins.agui_mixin import AgUiMixin
from digitalkin.models.events import MissionTitle, RunCompletedEvent, RunErrorCode, RunErrorEvent, RunStartedEvent
from digitalkin.models.services.storage import MissionRecord
from digitalkin.services.storage.exceptions import StorageServiceError
from tests.mixins.agui_harness import Contexts, Front, StructStorage, Wire

if TYPE_CHECKING:
    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins]


class _Untitled(AgUiMixin):
    """Trigger that keeps the default hook."""


class _Titled(AgUiMixin):
    """Trigger whose hook answers from a script, one entry per call; an exception entry is raised."""

    def __init__(self, *answers: Any) -> None:
        super().__init__()
        self.answers = list(answers)
        self.calls = 0

    async def mission_title(self, context: Any) -> str | None:
        self.calls += 1
        answer = self.answers[min(self.calls, len(self.answers)) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer


class _Gated(AgUiMixin):
    """Trigger whose hook blocks until ``release`` is set."""

    def __init__(self) -> None:
        super().__init__()
        self.entered = asyncio.Event()
        self.release = asyncio.Event()

    async def mission_title(self, context: Any) -> str | None:
        self.entered.set()
        await self.release.wait()
        return "Late title"


class _Mission:
    """Shortcuts over the run and the stored mission record."""

    @staticmethod
    async def seed(ctx: ModuleContext, title: str | None, attempts: int) -> None:
        await ctx.storage.store("mission", "mission", {"title": title, "title_attempts": attempts})
        ctx.storage.calls.clear()  # type: ignore[attr-defined]

    @staticmethod
    def stored(ctx: ModuleContext) -> MissionRecord | None:
        return ctx.storage.stored("mission", "mission")  # type: ignore[attr-defined]

    @staticmethod
    async def start(trigger: AgUiMixin, ctx: ModuleContext) -> None:
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))

    @staticmethod
    async def run(trigger: AgUiMixin, ctx: ModuleContext) -> None:
        """One whole run: started, titled, completed."""
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1"))

    @staticmethod
    def titles(wire: Wire) -> list[Any]:
        """Every ``CUSTOM`` event on the wire, checked to be a ``mission_title`` and reduced to its value."""
        events = wire.of("CUSTOM")
        assert all(set(event) == {"type", "name", "value"} and event["name"] == "mission_title" for event in events)
        return [event["value"] for event in events]


@pytest.mark.contract
class TestMissionTitleAttempts:
    """Which runs ask the hook, what is emitted, and what the mission record holds afterwards."""

    @pytest.mark.parametrize(
        ("before", "answer", "calls", "emitted", "after"),
        [
            pytest.param(
                None,
                "Quarterly report",
                1,
                [{"title": "Quarterly report"}],
                ("Quarterly report", 1),
                id="first-run-titles",
            ),
            pytest.param(
                (None, 1), "Second try", 1, [{"title": "Second try"}], ("Second try", 2), id="titled-on-a-later-attempt"
            ),
            pytest.param(
                (None, 2),
                "Just in time",
                1,
                [{"title": "Just in time"}],
                ("Just in time", 3),
                id="titled-on-the-last-attempt",
            ),
            pytest.param(("Kept title", 1), "Other title", 0, [], ("Kept title", 1), id="already-titled"),
            pytest.param(("Kept title", 0), "Other title", 0, [], ("Kept title", 0), id="titled-by-someone-else"),
            pytest.param((None, 3), "Too late", 0, [], (None, 3), id="attempts-spent"),
            pytest.param((None, 7), "Too late", 0, [], (None, 7), id="attempts-over-the-limit"),
            pytest.param(None, None, 1, [], (None, 1), id="nothing-to-say-yet"),
            pytest.param((None, 1), "", 1, [], (None, 2), id="empty-string-is-no-title"),
            pytest.param((None, 2), None, 1, [{"title": None}], (None, 3), id="last-attempt-emits-null"),
            pytest.param((None, 2), "", 1, [{"title": None}], (None, 3), id="last-attempt-empty-string-emits-null"),
            pytest.param((None, 1), RuntimeError("title model down"), 1, [], (None, 2), id="raising-hook-counts"),
            pytest.param(
                (None, 2),
                RuntimeError("title model down"),
                1,
                [{"title": None}],
                (None, 3),
                id="raising-hook-on-last-attempt",
            ),
            pytest.param(None, 42, 1, [], (None, 1), id="not-a-string-counts"),
            pytest.param((None, 2), ["a", "list"], 1, [{"title": None}], (None, 3), id="not-a-string-on-last-attempt"),
        ],
    )
    async def test_one_run_against_a_stored_mission(
        self,
        ctx: ModuleContext,
        wire: Wire,
        before: tuple[str | None, int] | None,
        answer: Any,
        calls: int,
        emitted: list[dict[str, Any]],
        after: tuple[str | None, int],
    ) -> None:
        if before is not None:
            await _Mission.seed(ctx, *before)
        trigger = _Titled(answer)

        await _Mission.run(trigger, ctx)

        assert trigger.calls == calls
        assert _Mission.titles(wire) == emitted
        assert _Mission.stored(ctx) == MissionRecord(title=after[0], title_attempts=after[1])
        assert ctx.agui_run.title_task.exception() is None
        assert Front().replay(wire).terminal == "RUN_FINISHED"
        if not calls:
            assert ctx.storage.calls == [("read", "mission")]

    @pytest.mark.parametrize("answer", [None, ""], ids=["none", "empty-string"])
    async def test_having_nothing_to_say_yet_is_an_answer_not_a_hook_failure(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, answer: str | None
    ) -> None:
        """``Return None (or an empty string) when there is not enough context yet``: no error is logged for it."""
        await _Mission.run(_Titled(answer), ctx)

        assert _Mission.stored(ctx) == MissionRecord(title=None, title_attempts=1)
        assert [message for message in sdk_log.messages(logging.WARNING) if "Mission title" in message] == []

    async def test_a_raising_hook_is_logged_with_its_attempt(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any
    ) -> None:
        await _Mission.seed(ctx, None, 1)

        await _Mission.run(_Titled(RuntimeError("title model down")), ctx)

        assert [m for m in sdk_log.messages(logging.ERROR) if m.startswith("Mission title hook failed")] == [
            "Mission title hook failed (attempt 2/3)"
        ]

    async def test_the_default_hook_starts_no_task_and_reads_nothing(self, ctx: ModuleContext, wire: Wire) -> None:
        await _Mission.run(_Untitled(), ctx)

        assert ctx.agui_run.title_task is None
        assert wire.types == ["RUN_STARTED", "STATE_SNAPSHOT", "STATE_DELTA", "RUN_FINISHED"]
        assert ctx.storage.calls == []

    async def test_attempts_accumulate_over_runs_until_one_null_title(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = _Titled(None)

        for _ in range(5):
            await _Mission.run(trigger, ctx)

        assert trigger.calls == 3
        assert _Mission.titles(wire) == [{"title": None}]
        assert _Mission.stored(ctx) == MissionRecord(title=None, title_attempts=3)
        assert wire.types.index("CUSTOM") > [i for i, kind in enumerate(wire.types) if kind == "RUN_STARTED"][2]

    async def test_a_title_found_on_a_later_run_ends_the_asking(self, ctx: ModuleContext, wire: Wire) -> None:
        first = _Titled(None, RuntimeError("down"), "Quarterly report", "Never asked")

        for _ in range(5):
            await _Mission.run(first, ctx)
        await _Mission.run(_Titled("Another trigger's idea"), ctx)

        assert first.calls == 3
        assert _Mission.titles(wire) == [{"title": "Quarterly report"}]
        assert _Mission.stored(ctx) == MissionRecord(title="Quarterly report", title_attempts=3)

    async def test_the_attempt_budget_follows_its_environment_variable(
        self, ctx: ModuleContext, wire: Wire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_AGUI_MISSION_TITLE_ATTEMPTS", "1")
        trigger = _Titled(None)

        await _Mission.run(trigger, ctx)
        await _Mission.run(trigger, ctx)

        assert trigger.calls == 1
        assert _Mission.titles(wire) == [{"title": None}]
        assert _Mission.stored(ctx) == MissionRecord(title=None, title_attempts=1)

    async def test_each_mission_has_its_own_title_and_budget(self, wire: Wire) -> None:
        mine = Contexts.build(wire, mission_id="missions:m1")
        other_wire = Wire()
        other = Contexts.build(other_wire, job_id="task-2", mission_id="missions:m2")
        await _Mission.seed(other, None, 2)

        await _Mission.run(_Titled("Mine"), mine)
        await _Mission.run(_Titled(None), other)

        assert (_Mission.titles(wire), _Mission.titles(other_wire)) == ([{"title": "Mine"}], [{"title": None}])
        assert _Mission.stored(mine) == MissionRecord(title="Mine", title_attempts=1)
        assert _Mission.stored(other) == MissionRecord(title=None, title_attempts=3)


@pytest.mark.lifecycle
class TestMissionTitleTask:
    """The title runs beside the run: started with it, awaited by its completion, aborted by its failure."""

    async def test_run_started_does_not_wait_for_the_hook(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = _Gated()

        await _Mission.start(trigger, ctx)
        await trigger.entered.wait()

        assert wire.types == ["RUN_STARTED", "STATE_SNAPSHOT"]
        assert not ctx.agui_run.title_task.done()
        trigger.release.set()
        await ctx.agui_run.title_task
        assert _Mission.titles(wire) == [{"title": "Late title"}]

    async def test_run_finished_waits_and_the_title_precedes_the_ending(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = _Gated()
        await _Mission.start(trigger, ctx)
        await trigger.entered.wait()

        completing = asyncio.create_task(trigger.send_message(ctx, RunCompletedEvent(run_id="r1")))
        for _ in range(5):
            await asyncio.sleep(0)
        assert wire.types == ["RUN_STARTED", "STATE_SNAPSHOT"]
        assert ctx.agui_run.open is True
        trigger.release.set()
        await completing

        assert wire.types == ["RUN_STARTED", "STATE_SNAPSHOT", "CUSTOM", "STATE_DELTA", "RUN_FINISHED"]
        assert _Mission.stored(ctx) == MissionRecord(title="Late title", title_attempts=1)
        assert Front().replay(wire).terminal == "RUN_FINISHED"

    @pytest.mark.parametrize("ending", ["run-error", "module-failure", "user-cancel", "agent-cancel"])
    async def test_a_run_that_fails_or_is_cancelled_aborts_its_title(
        self, ctx: ModuleContext, wire: Wire, ending: str
    ) -> None:
        trigger = _Gated()
        await _Mission.start(trigger, ctx)
        await trigger.entered.wait()
        task = ctx.agui_run.title_task

        if ending == "run-error":
            await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.MODEL_TIMEOUT, content="slow"))
        elif ending == "module-failure":
            await ctx.agui_run.fail(ctx, "module execution failed", RunErrorCode.MODULE_FAILED)
        elif ending == "user-cancel":
            await ctx.agui_run.cancel(ctx, "signal_service_cancel")
        else:
            await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.RUN_CANCELLED, content="stop"))
        trigger.release.set()

        with pytest.raises(asyncio.CancelledError):
            await task
        assert _Mission.titles(wire) == []
        assert wire.types[-1] in {"RUN_ERROR", "RUN_FINISHED"}
        assert _Mission.stored(ctx) is None
        assert ("store", "mission") not in ctx.storage.calls

    async def test_a_new_run_aborts_the_previous_title_and_titles_once(self, ctx: ModuleContext, wire: Wire) -> None:
        trigger = _Gated()
        await _Mission.start(trigger, ctx)
        await trigger.entered.wait()
        previous = ctx.agui_run.title_task

        await _Mission.start(trigger, ctx)
        trigger.release.set()
        await ctx.agui_run.title_task

        with pytest.raises(asyncio.CancelledError):
            await previous
        assert ctx.agui_run.title_task is not previous
        assert _Mission.titles(wire) == [{"title": "Late title"}]
        assert _Mission.stored(ctx) == MissionRecord(title="Late title", title_attempts=1)

    async def test_a_title_arriving_after_the_run_was_closed_is_not_sent(self, ctx: ModuleContext, wire: Wire) -> None:
        """``ModuleContext.cleanup`` closes a run left open without ending it: nothing may follow."""
        trigger = _Gated()
        await _Mission.start(trigger, ctx)
        await trigger.entered.wait()

        ctx.agui_run.close()
        trigger.release.set()
        await ctx.agui_run.title_task

        assert wire.types == ["RUN_STARTED", "STATE_SNAPSHOT"]
        assert _Mission.stored(ctx) is None

    async def test_a_slow_hook_costs_one_attempt_and_does_not_hold_the_run(
        self, ctx: ModuleContext, wire: Wire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_AGUI_MISSION_TITLE_TIMEOUT", "0.02")
        trigger = _Gated()

        await asyncio.wait_for(_Mission.run(trigger, ctx), timeout=5)

        assert trigger.entered.is_set()
        assert ctx.agui_run.title_task.exception() is None
        assert _Mission.titles(wire) == []
        assert wire.types[-1] == "RUN_FINISHED"
        assert _Mission.stored(ctx) == MissionRecord(title=None, title_attempts=1)


@pytest.mark.edge_case
class TestMissionTitleStorageFailures:
    """The title is best effort: a storage outage never fails the run and never emits a guess."""

    async def test_an_unreadable_mission_record_means_no_hook_call_and_no_title(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any
    ) -> None:
        ctx.storage.failing["read"] = StorageServiceError("ReadRecord failed: UNAVAILABLE")
        trigger = _Titled("Quarterly report")

        await _Mission.run(trigger, ctx)

        assert trigger.calls == 0
        assert _Mission.titles(wire) == []
        assert wire.types[-1] == "RUN_FINISHED"
        assert ctx.agui_run.state["run"]["status"] == "completed"
        assert "Titling the mission failed" in sdk_log.messages(logging.ERROR)

    async def test_a_title_that_cannot_be_recorded_is_still_sent_once_and_asked_again_next_run(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        ctx.storage.failing["update"] = StorageServiceError("UpdateRecord failed: UNAVAILABLE")
        trigger = _Titled("Quarterly report")

        await _Mission.run(trigger, ctx)
        assert _Mission.titles(wire) == [{"title": "Quarterly report"}]
        assert _Mission.stored(ctx) is None
        assert wire.types[-1] == "RUN_FINISHED"

        del ctx.storage.failing["update"]
        await _Mission.run(trigger, ctx)

        assert trigger.calls == 2
        assert _Mission.stored(ctx) == MissionRecord(title="Quarterly report", title_attempts=1)

    async def test_an_attempt_that_cannot_be_counted_does_not_fail_the_run(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        await _Mission.seed(ctx, None, 1)
        ctx.storage.failing["update"] = StorageServiceError("UpdateRecord failed: UNAVAILABLE")

        await _Mission.run(_Titled(None), ctx)

        assert _Mission.titles(wire) == []
        assert _Mission.stored(ctx) == MissionRecord(title=None, title_attempts=1)
        assert Front().replay(wire).terminal == "RUN_FINISHED"

    async def test_a_record_written_through_the_backend_reads_back_as_integers(self) -> None:
        """Guards the double: a ``Struct`` turns 2 into 2.0, and the record must still validate."""
        storage = StructStorage()
        await storage.store("mission", "mission", {"title": None, "title_attempts": 2})

        record = await storage.read("mission", "mission")

        assert record is not None
        assert record.data == MissionRecord(title=None, title_attempts=2)
        assert type(record.data.title_attempts) is int


@pytest.mark.validation
class TestMissionTitleModels:
    """The shapes the event and the record refuse."""

    def test_an_empty_title_is_refused_and_null_is_the_only_way_to_say_none(self) -> None:
        with pytest.raises(ValidationError):
            MissionTitle(title="")
        with pytest.raises(ValidationError):
            MissionTitle()  # type: ignore[call-arg]
        assert MissionTitle(title=None).model_dump(mode="json") == {"title": None}

    @pytest.mark.parametrize("attempts", [-1, 1.5, "many"])
    def test_a_mission_record_refuses_attempts_that_are_not_a_count(self, attempts: Any) -> None:
        with pytest.raises(ValidationError):
            MissionRecord(title_attempts=attempts)
