"""What the AG-UI mixin logs: identities, types and sizes, never what the user, the model or a tool wrote."""

from __future__ import annotations

import io
import logging
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.logger import logger as sdk_logger
from digitalkin.mixins.agui_mixin import AgUiMixin, AgUiRunState
from digitalkin.models.events import (
    AgentRunEvent,
    CustomEvent,
    MissionTitle,
    MissionTitleEvent,
    ReasoningContentDeltaEvent,
    RunCompletedEvent,
    RunContentEvent,
    RunErrorCode,
    RunErrorEvent,
    RunStartedEvent,
    SourceCitation,
    ToolCallStartedEvent,
    ToolInfo,
)

from digitalkin.modules.tool_error import ToolError
from tests.written_log import WrittenLog

if TYPE_CHECKING:
    from collections.abc import Iterator

    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins, pytest.mark.unit]


class _Trigger(AgUiMixin):
    """A trigger as a module writes it."""


@pytest.fixture
def logged() -> Iterator[io.StringIO]:
    """Everything the SDK logger renders at debug, tracebacks included, but for the lines that show content on purpose.

    Yields:
        The rendered lines.
    """
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.addFilter(WrittenLog.hides_content)
    previous = sdk_logger.level
    sdk_logger.addHandler(handler)
    sdk_logger.setLevel(logging.DEBUG)
    yield stream
    sdk_logger.removeHandler(handler)
    sdk_logger.setLevel(previous)


class TestNoContentInLogs:
    """``pr1vate`` stands for content; it reaches the wire or is dropped, and never a log line."""

    @staticmethod
    def _source(url: str = "https://docs.io/a") -> SourceCitation:
        return SourceCitation(url=f"{url}?token=pr1vate", title="pr1vate title", description="pr1vate text")

    async def test_a_source_over_the_cap(
        self, ctx: ModuleContext, logged: io.StringIO, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_AGUI_MAX_SOURCES", "1")
        run = AgUiRunState()

        await run.cite(ctx, self._source(), None)
        await run.cite(ctx, self._source("https://over.io/b"), None)

        assert "over.io" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_a_source_after_the_run_ended(self, ctx: ModuleContext, logged: io.StringIO) -> None:
        run = AgUiRunState()
        run.close()

        await run.cite(ctx, self._source(), None)

        assert "docs.io" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_a_truncated_source_with_an_empty_owner(
        self, ctx: ModuleContext, logged: io.StringIO, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_AGUI_MAX_SOURCE_TITLE_CHARS", "8")
        monkeypatch.setenv("DIGITALKIN_AGUI_MAX_SOURCE_DESCRIPTION_CHARS", "8")

        await AgUiRunState().cite(ctx, self._source(), "")

        assert "docs.io" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    @pytest.mark.parametrize(
        "value",
        [
            {"url": "ftp://docs.io/?token=pr1vate", "title": "pr1vate"},
            {"url": "https://docs.io/", "title": ["pr1vate"]},
            "pr1vate",
        ],
        ids=["scheme", "title-type", "not-an-object"],
    )
    async def test_an_invalid_source(self, ctx: ModuleContext, logged: io.StringIO, value: Any) -> None:
        await _Trigger().send_message(ctx, CustomEvent(name="source_citation", value=value))

        assert "ource citation" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_a_source_outside_any_run(self, ctx: ModuleContext, logged: io.StringIO) -> None:
        await _Trigger().send_message(ctx, CustomEvent(name="source_citation", value=self._source()))

        assert "docs.io" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_the_metadata_of_a_run(self, ctx: ModuleContext, logged: io.StringIO) -> None:
        trigger = _Trigger()

        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1", metadata={"name": "pr1vate"}))
        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1", metadata={"name": "pr1vate"}))
        await trigger.send_message(ctx, RunCompletedEvent(run_id="r1", metadata={"name": "pr1vate"}))

        assert "r1" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    @pytest.mark.parametrize("code", [RunErrorCode.RUN_CANCELLED, RunErrorCode.MODEL_TIMEOUT])
    async def test_the_message_of_a_run_error(self, ctx: ModuleContext, logged: io.StringIO, code: RunErrorCode) -> None:
        """The second error arrives on a closed run and is dropped."""
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))

        await trigger.send_message(ctx, RunErrorEvent(error_type=code, content="pr1vate"))
        await trigger.send_message(ctx, RunErrorEvent(error_type=code, content="pr1vate"))

        assert "already closed" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()

    async def test_the_value_of_a_custom_event(self, ctx: ModuleContext, logged: io.StringIO) -> None:
        await _Trigger().send_message(ctx, MissionTitleEvent(value=MissionTitle(title="pr1vate")))

        assert "pr1vate" not in logged.getvalue()


class TestRepeatedDrops:
    """A stream repeats the same drop: the first of each kind in a run warns, the next ones are debug."""

    async def test_a_stream_of_deltas_without_id(self, ctx: ModuleContext, sdk_log: Any) -> None:
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))

        for _ in range(5):
            await trigger.send_message(ctx, RunContentEvent(content="pr1vate"))
            await trigger.send_message(ctx, ReasoningContentDeltaEvent(delta="pr1vate"))

        warned, every = (
            [line for line in sdk_log.messages(level) if "it has no id" in line]
            for level in (logging.WARNING, logging.DEBUG)
        )
        assert [line.split()[1] for line in warned] == [
            AgentRunEvent.RUN_CONTENT.value,
            AgentRunEvent.REASONING_CONTENT_DELTA.value,
        ]
        assert len(every) == 10

    async def test_each_run_warns_again_and_no_run_always_does(self, ctx: ModuleContext, sdk_log: Any) -> None:
        trigger = _Trigger()

        for _ in range(2):
            await trigger.send_message(ctx, RunContentEvent(content="x"))
        for run_id in ("r1", "r2"):
            await trigger.send_message(ctx, RunStartedEvent(run_id=run_id, thread_id="t1"))
            for _ in range(2):
                await trigger.send_message(ctx, RunContentEvent(content="x"))

        assert sum("it has no id" in line for line in sdk_log.messages(logging.WARNING)) == 4

    async def test_sources_after_the_run_ended(self, ctx: ModuleContext, sdk_log: Any) -> None:
        run = AgUiRunState(run_id="r1")
        run.close()

        for index in range(3):
            await run.cite(ctx, SourceCitation(url=f"https://docs.io/{index}"), None)

        assert sdk_log.messages(logging.WARNING) == [
            "Source from docs.io dropped: AG-UI run r1 is already closed (running)"
        ]
        assert sum("already closed" in line for line in sdk_log.messages(logging.DEBUG)) == 3


class TestMissionTitleFailure:
    """A failing title hook is logged with its frames, never with the title nor the text of a ToolError."""

    @pytest.mark.parametrize("answer", [["pr1vate"], ToolError("Server says: pr1vate")], ids=["invalid", "tool-error"])
    async def test_the_title_stays_out(self, ctx: ModuleContext, logged: io.StringIO, answer: Any) -> None:
        async def hook(_: ModuleContext) -> Any:
            if isinstance(answer, Exception):
                raise answer
            return answer

        await AgUiRunState().title(ctx, hook)

        assert "Mission title hook failed (attempt 1/3)" in logged.getvalue()
        assert "Traceback" in logged.getvalue()
        assert "pr1vate" not in logged.getvalue()


class TestEventNames:
    """``use_enum_values`` makes an ``event`` given by the caller a plain string: a log line reads both forms."""

    async def test_an_event_name_given_as_a_string(self, ctx: ModuleContext, logged: io.StringIO) -> None:
        trigger = _Trigger()

        await trigger.send_message(ctx, RunStartedEvent(event=AgentRunEvent.RUN_STARTED, run_id="r1", thread_id="t1"))
        await trigger.send_message(
            ctx,
            ToolCallStartedEvent(event=AgentRunEvent.TOOL_CALL_STARTED, tool=ToolInfo(tool_call_id="call-1")),
        )

        assert "Event tool_call_started of tool call call-1 dropped: it has no tool name" in logged.getvalue()


class TestLoggerUsed:
    """The mixin logs through the SDK logger; ``callbacks.logger`` belongs to the module."""

    async def test_no_agui_log_goes_to_the_callbacks_logger(
        self, ctx: ModuleContext, logged: io.StringIO, caplog: pytest.LogCaptureFixture
    ) -> None:
        trigger = _Trigger()

        with caplog.at_level(logging.DEBUG, logger="tests.mixins.callbacks"):
            await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
            await trigger.send_message(ctx, RunCompletedEvent(run_id="r1"))

        assert "r1" in logged.getvalue()
        assert [record for record in caplog.records if record.name == "tests.mixins.callbacks"] == []
