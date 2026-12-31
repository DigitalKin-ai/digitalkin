"""What the debug log tells of the outputs of a task: each of them, without a line per piece of a stream."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from pydantic import RootModel

from digitalkin.core.task_manager.output_trace import OutputTrace
from tests.core.runner_harness import RunnerStack
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_core, pytest.mark.unit]


class Output(RootModel[dict[str, Any]]):
    """An output of a module."""


class TestOutputTrace:
    """The lines of a stream."""

    @staticmethod
    def _told(*roots: dict[str, Any], close: bool = True) -> list[str]:
        """Trace outputs.

        Returns:
            The lines written.
        """
        trace = OutputTrace({"task_id": "t1"})
        with WrittenLog() as log:
            for seq, root in enumerate(roots, 1):
                trace.add(seq, Output(root), {"root": root})
            if close:
                trace.close()
        assert all(record.__dict__["task_id"] == "t1" for record in log.records)
        return [text for _level, text in log.lines]

    @staticmethod
    def _event(kind: str, **fields: str) -> dict[str, Any]:
        return {"protocol": f"agui_{kind.lower()}", "event": {"type": kind, "messageId": "m1", **fields}}

    def test_a_streamed_text_is_told_whole_with_the_event_that_ends_it(self) -> None:
        pieces = [self._event("TEXT_MESSAGE_CONTENT", delta=piece) for piece in ("Herons ", "nest ", "in reeds")]

        lines = self._told(self._event("TEXT_MESSAGE_START"), *pieces, self._event("TEXT_MESSAGE_END"))

        assert len(lines) == 2
        assert lines[1].startswith("DEBUG Output 5 sent to the client: ")
        assert lines[1].endswith('which ends "Herons nest in reeds"')

    def test_a_text_cut_before_its_end_is_told_at_the_end_of_the_stream(self) -> None:
        lines = self._told(self._event("TEXT_MESSAGE_CONTENT", delta="Herons "))

        assert lines == ['DEBUG Sent to the client in m1, never ended: "Herons "']

    def test_a_row_of_the_same_kind_is_told_in_two_lines(self) -> None:
        lines = self._told(*({"protocol": "chunk", "text": f"piece {rank}"} for rank in range(50)))

        assert len(lines) == 2
        assert "piece 0" in lines[0]
        assert lines[1].startswith("DEBUG Then 49 more of the same kind, assembled: ")
        assert "piece 1" in lines[1]

    def test_a_text_streamed_in_a_row_reads_whole(self) -> None:
        words = [f"word{rank} " for rank in range(60)]
        lines = self._told(
            *({"protocol": "chunk", "id": f"c{rank}", "state": "on", "text": word} for rank, word in enumerate(words))
        )

        assert "".join(words[1:]) in lines[1]
        assert '"id": "c59"' in lines[1]
        assert '"state": "on"' in lines[1]

    def test_a_text_sent_whole_again_each_time_is_told_once(self) -> None:
        said = "Herons nest in reeds"
        lines = self._told(*({"protocol": "chunk", "text": said[:end]} for end in range(1, len(said) + 1)))

        assert lines[1].count("Herons") == 1
        assert said in lines[1]

    def test_a_last_output_without_a_text_loses_none(self) -> None:
        pieces = [{"protocol": "chunk", "text": piece} for piece in ("The ", "heron ", "nests.")]
        whole = [{"protocol": "chunk", "text": said} for said in ("The ", "The heron", "The heron nests.")]

        for last in ({"done": True}, {"text": None, "done": True}, {"text": "", "done": True}):
            for row, told in ((pieces, '"heron nests."'), (whole, '"The heron nests."')):
                lines = self._told(*row, {"protocol": "chunk", **last})
                assert told in lines[1], (last, lines[1])
                assert '"done": true' in lines[1]

    def test_a_long_row_is_not_kept_whole(self) -> None:
        lines = self._told(*({"protocol": "chunk", "text": "x"} for _ in range(101)), close=False)

        assert len(lines) == 2

    def test_the_secrets_of_an_output_are_masked(self) -> None:
        lines = self._told({"protocol": "done", "api_key": "sk-live-9f8e7d6c5b4a3210", "text": "Reeds"})

        assert "Reeds" in lines[0]
        assert "9f8e7d6c" not in lines[0]


class TestCutStream:
    """A stream the gateway ended itself, its client gone."""

    async def test_what_waited_for_the_end_of_the_stream_is_told_with_the_run(self) -> None:
        async with RunnerStack.open(pytest.MonkeyPatch()) as stack:

            async def script(_input: Any, _setup: Any, context: Any) -> None:
                for word in ("Herons ", "nest ", "in reeds"):
                    await stack.emit(context, word)
                stack.runner._ended_streams.add("tasks:t1")

            stack.script = script  # type: ignore[method-assign]
            setup = await stack.create_setup("s", {})
            await stack.seed_claim("tasks:t1")
            with WrittenLog() as log:
                await stack.run("tasks:t1", setup.id)
                await stack.wait_task("tasks:t1")
                await asyncio.sleep(0)

        rows = [text for _level, text in log.lines if text.startswith("DEBUG Then ")]
        assert len(rows) == 1
        assert "nest in reeds" in rows[0]
