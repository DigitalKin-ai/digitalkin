"""``log_unhandled``: the done-callback that names a fire-and-forget task that died."""

from __future__ import annotations

import asyncio
import logging

import pytest

from digitalkin.core.resilience.task_supervisor import log_unhandled
from digitalkin.modules.tool_error import ToolError

pytestmark = [pytest.mark.timeout(10), pytest.mark.comp_core, pytest.mark.unit]


class Outcomes:
    """Coroutines for each way a background task can end."""

    @staticmethod
    async def crash() -> None:
        await asyncio.sleep(0)
        msg = "kaboom"
        raise RuntimeError(msg)

    @staticmethod
    async def crash_without_text() -> None:
        await asyncio.sleep(0)
        raise KeyError

    @staticmethod
    async def wait_forever() -> None:
        await asyncio.Event().wait()

    @staticmethod
    async def cancel_itself() -> None:
        await asyncio.sleep(0)
        raise asyncio.CancelledError

    @staticmethod
    async def return_cleanly() -> str:
        await asyncio.sleep(0)
        return "ok"


async def test_a_failed_task_is_logged_once_with_its_name_type_text_and_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.DEBUG, logger="digitalkin"):
        quiet = asyncio.create_task(Outcomes.return_cleanly(), name="quiet_daemon")
        loud = asyncio.create_task(Outcomes.crash(), name="loud_daemon")
        bare = asyncio.create_task(Outcomes.crash_without_text(), name="bare_daemon")
        for task in (quiet, loud, bare):
            task.add_done_callback(log_unhandled)
        await asyncio.gather(quiet, loud, bare, return_exceptions=True)
        await asyncio.sleep(0)

    records = [record for record in caplog.records if "Background task" in record.getMessage()]
    assert [(record.levelno, record.getMessage()) for record in records] == [
        (logging.ERROR, "Background task 'loud_daemon' failed with RuntimeError: kaboom"),
        (logging.ERROR, "Background task 'bare_daemon' failed with KeyError"),
    ]
    # The traceback of the task's own exception is attached, not the (empty) one of the callback.
    assert str(records[0].exc_info[1]) == "RuntimeError: kaboom"
    assert records[0].exc_info[2] is not None
    assert records[0].exc_info[2].tb_frame.f_code.co_name == "crash"


@pytest.mark.security
async def test_the_message_of_a_tool_error_stays_out_of_the_log(caplog: pytest.LogCaptureFixture) -> None:
    async def fails() -> None:
        await asyncio.sleep(0)
        msg = "Server says: pr1vate"
        raise ToolError(msg)

    with caplog.at_level(logging.INFO, logger="digitalkin"):
        task = asyncio.create_task(fails(), name="quoting_daemon")
        task.add_done_callback(log_unhandled)
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)

    assert "Background task 'quoting_daemon' failed with ToolError" in caplog.text
    assert ", in fails\n" in caplog.text
    assert "pr1vate" not in caplog.text


@pytest.mark.parametrize("ending", ["cancelled-from-outside", "cancelled-itself", "returned"])
async def test_cancellation_and_clean_exit_are_silent(caplog: pytest.LogCaptureFixture, ending: str) -> None:
    with caplog.at_level(logging.DEBUG, logger="digitalkin"):
        if ending == "cancelled-from-outside":
            task = asyncio.create_task(Outcomes.wait_forever(), name="daemon")
            await asyncio.sleep(0)
            task.cancel()
        elif ending == "cancelled-itself":
            task = asyncio.create_task(Outcomes.cancel_itself(), name="daemon")
        else:
            task = asyncio.create_task(Outcomes.return_cleanly(), name="daemon")
        task.add_done_callback(log_unhandled)
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.sleep(0)

    assert task.done()
    assert task.cancelled() == (ending != "returned")
    # Nothing from the callback, and nothing from the loop about the callback (asyncio logs a callback
    # that raised as "Exception in callback ..." with the task name cut out of the line).
    assert [(record.name, record.getMessage()) for record in caplog.records if record.levelno >= logging.WARNING] == []
