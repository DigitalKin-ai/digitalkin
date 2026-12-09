"""SingleJobManager in-memory output queue: the default callback and its backpressure strategies.

Contract (``SingleJobManager.add_to_queue``): BLOCK awaits with a timeout and raises a retryable ``ToolError``
coded ``BACKPRESSURE_TIMEOUT`` if the queue stays full; DROP_OLDEST waits briefly, then drops the oldest message to make room; REJECT discards the
new message when full; writes are rejected once the stream is closed or the session is gone. ``CLAUDE.md``:
every dropped item is logged with its content. ``preload_instance(callback=None)`` wires this queue.

Sessions are real ones, created by running a real module through ``preload_instance`` / ``run_instance``;
queues are filled to their real bound (1000), nothing is resized by hand.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import TYPE_CHECKING, Any

import pytest

from digitalkin.core.job_manager import single_job_manager
from digitalkin.models.core.job_manager_models import BackpressureStrategy
from digitalkin.modules.tool_error import ToolError
from tests.core.runner_harness import RunnerStack, ScriptOutput, ScriptOutputTrigger

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from digitalkin.core.task_manager.task_session import TaskSession

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    async with RunnerStack.open(monkeypatch) as opened:
        yield opened


def _strategy(
    stack: RunnerStack, monkeypatch: pytest.MonkeyPatch, strategy: BackpressureStrategy | None, timeout: float = 5.0
) -> None:
    env = {"DIGITALKIN_JOB_MANAGER_BACKPRESSURE_TIMEOUT": str(timeout)}
    if strategy is None:
        monkeypatch.delenv("DIGITALKIN_JOB_MANAGER_BACKPRESSURE_STRATEGY", raising=False)
    else:
        env["DIGITALKIN_JOB_MANAGER_BACKPRESSURE_STRATEGY"] = strategy.value
    stack.configure(monkeypatch, env)


async def _queue_session(stack: RunnerStack, job_id: str | None = None) -> TaskSession:
    """Start a real task whose outputs go to the in-memory queue and which then idles.

    Returns:
        The task's live session.
    """
    setup_data = await stack.module_class.create_setup_model({})
    module, assigned_id, callback = await stack.job_manager.preload_instance(
        setup_data, "missions:m1", "setups:s1", "setup_versions:v1", job_id=job_id
    )
    input_data = stack.module_class.create_input_model({"root": {"protocol": "script"}})
    await stack.job_manager.run_instance(module, assigned_id, "missions:m1", input_data, setup_data, callback)
    return stack.job_manager.tasks_sessions[assigned_id]


def _fill(session: TaskSession) -> list[dict[str, int]]:
    items = [{"old": index} for index in range(session.queue.maxsize)]
    for item in items:
        session.queue.put_nowait(item)
    return items


def _drain(session: TaskSession) -> list[Any]:
    return [session.queue.get_nowait() for _ in range(session.queue.qsize())]


def _out(value: Any) -> ScriptOutput:
    return ScriptOutput(root=ScriptOutputTrigger(value=value))


def _values(items: list[Any]) -> list[Any]:
    return [item["root"]["value"] if "root" in item else item for item in items]


@pytest.fixture
def idle_script(stack: RunnerStack) -> asyncio.Event:
    """Make the module wait until the returned event is set, so its session stays alive."""
    release = asyncio.Event()

    async def script(_input: Any, _setup: Any, _context: Any) -> None:
        await release.wait()

    stack.script = script
    return release


@pytest.mark.unit
class TestDefaultCallback:
    """``preload_instance(callback=None)`` wires the module to its own session queue."""

    async def test_module_outputs_land_in_its_session_queue_in_order_and_not_in_redis(self, stack: RunnerStack) -> None:
        release = asyncio.Event()
        emitted = asyncio.Event()

        async def script(input_data: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, f"{input_data.text}-1")
            await stack.emit(context, {"nested": [1, 2.5, None]})
            emitted.set()
            await release.wait()

        stack.script = script
        setup_data = await stack.module_class.create_setup_model({})
        jm = stack.job_manager
        module_a, id_a, callback_a = await jm.preload_instance(setup_data, "missions:m1", "setups:s1", "sv:1")
        module_b, id_b, callback_b = await jm.preload_instance(
            setup_data, "missions:m1", "setups:s1", "sv:1", job_id="given-job-id"
        )
        input_a = stack.module_class.create_input_model({"root": {"protocol": "script", "text": "a"}})
        input_b = stack.module_class.create_input_model({"root": {"protocol": "script", "text": "b"}})
        assert await jm.run_instance(module_b, id_b, "missions:m1", input_b, setup_data, callback_b) == "given-job-id"
        await emitted.wait()
        emitted.clear()
        await jm.run_instance(module_a, id_a, "missions:m1", input_a, setup_data, callback_a)
        await emitted.wait()

        assert str(uuid.UUID(id_a)) == id_a, "without a job_id the manager assigns a UUID"
        assert id_b == "given-job-id"
        assert _values(_drain(jm.tasks_sessions[id_a])) == ["a-1", {"nested": [1, 2.5, None]}]
        assert _values(_drain(jm.tasks_sessions[id_b])) == ["b-1", {"nested": [1, 2.5, None]}]
        assert stack.redis.round_trips == []
        assert await jm.list_modules() == {
            id_b: {"name": "runner_script", "status": module_b.status, "class": "_ScriptModule"},
            id_a: {"name": "runner_script", "status": module_a.status, "class": "_ScriptModule"},
        }
        release.set()


@pytest.mark.edge_case
class TestBlock:
    """BLOCK (the default): the producer waits for room, bounded by ``backpressure_timeout``."""

    @pytest.mark.parametrize("strategy", [BackpressureStrategy.BLOCK, None], ids=["block", "env-unset"])
    async def test_full_queue_blocks_until_a_consumer_makes_room_and_nothing_is_lost(
        self,
        stack: RunnerStack,
        monkeypatch: pytest.MonkeyPatch,
        idle_script: asyncio.Event,
        strategy: BackpressureStrategy | None,
    ) -> None:
        _strategy(stack, monkeypatch, strategy, timeout=5.0)
        session = await _queue_session(stack)
        old = _fill(session)

        writer = asyncio.create_task(stack.job_manager.add_to_queue(session.task_id, _out("new")))
        await asyncio.sleep(0.05)
        assert not writer.done(), "a full queue must hold the producer back"
        assert session.queue.qsize() == 1000
        taken = session.queue.get_nowait()
        await writer

        assert taken == old[0]
        rest = _drain(session)
        assert rest[:-1] == old[1:]
        assert rest[-1]["root"]["value"] == "new"
        idle_script.set()

    async def test_queue_still_full_past_the_timeout_raises_and_keeps_the_queue_intact(
        self,
        stack: RunnerStack,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        idle_script: asyncio.Event,
    ) -> None:
        """A distinct failure: the module (and its caller) can tell a full queue from its own timeout."""
        _strategy(stack, monkeypatch, BackpressureStrategy.BLOCK, timeout=0.05)
        session = await _queue_session(stack)
        old = _fill(session)

        with caplog.at_level("WARNING"), pytest.raises(ToolError) as raised:
            await stack.job_manager.add_to_queue(session.task_id, _out("private reply"))

        assert raised.value.message == "BACKPRESSURE_TIMEOUT: the output queue stayed full for 0.05s"
        assert raised.value.retryable is True
        assert not isinstance(raised.value, TimeoutError)
        assert _drain(session) == old
        dropped = [r for r in caplog.records if r.getMessage().startswith("[VALIDATE QUEUE-BLOCK-TIMEOUT-CODED]")]
        size = len(json.dumps(_out("private reply").model_dump(mode="json")))
        assert [r.getMessage() for r in dropped] == [
            f"[VALIDATE QUEUE-BLOCK-TIMEOUT-CODED] queue full for 0.05s, output dropped: ScriptOutput bytes={size}"
        ]
        assert dropped[0].task_id == session.task_id  # type: ignore[attr-defined]
        assert "private reply" not in caplog.text
        idle_script.set()


@pytest.mark.edge_case
class TestDropOldest:
    """DROP_OLDEST: wait briefly, then make room by dropping the head."""

    @pytest.fixture
    def brief_wait(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Shrink the fixed 5 s "wait briefly" of DROP_OLDEST to 50 ms; every other timeout is untouched."""
        real_wait_for = asyncio.wait_for

        async def wait_for(awaitable: Any, timeout: float | None) -> Any:
            return await real_wait_for(awaitable, 0.05 if timeout == 5.0 else timeout)  # ruff: ignore[float-equality-comparison]

        monkeypatch.setattr(single_job_manager.asyncio, "wait_for", wait_for)

    async def test_full_queue_loses_exactly_its_head_and_logs_it_by_protocol_and_size(
        self,
        stack: RunnerStack,
        monkeypatch: pytest.MonkeyPatch,
        idle_script: asyncio.Event,
        brief_wait: None,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The dropped output is named, never dumped: a module output can hold what a user typed."""
        _strategy(stack, monkeypatch, BackpressureStrategy.DROP_OLDEST)
        session = await _queue_session(stack)
        old = [_out("private head").model_dump(mode="json"), *({"old": i} for i in range(1, session.queue.maxsize))]
        for item in old:
            session.queue.put_nowait(item)

        with caplog.at_level("WARNING"):
            await stack.job_manager.add_to_queue(session.task_id, _out("newest"))

        rest = _drain(session)
        assert len(rest) == 1000
        assert rest[:-1] == old[1:], "only the oldest goes; the order of the rest is kept"
        assert rest[-1]["root"]["value"] == "newest"
        dropped = [r for r in caplog.records if r.getMessage().startswith("[VALIDATE QUEUE-DROP-OLDEST-BY-SIZE]")]
        assert [r.getMessage() for r in dropped] == [
            (
                "[VALIDATE QUEUE-DROP-OLDEST-BY-SIZE] queue full, oldest output dropped: "
                f"protocol=script_out bytes={len(json.dumps(old[0]))}"
            )
        ]
        assert dropped[0].task_id == session.task_id  # type: ignore[attr-defined]
        assert "private head" not in caplog.text
        idle_script.set()

    async def test_room_made_during_the_brief_wait_means_nothing_is_dropped(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch, idle_script: asyncio.Event
    ) -> None:
        _strategy(stack, monkeypatch, BackpressureStrategy.DROP_OLDEST)
        session = await _queue_session(stack)
        old = _fill(session)

        writer = asyncio.create_task(stack.job_manager.add_to_queue(session.task_id, _out("newest")))
        await asyncio.sleep(0.02)
        consumed = session.queue.get_nowait()
        await writer

        rest = _drain(session)
        assert consumed == old[0]
        assert rest[:-1] == old[1:]
        assert rest[-1]["root"]["value"] == "newest"
        idle_script.set()


@pytest.mark.edge_case
class TestReject:
    """REJECT: never waits; a full queue discards the new message."""

    async def test_full_queue_discards_the_new_message_at_once_and_logs_it_by_type_and_size(
        self,
        stack: RunnerStack,
        monkeypatch: pytest.MonkeyPatch,
        idle_script: asyncio.Event,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        _strategy(stack, monkeypatch, BackpressureStrategy.REJECT)
        session = await _queue_session(stack)
        old = _fill(session)

        with caplog.at_level("WARNING"):
            await asyncio.wait_for(stack.job_manager.add_to_queue(session.task_id, _out("refused-payload")), 0.5)

        assert _drain(session) == old
        rejected = [r for r in caplog.records if r.getMessage().startswith("[VALIDATE QUEUE-REJECT-BY-SIZE]")]
        size = len(json.dumps(_out("refused-payload").model_dump(mode="json")))
        assert [r.getMessage() for r in rejected] == [
            f"[VALIDATE QUEUE-REJECT-BY-SIZE] queue full, new output rejected: ScriptOutput bytes={size}"
        ]
        assert rejected[0].task_id == session.task_id  # type: ignore[attr-defined]
        assert "refused-payload" not in caplog.text
        idle_script.set()

    async def test_one_free_slot_takes_one_message_then_rejects_the_next(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch, idle_script: asyncio.Event
    ) -> None:
        _strategy(stack, monkeypatch, BackpressureStrategy.REJECT)
        session = await _queue_session(stack)
        old = _fill(session)
        session.queue.get_nowait()

        await stack.job_manager.add_to_queue(session.task_id, _out("fits"))
        await stack.job_manager.add_to_queue(session.task_id, _out("does not fit"))

        rest = _drain(session)
        assert rest[:-1] == old[1:]
        assert rest[-1]["root"]["value"] == "fits"
        idle_script.set()


@pytest.mark.concurrency
class TestWriteGuards:
    """Writes that must not land: wrong job, closed stream, session torn down under the writer."""

    @pytest.mark.parametrize("strategy", list(BackpressureStrategy))
    async def test_write_goes_to_its_own_job_only_and_unknown_jobs_are_ignored(
        self,
        stack: RunnerStack,
        monkeypatch: pytest.MonkeyPatch,
        idle_script: asyncio.Event,
        strategy: BackpressureStrategy,
    ) -> None:
        _strategy(stack, monkeypatch, strategy)
        first = await _queue_session(stack, "job-a")
        second = await _queue_session(stack, "job-b")

        await stack.job_manager.add_to_queue("job-b", _out("for b"))
        await stack.job_manager.add_to_queue("job-", _out("for nobody"))
        await stack.job_manager.add_to_queue("job-a-", _out("for nobody either"))

        assert _drain(first) == []
        assert _values(_drain(second)) == ["for b"]
        assert sorted(stack.job_manager.tasks_sessions) == ["job-a", "job-b"]
        idle_script.set()

    @pytest.mark.parametrize("strategy", list(BackpressureStrategy))
    async def test_closed_stream_takes_no_more_writes(
        self,
        stack: RunnerStack,
        monkeypatch: pytest.MonkeyPatch,
        idle_script: asyncio.Event,
        strategy: BackpressureStrategy,
    ) -> None:
        _strategy(stack, monkeypatch, strategy)
        session = await _queue_session(stack)
        await stack.job_manager.add_to_queue(session.task_id, _out("before close"))
        session.close_stream()

        await stack.job_manager.add_to_queue(session.task_id, _out("after close"))

        assert _values(_drain(session)) == ["before close"]
        idle_script.set()

    async def test_writer_parked_on_the_lock_is_refused_once_teardown_closed_the_stream(
        self, stack: RunnerStack, idle_script: asyncio.Event
    ) -> None:
        """``_cleanup_task`` closes the stream under the write lock precisely so a pending write is refused."""
        session = await _queue_session(stack)

        async with session._write_lock:
            writer = asyncio.create_task(stack.job_manager.add_to_queue(session.task_id, _out("late")))
            await asyncio.sleep(0.01)
            assert not writer.done(), "the validity check must wait for the lock"
            session.close_stream()
        await writer

        assert _drain(session) == []
        idle_script.set()
