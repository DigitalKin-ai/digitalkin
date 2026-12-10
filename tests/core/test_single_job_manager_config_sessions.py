"""SingleJobManager config-setup jobs: tracked apart from task slots, answered once, always released (C12).

Contract (``CLAUDE.md`` "Job Management", ``SingleJobManager`` docstrings): config-setup sessions hold no
task slot, so they never release one; ``generate_config_setup_module_response`` returns the configured
setup, ``NOT_FOUND`` for an unknown job, ``DEADLINE_EXCEEDED`` after ``config_setup_timeout``, and cleans
the session in every case; a start that fails or is cancelled drops the session before re-raising.

A real module runs its real ``start_config_setup``; nothing is mocked.
"""

from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING, Any

import grpc
import pytest
from agentic_mesh_protocol.module.v1 import module_dto_pb2
from google.protobuf import json_format
from pydantic import BaseModel, Field

from digitalkin.core.job_manager.single_job_manager import SingleJobManager
from digitalkin.models.module.module import ModuleCodeModel, ModuleStatus
from digitalkin.models.module.setup_types import SetupModel
from digitalkin.models.services.services import ServicesMode
from tests.core.runner_harness import RunnerStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]

_SECRET = "sk-live-9f8e7d6c5b4a"


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    async with RunnerStack.open(monkeypatch) as opened:
        yield opened


async def _config(stack: RunnerStack, **content: Any) -> Any:
    return await stack.module_class.create_setup_model(content, config_fields=True)


def _content(answer: Any) -> dict[str, Any]:
    """The answer as JSON: the contract types it ``SetupModelT | ModuleCodeModel``, today it is a dict.

    Returns:
        The answer's fields.
    """
    return answer.model_dump(mode="json") if isinstance(answer, BaseModel) else answer


def _status(answer: ModuleCodeModel) -> tuple[str, str]:
    """``(gRPC status name, message)`` of a job-manager failure; ``StatusCode.X`` and ``X`` name the same status.

    Returns:
        The status name without its enum prefix, and the message.
    """
    return answer.code.removeprefix("StatusCode."), answer.message


@pytest.mark.lifecycle
class TestConfigRoundTrip:
    """Create the job, read its single answer, find nothing left."""

    async def test_answer_is_the_setup_the_module_configured_and_no_slot_moves(self, stack: RunnerStack) -> None:
        jm = stack.job_manager
        before = stack.slots()
        seen: dict[str, Any] = {}

        async def on_config_setup(module: Any, context: Any, data: Any) -> Any:  # ruff: ignore[unused-async]
            seen["ids"] = context.session.current_ids()
            seen["status"] = module.status
            seen["metadata"] = context.request_metadata.get("x-user")
            return data.model_copy(update={"label": "configured", "retries": data.retries + 1})

        stack.on_config_setup = on_config_setup  # type: ignore[method-assign]
        job_id = await jm.create_config_setup_instance_job(
            await _config(stack, label="draft", retries=4),
            "missions:cfg",
            "setups:cfg",
            "setup_versions:cfg",
            request_metadata={"x-user": "u-1"},
        )

        assert str(uuid.UUID(job_id)) == job_id
        assert list(jm._config_sessions) == [job_id]
        assert jm.tasks_sessions == {}
        assert jm.tasks == {}
        assert stack.slots() == before
        assert await jm.list_modules() == {}, "a config job is not a task"

        result = await jm.generate_config_setup_module_response(job_id)

        assert _content(result) == {"label": "configured", "retries": 5, "credentials": None}
        assert seen == {
            "ids": {
                "job_id": job_id,
                "mission_id": "missions:cfg",
                "setup_id": "setups:cfg",
                "setup_version_id": "setup_versions:cfg",
            },
            "status": ModuleStatus.RUNNING,
            "metadata": "u-1",
        }
        assert jm._config_sessions == {}
        assert stack.slots() == before
        assert stack.events == ["config_setup", "cleanup", "context_cleanup"]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        # No output callback on this path: stop() writes no stream.end anywhere.
        assert await stack.redis.raw.keys("*") == []

    async def test_two_jobs_each_read_their_own_answer_whatever_the_reading_order(self, stack: RunnerStack) -> None:
        jm = stack.job_manager

        async def on_config_setup(_module: Any, _context: Any, data: Any) -> Any:  # ruff: ignore[unused-async]
            return data.model_copy(update={"label": f"{data.label}-done"})

        stack.on_config_setup = on_config_setup  # type: ignore[method-assign]
        first = await jm.create_config_setup_instance_job(await _config(stack, label="first"), "m", "s1", "v1")
        second = await jm.create_config_setup_instance_job(await _config(stack, label="second"), "m", "s2", "v2")

        answer_second = await jm.generate_config_setup_module_response(second)
        assert list(jm._config_sessions) == [first], "reading one job must not release the other"
        answer_first = await jm.generate_config_setup_module_response(first)

        assert (_content(answer_first)["label"], _content(answer_second)["label"]) == ("first-done", "second-done")
        assert jm._config_sessions == {}

    async def test_answer_is_delivered_once_then_the_job_is_unknown(self, stack: RunnerStack) -> None:
        jm = stack.job_manager
        job_id = await jm.create_config_setup_instance_job(await _config(stack, label="once"), "m", "s", "v")

        first = await jm.generate_config_setup_module_response(job_id)
        second = await jm.generate_config_setup_module_response(job_id)

        assert _content(first)["label"] == "once"
        assert _status(second) == ("NOT_FOUND", f"Module {job_id} not found")
        assert stack.events == ["config_setup", "cleanup", "context_cleanup"], "cleaned once, not twice"

    async def test_cancel_or_task_cleanup_on_a_config_job_id_releases_no_slot(self, stack: RunnerStack) -> None:
        """A slot released for a session that never took one would let the manager run over its limit."""
        jm = stack.job_manager
        before = stack.slots()
        job_id = await jm.create_config_setup_instance_job(await _config(stack, label="x"), "m", "s", "v")

        await jm.cancel_task(job_id, "m")
        await jm._task_manager._cleanup_task(job_id, "m")

        assert stack.slots() == before
        assert list(jm._config_sessions) == [job_id]
        assert _content(await jm.generate_config_setup_module_response(job_id))["label"] == "x"
        assert stack.slots() == before


@pytest.mark.edge_case
class TestConfigAnswerMissing:
    """No such job, a module that never answers, a module that fails."""

    async def test_unknown_job_id_is_not_found_and_touches_no_live_job(self, stack: RunnerStack) -> None:
        jm = stack.job_manager
        live = await jm.create_config_setup_instance_job(await _config(stack, label="live"), "m", "s", "v")

        answer = await jm.generate_config_setup_module_response(f"{live}-typo")

        assert _status(answer) == ("NOT_FOUND", f"Module {live}-typo not found")
        assert list(jm._config_sessions) == [live]
        assert stack.events == ["config_setup"]

    async def test_module_that_never_answers_times_out_and_is_still_released(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        stack.configure(monkeypatch, {"DIGITALKIN_JOB_MANAGER_CONFIG_SETUP_TIMEOUT": "0.05"})

        class _Silent(stack.module_class):  # type: ignore[name-defined, misc]
            async def start_config_setup(self, config_setup_data: Any, callback: Any) -> None:
                """Accept the job and never call back."""

        jm = SingleJobManager(_Silent, ServicesMode.LOCAL, redis_client=stack.redis)  # type: ignore[arg-type]
        try:
            job_id = await jm.create_config_setup_instance_job(await _config(stack, label="x"), "m", "s", "v")
            started = asyncio.get_running_loop().time()
            answer = await jm.generate_config_setup_module_response(job_id)
            waited = asyncio.get_running_loop().time() - started
        finally:
            await jm.stop()

        assert _status(answer) == ("DEADLINE_EXCEEDED", f"Module {job_id} did not respond within 0.05 seconds")
        assert 0.04 <= waited < 1.0
        assert jm._config_sessions == {}
        assert stack.events == ["cleanup", "context_cleanup"]

    async def test_failing_config_setup_answers_internal_instead_of_waiting_out_the_timeout(
        self, stack: RunnerStack
    ) -> None:
        jm = stack.job_manager

        async def on_config_setup(_module: Any, _context: Any, _data: Any) -> Any:  # ruff: ignore[unused-async]
            msg = "embedding index is read-only"
            raise PermissionError(msg)

        stack.on_config_setup = on_config_setup  # type: ignore[method-assign]
        job_id = await jm.create_config_setup_instance_job(await _config(stack, label="x"), "m", "s", "v")
        answer = await asyncio.wait_for(jm.generate_config_setup_module_response(job_id), timeout=1.0)

        assert _content(answer) == {
            "code": "INTERNAL",
            "message": "config setup failed: embedding index is read-only",
            "short_description": None,
            "retryable": None,
        }
        assert jm._config_sessions == {}
        assert [m.status for m in stack.modules] == [ModuleStatus.FAILED]
        assert stack.events == ["config_setup", "cleanup", "context_cleanup"]

    async def test_failing_session_cleanup_does_not_lose_the_answer(self, stack: RunnerStack) -> None:
        jm = stack.job_manager

        async def on_cleanup(_module: Any) -> None:  # ruff: ignore[unused-async]
            msg = "cleanup exploded"
            raise RuntimeError(msg)

        stack.on_cleanup = on_cleanup  # type: ignore[method-assign]
        job_id = await jm.create_config_setup_instance_job(await _config(stack, label="kept"), "m", "s", "v")

        answer = await jm.generate_config_setup_module_response(job_id)

        assert _content(answer)["label"] == "kept"
        assert jm._config_sessions == {}
        assert stack.events == ["config_setup", "cleanup", "context_cleanup"]


@pytest.mark.security
class TestConfigFailureRedaction:
    """The failure text of a config setup goes back to the caller of ``ConfigSetupModule``."""

    async def test_credential_in_the_failure_text_does_not_reach_the_caller(self, stack: RunnerStack) -> None:
        jm = stack.job_manager

        async def on_config_setup(_module: Any, _context: Any, _data: Any) -> Any:  # ruff: ignore[unused-async]
            msg = f"401 for url 'https://files.vendor.test/list?api_key={_SECRET}' (Authorization: Bearer {_SECRET})"
            raise RuntimeError(msg)

        stack.on_config_setup = on_config_setup  # type: ignore[method-assign]
        job_id = await jm.create_config_setup_instance_job(await _config(stack, label="x"), "m", "s", "v")
        answer = await jm.generate_config_setup_module_response(job_id)

        failure = _content(answer)
        assert failure["code"] == "INTERNAL"
        assert failure["message"].startswith("config setup failed: ")
        assert "401 for url" in failure["message"]
        assert _SECRET not in failure["message"]


class _CodeSetup(SetupModel):
    """A setup whose content has a top-level ``code`` field, as a code-runner tool's would."""

    language: str = Field(default="python")
    code: str = Field(default="print('hello')")


class _AbortedError(Exception):
    """What ``grpc.aio`` raises out of ``context.abort``."""


class _GrpcContext:
    """The gRPC framework side of a unary call: metadata in, ``abort`` raises like ``grpc.aio`` does."""

    def __init__(self) -> None:
        self.aborts: list[tuple[grpc.StatusCode, str]] = []

    def invocation_metadata(self) -> tuple[tuple[str, str], ...]:
        return (("x-user", "u-1"),)

    async def abort(self, code: grpc.StatusCode, details: str) -> None:
        self.aborts.append((code, details))
        raise _AbortedError(details)


@pytest.mark.grpc
class TestConfigAnswerType:
    """``generate_config_setup_module_response`` -> ``SetupModelT | ModuleCodeModel``: an answer is never a failure."""

    async def test_setup_with_a_code_field_is_answered_not_aborted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        async with RunnerStack.open(monkeypatch, setup_format=_CodeSetup) as stack:
            request = module_dto_pb2.ConfigSetupModuleRequest(mission_id="missions:cfg")
            request.setup_version.id = "setup_versions:cfg"
            request.setup_version.setup_id = "setups:cfg"
            request.setup_version.content.update({"language": "python", "code": "print(2)"})
            request.content.update({"language": "python", "code": "print(2)"})
            context = _GrpcContext()

            response = await stack.servicer.ConfigSetupModule(request, context)  # type: ignore[arg-type]

            assert context.aborts == []
            assert json_format.MessageToDict(response.result.setup_version.content) == {
                "language": "python",
                "code": "print(2)",
            }

    async def test_failed_config_setup_is_aborted_with_its_message(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The other side of the same decision: a real failure must still abort the call."""
        async with RunnerStack.open(monkeypatch, setup_format=_CodeSetup) as stack:

            async def on_config_setup(_module: Any, _context: Any, _data: Any) -> Any:  # ruff: ignore[unused-async]
                msg = "sandbox image missing"
                raise RuntimeError(msg)

            stack.on_config_setup = on_config_setup  # type: ignore[method-assign]
            request = module_dto_pb2.ConfigSetupModuleRequest(mission_id="missions:cfg")
            request.setup_version.id = "setup_versions:cfg"
            request.setup_version.setup_id = "setups:cfg"
            request.content.update({"language": "python"})
            context = _GrpcContext()

            with pytest.raises(_AbortedError):
                await stack.servicer.ConfigSetupModule(request, context)  # type: ignore[arg-type]

            assert context.aborts == [(grpc.StatusCode.INTERNAL, "config setup failed: sandbox image missing")]
            assert stack.job_manager._config_sessions == {}


@pytest.mark.concurrency
class TestConfigStartInterrupted:
    """The start itself is cancelled or blows up: the session must not stay tracked."""

    async def test_cancel_during_start_drops_and_cleans_the_session_then_reraises(self, stack: RunnerStack) -> None:
        jm = stack.job_manager
        before = stack.slots()
        entered = asyncio.Event()

        async def on_config_setup(_module: Any, _context: Any, _data: Any) -> Any:
            entered.set()
            await asyncio.sleep(30)

        stack.on_config_setup = on_config_setup  # type: ignore[method-assign]
        creating = asyncio.create_task(
            jm.create_config_setup_instance_job(await _config(stack, label="x"), "m", "s", "v")
        )
        await entered.wait()
        assert len(jm._config_sessions) == 1
        creating.cancel()
        with pytest.raises(asyncio.CancelledError):
            await creating

        assert jm._config_sessions == {}
        assert stack.events == ["config_setup", "cleanup", "context_cleanup"]
        assert stack.slots() == before

    async def test_late_write_parked_while_the_answer_is_collected_is_refused(self, stack: RunnerStack) -> None:
        """A config session is never stream-closed: only the "session removed during lock wait" check refuses it.

        The module writes a second message while the caller collects the first; the write waits for the
        session's lock, the caller pops and cleans the session meanwhile. The late write must not land in the
        queue of a session nobody will read again.
        """
        jm = stack.job_manager
        job_id = await jm.create_config_setup_instance_job(await _config(stack, label="first"), "m", "s", "v")
        session = jm._config_sessions[job_id]
        late = ModuleCodeModel(code="LATE", message="written after the answer")

        async with session._write_lock:
            writer = asyncio.create_task(jm.add_to_queue(job_id, late))
            await asyncio.sleep(0.01)
            assert not writer.done(), "the write must wait for the lock"
            answer = await jm.generate_config_setup_module_response(job_id)
        await writer

        assert _content(answer)["label"] == "first"
        assert jm._config_sessions == {}
        assert session.queue.qsize() == 0

    async def test_failing_start_drops_the_session_and_reraises_the_original_error(self, stack: RunnerStack) -> None:
        class _BrokenStart(stack.module_class):  # type: ignore[name-defined, misc]
            async def start_config_setup(self, config_setup_data: Any, callback: Any) -> None:
                msg = "registry handshake failed"
                raise ConnectionError(msg)

        jm = SingleJobManager(_BrokenStart, ServicesMode.LOCAL, redis_client=stack.redis)  # type: ignore[arg-type]
        try:
            with pytest.raises(ConnectionError, match="registry handshake failed"):
                await jm.create_config_setup_instance_job(await _config(stack, label="x"), "m", "s", "v")
        finally:
            await jm.stop()

        assert jm._config_sessions == {}
        assert stack.events == ["cleanup", "context_cleanup"]
