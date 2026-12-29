"""ModuleRunner failure paths: the right in-band error, and nothing left behind.

Contract: a failure before the task starts surfaces as ``stream.error(code, fatal=true)`` then one
``stream.end`` (``docs/gateway_protocol.md``, ``docs/architecture.md`` "In-band errors"); the codes are
``SETUP_VALIDATION_ERROR``, ``INPUT_VALIDATION_ERROR``, ``SETUP_ACCESS_DENIED``, ``REDIS_UNAVAILABLE`` and
``MODULE_RUNTIME_ERROR`` for anything else. A preloaded instance whose task
never got created is stopped and released (M1); ``run`` re-raises a cancel after cleanup.

The setup backend and the access backend are the only fakes (a refusal or an outage injected into the
real ``DefaultSetup`` / ``DefaultUserProfile`` of a real ``ModuleServicer``); the fatal writer is the
gateway's own ``_emit_fatal_to_redis``.
"""

from __future__ import annotations

import asyncio
import gc
import re
import warnings
from typing import TYPE_CHECKING, Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.models.grpc_servers.stream_error_codes import StreamErrorCode
from digitalkin.models.module.ag_ui import AgUiOutput
from digitalkin.models.module.module import ModuleStatus
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.user_profile.default_user_profile import DefaultUserProfile
from digitalkin.services.user_profile.exceptions import UserProfileServiceError
from tests.core.runner_harness import Credentials, RunnerStack, StrictSetup

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]

_SECRET = "sk-live-9f8e7d6c5b4a"


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    async with RunnerStack.open(monkeypatch) as opened:
        yield opened


class _DenyingProfile(DefaultUserProfile):
    """Access backend that refuses the listed setups and grants the rest."""

    def __init__(self, denied: set[str]) -> None:
        super().__init__("", "", "")
        self.denied = denied
        self.checked: list[tuple[str, str]] = []

    async def check_resource_access(self, resource: Any, resource_id: str) -> bool:
        self.checked.append((resource, resource_id))
        return resource_id not in self.denied


async def _assert_fatal_stream(stack: RunnerStack, task_id: str, code: StreamErrorCode, message: str) -> None:
    entries = await stack.redis.entries(task_id)
    assert [e.get("eos", False) for e in entries] == [False, True]
    assert entries[0]["frame"] == {
        "root": {"protocol": "stream.error", "code": code.value, "message": message, "fatal": True}
    }


@pytest.mark.contract
class TestFailureMapping:
    """Which ``StreamErrorCode`` and message each failure produces."""

    @pytest.mark.parametrize(
        ("failure", "code", "message"),
        [
            (
                # redis-py's own wording: the client reads the type, never the Redis host.
                RedisConnectionError("Error 111 connecting to redis-prod.internal:6379. Connection refused."),
                StreamErrorCode.REDIS_UNAVAILABLE,
                "redis unavailable: ConnectionError",
            ),
            (
                RedisTimeoutError("Timeout reading from redis-prod.internal:6379"),
                StreamErrorCode.REDIS_UNAVAILABLE,
                "redis unavailable: TimeoutError",
            ),
            (
                PermissionDeniedError("mission may not read this setup"),
                StreamErrorCode.SETUP_ACCESS_DENIED,
                "mission may not read this setup",
            ),
            (
                LookupError("setups:gone"),
                StreamErrorCode.MODULE_RUNTIME_ERROR,
                "module execution failed: LookupError: setups:gone",
            ),
            (
                TimeoutError("deadline"),
                StreamErrorCode.MODULE_RUNTIME_ERROR,
                "module execution failed: TimeoutError: deadline",
            ),
        ],
        ids=["redis-connection", "redis-timeout", "permission", "lookup", "builtin-timeout"],
    )
    async def test_backend_failure_maps_to_its_code_and_builds_nothing(
        self, stack: RunnerStack, failure: Exception, code: StreamErrorCode, message: str
    ) -> None:
        """A builtin ``TimeoutError`` is not a Redis outage; a typed error is never flattened to MODULE_RUNTIME_ERROR."""
        setup = await stack.create_setup("s", {})

        async def get_setup(_setup_dict: dict[str, Any]) -> Any:  # ruff: ignore[unused-async]
            raise failure

        stack.servicer.setup.get_setup = get_setup  # type: ignore[method-assign]
        before = RequestContext.current()

        await stack.run("t-map", setup.id)

        assert stack.fatals == [(code, message)]
        await _assert_fatal_stream(stack, "t-map", code, message)
        assert stack.modules == []
        assert stack.slots() == (500, 5500, 0)
        assert RequestContext.current() == before

    async def test_validation_error_raised_by_the_module_is_a_runtime_error_not_bad_input(
        self, stack: RunnerStack
    ) -> None:
        """``docs/operations.md``: "Module raised" is ``MODULE_RUNTIME_ERROR``, not ``INPUT_VALIDATION_ERROR``.

        ``INPUT_VALIDATION_ERROR`` is a payload that does not match the module models.
        """
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:  # ruff: ignore[unused-async]
            Credentials.model_validate({"region": "eu"})

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        await stack.run("t-module-validation", setup.id, {"root": {"protocol": "script", "text": "valid"}})

        assert [code for code, _ in stack.fatals] == [StreamErrorCode.MODULE_RUNTIME_ERROR]
        assert stack.fatals[0][1].startswith("module execution failed: ValidationError: ")

    @pytest.mark.parametrize("where", ["initialize", "handle"])
    async def test_an_output_redis_refuses_is_told_without_its_content(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture, where: str
    ) -> None:
        """redis-py puts the start of the refused command, the output included, in the text of its error."""
        setup = await stack.create_setup("s", {})
        name = "PATIENT-NAME"  # not on the lines that raise: a traceback shows them
        await stack.redis.raw.set("task:t-type:stream", "not a stream")

        async def on_initialize(_module: Any, context: Any, _setup: Any) -> None:
            if where == "initialize":
                await stack.emit(context, name)

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, name)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        stack.script = script
        with caplog.at_level("DEBUG"):
            await stack.run("t-type", setup.id)
            if where == "handle":
                await stack.wait_task("t-type")

        told = [r.getMessage() for r in caplog.records if r.getMessage().startswith("Redis error in the runner")]
        refusal = "ResponseError: WRONGTYPE Operation against a key holding the wrong kind of value"
        assert told == ([f"Redis error in the runner: {refusal}"] if where == "initialize" else [])
        assert refusal in caplog.text
        assert name not in caplog.text
        assert "Command #" not in caplog.text

    async def test_a_denial_raised_by_the_modules_initialize_is_told_once_with_its_task(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """No other layer logs that denial: the runner's line is the only trace of the refused run."""
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:  # ruff: ignore[unused-async]
            msg = "the user may not use this module"
            raise PermissionDeniedError(msg)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        with caplog.at_level("WARNING"):
            await stack.run("t-module-denies", setup.id)

        assert stack.fatals == [(StreamErrorCode.SETUP_ACCESS_DENIED, "the user may not use this module")]
        assert [(r.levelname, r.getMessage(), r.task_id) for r in caplog.records] == [  # type: ignore[attr-defined]
            ("WARNING", "Access denied before the task started: the user may not use this module", "t-module-denies")
        ]

    async def test_unknown_setup_ends_the_run_as_not_found_naming_the_id_without_a_traceback(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A missing or archived setup is the caller's error: ``NOT_FOUND``, not a module failure."""
        await stack.create_setup("exists", {})

        with caplog.at_level("DEBUG"):
            await stack.run("t-unknown", "setups:never-created")

        message = "setup not found: setups:never-created"
        assert stack.fatals == [(StreamErrorCode.NOT_FOUND, message)]
        await _assert_fatal_stream(stack, "t-unknown", StreamErrorCode.NOT_FOUND, message)
        assert stack.modules == []
        assert [r for r in caplog.records if r.exc_info is not None] == []
        warned = [r for r in caplog.records if r.levelname == "WARNING"]
        assert [r.getMessage() for r in warned] == [
            "Setup setups:never-created not found: setup_id = setups:never-created: DOESN'T EXIST"
        ]
        assert warned[0].task_id == "t-unknown"  # type: ignore[attr-defined]

    async def test_a_failed_access_check_is_its_own_retryable_code_not_a_denial_nor_a_module_error(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The user-profile service failing is neither a denial nor a module failure; its text stays in the log."""
        setup = await stack.create_setup("s", {})

        class _FailingProfile(DefaultUserProfile):
            async def check_resource_access(self, resource: Any, resource_id: str) -> bool:
                msg = "UserProfileServiceError in CheckResourceAccess: upstream said token=sk-live-99 is stale"
                raise UserProfileServiceError(msg)

        stack.servicer.user_profile = _FailingProfile("", "", "")

        with caplog.at_level("DEBUG"):
            await stack.run("t-check", setup.id)

        message = f"access check of setup {setup.id} failed"
        assert stack.fatals == [(StreamErrorCode.SETUP_ACCESS_CHECK_FAILED, message)]
        await _assert_fatal_stream(stack, "t-check", StreamErrorCode.SETUP_ACCESS_CHECK_FAILED, message)
        assert stack.modules == []
        assert [r for r in caplog.records if r.exc_info is not None] == []
        assert "sk-live-99" not in caplog.text
        assert [r.getMessage() for r in caplog.records if r.levelname in {"WARNING", "ERROR"}] == [
            (
                f"Task refused: the access check of setup {setup.id} failed: "
                "UserProfileServiceError in CheckResourceAccess: upstream said token=<redacted> is stale"
            )
        ]
        assert [r.levelname for r in caplog.records if r.getMessage().startswith("Task refused: ")] == ["ERROR"]

    async def test_setup_denied_by_the_access_backend_is_never_fetched(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        allowed = await stack.create_setup("allowed", {})
        denied = await stack.create_setup("denied", {})
        fetched: list[tuple[str, str]] = []
        real_get_setup = stack.servicer.setup.get_setup

        async def get_setup(setup_dict: dict[str, Any]) -> Any:
            fetched.append((setup_dict["setup_id"], setup_dict["mission_id"]))
            return await real_get_setup(setup_dict)

        stack.servicer.setup.get_setup = get_setup  # type: ignore[method-assign]
        profile = _DenyingProfile({denied.id})
        stack.servicer.user_profile = profile

        with caplog.at_level("WARNING"):
            await stack.run("t-denied", denied.id, mission_id="missions:denied")
            await stack.run("t-allowed", allowed.id, mission_id="missions:allowed")
            await stack.wait_task("t-allowed")

        assert stack.fatals == [(StreamErrorCode.SETUP_ACCESS_DENIED, f"access denied to setup {denied.id}")]
        await _assert_fatal_stream(
            stack, "t-denied", StreamErrorCode.SETUP_ACCESS_DENIED, f"access denied to setup {denied.id}"
        )
        assert profile.checked == [("setup_id", denied.id), ("setup_id", allowed.id)]
        # The backend read is scoped to the run's mission.
        assert fetched == [(allowed.id, "missions:allowed")]
        # One denial, one line, with the ids of the refused run.
        [record] = [r for r in caplog.records if r.levelname in {"WARNING", "ERROR"}]
        assert record.getMessage() == f"Access denied before the task started: access denied to setup {denied.id}"
        assert (record.task_id, record.setup_id, record.mission_id) == ("t-denied", denied.id, "missions:denied")  # type: ignore[attr-defined]
        assert await stack.redis.protocols("t-allowed") == ["<eos>"]
        assert len(stack.modules) == 1


@pytest.mark.validation
class TestSetupValidation:
    """A stored setup that does not fit the module's setup model."""

    async def test_missing_fields_are_listed_by_dotted_path_and_wrong_types_are_not(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async with RunnerStack.open(monkeypatch, setup_format=StrictSetup) as stack:
            setup = await stack.create_setup("s", {"retries": _SECRET, "credentials": {"region": "eu"}})

            await stack.run("t-setup", setup.id)

            message = f"setup validation failed for {setup.id}: missing_fields=['label', 'credentials.endpoint']"
            assert stack.fatals == [(StreamErrorCode.SETUP_VALIDATION_ERROR, message)]
            await _assert_fatal_stream(stack, "t-setup", StreamErrorCode.SETUP_VALIDATION_ERROR, message)
            assert stack.modules == []
            assert stack.redis.exists_calls == [], "the run stops before the tombstone check"

    async def test_type_errors_alone_point_to_the_logs_and_leak_no_value(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with RunnerStack.open(monkeypatch, setup_format=StrictSetup) as stack:
            content = {"label": "ok", "credentials": {"region": "eu", "endpoint": "https://e"}, "retries": _SECRET}
            setup = await stack.create_setup("s", content)

            with caplog.at_level("ERROR"):
                await stack.run("t-setup", setup.id)

            assert stack.fatals == [
                (StreamErrorCode.SETUP_VALIDATION_ERROR, f"setup validation failed for {setup.id}: see logs")
            ]
            entries = await stack.redis.entries("t-setup")
            assert _SECRET not in str(entries)
            # The operator still gets the detail, tied to the task.
            record = next(r for r in caplog.records if r.getMessage().startswith("Setup content refused by "))
            assert "missing fields []" in record.getMessage()
            assert "retries: Input should be a valid integer" in record.getMessage()
            # A setup can hold credentials: the log names the field, never its value.
            assert _SECRET not in caplog.text
            assert (record.task_id, record.setup_id, record.mission_id) == ("t-setup", setup.id, "missions:m1")  # type: ignore[attr-defined]


@pytest.mark.validation
class TestInputValidation:
    """A first input that does not fit the module's input model."""

    @pytest.mark.parametrize(
        ("query", "top_keys", "suffix"),
        [
            (
                {"root": {"protocol": "other"}, "token": _SECRET, "extra": 1},
                {"root", "token", "extra"},
                " missing_fields=['root.other.required_note']",
            ),
            ({"root": {"protocol": "not-a-protocol", "text": _SECRET}}, {"root"}, ""),
            ({"payload": {"text": _SECRET}}, {"payload"}, " missing_fields=['root']"),
        ],
        ids=["missing-nested-field", "unknown-protocol", "no-root"],
    )
    async def test_message_names_keys_and_missing_paths_never_values(
        self,
        stack: RunnerStack,
        caplog: pytest.LogCaptureFixture,
        query: dict[str, Any],
        top_keys: set[str],
        suffix: str,
    ) -> None:
        setup = await stack.create_setup("s", {})

        with caplog.at_level("DEBUG"):
            await stack.run("t-input", setup.id, query)

        assert len(stack.fatals) == 1
        code, message = stack.fatals[0]
        assert code == StreamErrorCode.INPUT_VALIDATION_ERROR
        matched = re.fullmatch(r"input validation failed for (\w+): top_keys=\[(.*?)\](.*)", message)
        assert matched is not None, message
        assert matched.group(1) == stack.module_class._extended_input_format.__name__
        assert set(re.findall(r"'(\w+)'", matched.group(2))) == top_keys
        assert matched.group(3) == suffix
        assert _SECRET not in str(await stack.redis.entries("t-input"))
        # The input is the user's content: the log carries its keys, sizes and error paths, never a value.
        record = next(r for r in caplog.records if r.getMessage().startswith("Run input refused by "))
        assert record.levelname == "WARNING", "a payload the module cannot read is the caller's error"
        assert re.search(r", [1-9]\d* bytes, ", record.getMessage())
        # The tag a union refuses is the client's: pydantic's message says it, its context would say it again.
        assert record.getMessage().count("not-a-protocol") == (1 if "not-a-protocol" in str(query) else 0)
        assert _SECRET not in caplog.text
        # Not an AG-UI module: no RUN_ERROR, the stream is the fatal pair alone.
        await _assert_fatal_stream(stack, "t-input", StreamErrorCode.INPUT_VALIDATION_ERROR, message)
        assert stack.modules == []
        assert stack.slots() == (500, 5500, 0)

    async def test_agui_module_gets_run_error_input_invalid_first(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``docs/agui_events.md``: ``RUN_ERROR code=INPUT_INVALID``, ``stream.error INPUT_VALIDATION_ERROR``, ``stream.end``."""
        async with RunnerStack.open(monkeypatch, output_format=AgUiOutput) as stack:
            setup = await stack.create_setup("s", {})

            await stack.run("t-agui-input", setup.id, {"root": {"protocol": "other"}, "token": _SECRET})

            entries = await stack.redis.entries("t-agui-input")
            assert await stack.redis.protocols("t-agui-input") == ["agui_run_error", "stream.error", "<eos>"]
            assert entries[0]["seq"] == 1
            assert entries[0]["frame"]["root"]["event"] == {
                "type": "RUN_ERROR",
                "message": "invalid run input",
                "code": "INPUT_INVALID",
                "metadata": {"retryable": False},
            }
            assert entries[1]["frame"]["root"]["code"] == "INPUT_VALIDATION_ERROR"
            assert _SECRET not in str(entries)

    async def test_valid_input_reaches_the_trigger_with_its_values(self, stack: RunnerStack) -> None:
        """The other half of the decision: the same pipeline does not reject what the model accepts."""
        setup = await stack.create_setup("s", {})
        received: list[tuple[str, int]] = []

        async def script(input_data: Any, _setup: Any, _context: Any) -> None:  # ruff: ignore[unused-async]
            received.append((input_data.text, input_data.number))

        stack.script = script
        await stack.run("t-ok", setup.id, {"root": {"protocol": "script", "text": "héllo", "number": 41}})
        await stack.wait_task("t-ok")

        assert received == [("héllo", 41)]
        assert stack.fatals == []


@pytest.mark.lifecycle
class TestPreloadedInstanceRelease:
    """A prepared instance whose task never started is stopped, cleaned and adds no second terminator."""

    async def test_admission_refusal_releases_the_second_instance_and_spares_the_first(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        env = {
            "DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "1",
            "DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS": "0",
            "DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT": "0.05",
        }
        async with RunnerStack.open(monkeypatch, env=env) as stack:
            setup = await stack.create_setup("s", {})
            holding = asyncio.Event()
            release = asyncio.Event()

            async def script(_input: Any, _setup: Any, context: Any) -> None:
                await stack.emit(context, "first task")
                holding.set()
                await release.wait()

            stack.script = script
            await stack.run("t-first", setup.id)
            await holding.wait()
            await stack.run("t-second", setup.id)

            message = "module execution failed: RuntimeError: Maximum concurrent tasks (1) reached, waited 0.05s"
            assert stack.fatals == [(StreamErrorCode.MODULE_RUNTIME_ERROR, message)]
            await _assert_fatal_stream(stack, "t-second", StreamErrorCode.MODULE_RUNTIME_ERROR, message)
            first, second = stack.modules
            assert second.status == ModuleStatus.STOPPED
            assert first.status == ModuleStatus.CREATED
            assert stack.events == ["initialize", "handle", "initialize", "cleanup", "context_cleanup"]
            assert list(stack.job_manager.tasks_sessions) == ["t-first"]
            assert stack.job_manager._task_manager._active_slots == 1

            release.set()
            await stack.wait_task("t-first")
            assert await stack.redis.protocols("t-first") == ["script_out", "<eos>"]
            assert stack.job_manager._task_manager._active_slots == 0

    async def test_duplicate_live_task_id_releases_only_the_newcomer(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        holding = asyncio.Event()
        release = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "live")
            holding.set()
            await release.wait()

        stack.script = script
        await stack.run("t-same", setup.id)
        await holding.wait()
        live_session = stack.job_manager.tasks_sessions["t-same"]
        await stack.run("t-same", setup.id)

        assert stack.fatals == [
            (StreamErrorCode.MODULE_RUNTIME_ERROR, "module execution failed: ValueError: Task t-same already exists")
        ]
        # One terminator: the newcomer's stop() wrote none on top of the fatal pair.
        assert await stack.redis.protocols("t-same") == ["script_out", "stream.error", "<eos>"]
        assert [m.status for m in stack.modules] == [ModuleStatus.CREATED, ModuleStatus.STOPPED]
        assert stack.job_manager.tasks_sessions == {"t-same": live_session}
        assert not stack.job_manager.tasks["t-same"].done()
        assert stack.slots() == (499, 5499, 1), "the refused admission is given back, the live one kept"

        release.set()
        await stack.wait_task("t-same")
        assert stack.slots() == (500, 5500, 0)

    async def test_initialize_failure_releases_without_a_stream_end_before_the_error(self, stack: RunnerStack) -> None:
        """``preload_instance`` skips ``stop()``: its ``stream.end`` would land before the caller's ``stream.error``."""
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, context: Any, _setup: Any) -> None:
            await stack.emit(context, "half built")
            msg = "vector index unreachable"
            raise ConnectionError(msg)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        await stack.run("t-init", setup.id)

        message = "module execution failed: ConnectionError: vector index unreachable"
        assert stack.fatals == [(StreamErrorCode.MODULE_RUNTIME_ERROR, message)]
        assert await stack.redis.protocols("t-init") == ["script_out", "stream.error", "<eos>"]
        assert stack.events == ["initialize", "cleanup", "context_cleanup"]
        assert stack.job_manager.tasks_sessions == {}
        assert stack.slots() == (500, 5500, 0)

    async def test_failing_module_cleanup_still_releases_the_context(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:  # ruff: ignore[unused-async]
            msg = "init failed"
            raise RuntimeError(msg)

        async def on_cleanup(_module: Any) -> None:  # ruff: ignore[unused-async]
            msg = "cleanup failed too"
            raise OSError(msg)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        stack.on_cleanup = on_cleanup  # type: ignore[method-assign]
        await stack.run("t-both", setup.id)

        assert stack.events == ["initialize", "cleanup", "context_cleanup"]
        assert await stack.redis.protocols("t-both") == ["stream.error", "<eos>"]
        assert len(stack.fatals) == 1
        assert stack.fatals[0][0] == StreamErrorCode.MODULE_RUNTIME_ERROR

    @staticmethod
    async def _fail_after_the_session_was_registered(stack: RunnerStack, monkeypatch: pytest.MonkeyPatch) -> None:
        """Run ``t-reg`` with the executor refusing the task, the one step left once a session is registered.

        Nothing in production makes ``execute_task`` raise today; the refusal is injected to reach the branch of
        ``LocalTaskManager.create_task`` that cleans a registered session, which the runner must not repeat.
        """
        setup = await stack.create_setup("s", {})

        async def refuse(*_args: Any, **_kwargs: Any) -> None:  # ruff: ignore[unused-async]
            msg = "event loop is closing"
            raise RuntimeError(msg)

        monkeypatch.setattr(stack.job_manager._task_manager._executor, "execute_task", refuse)
        await stack.run("t-reg", setup.id)

    async def test_instance_already_cleaned_by_the_task_manager_is_not_stopped_a_second_time(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        await self._fail_after_the_session_was_registered(stack, monkeypatch)

        assert stack.events == ["initialize", "cleanup", "context_cleanup"]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        # The task manager's cleanup already ended the stream: a stream.error + EOS would follow its stream.end.
        assert stack.fatals == []
        assert stack.job_manager.tasks_sessions == {}
        assert stack.job_manager.tasks == {}
        assert stack.slots() == (500, 5500, 0)

    async def test_instance_already_cleaned_by_the_task_manager_leaves_one_terminator(
        self, stack: RunnerStack, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        await self._fail_after_the_session_was_registered(stack, monkeypatch)

        protocols = await stack.redis.protocols("t-reg")
        assert protocols.count("<eos>") == 1
        assert protocols[-1] == "<eos>"


@pytest.mark.contract
class TestFatalFrameSeq:
    """``stream.error`` is a stream entry like the frames before it: "``seq``: monotonic from 1"."""

    async def test_fatal_error_after_a_frame_takes_the_next_seq(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, context: Any, _setup: Any) -> None:
            await stack.emit(context, "half built")
            msg = "vector index unreachable"
            raise ConnectionError(msg)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        await stack.run("t-fatal-seq", setup.id)

        entries = await stack.redis.entries("t-fatal-seq")
        assert await stack.redis.protocols("t-fatal-seq") == ["script_out", "stream.error", "<eos>"]
        assert [e.get("seq") for e in entries] == [1, 2, None]

    async def test_fatal_error_after_three_frames_takes_seq_4(self, stack: RunnerStack) -> None:
        """The seq follows the runner's own counter, whatever the number of outputs before the failure."""
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, context: Any, _setup: Any) -> None:
            for text in ("one", "two", "three"):
                await stack.emit(context, text)
            msg = "vector index unreachable"
            raise ConnectionError(msg)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        await stack.run("t-fatal-seq-3", setup.id)

        assert await stack.redis.seqs("t-fatal-seq-3") == [1, 2, 3, 4]
        assert await stack.redis.protocols("t-fatal-seq-3") == [
            "script_out",
            "script_out",
            "script_out",
            "stream.error",
            "<eos>",
        ]

    async def test_fatal_error_before_any_output_takes_seq_1(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def get_setup(_setup_dict: dict[str, Any]) -> Any:  # ruff: ignore[unused-async]
            msg = "setups:gone"
            raise LookupError(msg)

        stack.servicer.setup.get_setup = get_setup  # type: ignore[method-assign]
        await stack.run("t-fatal-seq-0", setup.id)

        assert await stack.redis.seqs("t-fatal-seq-0") == [1]
        assert await stack.redis.protocols("t-fatal-seq-0") == ["stream.error", "<eos>"]


@pytest.mark.security
class TestFailureMessageRedaction:
    """What a client reads in ``stream.error.message`` when the module failed with a credential in its text."""

    async def test_initialize_failure_text_is_redacted_before_it_reaches_the_stream(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:  # ruff: ignore[unused-async]
            msg = (
                f"Client error '401 Unauthorized' for url 'https://api.vendor.test/v1/index?api_key={_SECRET}' "
                f"Authorization: Bearer {_SECRET}"
            )
            raise RuntimeError(msg)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        await stack.run("t-redact", setup.id)

        assert len(stack.fatals) == 1
        code, message = stack.fatals[0]
        assert code == StreamErrorCode.MODULE_RUNTIME_ERROR
        assert message.startswith("module execution failed: RuntimeError: Client error '401 Unauthorized'")
        assert _SECRET not in message
        assert _SECRET not in str(await stack.redis.entries("t-redact"))

    @pytest.mark.parametrize("wrapped", [False, True], ids=["raised", "cause"])
    async def test_a_tool_error_of_initialize_stays_out_of_the_log(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture, wrapped: bool
    ) -> None:
        """Its message, which can quote a server's answer, goes to the caller only."""
        setup = await stack.create_setup("s", {})

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:  # ruff: ignore[unused-async]
            error = ToolError("Server says: pr1vate")
            if wrapped:
                msg = "index not loaded"
                raise RuntimeError(msg) from error
            raise error

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        with caplog.at_level("INFO", logger="digitalkin"):
            await stack.run("t-tool-error", setup.id)

        assert len(stack.fatals) == 1
        assert "Unexpected error in the runner" in caplog.text
        assert ", in on_initialize\n" in caplog.text
        assert "ToolError" in caplog.text
        assert "pr1vate" not in caplog.text


@pytest.mark.concurrency
class TestRunnerCancelled:
    """The gateway cancelling the runner coroutine itself (consumer gone, shutdown)."""

    async def test_cancel_during_initialize_writes_fatal_releases_and_reraises(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        setup = await stack.create_setup("s", {})
        entered = asyncio.Event()

        async def on_initialize(_module: Any, _context: Any, _setup: Any) -> None:
            entered.set()
            await asyncio.sleep(30)

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        before = RequestContext.current()
        runner = asyncio.create_task(stack.run("t-cancel-init", setup.id))
        await entered.wait()
        runner.cancel()
        with caplog.at_level("INFO"), pytest.raises(asyncio.CancelledError):
            await runner

        # No task ever exists: the runner writes the run's end line itself, as for a cancel by signal.
        assert [(r.levelname, r.getMessage()) for r in caplog.records if r.getMessage().startswith("Task done")] == [
            ("INFO", "Task done: cancelled before it started")
        ]
        message = "module runner cancelled before the task started"
        assert stack.fatals == [(StreamErrorCode.MODULE_RUNTIME_ERROR, message)]
        await _assert_fatal_stream(stack, "t-cancel-init", StreamErrorCode.MODULE_RUNTIME_ERROR, message)
        assert stack.events == ["initialize", "cleanup", "context_cleanup"]
        assert stack.job_manager.tasks_sessions == {}
        assert stack.slots() == (500, 5500, 0)
        assert RequestContext.current() == before

    @staticmethod
    async def _cancel_a_run_waiting_for_the_only_slot(stack: RunnerStack) -> asyncio.Event:
        """Fill the single slot with ``t-holder``, park ``t-queued`` on admission, cancel its runner.

        Returns:
            The event that lets ``t-holder`` finish.
        """
        setup = await stack.create_setup("s", {})
        holding = asyncio.Event()
        release = asyncio.Event()

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            holding.set()
            await release.wait()

        stack.script = script
        await stack.run("t-holder", setup.id)
        await holding.wait()
        waiting = asyncio.create_task(stack.run("t-queued", setup.id))
        # Three tombstone checks for the holder, two for the newcomer: it is past preload, at admission.
        while len(stack.modules) < 2 or len(stack.redis.exists_calls) < 5:  # ruff: ignore[async-busy-wait]
            await asyncio.sleep(0.005)
        await asyncio.sleep(0.02)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        return release

    @pytest.mark.parametrize(
        ("max_queued", "held", "idle"),
        [("0", (0, 1, 1), (1, 1, 0)), ("5", (0, 5, 1), (1, 6, 0))],
        ids=["direct-admission", "queued-admission"],
    )
    async def test_cancel_while_waiting_for_a_slot_stops_the_prepared_instance_once(
        self, monkeypatch: pytest.MonkeyPatch, max_queued: str, held: tuple[int, int, int], idle: tuple[int, int, int]
    ) -> None:
        env = {
            "DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "1",
            "DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS": max_queued,
            "DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT": "30",
            "DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT": "30",
        }
        # Whether the unstarted coroutine is closed has its own test below; keep any warning out of this one.
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            async with RunnerStack.open(monkeypatch, env=env) as stack:
                release = await self._cancel_a_run_waiting_for_the_only_slot(stack)

                message = "module runner cancelled before the task started"
                assert stack.fatals == [(StreamErrorCode.MODULE_RUNTIME_ERROR, message)]
                # The prepared instance is stopped by the runner, and its stream.end is not a second terminator.
                await _assert_fatal_stream(stack, "t-queued", StreamErrorCode.MODULE_RUNTIME_ERROR, message)
                assert stack.modules[1].status == ModuleStatus.STOPPED
                assert stack.events == ["initialize", "handle", "initialize", "cleanup", "context_cleanup"]
                assert list(stack.job_manager.tasks_sessions) == ["t-holder"]
                # Only the holder's slot (and gate seat) is taken: the cancelled waiter gave back what it had.
                assert stack.slots() == held
                assert stack.job_manager._task_manager._waiting_count == 0

                release.set()
                await stack.wait_task("t-holder")
                assert stack.slots() == idle
            gc.collect()

    @pytest.mark.parametrize(
        "max_queued",
        [
            pytest.param("0", id="direct-admission"),
            pytest.param("5", id="queued-admission"),
        ],
    )
    async def test_cancel_while_waiting_for_a_slot_closes_the_unstarted_module_coroutine(
        self, monkeypatch: pytest.MonkeyPatch, max_queued: str
    ) -> None:
        """``_acquire_task_slot``: "coro: The coroutine to close if admission is denied"."""
        env = {
            "DIGITALKIN_TASK_MANAGER_MAX_CONCURRENT_TASKS": "1",
            "DIGITALKIN_TASK_MANAGER_MAX_QUEUED_TASKS": max_queued,
            "DIGITALKIN_TASK_MANAGER_TASK_WAIT_TIMEOUT": "30",
            "DIGITALKIN_TASK_MANAGER_QUEUE_SLOT_TIMEOUT": "30",
        }
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            async with RunnerStack.open(monkeypatch, env=env) as stack:
                release = await self._cancel_a_run_waiting_for_the_only_slot(stack)
                release.set()
                await stack.wait_task("t-holder")
            gc.collect()

        assert [str(w.message) for w in caught if "never awaited" in str(w.message)] == []

    async def test_cancel_after_the_task_started_reraises_and_leaves_the_task_to_finish(
        self, stack: RunnerStack
    ) -> None:
        setup = await stack.create_setup("s", {})
        at_third_check = asyncio.Event()
        release = asyncio.Event()

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await release.wait()
            await stack.emit(context, "finished anyway")

        async def park() -> None:
            at_third_check.set()
            await asyncio.sleep(30)

        stack.script = script
        stack.redis.before_exists[3] = park
        runner = asyncio.create_task(stack.run("t-cancel-late", setup.id))
        await at_third_check.wait()
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner

        assert stack.fatals == [], "the task owns the stream now: no fatal may be written over it"
        assert list(stack.job_manager.tasks_sessions) == ["t-cancel-late"]
        release.set()
        await stack.wait_task("t-cancel-late")
        assert await stack.redis.protocols("t-cancel-late") == ["script_out", "<eos>"]
        assert [m.status for m in stack.modules] == [ModuleStatus.STOPPED]
        assert stack.slots() == (500, 5500, 0)
