"""Every failure a developer or an operator would feel has a visible line, and debug gives its whole text.

Each case fails for real, through the handler that owns it. At the default level a warning or an error says what failed;
at debug the text that is kept out of it is shown too. A secret is in neither.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any, ClassVar

import grpc
import pytest
from agentic_mesh_protocol.storage.v1 import storage_dto_pb2
from pydantic import BaseModel, Field, SecretStr
from redis.exceptions import ConnectionError as RedisConnectionError

from digitalkin.core.resilience.task_supervisor import log_unhandled
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.module.module_types import SetupModel
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.models.settings.gateway import get_gateway_settings
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.storage.grpc_storage import GrpcStorage
from digitalkin.utils.package_discover import ModuleDiscoverer
from tests.core.runner_harness import RunnerStack
from tests.gateway import test_dial_consumer as dialed
from tests.services.storage.storage_backend import StorageBackend
from tests.written_log import WrittenLog

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

pytestmark = [pytest.mark.comp_core, pytest.mark.security, pytest.mark.timeout(60)]

SECRET = "sk-live-9f8e7d6c5b4a3210"
KEYS = (
    "sk-9f8e7d6c5b4a32109f8e",
    "sk-ant-api03-9f8e7d6c5b4a3210",
    "sk-proj-9f8e7d6c5b4a3210",
    "ghp_9f8e7d6c5b4a32109f8e7d6c5b4a32109f8e",
    "AKIAIOSFODNN7EXAMPLE",
    "eyJhbGciOiJub25lIn0.eyJzdWIiOiJoZXJvbiJ9.c2lnbmF0dXJl",
)
SAID = f"the file of Ornithorynque is locked, api_key={SECRET}, keys {' '.join(KEYS)}"


class Note(BaseModel):
    """A stored record."""

    title: str = ""


class KeyedSetup(SetupModel):
    """A setup with each way a field is marked secret."""

    label: str = ""
    door: str = Field(default="", json_schema_extra={"ui:widget": "password"})
    vault: SecretStr = SecretStr("")
    provider_api_key: str = ""


class Failures:
    """One failure per method, played in a real run of the module unless it happens outside one."""

    def __init__(self, stack: RunnerStack, storage: GrpcStorage, backend: StorageBackend, tmp_path: Path) -> None:
        self.stack = stack
        self.storage = storage
        self.backend = backend
        self.tmp_path = tmp_path
        self.monkeypatch = pytest.MonkeyPatch()

    async def run(self, content: dict[str, Any] | None = None, query: dict[str, Any] | None = None) -> None:
        """Play a run to its end."""
        setup = await self.stack.create_setup("s", content or {})
        await self.stack.seed_claim("tasks:t1")
        await self.stack.run("tasks:t1", setup.id, query)
        await self.stack.wait_task("tasks:t1")

    async def _read(self, code: grpc.StatusCode) -> None:
        self.backend.fail_next(code, SAID, times=10)
        await self._script(lambda _context: self.storage.read("notes", "r1"))

    async def _script(self, does: Callable[[Any], Awaitable[Any]]) -> None:
        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await does(context)

        self.stack.script = script  # type: ignore[method-assign]
        await self.run()

    @staticmethod
    async def _fail(*_: Any) -> None:
        raise LookupError(SAID)

    async def grpc_unavailable(self) -> None:
        await self._read(grpc.StatusCode.UNAVAILABLE)

    async def grpc_deadline(self) -> None:
        await self._read(grpc.StatusCode.DEADLINE_EXCEEDED)

    async def grpc_permission(self) -> None:
        await self._read(grpc.StatusCode.PERMISSION_DENIED)

    async def grpc_internal(self) -> None:
        await self._read(grpc.StatusCode.INTERNAL)

    async def grpc_refusal(self) -> None:
        refusal = StorageBackend.error("r1", "FAILED_PRECONDITION", SAID)
        self.backend.answer_next("CreateRecord", storage_dto_pb2.CreateRecordResponse(result=refusal))
        await self._script(lambda _context: self.storage.store("notes", "r1", {"title": "x"}))

    async def crash_in_trigger(self) -> None:
        await self._script(self._fail)

    async def crash_in_initialize(self) -> None:
        self.stack.on_initialize = self._fail  # type: ignore[method-assign]
        await self.run()

    async def crash_in_cleanup(self) -> None:
        self.stack.on_cleanup = self._fail  # type: ignore[method-assign]
        await self.run()

    async def crash_in_background_task(self) -> None:
        task = asyncio.create_task(self._fail(), name="refresh")
        task.add_done_callback(log_unhandled)
        await asyncio.wait([task])
        await asyncio.sleep(0)

    async def crash_in_callback(self) -> None:
        """The output cannot be written."""
        self.stack.redis.failures["pipeline"] = ValueError(SAID)
        await self._script(lambda context: self.stack.emit(context, 1))

    async def tool_error(self) -> None:
        async def refuse(_context: Any) -> None:
            raise ToolError(SAID)

        await self._script(refuse)

    async def refused_input(self) -> None:
        await self.run(query={"root": {"protocol": "script", "number": SAID}})

    async def refused_setup(self) -> None:
        await self.run({"label": {"held": SAID}})

    async def redis_down(self) -> None:
        self.stack.redis.failures["pipeline"] = RedisConnectionError(SAID)
        await self._script(lambda context: self.stack.emit(context, 1))

    async def trigger_import(self) -> None:
        package = self.tmp_path / "dk_visible_pkg"
        package.mkdir()
        (package / "__init__.py").write_text("")
        (package / "broken_trigger.py").write_text("from tests.core import test_failures_visible as held\nraise ImportError(held.SAID)\n")
        self.monkeypatch.syspath_prepend(str(self.tmp_path))
        ModuleDiscoverer(["dk_visible_pkg"]).discover_modules()

    async def client_gone(self) -> None:
        for name, value in (("WINDOW_S", "0.3"), ("BACKOFF_BASE_S", "0.05"), ("BACKOFF_MAX_S", "0.1")):
            self.monkeypatch.setenv(f"DIGITALKIN_GATEWAY_DIAL_BACK_RECONNECT_{name}", value)
        get_gateway_settings.cache_clear()
        async with dialed._dial_stack() as (redis, build):
            hold = asyncio.Event()
            gateway = build(dialed._Producer(redis, (dialed._Producer.now, [1]), (hold.is_set, [2])))
            consumer = dialed._ScriptedConsumer(
                dialed.TestConsumerGoneMidStream._refusing_after(2, grpc.StatusCode.UNAVAILABLE),
                dialed._ScriptedConsumer.aborting(grpc.StatusCode.UNAVAILABLE, SAID),
            )
            async with dialed._serving(consumer) as address:
                await dialed._start(gateway, "t-gone", address)
                await dialed._until(dialed._settled(gateway, "t-gone"))

    async def cancel(self) -> None:
        started = asyncio.Event()

        async def script(_input: Any, _setup: Any, _context: Any) -> None:
            started.set()
            await asyncio.sleep(30)

        self.stack.script = script  # type: ignore[method-assign]
        setup = await self.stack.create_setup("s", {})
        await self.stack.seed_claim("tasks:t1")
        await self.stack.run("tasks:t1", setup.id)
        await started.wait()
        await self.stack.job_manager.cancel_task("tasks:t1", "missions:m1", grace_period=1)
        await self.stack.wait_task("tasks:t1")


class TestVisibleFailures:
    """The table of the failures, at both levels."""

    @staticmethod
    async def _play(case: str, level: int, tmp_path: Path) -> WrittenLog:
        """Play one failure on a process of its own.

        Returns:
            What was written.
        """
        monkeypatch = pytest.MonkeyPatch()
        monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
        get_client_settings.cache_clear()
        CircuitBreaker.clear_all()
        async with StorageBackend() as backend, RunnerStack.open(monkeypatch) as stack:
            storage = GrpcStorage(
                "missions:m1", "setups:s1", "setup_versions:sv1", {"notes": Note}, backend.client_config()
            )
            failures = Failures(stack, storage, backend, tmp_path)
            try:
                with WrittenLog(level) as log:
                    await getattr(failures, case)()
            finally:
                await storage.close()
                failures.monkeypatch.undo()
                monkeypatch.undo()
                get_client_settings.cache_clear()
                get_gateway_settings.cache_clear()
                CircuitBreaker.clear_all()
        return log

    # case, what the visible lines say, whether the text of the failure is in them
    CASES: ClassVar[list[tuple[str, tuple[str, ...], bool]]] = [
        ("grpc_unavailable", ("ERROR gRPC call StorageService.GetRecord failed: [UNAVAILABLE]",), True),
        ("grpc_deadline", ("ERROR gRPC call StorageService.GetRecord failed: [DEADLINE_EXCEEDED]",), True),
        ("grpc_internal", ("ERROR gRPC call StorageService.GetRecord failed: [INTERNAL]",), True),
        ("grpc_permission", ("WARNING Permission denied by ", "Module runner_script was denied access"), True),
        ("grpc_refusal", ("ERROR Record notes:r1 refused by CreateRecord: [FAILED_PRECONDITION]",), False),
        ("crash_in_trigger", ("ERROR Module runner_script failed on an unexpected error", "Traceback"), True),
        ("crash_in_initialize", ("ERROR Unexpected error in the runner", "Traceback"), True),
        ("crash_in_cleanup", ("ERROR Cleanup of module runner_script failed", "Traceback"), True),
        ("crash_in_background_task", ("ERROR Background task 'refresh' failed with LookupError", "Traceback"), True),
        ("crash_in_callback", ("ERROR Failure of module runner_script could not be sent to the client",), True),
        ("tool_error", ("WARNING Module runner_script failed: ToolError raised at ", "test_failures_visible"), False),
        ("refused_input", ("WARNING Run input refused by ScriptInput", "int_parsing", "number"), False),
        ("refused_setup", ("ERROR Setup content refused by the setup model", "string_type", "label"), False),
        ("redis_down", ("ERROR Module runner_script failed on an unexpected error", "ConnectionError"), True),
        (
            "trigger_import",
            ("ERROR Trigger file dk_visible_pkg.broken_trigger could not be imported: ImportError", "Traceback"),
            False,
        ),
        ("client_gone", ("WARNING Consumer given up before the end of the stream",), False),
    ]

    @pytest.mark.parametrize(("case", "said", "quoted"), CASES, ids=[case[0] for case in CASES])
    async def test_a_failure_is_visible_at_the_default_level(
        self, tmp_path: Path, case: str, said: tuple[str, ...], quoted: bool
    ) -> None:
        """Without a warning or an error that names it, this test breaks."""
        log = await self._play(case, logging.INFO, tmp_path)

        assert [words for words in said if words not in log.failures] == [], log.text
        assert [key for key in (SECRET, *KEYS) if key in log.text] == []
        assert ("Ornithorynque" in log.text) is quoted

    @pytest.mark.parametrize(("case", "said", "quoted"), CASES, ids=[case[0] for case in CASES])
    async def test_debug_adds_its_whole_text(
        self, tmp_path: Path, case: str, said: tuple[str, ...], quoted: bool
    ) -> None:
        """The visible lines stay the same; only the level decides where the content is."""
        log = await self._play(case, logging.DEBUG, tmp_path)

        assert [words for words in said if words not in log.failures] == []
        assert "Ornithorynque" in log.debug
        assert [key for key in (SECRET, *KEYS) if key in log.text] == []
        assert ("Ornithorynque" in log.visible) is quoted

    async def test_a_cancel_is_told_with_its_reason_and_is_no_failure(self, tmp_path: Path) -> None:
        log = await self._play("cancel", logging.INFO, tmp_path)

        assert "INFO Task done: cancelled in " in log.visible
        assert "(signal_service_cancel)" in log.visible
        assert not log.failures

    async def test_what_a_run_received_and_sent_is_shown_at_debug_only(self, tmp_path: Path) -> None:
        """The input, the setup and the outputs, without the secrets of the setup."""

        async def played(level: int) -> WrittenLog:
            async with RunnerStack.open(pytest.MonkeyPatch(), setup_format=KeyedSetup) as stack:

                async def script(_input: Any, _setup: Any, context: Any) -> None:
                    await stack.emit(context, "the heron nests in reeds")

                stack.script = script  # type: ignore[method-assign]
                content = {"label": "Library", "door": SECRET, "vault": SECRET, "provider_api_key": SECRET}
                setup = await stack.create_setup("s", content)
                await stack.seed_claim("tasks:t1")
                with WrittenLog(level) as log:
                    query = {"root": {"protocol": "script", "text": "Where do herons nest?"}}
                    await stack.run("tasks:t1", setup.id, query)
                    await stack.wait_task("tasks:t1")
                return log

        told = ("Library", "Where do herons nest?", "the heron nests in reeds")
        quiet, debug = await played(logging.INFO), await played(logging.DEBUG)

        assert [words for words in told if words in quiet.text + debug.visible] == []
        assert [words for words in told if words not in debug.debug] == []
        assert debug.debug.count("<redacted>") >= 3
        assert SECRET not in quiet.text + debug.text
