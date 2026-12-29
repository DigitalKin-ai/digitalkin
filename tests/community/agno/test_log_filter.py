"""What agno's own loggers print of a failure: its type, status and frames, never the text that quotes the user."""

from __future__ import annotations

import ast
import asyncio
import json
import logging
import os
import subprocess
import sys
from collections.abc import Iterator  # ruff: ignore[typing-only-standard-library-import]
from itertools import product
from pathlib import Path
from types import CodeType, SimpleNamespace
from typing import Any, ClassVar

import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

import agno
import litellm
from agno.agent import Agent
from agno.exceptions import ModelProviderError, RunCancelledException
from agno.team import Team
from agno.utils import log as agno_log
from agno.utils.log import agent_logger, log_error, team_logger, workflow_logger
from agno.workflow import Step, Workflow
from agno.workflow.utils.hitl import check_output_review_status

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG, AgnoHitlRunner
from digitalkin.community.agno.log_filter import ReportedToolCallError, ReportedToolFailureFilter
from digitalkin.community.agno.module_toolkit import ModuleToolkit
from digitalkin.community.agno.safe_litellm import ModelCallError
from digitalkin.logger import SourceFilter
from digitalkin.models.events import RunErrorCode
from digitalkin.services.communication.exceptions import ToolCallError
from tests.community.agno import test_safe_litellm as proxy
from tests.community.agno.agno_adapter_events import WireStorage
from tests.community.agno.toolkits.toolkit_world import ScriptedCommunication, World

pytestmark = [pytest.mark.comp_community, pytest.mark.security]

SECRET = "ORNITHORYNQUE-47"


class Runs:
    """Failing runs, played in a fresh interpreter: the log handlers are set up at import."""

    @staticmethod
    def lookup(query: str) -> str:
        """Look up a row.

        Raises:
            ValueError: Always, quoting the query.
        """
        msg = f"no row for {query}"
        raise ValueError(msg)

    @staticmethod
    def helper(query: str) -> str:
        """Log a line of its own through agno's helper, as a module's tool may.

        Returns:
            A result.
        """
        try:
            raise ToolCallError(query)
        except ToolCallError:
            log_error("Index of the module is stale, rebuilding it")
        return "ok"

    @staticmethod
    def cancelled() -> Iterator[Any]:
        """A stream cancelled while it is read.

        Raises:
            RunCancelledException: At the first chunk.
        """
        msg = "Run r1 was cancelled"
        raise RunCancelledException(msg)
        yield

    @staticmethod
    def called(name: str, **arguments: str) -> list[Any]:
        """The chunks of a reply that calls a tool, with the secret unless ``arguments`` are given.

        Returns:
            The chunks.
        """
        function = {"name": name, "arguments": json.dumps(arguments or {"query": SECRET})}
        call = {"index": 0, "id": "call_1", "type": "function", "function": function}
        return [
            litellm.ModelResponseStream(
                id="c1",
                model="gpt-5",
                choices=[
                    litellm.types.utils.StreamingChoices(
                        index=0, delta=litellm.types.utils.Delta(**delta), finish_reason=finish
                    )
                ],
            )
            for delta, finish in (({"tool_calls": [call]}, None), ({}, "tool_calls"))
        ]

    @staticmethod
    async def play() -> None:
        """Print ``=== <case>`` then let the run write its log."""
        refusal = {"root": {"protocol": "stream.error", "code": "BUSY", "message": SECRET, "fatal": True}}
        world, info = World(ScriptedCommunication([refusal])), World.info()
        world.context.tool_cache.add(info)
        toolkit = ModuleToolkit(world.context, info, timeout_seconds=1)
        cases: dict[str, tuple[Any, list[Any]]] = {
            kind.__name__: (
                proxy._FakeClient(*(kind(message=SECRET, model="gpt-5", llm_provider="p") for _ in range(2))),
                [],
            )
            for kind in (litellm.ServiceUnavailableError, litellm.BadRequestError)
        }
        cases["untyped"] = (proxy._FakeClient(LookupError(SECRET)), [])
        cases["cancelled"] = (proxy._FakeClient(Runs.cancelled()), [])
        cases["frame"] = (proxy._SseProxy(proxy.TestErrorFrameAfterPing._error_frame("504", SECRET)), [])
        for title, name, tool in (
            ("in-process", "lookup", Runs.lookup),
            ("helper", "helper", Runs.helper),
            ("module", f"{info.slug}__search_documents", toolkit),
        ):
            cases[title] = (proxy._FakeClient(Runs.called(name), proxy._chunks("Done")), [tool])

        async def send(_event: Any) -> None:
            await asyncio.sleep(0)

        for title, (client, tools) in cases.items():
            print(f"=== {title}", flush=True)
            agent = Agent(
                name="Ada", model=proxy._model_with(client, delay_between_retries=0), tools=tools, telemetry=False
            )
            runner = AgnoHitlRunner(agent=agent, storage=WireStorage(dict(HITL_STORAGE_CONFIG)))
            try:
                await runner.run(f"question {SECRET}", send=send, thread_id="t1")
            except Exception as error:
                print(f"raised {type(error).__name__}", flush=True)
        await Runs.play_members(send)
        await Runs.play_own_loop()
        await Runs.play_without_adapter()
        await Runs.play_workflows()

    @staticmethod
    async def nested(query: str) -> str:
        """Run an agent of the module's own, which fails on its model.

        Returns:
            The status of its run.
        """
        client = proxy._FakeClient(*(litellm.ServiceUnavailableError(query, "p", "gpt-5") for _ in range(2)))
        agent = Agent(model=proxy._model_with(client, delay_between_retries=0), telemetry=False)
        return str((await agent.arun("question")).status)

    @staticmethod
    async def play_members(send: Any) -> None:
        """Print ``=== member-<reader>-<failure>`` then let a member fail in a team run that goes on.

        The case ``nested`` is an agent run by a tool.
        """
        failures = {
            "told": lambda: [litellm.ServiceUnavailableError(SECRET, "p", "gpt-5") for _ in range(2)],
            "untyped": lambda: [LookupError(SECRET)],
        }
        for reader, (failure, errors) in product(("runner", "stream", "answer"), failures.items()):
            print(f"=== member-{reader}-{failure}", flush=True)
            member = Agent(
                name="Bo",
                id="bo",
                model=proxy._model_with(proxy._FakeClient(*errors()), delay_between_retries=0),
                telemetry=False,
            )
            call = Runs.called("delegate_task_to_member", member_id="bo", task="look")
            leader = proxy._model_with(proxy._FakeClient(call, proxy._chunks("Done")), delay_between_retries=0)
            team = Team(name="Ada", model=leader, members=[member], telemetry=False)
            if reader == "runner":
                runner = AgnoHitlRunner(agent=team, storage=WireStorage(dict(HITL_STORAGE_CONFIG)))
                await runner.run("question", send=send, thread_id="t1")
            else:
                # The answer of a completion is not scripted by the client: the stream's last item is the run.
                options = {"stream_events": True} if reader == "stream" else {"yield_run_output": True}
                events = [event async for event in team.arun("question", stream=True, **options)]
                assert not type(events[-1]).__name__.endswith("RunErrorEvent"), events
        print("=== nested", flush=True)
        client = proxy._FakeClient(Runs.called("nested"), proxy._chunks("Done"))
        agent = Agent(
            name="Ada", model=proxy._model_with(client, delay_between_retries=0), tools=[Runs.nested], telemetry=False
        )
        runner = AgnoHitlRunner(agent=agent, storage=WireStorage(dict(HITL_STORAGE_CONFIG)))
        await runner.run("question", send=send, thread_id="t1")

    @staticmethod
    async def play_own_loop() -> None:
        """Print ``=== own-loop`` then let a module read a failing run through an adapter of its own."""
        print("=== own-loop", flush=True)
        client = proxy._FakeClient(*(litellm.ServiceUnavailableError(SECRET, "p", "gpt-5") for _ in range(2)))
        agent = Agent(model=proxy._model_with(client, delay_between_retries=0), telemetry=False)
        adapter = AgnoStreamAdapter()
        async for event in agent.arun("question", stream=True, stream_events=True):
            adapter.to_digitalkin_events(event)

    @staticmethod
    async def play_workflows() -> None:
        """Print ``=== workflow-<stream>-<failure>`` then let the agent of a step fail on its model."""
        for stream, (failure, error) in product(
            (False, True),
            (("told", litellm.ServiceUnavailableError(SECRET, "p", "gpt-5")), ("untyped", LookupError(SECRET))),
        ):
            print(f"=== workflow-{stream}-{failure}", flush=True)
            model = proxy._model_with(proxy._FakeClient(error, error), delay_between_retries=0)
            agent = Agent(name="Bo", model=model, telemetry=False)
            workflow = Workflow(name="W", steps=[Step(name="Look up", agent=agent, max_retries=0)], telemetry=False)
            if stream:
                async for _event in workflow.arun("question", stream=True):
                    pass
            else:
                await workflow.arun("question")

    @staticmethod
    async def play_without_adapter() -> None:
        """Print ``=== direct-<stream>-<retries>-<owner>`` then let a module's own agno run fail on its model."""
        for stream, retries, owner in product((False, True), (0, 1), (Agent, Team)):
            print(f"=== direct-{stream}-{retries}-{owner.__name__}", flush=True)
            failures = [litellm.ServiceUnavailableError(SECRET, "p", "gpt-5") for _ in range(4)]
            options = {"members": []} if owner is Team else {}
            runner = owner(
                model=proxy._model_with(proxy._FakeClient(*failures), delay_between_retries=0),
                retries=retries,
                delay_between_retries=0,
                telemetry=False,
                **options,
            )
            if stream:
                events = [type(event).__name__ async for event in runner.arun("question", stream=True)]
                assert events[-1].endswith("RunErrorEvent"), events
            else:
                assert (await runner.arun("question")).status == "ERROR"


class TestFailedRuns:
    """The real handlers' output of failing runs, at the default library level."""

    @staticmethod
    def _play(cwd: Path, setup: str = "", **variables: str) -> dict[str, str]:
        """Play the runs after ``setup``, the module's own lines.

        Returns:
            The text written during each case.
        """
        env = {key: value for key, value in os.environ.items() if not key.startswith(("DIGITALKIN_LOG_", "AGNO_"))}
        done = subprocess.run(
            [
                sys.executable,
                "-c",
                f"{setup}\nimport asyncio\nfrom tests.community.agno.test_log_filter import Runs\nasyncio.run(Runs.play())",
            ],
            env=env | {"PYTHONPATH": os.getcwd(), "LITELLM_API_KEY": "sk-test"} | variables,
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=120,
            check=True,
        )
        return {
            "stderr": done.stderr,
            **{part.split("\n", 1)[0]: part for part in done.stdout.split("=== ")[1:]},
        }

    @pytest.fixture(scope="class")
    def output(self, tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
        """The text of each case at the default level.

        Returns:
            The lines, by case.
        """
        return self._play(tmp_path_factory.mktemp("runs"))

    @staticmethod
    def _records(text: str, source: str) -> list[dict[str, Any]]:
        records = [json.loads(line) for line in text.splitlines() if line.startswith("{")]
        return [record for record in records if record["source"] == source]

    @staticmethod
    def _errors(text: str) -> list[str]:
        records = [json.loads(line) for line in text.splitlines() if line.startswith("{")]
        return [record["message"] for record in records if record["level"] in {"error", "critical"}]

    @pytest.mark.parametrize(
        ("case", "code"),
        [
            ("ServiceUnavailableError", "MODEL_UNAVAILABLE"),
            ("BadRequestError", "MODEL_REQUEST_INVALID"),
            ("frame", "MODEL_STREAM_INTERRUPTED"),
        ],
    )
    def test_a_provider_failure_is_told_by_the_model_and_the_lost_run_once(
        self, output: dict[str, str], case: str, code: str
    ) -> None:
        assert SECRET not in output[case] + output["stderr"]
        assert self._records(output[case], "lib") == []
        failed = [r for r in self._records(output[case], "sdk") if code in r["message"] and " of model " in r["message"]]
        assert [record["level"] for record in failed] == ["warning"]
        (lost,) = self._errors(output[case])
        assert lost.startswith("Agno run ")
        assert lost.endswith(f" failed on {code}, reported as {code}")

    @pytest.mark.parametrize("owner", ["Agent", "Team"])
    @pytest.mark.parametrize("retries", [0, 1])
    @pytest.mark.parametrize("stream", [True, False])
    def test_a_provider_failure_without_the_adapter_is_told_by_the_model_and_agno(
        self, output: dict[str, str], stream: bool, retries: int, owner: str
    ) -> None:
        case = output[f"direct-{stream}-{retries}-{owner}"]
        told = [r["message"] for r in self._records(case, "sdk") if r["level"] == "warning"]

        assert SECRET not in case
        assert len([message for message in told if "resending it" in message]) == retries + 1
        assert len([message for message in told if "MODEL_UNAVAILABLE" in message]) == retries + 1
        kept = [record["message"] for record in self._records(case, "lib") if record["level"] == "warning"]
        assert len(kept) == retries, "agno tells that it plays the run again"
        assert all(line.startswith("Attempt 1/2 failed. Retrying in ") for line in kept)
        (lost,) = self._errors(case)
        assert lost.startswith(f"Error in {owner} run: ModelCallError MODEL_UNAVAILABLE (")

    def test_a_lost_run_read_by_the_modules_own_loop_is_told_by_agno_too(self, output: dict[str, str]) -> None:
        """Nothing in agno's line tells that an adapter reads the events."""
        agno_line, sdk_line = self._errors(output["own-loop"])

        assert agno_line.startswith("Error in Agent run: ModelCallError MODEL_UNAVAILABLE (")
        assert sdk_line.endswith(" failed on MODEL_UNAVAILABLE, reported as MODEL_UNAVAILABLE")

    @pytest.mark.parametrize("stream", [True, False])
    def test_a_model_failure_in_a_workflow_step_is_one_cause_and_its_consequence(
        self, output: dict[str, str], stream: bool
    ) -> None:
        """The model's warning has the cause: what it ends needs no traceback."""
        case = output[f"workflow-{stream}-told"]

        assert SECRET not in case
        assert "Traceback" not in case
        causes = [r["message"] for r in self._records(case, "sdk") if "MODEL_UNAVAILABLE" in r["message"]]
        assert len(causes) == 1
        lost, *step = [record["message"] for record in self._records(case, "lib")]
        assert lost.startswith("Error in Agent run: ModelCallError MODEL_UNAVAILABLE (")
        assert [line.partition(":")[0] for line in step] == ["Step Look up failed (attempt 1)"] * stream

    @pytest.mark.parametrize("stream", [True, False])
    def test_an_unknown_failure_in_a_workflow_step_keeps_its_traceback(
        self, output: dict[str, str], stream: bool
    ) -> None:
        case = output[f"workflow-{stream}-untyped"]

        assert SECRET not in case
        lost = next(r for r in self._records(case, "lib") if r["message"].startswith("Error in Agent run: LookupError"))
        assert "Traceback" in json.dumps(lost)

    @pytest.mark.parametrize("failure", ["told", "untyped"])
    @pytest.mark.parametrize("reader", ["runner", "stream", "answer"])
    def test_a_members_failure_its_team_survives_is_not_an_error(
        self, output: dict[str, str], reader: str, failure: str
    ) -> None:
        case = output[f"member-{reader}-{failure}"]

        assert SECRET not in case
        # agno's model layer tells at error the failure that has no code.
        assert [message.partition(":")[0] for message in self._errors(case)] == (
            ["Error in streaming response"] if failure == "untyped" else []
        )
        named = "MODEL_UNAVAILABLE" if failure == "told" else "LookupError"
        records = self._records(case, "sdk") + self._records(case, "lib")
        told = [record["message"] for record in records if record["level"] == "warning"]
        assert any(named in message for message in told)
        assert sum(message.startswith("Subagent Bo failed on ") for message in told) == int(reader == "runner")

    def test_the_failure_of_an_agent_run_by_a_tool_is_told_by_agno(self, output: dict[str, str]) -> None:
        """The runner reads the outer run only."""
        (lost,) = self._errors(output["nested"])

        assert lost.startswith("Error in Agent run: ModelCallError MODEL_UNAVAILABLE (")

    def test_agno_tells_a_provider_failure_when_the_sdk_does_not(self, tmp_path: Path) -> None:
        output = self._play(tmp_path, DIGITALKIN_LOG_LEVEL="ERROR")

        for case, code in (("BadRequestError", "MODEL_REQUEST_INVALID"), ("frame", "MODEL_STREAM_INTERRUPTED")):
            assert SECRET not in output[case]
            (lost,) = self._records(output[case], "sdk")
            assert lost["message"].endswith(f" failed on {code}, reported as {code}")
            told = self._records(output[case], "lib")
            assert any(f"Error in Agent run: ModelCallError {code} (" in record["message"] for record in told)
            assert any(record["message"].startswith("Error in streaming response: ") for record in told)
            for record in told:
                assert "its text is left out" in record["message"]
                assert "utils/log.py" not in record["location"], "the line is located where agno wrote it"
                assert "Traceback" in json.dumps(record)

    def test_a_debug_entry_in_the_code_shows_no_content_in_a_failure(self, tmp_path: Path) -> None:
        """As existing modules configure it, with no variable set."""
        setup = (
            "import logging\nfrom digitalkin.logger import setup_logger\n"
            "setup_logger('archetype_x', level=logging.DEBUG, additional_loggers={'agno': logging.DEBUG})"
        )

        output = self._play(tmp_path, setup)

        told = [r for r in self._records(output["in-process"], "lib") if r["level"] in {"warning", "error"}]
        assert any("Could not run function lookup" in r["message"] and "ValueError" in r["message"] for r in told)
        for case in ("in-process", "untyped", "module"):
            records = self._records(output[case], "lib")
            assert SECRET not in json.dumps([r for r in records if r["level"] in {"warning", "error"}])

    def test_an_in_process_tool_failure(self, output: dict[str, str]) -> None:
        assert SECRET not in output["in-process"]
        told = self._records(output["in-process"], "lib")
        assert any("Could not run function lookup" in r["message"] and "ValueError" in r["message"] for r in told)
        assert ", in lookup" in json.dumps(told)

    def test_a_module_tool_failure_is_only_told_by_its_toolkit(self, output: dict[str, str]) -> None:
        assert SECRET not in output["module"]
        assert self._records(output["module"], "lib") == []
        assert sum("search_documents" in r["message"] for r in self._records(output["module"], "sdk")) == 1

    def test_a_line_the_module_writes_with_agnos_helper_is_kept(self, output: dict[str, str]) -> None:
        told = self._records(output["helper"], "lib")

        assert [record["message"] for record in told] == ["Index of the module is stale, rebuilding it"]

    def test_a_failure_of_no_known_type_is_one_sdk_line(self, output: dict[str, str]) -> None:
        assert SECRET not in output["untyped"]
        told = [record["message"] for record in self._records(output["untyped"], "sdk")]
        assert len([message for message in told if "LookupError" in message]) == 1

    def test_a_cancel_is_not_an_error(self, output: dict[str, str]) -> None:
        assert self._records(output["cancelled"], "lib") == []
        assert self._errors(output["cancelled"]) == []

    def test_a_failure_the_model_does_not_tell_is_kept(self, output: dict[str, str]) -> None:
        told = [record["message"] for record in self._records(output["untyped"], "lib")]

        assert any(message.startswith("Error in streaming response: LookupError (") for message in told)
        assert any(message.startswith("Error in Agent run: LookupError (") for message in told)
        lost = [record["message"] for record in self._records(output["untyped"], "sdk") if record["level"] == "error"]
        assert len(lost) == 1
        assert lost[0].endswith(" failed on LookupError, reported as UNKNOWN")

    def test_the_debug_level_of_the_libraries_shows_all(self, tmp_path: Path) -> None:
        output = self._play(tmp_path, DIGITALKIN_LOG_LIBS_LEVEL="DEBUG")

        for case, line in (("in-process", "Could not run function lookup("), ("frame", "Error in streaming response: ")):
            told = self._records(output[case], "lib")
            assert any(line in r["message"] and SECRET in r["message"] for r in told if r["level"] != "debug")
            assert [r for r in self._records(output[case], "sdk") if SECRET in json.dumps(r)] == []


class TestFilter:
    """One record at a time."""

    def test_every_logger_a_run_writes_to_is_filtered(self) -> None:
        """agno names some loggers after their module; those of its server, which the SDK does not run, are left."""
        root = Path(agno.__file__).parent
        named = {
            ".".join(("agno", *path.relative_to(root).with_suffix("").parts))
            for path in root.rglob("*.py")
            if path.relative_to(root).parts[0] != "os" and "logging.getLogger(__name__)" in path.read_text()
        }

        assert named
        assert named <= set(ReportedToolFailureFilter.LOGGERS)

    def test_a_failed_review_condition_of_a_step_is_told_without_its_text(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def broken(_output: Any) -> bool:
            raise LookupError(SECRET)

        step = SimpleNamespace(human_review=SimpleNamespace(requires_output_review=broken))
        ReportedToolFailureFilter.install()
        monkeypatch.setattr(logging.getLogger("agno.workflow.utils.hitl"), "handlers", [caplog.handler])
        monkeypatch.setattr(logging.getLogger("agno.workflow.utils.hitl"), "propagate", False)

        with caplog.at_level(logging.WARNING):
            check_output_review_status(step, 0, SimpleNamespace(), SimpleNamespace())

        (record,) = [r for r in caplog.records if r.name == "agno.workflow.utils.hitl"]
        assert record.getMessage().startswith("requires_output_review predicate raised: LookupError (")
        assert SECRET not in caplog.handler.format(record)

    DETAILS: ClassVar[list[tuple[str, str]]] = [
        (f"Could not run function lookup(query={SECRET}): no", "Could not run function lookup"),
        (f"Could not parse args for lookup: {SECRET}", "Could not parse args for lookup"),
        (f"Error while iterating async generator for lookup: {SECRET}", "async generator for lookup"),
        (f"Error during function call: {SECRET}", "Error during function call"),
        (f"Reasoning error. {SECRET}, continuing regular session...", "Reasoning error"),
        (f"Member continue_run failed: {SECRET}", "Member continue_run failed"),
        (f"Function arguments are not a valid JSON object: {SECRET}", "Function arguments are not a valid JSON object"),
        (f"Parallel step a b failed: {SECRET}", "Parallel step a b failed"),
        (f"Router 'r' selector returned unknown step name: '{SECRET}'. Available", "Router 'r' selector returned"),
        (f"Router 'r': No valid steps found for selection {SECRET}", "Router 'r': No valid steps found"),
        (f"Attempt 1/3 failed. Retrying in 2s...: {SECRET}", "Attempt 1/3 failed. Retrying in 2s"),
        (f"Codex agent 'a' attempt 1/3 failed. Retrying in 2s...: {SECRET}", "Codex agent 'a' attempt 1/3 failed"),
        (f"Codex agent 'a' hit a non-retryable error, not retrying: {SECRET}", "'a' hit a non-retryable error"),
        (f"Sandboxed agent 'a' failed as a team member or workflow step: {SECRET}", "Sandboxed agent 'a' failed"),
        (f"a runs on a subscription and failed with what may be a usage limit: {SECRET}", "a runs on a subscription"),
        (f"Unsupported image format or no data provided: {SECRET}", "Unsupported image format"),
        (f"Image file {SECRET} does not exist.", "Image file does not exist"),
        (f"Image file not found: {SECRET}", "Image file not found"),
        (f"The file '{SECRET}' does not exist.", "The file does not exist"),
        (f"File not found: {SECRET}", "File not found"),
        (f"Document file not found: {SECRET}", "Document file not found"),
        (f"Audio file not found or is not a file: {SECRET}", "Audio file not found"),
        (f"Failed to read document from url: {SECRET}", "Failed to read document from url"),
        (f"Failed to fetch file from URL: {SECRET}", "Failed to fetch file from URL"),
        (f"Failed to download audio from {SECRET}", "Failed to download audio from"),
        (f"Timeout waiting for media. Try this URL later: {SECRET}", "Timeout waiting for media"),
        (f"Could not process audio snippet: {SECRET}", "Could not process audio snippet"),
        (f"Could not determine audio format from URL path: {SECRET}. Defaulting.", "Could not determine audio format"),
        (f"File.citations=True ignored for {SECRET}: request-level", "File.citations=True ignored"),
        (f"Skipping ImageArtifact 1 with no URL, filepath, or content: {SECRET}", "Skipping ImageArtifact"),
        (f"Could not attach file to Moonshot request: {SECRET}", "Could not attach file to Moonshot request"),
        (f"Moonshot could not parse file '{SECRET}': failed", "Moonshot could not parse file"),
        (f"No content to upload for media '{SECRET}'.", "No content to upload for media"),
        (f"Could not read content from file: {SECRET}", "Could not read content from file"),
        (f"Invalid URL format: {SECRET}", "Invalid URL format"),
        (f"No reader available for topic: {SECRET}", "No reader available for topic"),
        (f"No documents found for LightRAG upload: {SECRET}", "No documents found for LightRAG upload"),
    ]

    @staticmethod
    def _filtered(
        msg: object,
        level: int = logging.WARNING,
        error: BaseException | None = None,
        caller: str = "agno.agent._run",
        fixed: str = "",
        args: tuple[Any, ...] | None = None,
    ) -> logging.LogRecord | None:
        """Filter a record that ``caller``, whose code holds the text ``fixed``, logs while ``error`` is handled.

        Returns:
            The record; None when it is dropped.
        """
        record = logging.LogRecord("agno", level, agno_log.__file__, 1, msg, args, None)
        scope: dict[str, Any] = {"__name__": caller}
        code = f"def write(keep, record):\n    fixed = (f'Step {{keep}}', f'Error in Agent run: {{keep}}', {fixed!r})\n"
        path = agno_log.__file__.replace("log.py", "probe.py")
        exec(compile(f"{code}    return keep(record)", path, "exec"), scope)
        keep = ReportedToolFailureFilter().filter
        if error is None:
            kept = scope["write"](keep, record)
        else:
            try:
                raise error
            except type(error):
                kept = scope["write"](keep, record)
        return record if kept else None

    @staticmethod
    def _told(msg: object, level: int = logging.WARNING, error: BaseException | None = None, **code: Any) -> str | None:
        """The text of a filtered record.

        Returns:
            The formatted record; None when it is dropped.
        """
        record = TestFilter._filtered(msg, level, error, **code)
        return None if record is None else logging.Formatter("%(message)s").format(record)

    @pytest.mark.parametrize("caller", ["my_module.tools", "agnostic.tools"])
    def test_a_line_from_outside_agno_is_not_touched(self, caller: str) -> None:
        for error in (None, ValueError("x"), ReportedToolCallError("x"), RunCancelledException("x")):
            line = "Could not run function lookup(q=1): x"

            assert self._told(line, logging.ERROR, error, caller=caller) == line

    @pytest.mark.parametrize("error", [ValueError(SECRET), None])
    def test_a_level_given_in_code_shows_no_content(
        self, error: Exception | None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setitem(SourceFilter.library_levels, "agno", logging.DEBUG)
        SourceFilter.origin.cache_clear()
        try:
            told = self._told(f"Error in Agent run: {SECRET}", logging.ERROR, error)
        finally:
            SourceFilter.origin.cache_clear()

        assert told is not None
        assert told.startswith("Error in Agent run")
        assert SECRET not in told

    def test_the_place_of_a_rewritten_line_is_agnos(self) -> None:
        record = self._filtered("Error in Agent run: x", logging.ERROR, ValueError("x"))

        assert record is not None
        assert record.pathname.endswith("/agno/utils/probe.py")
        assert (record.filename, record.module, record.funcName, record.lineno) == ("probe.py", "probe", "write", 3)

    @pytest.mark.parametrize(
        ("line", "told"),
        [
            (f"Error in Agent run: {SECRET}", "Error in Agent run: ValueError ("),
            (f"Step {SECRET}: no", "Step: ValueError ("),
            (f"{SECRET} went wrong", "agno reports a problem in write: ValueError ("),
        ],
    )
    def test_only_the_fixed_part_of_a_line_is_kept(self, line: str, told: str) -> None:
        written = self._told(line, logging.ERROR, ValueError(SECRET))

        assert written is not None
        assert written.startswith(told)

    def test_a_cancel_is_dropped_but_not_another_line_written_meanwhile(self) -> None:
        cancel = RunCancelledException("Run r1 was cancelled")

        assert self._told(f"Error in Agent run: {cancel}", logging.ERROR, cancel) is None
        assert self._told("Session not saved", logging.ERROR, cancel) is not None
        # agno's teams raise it with no text, which ends every line.
        silent = RunCancelledException("")
        assert self._told("", logging.ERROR, silent) is None
        assert self._told("Session not saved", logging.ERROR, silent) is not None

    @pytest.mark.parametrize(("line", "told"), DETAILS, ids=[told for _, told in DETAILS])
    def test_a_line_that_quotes_with_no_error_handled(self, line: str, told: str) -> None:
        written = self._told(line, fixed=told)

        assert written is not None
        assert told in written
        assert SECRET not in written

    @pytest.mark.parametrize("level", [logging.DEBUG, logging.INFO])
    def test_the_lower_levels_are_not_touched(self, level: int) -> None:
        line = f"Could not run function {SECRET}"

        assert self._told(line, level, ValueError(SECRET)) == line

    def test_a_line_that_is_a_constant_is_not_touched(self) -> None:
        line = "Unable to parse response with parser model: 5%"

        assert self._told(line, fixed=line) == line

    @pytest.mark.parametrize(
        ("msg", "args", "told"),
        [
            (f"No search results found for query: {SECRET}", None, "No search results found for query ("),
            ("No row of %s for %s", ("t", SECRET), "No row of ("),
            (SECRET, None, "agno reports a problem in write ("),
            (ValueError(SECRET), None, "agno reports a problem in write ("),
        ],
    )
    def test_a_line_that_is_not_a_constant_keeps_its_fixed_part(
        self, msg: object, args: tuple[Any, ...] | None, told: str
    ) -> None:
        written = self._told(msg, fixed=str(msg).removesuffix(SECRET), args=args)

        assert written is not None
        assert written.startswith(told)
        assert "it can quote the conversation" in written
        assert SECRET not in written

    @pytest.mark.parametrize(
        ("error", "told"),
        [
            (ValueError(SECRET), "ValueError"),
            (ModelProviderError(SECRET, status_code=429), "ModelProviderError (status 429)"),
            (ModelProviderError(SECRET), "ModelProviderError"),
            (ModelCallError(RunErrorCode.MODEL_TIMEOUT, SECRET), "ModelCallError MODEL_TIMEOUT"),
            (litellm.BadRequestError(SECRET, "gpt-5", "p"), "BadRequestError (status 400)"),
            (litellm.APIConnectionError(SECRET, "p", "gpt-5"), "APIConnectionError"),
            (ToolCallError(SECRET), "ToolCallError"),
            (ExceptionGroup(SECRET, [ValueError(SECRET)]), "ExceptionGroup (ValueError)"),
        ],
        ids=lambda value: value if isinstance(value, str) else "",
    )
    def test_a_handled_error_is_told_by_its_type_and_status(self, error: Exception, told: str) -> None:
        error.__cause__ = LookupError(SECRET)

        written = self._told(f"Error in Agent run: {SECRET}", logging.ERROR, error)

        assert written is not None
        assert SECRET not in written
        assert f": {told} (its text is left out" in written.splitlines()[0]
        assert ", in _filtered" in written, "its frames stay"

    def test_only_the_failure_the_toolkit_told_is_dropped(self) -> None:
        reported = ReportedToolCallError(SECRET)

        assert self._told(reported, logging.ERROR, reported) is None
        assert self._told(f"Could not run function lookup(q={SECRET})", error=reported) is None
        other = self._told(f"Cache not written: {SECRET}", error=reported)
        assert other is not None
        assert SECRET not in other
        assert self._told("Could not run function lookup()", error=ToolCallError(SECRET)) is not None

    def test_a_record_that_cannot_be_read_neither_raises_nor_leaks(self) -> None:
        class Broken:
            def __str__(self) -> str:
                raise RuntimeError(SECRET)

        written = self._told(Broken(), logging.ERROR)

        assert written
        assert SECRET not in written

    def test_every_logger_of_agno_has_the_filter_once(self) -> None:
        for each in (agent_logger, team_logger, workflow_logger, logging.getLogger("agno.utils.http")):
            assert sum(isinstance(f, ReportedToolFailureFilter) for f in each.filters) == 1

    def test_a_reload_leaves_one_filter(self, tmp_path: Path) -> None:
        code = (
            "import importlib, logging\n"
            "import digitalkin.community.agno as package, digitalkin.community.agno.log_filter as module\n"
            "importlib.reload(package)\n"
            "importlib.reload(module).ReportedToolFailureFilter.install()\n"
            "print(len(logging.getLogger('agno').filters))"
        )
        done = subprocess.run([sys.executable, "-c", code], cwd=tmp_path, capture_output=True, text=True, check=True)

        assert done.stdout.split()[-1] == "1"


class TestSource:
    """Every warning and error of the installed agno, read in its source."""

    @staticmethod
    def _calls() -> Iterator[tuple[str, CodeType, int]]:
        """Read the lines agno formats itself.

        Yields:
            The line with the secret as each value, the code that writes it and its line number.
        """
        root = Path(agno.__file__).parent
        for path in sorted(root.rglob("*.py")):
            source = path.read_text()
            if "log_warning" not in source and "log_error" not in source and "log_exception" not in source:
                continue
            tree = ast.parse(source)
            codes = [compile(tree, str(path), "exec")]
            for code in codes:
                codes.extend(each for each in code.co_consts if isinstance(each, CodeType))
            lines = {number: code for code in codes for _, _, number in code.co_lines() if number is not None}
            for node in ast.walk(tree):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Name)
                    and node.func.id in {"log_warning", "log_error", "log_exception"}
                    and node.args
                    and isinstance(node.args[0], ast.JoinedStr)
                    and any(isinstance(part, ast.FormattedValue) for part in node.args[0].values)
                ):
                    parts = node.args[0].values
                    text = "".join(str(each.value) if isinstance(each, ast.Constant) else f"<{SECRET}>" for each in parts)
                    yield text, lines[node.lineno], node.lineno

    @pytest.mark.timeout(60)
    def test_no_line_shows_a_value_nor_is_lost(self) -> None:
        keep, shown, total = ReportedToolFailureFilter(), set(), 0
        for text, code, lineno in self._calls():
            for error in (None, ValueError(SECRET)):
                record = logging.LogRecord("agno", logging.WARNING, agno_log.__file__, 1, text, None, None)
                record.exc_info = None if error is None else (type(error), error, None)
                assert keep._rewrite(record, SimpleNamespace(f_code=code, f_lineno=lineno, f_back=None))  # type: ignore[arg-type]
                total += 1
                written = record.getMessage()
                assert "it can quote the conversation" in written, text
                if SECRET in written:
                    shown.add(text.partition(SECRET)[0].rstrip("<"))

        assert total > 5000, "agno's lines are found"
        assert shown <= {"Parallel step ", "Router '", "Sandboxed agent '", ""}, "only the name of a step, a router or an agent"
