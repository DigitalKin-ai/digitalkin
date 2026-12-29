"""Every failure of a model or of a tool has a visible line, and debug gives its whole text.

The model answers through the real proxy client, and the run is read by the SDK's runner. A secret is in no line.
"""

from __future__ import annotations

import json
import logging
from typing import Any, ClassVar

import httpx
import pytest

pytest.importorskip("agno", reason="optional agno dependency not installed")

from agno.agent import Agent

from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG, AgnoHitlRunner
from digitalkin.community.agno.module_toolkit import ModuleToolkit
from digitalkin.models.events import AgentRunEvent
from tests.community.agno.agno_adapter_events import WireStorage
from tests.community.agno.test_safe_litellm_wire import _Proxy
from tests.community.agno.toolkits.toolkit_world import ScriptedCommunication, World
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_community, pytest.mark.security]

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


class _Cut(httpx.AsyncByteStream):
    """A stream the proxy cuts after its first chunk."""

    async def __aiter__(self) -> Any:
        """Give one chunk, then fail.

        Yields:
            The chunk.

        Raises:
            ReadError: After it.
        """
        delta = {"index": 0, "delta": {"role": "assistant", "content": "Herons "}, "finish_reason": None}
        base = {"id": "c1", "object": "chat.completion.chunk", "created": 0, "model": "gpt-5", "choices": [delta]}
        yield f"data: {json.dumps(base)}\n\n".encode()
        raise httpx.ReadError(SAID)


class Runs:
    """One failing run of an agent."""

    @staticmethod
    def call(name: str) -> httpx.Response:
        """Build the answer of a model that calls a tool.

        Returns:
            The stream.
        """
        base = {"id": "c0", "object": "chat.completion.chunk", "created": 0, "model": "gpt-5"}
        call = {"index": 0, "id": "call_1", "type": "function", "function": {"name": name, "arguments": "{}"}}
        frames = [
            {"index": 0, "delta": {"role": "assistant", "tool_calls": [call]}, "finish_reason": None},
            {"index": 0, "delta": {}, "finish_reason": "tool_calls"},
        ]
        sent = "".join(f"data: {json.dumps({**base, 'choices': [frame]})}\n\n" for frame in frames)
        return httpx.Response(
            200, content=f"{sent}data: [DONE]\n\n".encode(), headers={"content-type": "text/event-stream"}
        )

    @staticmethod
    def lookup() -> str:
        """Look up a row.

        Raises:
            LookupError: Always.
        """
        raise LookupError(SAID)

    @classmethod
    def scene(cls, case: str) -> tuple[list[httpx.Response | Exception], list[Any]]:
        """Script a failure.

        Returns:
            The answers of the model, and the tools of the agent.
        """
        if case.isdigit():
            return [_Proxy.error(int(case), SAID) for _ in range(4)], []
        if case == "timeout":
            return [httpx.ReadTimeout(SAID) for _ in range(4)], []
        if case == "cut":
            headers = {"content-type": "text/event-stream"}
            return [httpx.Response(200, stream=_Cut(), headers=headers) for _ in range(4)], []
        if case == "tool":
            return [cls.call("lookup"), _Proxy.stream("Done")], [cls.lookup]
        refusal = {"root": {"protocol": "stream.error", "code": "BUSY", "message": SAID, "fatal": True}}
        world, info = World(ScriptedCommunication([refusal])), World.info()
        world.context.tool_cache.add(info)
        kit = ModuleToolkit(world.context, info, timeout_seconds=1)
        return [cls.call(f"{info.slug}__search_documents"), _Proxy.stream("Done")], [kit]

    @classmethod
    async def play(cls, case: str, level: int) -> tuple[WrittenLog, list[Any]]:
        """Play a run.

        Returns:
            What was written, and the events sent.
        """
        answers, tools = cls.scene(case)
        events: list[Any] = []

        async def send(event: Any) -> None:
            events.append(event)

        agent = Agent(name="Ada", model=_Proxy(*answers).model(), tools=tools, telemetry=False)
        runner = AgnoHitlRunner(agent=agent, storage=WireStorage(dict(HITL_STORAGE_CONFIG)))
        with WrittenLog(level) as log:
            await runner.run("Where do herons nest?", send=send, thread_id="t1")
        return log, events


class TestVisibleFailures:
    """The table of the failures of a model and of a tool, at both levels."""

    CASES: ClassVar[list[tuple[str, tuple[str, ...]]]] = [
        ("401", ("WARNING", "gpt-5", "MODEL_AUTHENTICATION_FAILED", "ERROR Agno run ")),
        ("429", ("WARNING", "gpt-5", "MODEL_RATE_LIMITED", "ERROR Agno run ")),
        ("500", ("WARNING", "gpt-5", "MODEL_UNAVAILABLE", "ERROR Agno run ")),
        ("timeout", ("WARNING", "gpt-5", "MODEL_TIMEOUT", "ERROR Agno run ")),
        ("cut", ("WARNING", "gpt-5", "MODEL_STREAM_INTERRUPTED", "ERROR Agno run ")),
        ("tool", ("Could not run function lookup: LookupError",)),
        ("module-tool", ("WARNING", "search_documents", "BUSY")),
    ]

    @pytest.mark.parametrize("level", [logging.INFO, logging.DEBUG])
    @pytest.mark.parametrize(("case", "said"), CASES, ids=[case[0] for case in CASES])
    async def test_a_failure_is_visible_and_debug_gives_its_text(
        self, caplog: pytest.LogCaptureFixture, case: str, said: tuple[str, ...], level: int
    ) -> None:
        """Without a warning or an error that names it, this test breaks."""
        with caplog.at_level(logging.WARNING):
            log, _events = await Runs.play(case, level)
        # agno tells the failure of a tool of the process itself, through the filter that leaves its text out.
        agno = "\n".join(caplog.handler.format(each) for each in caplog.records if each.name.startswith("agno"))

        assert [words for words in said if words not in log.failures + agno] == [], log.text
        assert "Ornithorynque" not in log.visible + agno
        assert ("Ornithorynque" in log.debug) is (level == logging.DEBUG)
        assert [key for key in (SECRET, *KEYS) if key in log.text + agno] == []

    async def test_what_the_model_received_and_answered_is_shown_at_debug_once(self) -> None:
        """The request and the assembled answer: no line per chunk."""
        agent = Agent(name="Ada", model=_Proxy(_Proxy.stream(*"Herons nest in reeds".split())).model(), telemetry=False)
        events: list[Any] = []

        async def send(event: Any) -> None:
            events.append(event)

        runner = AgnoHitlRunner(agent=agent, storage=WireStorage(dict(HITL_STORAGE_CONFIG)))
        with WrittenLog() as log:
            await runner.run("Where do herons nest?", send=send, thread_id="t1")

        assert "Where do herons nest?" not in log.visible
        asked = [line for _level, line in log.lines if line.startswith("DEBUG Request to model gpt-5")]
        answered = [line for _level, line in log.lines if line.startswith("DEBUG Received from model gpt-5")]
        assert len(asked) == len(answered) == 1
        assert "Where do herons nest?" in asked[0]
        assert "Heronsnestinreeds" in answered[0]
        assert any(event.event == AgentRunEvent.RUN_COMPLETED for event in events)
