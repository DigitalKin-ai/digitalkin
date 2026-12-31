"""A mission keeps the user's request of a run that never ended normally (DEV-982).

A real agno ``Agent`` (or ``Team``) runs through :class:`AgnoHitlRunner` over a ``StorageDb`` whose
storage is a :class:`WireStorage`: every session is kept as serialized protobuf, so what a later turn
reads back crossed the ``Struct`` round trip. Only litellm's stream is scripted. A cut first run left
``outline_chat_history`` with 0 messages on magicbox (2026-11-25).

Contract: ``docs/changelog/1.0.7.md`` (DEV-982, "A turn's first event no longer waits for the kept
request") and the ``AgnoHitlRunner._keeping_request`` / ``StorageDb.keep_request`` docstrings.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

import pytest
from ag_ui.core.types import Tool as AgUiTool
from agno.agent import Agent
from agno.team import Team
from litellm.types.utils import ChatCompletionDeltaToolCall, Delta, Function, ModelResponseStream, StreamingChoices

from digitalkin.community.agno.agui_tools import AguiTools
from digitalkin.community.agno.db import AGNO_STORAGE_CONFIG, StorageDb
from digitalkin.community.agno.hitl import HITL_STORAGE_CONFIG, AgnoHitlRunner
from digitalkin.community.agno.safe_litellm import SafeLiteLLM
from tests.community.agno.agno_adapter_events import WireStorage

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_community]


class Mission:
    """One mission's host agent, its runner and its storage; litellm answers one scripted stream per call.

    A finish is ``stop`` (answers ``Voici.``), ``content_filter`` (a provider refusal: the run is saved
    as an error), ``tool_calls`` (a call to the frontend tool ``ask_form``: the run pauses) or ``hang``
    (one delta, then nothing: the run is cut from outside).
    """

    FORM: tuple[AgUiTool, ...] = (
        AgUiTool(name="ask_form", description="Ask the user", parameters={"type": "object", "properties": {}}),
    )

    def __init__(self, *finishes: str, team: bool = False) -> None:
        """Build the host and its runner over an empty storage.

        Args:
            finishes: How each model call ends, in order.
            team: Host a ``Team`` (leader ``crew``) instead of the agent ``ada``.
        """
        self.finishes = list(finishes)
        self.requests: list[list[dict[str, Any]]] = []
        self.held: asyncio.Event | None = None
        self.storage = WireStorage({**AGNO_STORAGE_CONFIG, **HITL_STORAGE_CONFIG})
        self.db = StorageDb(storage=self.storage)
        host: dict[str, Any] = {
            "model": SafeLiteLLM(id="claude-opus-5", client=self),
            "db": self.db,
            "tools": AguiTools.make_tools_factory([]),
            "cache_callables": False,
            "session_id": "missions:m1",
            "add_history_to_context": True,
            "telemetry": False,
        }
        agent: Agent | Team = (
            Team(id="crew", name="Crew", members=[Agent(id="analyst", name="analyst", telemetry=False)], **host)
            if team
            else Agent(id="ada", **host)
        )
        self.runner = AgnoHitlRunner(agent=agent, storage=self.storage)

    async def acompletion(self, **kwargs: Any) -> AsyncIterator[ModelResponseStream]:
        """Record the messages sent and answer the next scripted stream, once ``held`` is set when given.

        Returns:
            The stream.
        """
        self.requests.append(kwargs["messages"])
        finish = self.finishes.pop(0)

        async def stream() -> AsyncIterator[ModelResponseStream]:
            if self.held is not None:
                await self.held.wait()
            if finish == "hang":
                yield ModelResponseStream(choices=[StreamingChoices(index=0, delta=Delta(content="Je"))])
                await asyncio.Event().wait()
            if finish == "tool_calls":
                call = ChatCompletionDeltaToolCall(
                    id="call-ask", type="function", index=0, function=Function(name="ask_form", arguments="{}")
                )
                yield ModelResponseStream(choices=[StreamingChoices(index=0, delta=Delta(tool_calls=[call]))])
            yield ModelResponseStream(
                choices=[StreamingChoices(index=0, delta=Delta(content="Voici." if finish == "stop" else ""))]
            )
            yield ModelResponseStream(choices=[StreamingChoices(index=0, delta=Delta(), finish_reason=finish)])

        return stream()

    async def turn(self, message: str, *, send: Any = None, form: bool = False) -> Any:
        """Run one fresh turn on the mission's thread.

        Returns:
            The runner's answer.
        """

        async def quiet(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            return None

        return await self.runner.run(
            message, send=send or quiet, thread_id="t1", agui_tools=list(Mission.FORM) if form else None
        )

    def sent(self, call: int) -> list[tuple[str, Any]]:
        """What one model call was given, system prompt aside.

        Returns:
            ``(role, content)`` of each message.
        """
        return [
            (message["role"], message.get("content")) for message in self.requests[call] if message["role"] != "system"
        ]

    def stored(self) -> dict[str, tuple[str, list[tuple[str, Any]], str | None]]:
        """The session's runs as the backend holds them, keyed ``R1``, ``R1:request``, ``R2`` by turn.

        The request run is written beside the stream, so its position among the runs is not asserted.

        Returns:
            Run -> (status, its non-system messages, its owner id).
        """
        session = self.storage.stored("agno_sessions", "missions:m1")
        runs = session.model_dump()["runs"] if session is not None else []
        turns: dict[str, str] = {}
        rendered: dict[str, tuple[str, list[tuple[str, Any]], str | None]] = {}
        for run in runs:
            base, _, suffix = run["run_id"].partition(":")
            label = turns.setdefault(base, f"R{len(turns) + 1}") + (f":{suffix}" if suffix else "")
            messages = [
                (item["role"], item.get("content")) for item in run.get("messages") or [] if item["role"] != "system"
            ]
            rendered[label] = (run["status"], messages, run.get("agent_id") or run.get("team_id"))
        return rendered


@pytest.mark.regression
class TestARunThatNeverEnds:
    """DEV-982: a first run that fails, is cut or is cancelled leaves its request to the next turn."""

    async def test_a_refused_first_run_leaves_its_request_to_the_retry(self) -> None:
        mission = Mission("content_filter", "stop")

        await mission.turn("ORNITHORYNQUE-47 : écris le poème")
        await mission.turn("Tu as eu une erreur, réessaie.")

        assert mission.sent(1) == [
            ("user", "ORNITHORYNQUE-47 : écris le poème"),
            ("user", "Tu as eu une erreur, réessaie."),
        ]
        assert mission.stored() == {
            "R1": ("ERROR", [("user", "ORNITHORYNQUE-47 : écris le poème")], "ada"),
            "R1:request": ("COMPLETED", [("user", "ORNITHORYNQUE-47 : écris le poème")], "ada"),
            "R2": ("COMPLETED", [("user", "Tu as eu une erreur, réessaie."), ("assistant", "Voici.")], "ada"),
        }

    async def test_a_turn_whose_stream_is_cut_keeps_its_request_for_the_next_one(self) -> None:
        """The gateway connection drops on the first event: agno never saves the run."""
        mission = Mission("stop")

        async def gone(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            msg = "gateway connection lost"
            raise ConnectionError(msg)

        with pytest.raises(ConnectionError, match="gateway connection lost"):
            await mission.turn("ORNITHORYNQUE-47", send=gone)

        assert mission.stored() == {"R1:request": ("COMPLETED", [("user", "ORNITHORYNQUE-47")], "ada")}

        await mission.turn("réessaie")

        # The cut came with RUN_STARTED, before any model call: the retry is the first one.
        assert mission.sent(0) == [("user", "ORNITHORYNQUE-47"), ("user", "réessaie")]

    async def test_a_cancelled_turn_ends_only_once_its_request_is_stored(self) -> None:
        """The request write is still in flight when the cancel lands: the turn waits for it."""
        mission = Mission("hang")
        gate, first, at_end = asyncio.Event(), asyncio.Event(), []
        upsert = mission.storage.upsert

        async def slow_request_write(collection: str, record_id: str, data: Any, *args: Any, **kwargs: Any) -> Any:
            if any(str(run.get("run_id")).endswith(":request") for run in data.get("runs") or []):
                await gate.wait()
            return await upsert(collection, record_id, data, *args, **kwargs)

        async def send(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            first.set()

        mission.storage.upsert = slow_request_write  # type: ignore[method-assign]
        task = asyncio.create_task(mission.turn("ORNITHORYNQUE-47", send=send))
        task.add_done_callback(lambda _: at_end.append(mission.stored().get("R1:request")))
        await asyncio.wait_for(first.wait(), 5)
        task.cancel()
        asyncio.get_running_loop().call_later(0.05, gate.set)

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)

        assert at_end == [("COMPLETED", [("user", "ORNITHORYNQUE-47")], "ada")]
        assert mission.stored()["R1"][0] == "CANCELLED"

    async def test_the_first_event_does_not_wait_for_the_request(self) -> None:
        """The request is stored beside the stream: a slow storage never delays the first event."""
        mission = Mission("stop")
        gate, seen = asyncio.Event(), []
        upsert = mission.storage.upsert

        async def slow_request_write(collection: str, record_id: str, data: Any, *args: Any, **kwargs: Any) -> Any:
            if any(str(run.get("run_id")).endswith(":request") for run in data.get("runs") or []):
                await gate.wait()
            return await upsert(collection, record_id, data, *args, **kwargs)

        async def send(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            if not seen:
                seen.append(mission.stored())
                gate.set()

        mission.storage.upsert = slow_request_write  # type: ignore[method-assign]
        await asyncio.wait_for(mission.turn("ORNITHORYNQUE-47", send=send), 5)

        assert seen == [{}]
        assert mission.stored() == {"R1": ("COMPLETED", [("user", "ORNITHORYNQUE-47"), ("assistant", "Voici.")], "ada")}


@pytest.mark.lifecycle
class TestReleasedOnCompletion:
    """A run saved as completed holds its own request: the kept copy goes, and no turn reads it twice."""

    async def test_completed_turns_hold_each_request_once(self) -> None:
        mission = Mission("stop", "stop")

        await mission.turn("Bonjour")
        await mission.turn("Ça va ?")

        assert mission.sent(0) == [("user", "Bonjour")]
        assert mission.sent(1) == [("user", "Bonjour"), ("assistant", "Voici."), ("user", "Ça va ?")]
        assert mission.stored() == {
            "R1": ("COMPLETED", [("user", "Bonjour"), ("assistant", "Voici.")], "ada"),
            "R2": ("COMPLETED", [("user", "Ça va ?"), ("assistant", "Voici.")], "ada"),
        }

    async def test_a_request_written_after_its_run_completed_is_not_kept(self) -> None:
        """The request task loses the race to the completed save: it must not leave a copy behind."""
        mission = Mission("stop", "stop")
        saved = asyncio.Event()
        keep, upsert = mission.db.keep_request, mission.storage.upsert

        async def late_keep(session: dict[str, Any], run: dict[str, Any]) -> None:
            await saved.wait()
            await keep(session, run)

        async def watching_upsert(collection: str, record_id: str, data: Any, *args: Any, **kwargs: Any) -> Any:
            stored = await upsert(collection, record_id, data, *args, **kwargs)
            if any(
                run.get("status") == "COMPLETED" and not str(run.get("run_id")).endswith(":request")
                for run in data.get("runs") or []
            ):
                saved.set()
            return stored

        mission.db.keep_request = late_keep  # type: ignore[method-assign]
        mission.storage.upsert = watching_upsert  # type: ignore[method-assign]
        await asyncio.wait_for(mission.turn("Bonjour"), 5)
        await mission.turn("Ça va ?")

        assert mission.stored() == {
            "R1": ("COMPLETED", [("user", "Bonjour"), ("assistant", "Voici.")], "ada"),
            "R2": ("COMPLETED", [("user", "Ça va ?"), ("assistant", "Voici.")], "ada"),
        }
        assert mission.sent(1) == [("user", "Bonjour"), ("assistant", "Voici."), ("user", "Ça va ?")]


@pytest.mark.lifecycle
class TestPausedRuns:
    """agno leaves a paused run out of the history: the request stays until the run's continue completes."""

    async def test_a_pause_left_for_a_new_message_keeps_its_request(self) -> None:
        mission = Mission("tool_calls", "stop")

        pause = await mission.turn("ORNITHORYNQUE-47", form=True)
        await mission.turn("Laisse tomber, autre chose.", form=True)

        assert pause is not None
        assert pause.pending_tool_call_ids == ["call-ask"]
        assert mission.sent(1) == [("user", "ORNITHORYNQUE-47"), ("user", "Laisse tomber, autre chose.")]
        assert mission.stored() == {
            "R1": ("PAUSED", [("user", "ORNITHORYNQUE-47"), ("assistant", None)], "ada"),
            "R1:request": ("COMPLETED", [("user", "ORNITHORYNQUE-47")], "ada"),
            "R2": ("COMPLETED", [("user", "Laisse tomber, autre chose."), ("assistant", "Voici.")], "ada"),
        }

    async def test_a_continued_run_that_completes_releases_its_request(self) -> None:
        mission = Mission("tool_calls", "stop")
        await mission.turn("ORNITHORYNQUE-47", form=True)

        async def quiet(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            return None

        assert (
            await mission.runner.continue_paused_run(
                "t1", {"call-ask": "42"}, send=quiet, agui_tools=list(Mission.FORM)
            )
            is None
        )

        assert mission.stored() == {
            "R1": (
                "COMPLETED",
                [("user", "ORNITHORYNQUE-47"), ("assistant", None), ("tool", "42"), ("assistant", "Voici.")],
                "ada",
            )
        }
        assert mission.storage.stored("paused_runs", "t1") is None

    async def test_a_continued_run_reads_its_request_once(self) -> None:
        mission = Mission("tool_calls", "stop")
        await mission.turn("ORNITHORYNQUE-47", form=True)

        async def quiet(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            return None

        await mission.runner.continue_paused_run("t1", {"call-ask": "42"}, send=quiet, agui_tools=list(Mission.FORM))

        assert mission.sent(1) == [("user", "ORNITHORYNQUE-47"), ("assistant", None), ("tool", "42")]

    async def test_a_user_message_sent_with_the_answer_stays_in_the_history(self) -> None:
        """DEV-1113: the chat answer follows the tool result, once each, and the next turn still reads it."""
        mission = Mission("tool_calls", "stop", "stop")
        await mission.turn("Remplis le formulaire", form=True)

        async def quiet(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            return None

        await mission.runner.continue_paused_run(
            "t1", {"call-ask": "42"}, send=quiet, agui_tools=list(Mission.FORM), user_message="ORNITHORYNQUE-47"
        )
        await mission.turn("et ensuite ?")

        resumed = [
            ("user", "Remplis le formulaire"),
            ("assistant", None),
            ("tool", "42"),
            ("user", "ORNITHORYNQUE-47"),
        ]
        assert mission.sent(1) == resumed
        assert mission.sent(2) == [*resumed, ("assistant", "Voici."), ("user", "et ensuite ?")]

    @staticmethod
    async def resume(mission: Mission, message: str | None) -> Any:
        """Answer the form, with a chat message when one is given.

        Returns:
            The runner's answer.
        """

        async def quiet(_event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            return None

        return await mission.runner.continue_paused_run(
            "t1", {"call-ask": "42"}, send=quiet, agui_tools=list(Mission.FORM), user_message=message
        )

    @pytest.mark.parametrize("team", [False, True], ids=["agent", "team"])
    async def test_a_resume_that_fails_leaves_its_user_message_to_the_next_turn(self, team: bool) -> None:
        mission = Mission("tool_calls", "content_filter", "stop", team=team)
        await mission.turn("Remplis le formulaire", form=True)

        await self.resume(mission, "ORNITHORYNQUE-47")
        await mission.turn("réessaie")

        assert mission.sent(2) == [
            ("user", "Remplis le formulaire"),
            ("assistant", None),
            ("tool", "42"),
            ("user", "ORNITHORYNQUE-47"),
            ("user", "réessaie"),
        ]
        call, result = [message for message in mission.requests[2] if message["role"] in {"assistant", "tool"}]
        assert [item["function"]["name"] for item in call["tool_calls"]] == ["ask_form"]
        assert call["tool_calls"][0]["id"] == result["tool_call_id"]

    @pytest.mark.parametrize("team", [False, True], ids=["agent", "team"])
    async def test_a_form_answered_then_cut_is_not_asked_again(self, team: bool) -> None:
        """No chat message: the next turn still reads that the form was asked and what it answered."""
        mission = Mission("tool_calls", "hang", "stop", team=team)
        await mission.turn("Remplis le formulaire", form=True)

        with pytest.raises(TimeoutError):
            await asyncio.wait_for(self.resume(mission, None), 0.5)
        await mission.turn("réessaie")

        assert mission.sent(2) == [
            ("user", "Remplis le formulaire"),
            ("assistant", None),
            ("tool", "42"),
            ("user", "réessaie"),
        ]

    async def test_a_kept_resume_leaves_the_earlier_turns_out(self) -> None:
        """The paused run carries the mission's history: its kept copy holds its own turn only."""
        mission = Mission("stop", "tool_calls", "content_filter", "stop")
        await mission.turn("Bonjour")
        await mission.turn("Remplis le formulaire", form=True)

        await self.resume(mission, "ORNITHORYNQUE-47")
        await mission.turn("réessaie")

        assert mission.sent(3) == [
            ("user", "Bonjour"),
            ("assistant", "Voici."),
            ("user", "Remplis le formulaire"),
            ("assistant", None),
            ("tool", "42"),
            ("user", "ORNITHORYNQUE-47"),
            ("user", "réessaie"),
        ]

    async def test_a_resume_cut_then_tried_again_keeps_its_user_message_once(self) -> None:
        """The cut leaves the pause in place: the same answer comes back, then the run completes."""
        mission = Mission("tool_calls", "hang", "content_filter", "stop")
        await mission.turn("Remplis le formulaire", form=True)

        with pytest.raises(TimeoutError):
            await asyncio.wait_for(self.resume(mission, "ORNITHORYNQUE-47"), 0.5)
        await self.resume(mission, "ORNITHORYNQUE-47")

        assert mission.stored()["R1:request"][1] == [
            ("user", "Remplis le formulaire"),
            ("assistant", None),
            ("tool", "42"),
            ("user", "ORNITHORYNQUE-47"),
        ]

    async def test_a_resume_that_completes_releases_every_kept_message(self) -> None:
        mission = Mission("tool_calls", "tool_calls", "stop")
        await mission.turn("Remplis le formulaire", form=True)

        assert await self.resume(mission, "un") is not None
        assert mission.stored()["R1:request"][1] == [
            ("user", "Remplis le formulaire"),
            ("assistant", None),
            ("tool", "42"),
            ("user", "un"),
        ]
        assert await self.resume(mission, "deux") is None

        assert list(mission.stored()) == ["R1"]


@pytest.mark.edge_case
class TestOwnerAndRefusals:
    """The request is stored under the host that ran it, and a storage refusal never fails the turn."""

    async def test_a_team_keeps_its_request_under_the_team(self) -> None:
        mission = Mission("content_filter", "stop", team=True)

        await mission.turn("ORNITHORYNQUE-47")
        await mission.turn("réessaie")

        assert mission.sent(1) == [("user", "ORNITHORYNQUE-47"), ("user", "réessaie")]
        stored = mission.stored()
        assert stored["R1:request"] == ("COMPLETED", [("user", "ORNITHORYNQUE-47")], "crew")
        session = mission.storage.stored("agno_sessions", "missions:m1").model_dump()
        assert (session["team_id"], session["agent_id"]) == ("crew", None)
        assert [run.get("agent_id") for run in session["runs"]] == [None, None, None]

    async def test_a_request_the_storage_refuses_never_fails_the_turn(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        mission = Mission("stop")
        mission.held = asyncio.Event()
        upsert, events = mission.storage.upsert, []

        async def refusing(collection: str, record_id: str, data: Any, *args: Any, **kwargs: Any) -> Any:
            if any(str(run.get("run_id")).endswith(":request") for run in data.get("runs") or []):
                assert mission.held is not None
                mission.held.set()
                msg = "storage service unavailable"
                raise RuntimeError(msg)
            return await upsert(collection, record_id, data, *args, **kwargs)

        async def send(event: Any) -> None:  # ruff: ignore[unused-async] - the runner awaits its callback
            events.append(event.event)

        mission.storage.upsert = refusing  # type: ignore[method-assign]
        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            assert await mission.turn("ORNITHORYNQUE-47", send=send) is None

        assert events[-1] == "run_completed"
        assert mission.stored() == {"R1": ("COMPLETED", [("user", "ORNITHORYNQUE-47"), ("assistant", "Voici.")], "ada")}
        # A record caught by two handlers counts once.
        (failure,) = {
            id(record): record for record in caplog.records if "keeping the request" in record.getMessage()
        }.values()
        assert failure.getMessage().startswith("Session missions:m1: keeping the request ")
        assert failure.getMessage().endswith(":request failed")
        assert failure.exc_info is not None
        assert str(failure.exc_info[1]) == "storage service unavailable"
