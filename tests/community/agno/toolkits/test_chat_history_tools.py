"""ChatHistoryTools read through the real Agno session API.

The host is a real ``Agent`` or ``Team`` over Agno's ``InMemoryDb``: the toolkit's paging sits on
``aget_session_messages``, whose own rules (one system message, a ``limit`` window that drops its
leading tool messages, history copies and member runs skipped) decide what a page really holds.
A hand-written host that only filters roles hides all of them.
"""

import json
from typing import Any

import pytest
from agno.agent import Agent
from agno.db.in_memory import InMemoryDb
from agno.media import Audio, File, Image, Video
from agno.models.message import Message
from agno.run.agent import RunOutput
from agno.run.base import RunStatus
from agno.run.team import TeamRunOutput
from agno.session.agent import AgentSession
from agno.session.team import TeamSession
from agno.team import Team

from digitalkin.community.agno import AguiTools
from digitalkin.community.agno.toolkits import ChatHistoryTools

pytestmark = [pytest.mark.comp_community]

UNAVAILABLE = "chat history is not available"


class Thread:
    """A stored Agno session and the toolkit bound to the agent that reads it."""

    @staticmethod
    def run(index: int) -> RunOutput:
        """One completed run of a tool-using agent: system, question, tool call, tool result, answer.

        Message ids are ``r<run><kind>``; the tool result of run 2 is an error.

        Returns:
            The run.
        """
        base = 1_700_000_000 + index * 100
        return RunOutput(
            run_id=f"run{index}",
            agent_id="agent-1",
            session_id="s1",
            status=RunStatus.completed,
            messages=[
                Message(role="system", content=f"You are run {index}.", id=f"r{index}s", created_at=base),
                Message(role="user", content=f"question {index}", id=f"r{index}u", created_at=base + 1),
                Message(role="assistant", content=f"calling search {index}", id=f"r{index}a1", created_at=base + 2),
                Message(
                    role="tool",
                    content=f"search output {index}",
                    id=f"r{index}t",
                    tool_name="rag__search",
                    tool_call_error=index == 2,
                    created_at=base + 3,
                ),
                Message(role="assistant", content=f"answer {index}", id=f"r{index}a2", created_at=base + 4),
            ],
        )

    @staticmethod
    def users(count: int) -> list[RunOutput]:
        """``count`` one-message runs, ids ``m0`` … ``m<count-1>``.

        Returns:
            The runs.
        """
        return [
            RunOutput(
                run_id=f"run{i}",
                agent_id="agent-1",
                session_id="s1",
                status=RunStatus.completed,
                messages=[Message(role="user", content=f"q{i}", id=f"m{i}", created_at=i)],
            )
            for i in range(count)
        ]

    @staticmethod
    def tools(runs: list[RunOutput] | None = None, *, db: InMemoryDb | None = None) -> ChatHistoryTools:
        """Store the runs as session ``s1`` and bind a toolkit to a real agent reading it.

        Args:
            runs: The session's runs; three tool-using runs when omitted.
            db: The Agno database; a fresh ``InMemoryDb`` when omitted.

        Returns:
            The bound toolkit.
        """
        db = db or InMemoryDb()
        db.upsert_session(
            AgentSession(session_id="s1", runs=[Thread.run(i) for i in range(3)] if runs is None else runs)
        )
        tools = ChatHistoryTools(session_id="s1")
        tools.host = Agent(id="agent-1", db=db, telemetry=False)
        return tools

    @staticmethod
    async def outline(tools: ChatHistoryTools, **kwargs: Any) -> dict[str, Any]:
        """Call ``outline_chat_history`` and return its ``output``.

        Returns:
            The decoded output.
        """
        envelope = json.loads(await tools.outline_chat_history(**kwargs))
        assert envelope["metadata"] == {"success": True, "tool": "outline_chat_history"}
        return envelope["output"]

    @staticmethod
    async def read(tools: ChatHistoryTools, **kwargs: Any) -> dict[str, Any]:
        """Call ``read_chat_messages`` and return its ``output``.

        Returns:
            The decoded output.
        """
        envelope = json.loads(await tools.read_chat_messages(**kwargs))
        assert envelope["metadata"] == {"success": True, "tool": "read_chat_messages"}
        return envelope["output"]


class FlakyDb(InMemoryDb):
    """An Agno database whose first session reads fail."""

    def __init__(self, failures: int) -> None:
        """Fail the first ``failures`` session reads."""
        super().__init__()
        self.failures = failures

    def get_session(self, *args: Any, **kwargs: Any) -> Any:
        """Raise while failures remain, else read the session.

        Returns:
            The stored session.

        Raises:
            ConnectionError: While failures remain.
        """
        if self.failures > 0:
            self.failures -= 1
            msg = "storage unavailable"
            raise ConnectionError(msg)
        return super().get_session(*args, **kwargs)


@pytest.mark.contract
class TestOutline:
    """The outline is a metadata index of the thread: who said what, how long, never the body."""

    async def test_the_default_outline_lists_everything_but_the_system_prompt_in_thread_order(self) -> None:
        output = await Thread.outline(Thread.tools())

        assert [(row["ord"], row["id"], row["role"]) for row in output["messages"]] == [
            (0, "r0u", "human"),
            (1, "r0a1", "ai"),
            (2, "r0t", "tool"),
            (3, "r0a2", "ai"),
            (4, "r1u", "human"),
            (5, "r1a1", "ai"),
            (6, "r1t", "tool"),
            (7, "r1a2", "ai"),
            (8, "r2u", "human"),
            (9, "r2a1", "ai"),
            (10, "r2t", "tool"),
            (11, "r2a2", "ai"),
        ]
        assert {key: value for key, value in output.items() if key != "messages"} == {
            "total": 12,
            "returned": 12,
            "offset": 0,
        }

    async def test_rows_carry_metadata_only_with_the_tool_name_and_its_error_flag(self) -> None:
        rows = {row["id"]: row for row in (await Thread.outline(Thread.tools()))["messages"]}

        assert rows["r1u"] == {
            "ord": 4,
            "id": "r1u",
            "role": "human",
            "ts": 1_700_000_101,
            "chars": 10,
            "preview": "question 1",
        }
        assert rows["r1t"] == {
            "ord": 6,
            "id": "r1t",
            "role": "tool",
            "ts": 1_700_000_103,
            "chars": 15,
            "preview": "search output 1",
            "name": "rag__search",
        }
        assert rows["r2t"] == {
            "ord": 10,
            "id": "r2t",
            "role": "tool",
            "ts": 1_700_000_203,
            "chars": 15,
            "preview": "search output 2",
            "name": "rag__search",
            "error": True,
        }

    async def test_a_long_body_is_previewed_and_media_is_only_flagged(self) -> None:
        run = RunOutput(
            run_id="run0",
            agent_id="agent-1",
            session_id="s1",
            status=RunStatus.completed,
            messages=[
                Message(
                    role="user",
                    content="a" * 120 + "TAIL" * 45,
                    id="long",
                    created_at=7,
                    images=[Image(content=b"RAWBYTES", id="img1", mime_type="image/png", format="png")],
                ),
                Message(role="assistant", content=None, id="empty", created_at=8),
            ],
        )

        output = await Thread.outline(Thread.tools([run]))

        assert output["messages"] == [
            {"ord": 0, "id": "long", "role": "human", "ts": 7, "chars": 300, "preview": "a" * 120, "has_media": True},
            {"ord": 1, "id": "empty", "role": "ai", "ts": 8, "chars": 0, "preview": ""},
        ]

    @pytest.mark.parametrize(
        "media",
        [
            {"images": [Image(url="https://files/i.png", id="i1")]},
            {"audio": [Audio(url="https://files/a.mp3", id="a1")]},
            {"videos": [Video(url="https://files/v.mp4", id="v1")]},
            {"files": [File(url="https://files/f.pdf", id="f1")]},
        ],
        ids=["image", "audio", "video", "file"],
    )
    async def test_each_kind_of_attached_media_is_flagged_on_its_own_row(self, media: dict[str, Any]) -> None:
        """``_index_row`` flags images, files, videos and audio alike; a row without media carries no flag."""
        run = RunOutput(
            run_id="run0",
            agent_id="agent-1",
            session_id="s1",
            status=RunStatus.completed,
            messages=[
                Message(role="user", content="see attached", id="with", created_at=1, **media),
                Message(role="assistant", content="seen", id="without", created_at=2),
            ],
        )

        output = await Thread.outline(Thread.tools([run]))

        assert [(row["id"], row.get("has_media")) for row in output["messages"]] == [("with", True), ("without", None)]
        assert "https://files/" not in json.dumps(output), "the outline never carries the media itself"

    @pytest.mark.parametrize(
        ("kwargs", "ids", "offset"),
        [
            ({"first": 2}, ["r0u", "r0a1"], 0),
            ({"first": 2, "offset": 3}, ["r0a2", "r1u"], 3),
            ({"first": 5, "offset": 10}, ["r2t", "r2a2"], 10),
            ({"first": 5, "offset": 12}, [], 12),
            ({"first": 0}, [], 0),
            ({"first": -3}, [], 0),
            ({"first": 1, "offset": -5}, ["r0u"], 0),
            ({"first": 1, "last": 3}, ["r0u"], 0),
            ({"offset": 11}, ["r2a2"], 11),
        ],
        ids=[
            "first-page",
            "second-page",
            "short-last-page",
            "past-the-end",
            "zero",
            "negative-count",
            "negative-offset",
            "first-wins-over-last",
            "offset-alone",
        ],
    )
    async def test_first_pages_from_the_oldest_message(
        self, kwargs: dict[str, Any], ids: list[str], offset: int
    ) -> None:
        output = await Thread.outline(Thread.tools(), **kwargs)

        assert [row["id"] for row in output["messages"]] == ids
        assert [row["ord"] for row in output["messages"]] == list(range(offset, offset + len(ids)))
        assert (output["total"], output["returned"], output["offset"]) == (12, len(ids), offset)
        assert "note" not in output

    @pytest.mark.parametrize(
        ("kwargs", "ids"),
        [
            ({"last": 1}, ["r2a2"]),
            ({"last": 3}, ["r2a1", "r2t", "r2a2"]),
            ({"last": 3, "offset": 1}, ["r2u", "r2a1", "r2t"]),
            ({"last": 2, "offset": 1}, ["r2a1", "r2t"]),
            ({"last": 4, "offset": 8}, ["r0u", "r0a1", "r0t", "r0a2"]),
            ({"last": 50}, [f"r{run}{kind}" for run in range(3) for kind in ("u", "a1", "t", "a2")]),
            ({"last": 0}, []),
            ({"last": 2}, ["r2t", "r2a2"]),
            ({"last": 1, "offset": 1}, ["r2t"]),
        ],
        ids=[
            "last-one",
            "last-three",
            "skip-one-from-the-end",
            "window-ending-on-a-tool",
            "window-reaching-the-start",
            "more-than-the-thread",
            "zero",
            "window-starting-on-a-tool",
            "single-tool-message-window",
        ],
    )
    async def test_last_pages_from_the_most_recent_message(self, kwargs: dict[str, Any], ids: list[str]) -> None:
        """``last``: "Return only the last N messages (most recent)"; ``offset`` skips from that end."""
        output = await Thread.outline(Thread.tools(), **kwargs)

        assert [row["id"] for row in output["messages"]] == ids
        assert output["total"] is None, "'total' is null when 'last' is used"
        assert (output["returned"], output["offset"]) == (len(ids), kwargs.get("offset", 0))

    @pytest.mark.parametrize(
        ("kwargs", "ids"),
        [
            ({"role": "human"}, ["r0u", "r1u", "r2u"]),
            ({"role": "ai"}, ["r0a1", "r0a2", "r1a1", "r1a2", "r2a1", "r2a2"]),
            ({"role": "tool"}, ["r0t", "r1t", "r2t"]),
            ({"role": "tool", "first": 1, "offset": 1}, ["r1t"]),
            ({"role": "human", "last": 1}, ["r2u"]),
            ({"role": "ai", "last": 3, "offset": 1}, ["r1a1", "r1a2", "r2a1"]),
            ({"role": "tool", "last": 1}, ["r2t"]),
            ({"role": "tool", "last": 2}, ["r1t", "r2t"]),
        ],
        ids=["human", "ai", "tool", "tool-paged-first", "last-human", "ai-tail-offset", "last-tool", "last-two-tools"],
    )
    async def test_a_role_filter_keeps_only_that_role_and_pages_within_it(
        self, kwargs: dict[str, Any], ids: list[str]
    ) -> None:
        output = await Thread.outline(Thread.tools(), **kwargs)

        assert [row["id"] for row in output["messages"]] == ids
        assert {row["role"] for row in output["messages"]} == {kwargs["role"]}

    async def test_the_system_role_lists_the_system_prompt_and_nothing_else(self) -> None:
        output = await Thread.outline(Thread.tools(), role="system")

        assert [(row["ord"], row["id"], row["role"]) for row in output["messages"]] == [(0, "r0s", "system")]
        assert output["total"] == 1

    @pytest.mark.validation
    @pytest.mark.parametrize("role", ["bogus", "Human", "user", "assistant", ""])
    async def test_an_unknown_role_is_refused_with_the_accepted_ones(self, role: str) -> None:
        """The LLM-facing labels are human/ai/tool/system: Agno's own role names are not accepted."""
        envelope = json.loads(await Thread.tools().outline_chat_history(role=role))

        assert envelope == {
            "error": f"invalid role '{role}'; use one of: human, ai, tool, system",
            "metadata": {"success": False, "tool": "outline_chat_history"},
        }

    async def test_history_copies_and_member_runs_are_not_listed(self) -> None:
        """The toolkit is leader-only: a team member's sub-conversation is not the leader's history."""
        db = InMemoryDb()
        runs = [
            TeamRunOutput(
                run_id="t0",
                team_id="team-1",
                session_id="s1",
                status=RunStatus.completed,
                messages=[
                    Message(role="user", content="lead question", id="lu", created_at=1),
                    Message(role="assistant", content="lead answer", id="la", created_at=2),
                ],
            ),
            RunOutput(
                run_id="m0",
                agent_id="member-1",
                parent_run_id="t0",
                session_id="s1",
                status=RunStatus.completed,
                messages=[
                    Message(role="user", content="member task", id="mu", created_at=3),
                    Message(role="assistant", content="member answer", id="ma", created_at=4),
                ],
            ),
            TeamRunOutput(
                run_id="t1",
                team_id="team-1",
                session_id="s1",
                status=RunStatus.completed,
                messages=[
                    Message(role="user", content="lead question", id="lu", created_at=1, from_history=True),
                    Message(role="assistant", content="lead answer", id="la", created_at=2, from_history=True),
                    Message(role="user", content="second question", id="lu2", created_at=5),
                ],
            ),
        ]
        db.upsert_session(TeamSession(session_id="s1", team_id="team-1", runs=runs))
        tools = ChatHistoryTools(session_id="s1")
        tools.host = Team(id="team-1", members=[Agent(id="member-1", telemetry=False)], db=db, telemetry=False)

        output = await Thread.outline(tools)
        read = await Thread.read(tools, ids=["ma", "lu2", "mu"])

        assert [row["id"] for row in output["messages"]] == ["lu", "la", "lu2"]
        assert output["total"] == 3
        assert ([row["id"] for row in read["messages"]], read["missing"]) == (["lu2"], ["ma", "mu"])


@pytest.mark.edge_case
class TestOutlineCaps:
    """Page caps: 50 rows by default, 200 at most, and a note telling the model the page is partial."""

    @pytest.mark.parametrize(
        ("count", "kwargs", "first_id", "last_id", "returned", "note"),
        [
            (50, {}, "m0", "m49", 50, None),
            (51, {}, "m0", "m49", 50, "showing 50 of 51 messages; pass first/last/offset to page."),
            (60, {"offset": 5}, "m5", "m54", 50, "showing 50 of 60 messages; pass first/last/offset to page."),
            (60, {"offset": 10}, "m10", "m59", 50, None),
            (60, {"offset": 20}, "m20", "m59", 40, None),
            (250, {"first": 200}, "m0", "m199", 200, None),
            (250, {"first": 201}, "m0", "m199", 200, "'first' was capped at 200; page with offset."),
            (250, {"first": 500, "offset": 30}, "m30", "m229", 200, "'first' was capped at 200; page with offset."),
            (250, {"last": 200}, "m50", "m249", 200, None),
            (250, {"last": 500}, "m50", "m249", 200, "'last' was capped at 200; page with offset."),
            (250, {"last": 500, "offset": 30}, "m20", "m219", 200, "'last' was capped at 200; page with offset."),
        ],
        ids=[
            "exactly-a-page",
            "one-over-a-page",
            "partial-with-offset",
            "offset-page-reaching-the-end",
            "short-offset-page",
            "first-at-the-cap",
            "first-over-the-cap",
            "first-capped-with-offset",
            "last-at-the-cap",
            "last-over-the-cap",
            "last-capped-with-offset",
        ],
    )
    async def test_page_bounds_and_note(
        self, count: int, kwargs: dict[str, Any], first_id: str, last_id: str, returned: int, note: str | None
    ) -> None:
        output = await Thread.outline(Thread.tools(Thread.users(count)), **kwargs)

        rows = output["messages"]
        assert (rows[0]["id"], rows[-1]["id"], len(rows), output["returned"]) == (first_id, last_id, returned, returned)
        assert output.get("note") == note


@pytest.mark.contract
class TestRead:
    """``read_chat_messages`` returns full bodies for the requested ids, and says which ids are gone."""

    async def test_messages_come_back_in_the_requested_order_with_missing_ids_listed(self) -> None:
        output = await Thread.read(Thread.tools(), ids=["r2t", "ghost", "r0u", "r0s", "never"])

        assert output == {
            "messages": [
                {
                    "id": "r2t",
                    "role": "tool",
                    "ts": 1_700_000_203,
                    "content": "search output 2",
                    "name": "rag__search",
                    "error": True,
                },
                {"id": "r0u", "role": "human", "ts": 1_700_000_001, "content": "question 0"},
                {"id": "r0s", "role": "system", "ts": 1_700_000_000, "content": "You are run 0."},
            ],
            "missing": ["ghost", "never"],
        }

    @pytest.mark.parametrize(
        ("length", "limit", "truncated"),
        [(10, 10, False), (11, 10, True), (4000, None, False), (4001, None, True)],
        ids=["at-the-limit", "one-over", "at-the-default", "one-over-the-default"],
    )
    async def test_a_body_is_truncated_only_past_the_limit(
        self, length: int, limit: int | None, truncated: bool
    ) -> None:
        body = "".join(str(i % 10) for i in range(length))
        run = RunOutput(
            run_id="run0",
            agent_id="agent-1",
            session_id="s1",
            status=RunStatus.completed,
            messages=[Message(role="assistant", content=body, id="big", created_at=3)],
        )
        kwargs = {} if limit is None else {"max_content_chars": limit}

        (row,) = (await Thread.read(Thread.tools([run]), ids=["big"], **kwargs))["messages"]

        cut = limit or 4000
        expected = {"id": "big", "role": "ai", "ts": 3, "content": body}
        if truncated:
            expected = {**expected, "content": body[:cut] + " […truncated]", "truncated": True}
        assert row == expected

    async def test_both_caps_apply_and_are_reported_in_one_note(self) -> None:
        runs = Thread.users(60)
        runs[3].messages[0].content = "y" * 30_000
        tools = Thread.tools(runs)

        output = await Thread.read(tools, ids=[f"m{i}" for i in range(60)], max_content_chars=100_000)

        assert [row["id"] for row in output["messages"]] == [f"m{i}" for i in range(50)]
        assert output["missing"] == [], "an id beyond the cap was not looked up: it is not 'missing'"
        assert output["note"] == (
            "only the first 50 of 60 ids were read; request the rest separately. "
            "max_content_chars was capped at 20000 (asked 100000)."
        )
        assert output["messages"][3]["content"] == "y" * 20_000 + " […truncated]"
        assert output["messages"][3]["truncated"] is True
        assert "truncated" not in output["messages"][4]

    @pytest.mark.parametrize(("ids", "limit"), [(50, 20_000), (1, 4000)], ids=["exactly-at-both-caps", "defaults"])
    async def test_requests_within_the_caps_carry_no_note(self, ids: int, limit: int) -> None:
        output = await Thread.read(
            Thread.tools(Thread.users(60)), ids=[f"m{i}" for i in range(ids)], max_content_chars=limit
        )

        assert len(output["messages"]) == ids
        assert "note" not in output

    @pytest.mark.security
    async def test_media_is_referenced_by_kind_and_id_never_inlined(self) -> None:
        run = RunOutput(
            run_id="run0",
            agent_id="agent-1",
            session_id="s1",
            status=RunStatus.completed,
            messages=[
                Message(
                    role="user",
                    content="see these",
                    id="m0",
                    created_at=9,
                    files=[File(url="https://files/f.pdf", id="file1", mime_type="application/pdf")],
                    videos=[Video(url="https://files/v.mp4", id="vid1", mime_type="video/mp4", format="mp4")],
                    audio=[Audio(url="https://files/a.mp3", id="aud1", mime_type="audio/mpeg", format="mp3")],
                    images=[
                        Image(content=b"RAWBYTES", id="img1", mime_type="image/png", format="png"),
                        Image(url="https://files/signed.png?X-Amz-Signature=deadbeef", id="img2"),
                    ],
                )
            ],
        )

        raw = await Thread.tools([run]).read_chat_messages(ids=["m0"])

        assert json.loads(raw)["output"]["messages"] == [
            {
                "id": "m0",
                "role": "human",
                "ts": 9,
                "content": "see these",
                "media": [
                    {"kind": "image", "id": "img1", "mime_type": "image/png", "format": "png"},
                    {"kind": "image", "id": "img2", "mime_type": None, "format": None},
                    {"kind": "audio", "id": "aud1", "mime_type": "audio/mpeg", "format": "mp3"},
                    {"kind": "video", "id": "vid1", "mime_type": "video/mp4", "format": "mp4"},
                    {"kind": "file", "id": "file1", "mime_type": "application/pdf", "format": None},
                ],
            }
        ]
        assert "RAWBYTES" not in raw
        assert "UkFXQllURVM" not in raw, "not base64 either"
        assert "X-Amz-Signature" not in raw

    async def test_no_ids_is_an_empty_answer_that_reads_nothing(self) -> None:
        unbound = ChatHistoryTools(session_id="s1")

        assert json.loads(await unbound.read_chat_messages(ids=[])) == {
            "output": {"messages": [], "missing": []},
            "metadata": {"success": True, "tool": "read_chat_messages"},
        }


@pytest.mark.edge_case
class TestAvailability:
    """An unreadable history is reported, never raised; a session not saved yet is simply empty."""

    async def test_before_a_host_is_bound_both_tools_report_history_unavailable(self) -> None:
        tools = ChatHistoryTools(session_id="s1")

        assert json.loads(await tools.outline_chat_history()) == {
            "error": UNAVAILABLE,
            "metadata": {"success": False, "tool": "outline_chat_history"},
        }
        assert json.loads(await tools.read_chat_messages(ids=["m0"])) == {
            "error": UNAVAILABLE,
            "metadata": {"success": False, "tool": "read_chat_messages"},
        }

    async def test_a_session_not_stored_yet_is_empty_not_unavailable(self) -> None:
        """A mission's first run only saves its session when the run ends."""
        tools = Thread.tools()
        tools._session_id = "s-first-turn"

        assert await Thread.outline(tools) == {"total": 0, "returned": 0, "offset": 0, "messages": []}
        assert await Thread.outline(tools, last=5) == {"total": None, "returned": 0, "offset": 0, "messages": []}
        assert await Thread.read(tools, ids=["r0u"]) == {"messages": [], "missing": ["r0u"]}

    async def test_the_tools_read_the_session_given_at_construction_only(self) -> None:
        db = InMemoryDb()
        other = RunOutput(
            run_id="other",
            agent_id="agent-1",
            session_id="s2",
            status=RunStatus.completed,
            messages=[Message(role="user", content="another mission", id="foreign", created_at=1)],
        )
        db.upsert_session(AgentSession(session_id="s2", runs=[other]))
        tools = Thread.tools(db=db)

        output = await Thread.outline(tools)
        read = await Thread.read(tools, ids=["foreign", "r0u"])

        assert "foreign" not in [row["id"] for row in output["messages"]]
        assert ([row["id"] for row in read["messages"]], read["missing"]) == (["r0u"], ["foreign"])

    @pytest.mark.parametrize("failures", [1, 2], ids=["messages-read-fails", "every-read-fails"])
    async def test_a_failing_storage_is_unavailable_not_empty_and_not_raised(self, failures: int) -> None:
        """Answering "empty" for a stored thread the storage could not read would be a wrong fact."""
        tools = Thread.tools(db=FlakyDb(failures))

        envelope = json.loads(await tools.outline_chat_history())

        assert envelope == {"error": UNAVAILABLE, "metadata": {"success": False, "tool": "outline_chat_history"}}

    async def test_a_transient_failure_is_not_remembered(self) -> None:
        tools = Thread.tools(db=FlakyDb(2))
        assert "error" in json.loads(await tools.outline_chat_history())

        assert (await Thread.outline(tools))["total"] == 12


@pytest.mark.unit
class TestBindHost:
    """``bind_host`` late-binds the constructed Agent or Team into the first ChatHistoryTools it finds."""

    def test_the_first_instance_of_a_list_is_bound_and_only_that_one(self) -> None:
        first, second, host = ChatHistoryTools(), ChatHistoryTools(), object()

        ChatHistoryTools.bind_host([object(), "text", first, second], host)

        assert (first.host, second.host) == (host, None)

    def test_a_tools_factory_is_resolved_to_its_base_list(self) -> None:
        tools, host = ChatHistoryTools(), object()

        ChatHistoryTools.bind_host(AguiTools.make_tools_factory([object(), tools]), host)

        assert tools.host is host

    def test_rebinding_replaces_the_host(self) -> None:
        """In team mode the Team is bound after the head agent, so reads target the team session."""
        tools, agent, team = ChatHistoryTools(), object(), object()

        ChatHistoryTools.bind_host([tools], agent)
        ChatHistoryTools.bind_host([tools], team)

        assert tools.host is team

    @pytest.mark.parametrize("tools", [None, [], [object()], "tools", (ChatHistoryTools(),)])
    def test_no_instance_to_bind_is_a_no_op(self, tools: Any) -> None:
        ChatHistoryTools.bind_host(tools, object())

        assert not isinstance(tools, tuple) or tools[0].host is None

    def test_display_labels_humanize_each_function(self) -> None:
        tools = ChatHistoryTools()

        assert tools.display_labels("read_chat_messages", {}) == ("Chat history", "Read chat messages")
        assert tools.display_labels("outline_chat_history", {}) == ("Chat history", "Outline chat history")
        assert tools.display_labels("get_chat_history", {}) == ("Chat history", None)
