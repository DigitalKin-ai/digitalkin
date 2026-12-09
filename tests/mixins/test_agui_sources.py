"""The run's ``sources`` activity (``docs/agui_events.md`` § Sources).

One activity message per owner and run, the complete list in every snapshot, deduplicated on the URL
without fragment, enriched but never overwritten, capped per run, text truncated. The input side is a
peer's: citations arrive as ``source_citation`` custom events from models, toolkits and tool modules.
"""

from __future__ import annotations

import logging
import uuid
from typing import TYPE_CHECKING, Any

import pytest
from pydantic import ValidationError

from digitalkin.mixins.agui_mixin import AgUiMixin, AgUiRunState
from digitalkin.models.events import (
    CustomEvent,
    RunCompletedEvent,
    RunErrorCode,
    RunErrorEvent,
    RunStartedEvent,
    SourceCitation,
    SourceCitationEvent,
)
from digitalkin.models.settings.agui import AgUiSettings
from tests.mixins.agui_harness import Front, Wire

if TYPE_CHECKING:
    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins]


class _Trigger(AgUiMixin):
    """A trigger as a module writes it."""


class _Cite:
    """Citations as their producers build them."""

    @staticmethod
    def of(url: str, title: str | None = None, description: str | None = None) -> SourceCitation:
        return SourceCitation(url=url, title=title, description=description)

    @staticmethod
    def lists(wire: Wire) -> list[list[dict[str, str]]]:
        """The ``content.sources`` of every snapshot on the wire."""
        return [event["content"]["sources"] for event in wire.of("ACTIVITY_SNAPSHOT")]


@pytest.mark.contract
class TestSourceList:
    """Every snapshot is the complete list so far, in first-cited order, with an explicit ``replace``."""

    async def test_each_new_source_resends_the_whole_list_under_one_message(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        run = AgUiRunState()

        await run.cite(ctx, _Cite.of("https://docs.digitalkin.ai/pricing", "Pricing", "Pro plan is 49 €/month"), None)
        await run.cite(ctx, _Cite.of("https://b.io/y"), None)
        await run.cite(ctx, _Cite.of("https://c.io/z", description="only a description"), None)

        first = {
            "url": "https://docs.digitalkin.ai/pricing",
            "title": "Pricing",
            "description": "Pro plan is 49 €/month",
        }
        envelope = {
            "type": "ACTIVITY_SNAPSHOT",
            "messageId": f"sources-{run.sources_id}",
            "activityType": "sources",
            "replace": True,
        }
        assert wire.events == [
            {**envelope, "content": {"sources": [first]}},
            {**envelope, "content": {"sources": [first, {"url": "https://b.io/y"}]}},
            {
                **envelope,
                "content": {
                    "sources": [
                        first,
                        {"url": "https://b.io/y"},
                        {"url": "https://c.io/z", "description": "only a description"},
                    ]
                },
            },
        ]
        assert [frame["protocol"] for frame in wire.frames] == ["agui_activity_snapshot"] * 3
        assert uuid.UUID(run.sources_id).version == 4

    @pytest.mark.parametrize(
        ("first", "second"),
        [
            ("https://a.io", "https://a.io/#x"),
            ("HTTPS://A.io/p", "https://a.io/p#frag"),
            ("https://a.io/p?q=1#a", "https://a.io/p?q=1#b"),
            ("https://a.io/p#", "https://a.io/p"),
        ],
        ids=["bare-host-vs-fragment", "case-of-scheme-and-host", "same-query-other-fragment", "empty-fragment"],
    )
    async def test_urls_differing_only_by_fragment_are_one_source(
        self, ctx: ModuleContext, wire: Wire, first: str, second: str
    ) -> None:
        run = AgUiRunState()

        await run.cite(ctx, _Cite.of("https://other.io/"), None)
        await run.cite(ctx, _Cite.of(first), None)
        await run.cite(ctx, _Cite.of(second), None)

        assert len(wire.frames) == 2
        assert len(_Cite.lists(wire)[-1]) == 2

    @pytest.mark.parametrize(
        ("first", "second"),
        [
            ("https://a.io/p", "https://a.io/p?q=1"),
            ("http://a.io/p", "https://a.io/p"),
            ("https://a.io/p", "https://a.io/P"),
            ("https://a.io/p", "https://a.io:8443/p"),
            ("https://a.io/p", "https://a.io/p/"),
        ],
        ids=["query", "scheme", "path-case", "port", "trailing-slash"],
    )
    async def test_urls_differing_by_more_than_the_fragment_stay_apart(
        self, ctx: ModuleContext, wire: Wire, first: str, second: str
    ) -> None:
        run = AgUiRunState()

        await run.cite(ctx, _Cite.of(first), None)
        await run.cite(ctx, _Cite.of(second), None)

        assert [source["url"] for source in _Cite.lists(wire)[-1]] == [first, second]

    async def test_a_later_citation_only_fills_the_fields_the_source_lacked(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        run = AgUiRunState()
        await run.cite(ctx, _Cite.of("https://first.io/"), None)
        await run.cite(ctx, _Cite.of("https://a.io/x", "Kept title"), None)
        await run.cite(ctx, _Cite.of("https://last.io/"), None)
        mark = len(wire.frames)

        await run.cite(ctx, _Cite.of("https://a.io/x#again", "Other title"), None)
        await run.cite(ctx, _Cite.of("https://a.io/x", ""), None)
        assert wire.since(mark).frames == []

        await run.cite(ctx, _Cite.of("https://a.io/x#again", "Other title", "Why it matters"), None)
        await run.cite(ctx, _Cite.of("https://a.io/x", "Third title", "Other description"), None)

        assert _Cite.lists(wire.since(mark)) == [
            [
                {"url": "https://first.io/"},
                {"url": "https://a.io/x", "title": "Kept title", "description": "Why it matters"},
                {"url": "https://last.io/"},
            ]
        ]


@pytest.mark.contract
class TestSourceOwners:
    """One activity message per owner: the agent, and each subagent; a list never replaces another's."""

    async def test_each_owner_keeps_its_own_complete_list(self, ctx: ModuleContext, wire: Wire) -> None:
        run = AgUiRunState()

        await run.cite(ctx, _Cite.of("https://parent.io/"), None)
        await run.cite(ctx, _Cite.of("https://shared.io/", "From the member"), "member-1")
        await run.cite(ctx, _Cite.of("https://other.io/"), "member-2")
        await run.cite(ctx, _Cite.of("https://shared.io/", "From the agent"), None)
        await run.cite(ctx, _Cite.of("https://member-only.io/"), "member-1")

        by_message: dict[str, Any] = {}
        for event in wire.events:
            by_message[event["messageId"]] = (event.get("subagentRunId"), event["content"]["sources"])
        assert by_message == {
            f"sources-{run.sources_id}": (
                None,
                [{"url": "https://parent.io/"}, {"url": "https://shared.io/", "title": "From the agent"}],
            ),
            f"sources-{run.sources_id}-member-1": (
                "member-1",
                [{"url": "https://shared.io/", "title": "From the member"}, {"url": "https://member-only.io/"}],
            ),
            f"sources-{run.sources_id}-member-2": ("member-2", [{"url": "https://other.io/"}]),
        }
        assert all(event["replace"] is True for event in wire.events)

    async def test_two_runs_never_share_a_sources_message(self, ctx: ModuleContext, wire: Wire) -> None:
        """A resumed run's first snapshot would otherwise wipe the previous run's sources on the front."""
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        await trigger.send_message(ctx, SourceCitationEvent(value=_Cite.of("https://a.io/")))
        await trigger.send_message(ctx, RunStartedEvent(run_id="r2", thread_id="t1"))
        await trigger.send_message(ctx, SourceCitationEvent(value=_Cite.of("https://b.io/")))

        first, second = wire.of("ACTIVITY_SNAPSHOT")
        assert first["messageId"] != second["messageId"]
        assert second["content"] == {"sources": [{"url": "https://b.io/"}]}

    async def test_an_empty_owner_is_the_agent_not_a_second_list_under_its_message(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        """Every other handler reads an empty ``subagent_run_id`` as "the agent"; so must the sources."""
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        await trigger.send_message(ctx, SourceCitationEvent(value=_Cite.of("https://a.io/")))

        await trigger.send_message(ctx, SourceCitationEvent(value=_Cite.of("https://b.io/"), subagent_run_id=""))

        last = wire.of("ACTIVITY_SNAPSHOT")[-1]
        assert "subagentRunId" not in last
        assert last["content"] == {"sources": [{"url": "https://a.io/"}, {"url": "https://b.io/"}]}


@pytest.mark.edge_case
class TestSourceLimits:
    """The per-run cap and the text limits, at their boundaries."""

    async def test_the_default_cap_is_fifty_per_run_across_owners(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any
    ) -> None:
        run = AgUiRunState()
        for index in range(50):
            await run.cite(ctx, _Cite.of(f"https://a.io/{index}"), "member-1" if index % 2 else None)
        assert len(wire.frames) == 50

        await run.cite(ctx, _Cite.of("https://a.io/over", "T" * 400, "why"), None)
        await run.cite(ctx, _Cite.of("https://a.io/over-too"), "member-2")
        await run.cite(ctx, _Cite.of("https://a.io/7#known", "enriched at the cap"), "member-1")

        assert len(wire.frames) == 51
        assert wire.events[-1]["messageId"] == f"sources-{run.sources_id}-member-1"
        assert {"url": "https://a.io/7", "title": "enriched at the cap"} in wire.events[-1]["content"]["sources"]
        assert sum(len(listed) for listed in run.sources.values()) == 50
        assert [message for message in sdk_log.messages(logging.WARNING) if "per-run cap" in message] == [
            f"dropped source over the per-run cap: https://a.io/over {'T' * 300!r:.300} 'why'",
            "dropped source over the per-run cap: https://a.io/over-too None None",
        ]

    async def test_the_cap_follows_its_environment_variable(
        self, ctx: ModuleContext, wire: Wire, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_AGUI_MAX_SOURCES", "2")
        run = AgUiRunState()

        for index in range(4):
            await run.cite(ctx, _Cite.of(f"https://a.io/{index}"), None)

        assert _Cite.lists(wire) == [
            [{"url": "https://a.io/0"}],
            [{"url": "https://a.io/0"}, {"url": "https://a.io/1"}],
        ]

    @pytest.mark.parametrize(
        ("field", "limit", "length"),
        [
            ("title", 300, 299),
            ("title", 300, 300),
            ("title", 300, 301),
            ("description", 1000, 1000),
            ("description", 1000, 1001),
        ],
    )
    async def test_text_is_cut_at_its_limit_and_only_logged_when_cut(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, field: str, limit: int, length: int
    ) -> None:
        text = ("é" * (length - 1)) + "Z"

        await AgUiRunState().cite(ctx, SourceCitation(url="https://a.io/", **{field: text}), None)

        (source,) = _Cite.lists(wire)[0]
        assert source == {"url": "https://a.io/", field: text[:limit]}
        truncated = [message for message in sdk_log.messages(logging.INFO) if message.startswith("truncated ")]
        assert len(truncated) == (1 if length > limit else 0)
        if truncated:
            assert truncated[0].startswith(f"truncated {field} of https://a.io/ to {limit} chars: ")

    async def test_a_truncated_field_counts_as_filled(self, ctx: ModuleContext, wire: Wire) -> None:
        run = AgUiRunState()
        await run.cite(ctx, _Cite.of("https://a.io/", "t" * 400), None)

        await run.cite(ctx, _Cite.of("https://a.io/", "the full title this time"), None)

        assert _Cite.lists(wire) == [[{"url": "https://a.io/", "title": "t" * 300}]]


@pytest.mark.validation
class TestSourceInput:
    """Citations come from models, toolkits and tool modules: what they send is checked, never trusted."""

    @pytest.mark.parametrize(
        "url",
        [
            "javascript:alert(1)",
            "JAVASCRIPT:alert(1)",
            "data:text/html,<b>x</b>",
            "file:///etc/passwd",
            "/relative/path",
            "ftp://a.io/",
            "//a.io/protocol-relative",
            "https://",
            "",
        ],
    )
    def test_only_http_and_https_urls_make_a_citation(self, url: str) -> None:
        with pytest.raises(ValidationError):
            SourceCitation(url=url)

    @pytest.mark.parametrize(
        "bad",
        [
            {"url": "javascript:alert(1)", "title": "xss"},
            {"title": "no url"},
            {"url": None},
            "https://a.io/just-a-string",
            ["https://a.io/in-a-list"],
            None,
            {"url": "https://a.io/ok", "title": 42},
        ],
        ids=["scheme", "missing-url", "null-url", "string", "list", "null", "title-not-text"],
    )
    async def test_an_invalid_citation_is_logged_and_dropped_between_two_valid_ones(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, bad: Any
    ) -> None:
        """``Invalid sources are logged and dropped; they never fail the run``."""
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))

        await trigger.send_message(ctx, CustomEvent(name="source_citation", value={"url": "https://a.io/1"}))
        await trigger.send_message(ctx, CustomEvent(name="source_citation", value=bad, subagent_run_id="member-1"))
        await trigger.send_message(
            ctx, CustomEvent(name="source_citation", value={"url": "HTTPS://A.io/2", "title": "Two", "extra": 1})
        )

        assert _Cite.lists(wire) == [
            [{"url": "https://a.io/1"}],
            [{"url": "https://a.io/1"}, {"url": "https://a.io/2", "title": "Two"}],
        ]
        assert "CUSTOM" not in wire.types
        assert ctx.agui_run.open is True
        assert ctx.agui_run.sources.get("member-1", {}) == {}
        dropped = [message for message in sdk_log.messages(logging.WARNING) if "Dropped source citation" in message]
        assert len(dropped) == 1
        assert dropped[0].startswith(f"Dropped source citation {bad!r}: ")
        Front().replay(wire)

    async def test_a_citation_outside_any_run_is_logged_and_dropped(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any
    ) -> None:
        await _Trigger().send_message(ctx, SourceCitationEvent(value=_Cite.of("https://x.io/a", "T")))

        assert wire.frames == []
        assert [message for message in sdk_log.messages(logging.WARNING) if "source citation" in message] == [
            "Dropped source citation https://x.io/a: no AG-UI run open"
        ]

    @pytest.mark.parametrize("ending", ["completed", "failed", "cancelled"])
    async def test_a_citation_after_the_run_ended_is_logged_and_dropped(
        self, ctx: ModuleContext, wire: Wire, sdk_log: Any, ending: str
    ) -> None:
        """The run state is the single writer of its sources; a 1.x client rejects any event after the terminal one.

        A late citation (a tool module's relay, a run closed by ``ModuleContext.cleanup``) is dropped like one
        arriving with ``no AG-UI run open``.
        """
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        await trigger.send_message(ctx, SourceCitationEvent(value=_Cite.of("https://a.io/")))
        if ending == "completed":
            await trigger.send_message(ctx, RunCompletedEvent(run_id="r1"))
        elif ending == "failed":
            await trigger.send_message(ctx, RunErrorEvent(error_type=RunErrorCode.MODEL_TIMEOUT, content="slow"))
        else:
            await ctx.agui_run.cancel(ctx, "signal_service_cancel")
        mark = len(wire.frames)

        await trigger.send_message(ctx, SourceCitationEvent(value=_Cite.of("https://late.io/")))

        assert wire.since(mark).frames == []
        assert [message for message in sdk_log.messages(logging.WARNING) if "https://late.io/" in message]
        Front().replay(wire)

    async def test_a_citation_is_an_activity_and_never_a_custom_event(self, ctx: ModuleContext, wire: Wire) -> None:
        """``source_citation`` is accepted only as an input name and converted."""
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        mark = len(wire.frames)

        await trigger.send_message(
            ctx,
            SourceCitationEvent(
                value=_Cite.of("https://docs.digitalkin.ai/pricing#pro", "Pricing"),
                subagent_run_id="member-1",
                metadata={"name": "Alice"},
            ),
        )

        assert wire.since(mark).events == [
            {
                "type": "ACTIVITY_SNAPSHOT",
                "messageId": f"sources-{ctx.agui_run.sources_id}-member-1",
                "activityType": "sources",
                "subagentRunId": "member-1",
                "replace": True,
                "content": {"sources": [{"url": "https://docs.digitalkin.ai/pricing#pro", "title": "Pricing"}]},
            }
        ]

    @pytest.mark.parametrize(
        "field",
        [
            "MAX_SOURCES",
            "MAX_SOURCE_TITLE_CHARS",
            "MAX_SOURCE_DESCRIPTION_CHARS",
            "MAX_INLINE_B64_CHARS",
            "MISSION_TITLE_ATTEMPTS",
            "MISSION_TITLE_TIMEOUT",
        ],
    )
    @pytest.mark.parametrize("value", ["0", "-1"])
    def test_a_limit_that_would_disable_the_bound_is_refused(
        self, field: str, value: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(f"DIGITALKIN_AGUI_{field}", value)

        with pytest.raises(ValidationError):
            AgUiSettings()
