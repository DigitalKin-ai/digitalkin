"""Event dispatch and the ``CUSTOM`` extension point of ``AgUiMixin``.

The dispatch table is built per subclass in ``__init_subclass__``; it once omitted ``CUSTOM`` (the
default event type), so ``send_message(CustomEvent(...))`` was silently dropped. ``CUSTOM`` is the
AG-UI extension point for application data: ``name`` + ``value``, value passed as-is.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from typing import TYPE_CHECKING, Any

import pytest
from pydantic import BaseModel, field_serializer

from digitalkin.mixins.agui_mixin import AgUiMixin
from digitalkin.models.events import (
    AgentRunEvent,
    CustomEvent,
    MissionTitle,
    MissionTitleEvent,
    RunErrorCode,
    RunStartedEvent,
    TextMessageStartedEvent,
)
from tests.mixins.agui_harness import Front, Wire

if TYPE_CHECKING:
    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins]


class _Trigger(AgUiMixin):
    """A trigger as a module writes it."""


class _Tagging(_Trigger):
    """A trigger of a trigger that overrides two handlers, as an archetype base class does."""

    def __init__(self) -> None:
        super().__init__()
        self.seen: list[str] = []

    async def _handle_custom(self, context: ModuleContext, event: CustomEvent) -> None:
        self.seen.append(f"custom:{event.name}")
        await super()._handle_custom(context, event)

    async def _handle_text_message_started(self, context: ModuleContext, event: TextMessageStartedEvent) -> None:
        self.seen.append(f"text:{event.message_id}")


class _Overrides:
    """Builds a stand-in for one handler, named like the handler it replaces."""

    @staticmethod
    def make(name: str) -> Any:
        async def handler(self: AgUiMixin, context: ModuleContext, event: Any) -> None:
            """Records nothing; only its identity in the dispatch table matters."""

        handler.__name__ = name
        return handler


class _Progress(BaseModel):
    """An application payload with a field that has no value yet, and one with its own JSON form."""

    step: int
    eta: dt.datetime | None = None
    code: RunErrorCode = RunErrorCode.UNKNOWN
    budget: Decimal = Decimal(0)

    @field_serializer("budget", when_used="json")
    def _budget_in_cents(self, budget: Decimal) -> int:
        return int(budget * 100)


@pytest.mark.regression
class TestDispatchTable:
    """Every agent event type has a handler, on every level of subclassing."""

    @pytest.mark.parametrize("host", [_Trigger, _Tagging])
    def test_no_event_type_is_left_without_a_handler(self, host: type[AgUiMixin]) -> None:
        assert set(host._agui_dispatch) == set(AgentRunEvent)
        assert all(callable(handler) for handler in host._agui_dispatch.values())

    async def test_an_overridden_handler_is_the_one_dispatched(self, ctx: ModuleContext, wire: Wire) -> None:
        """The table holds the subclass's own functions, not the mixin's: an override is not bypassed."""
        trigger = _Tagging()

        await trigger.send_message(ctx, CustomEvent(name="progress", value={"step": 1}))
        await trigger.send_message(ctx, TextMessageStartedEvent(message_id="m1"))

        assert trigger.seen == ["custom:progress", "text:m1"]
        assert wire.types == ["CUSTOM"]
        assert _Trigger._agui_dispatch[AgentRunEvent.CUSTOM] is AgUiMixin._handle_custom

    def test_every_handler_a_subclass_overrides_is_the_one_in_its_table(self) -> None:
        """No entry of the table may be bound to the mixin's own function behind a subclass's back."""
        names = sorted(name for name in vars(AgUiMixin) if name.startswith("_handle_"))
        overrides = {name: _Overrides.make(name) for name in names}
        host = type("_Everything", (_Trigger,), overrides)

        assert len(names) == len(AgentRunEvent)
        assert sorted(handler.__name__ for handler in host._agui_dispatch.values()) == names
        assert set(host._agui_dispatch.values()) == set(overrides.values())

    async def test_a_custom_event_built_with_defaults_reaches_the_wire(self, ctx: ModuleContext, wire: Wire) -> None:
        """``CustomEvent`` defaults its ``event`` to ``CUSTOM``: the type the table once forgot."""
        await _Trigger().send_message(ctx, CustomEvent(name="my_event", value={"k": "v"}))

        assert wire.frames[0]["protocol"] == "agui_custom"
        assert wire.events == [{"type": "CUSTOM", "name": "my_event", "value": {"k": "v"}}]


@pytest.mark.contract
class TestCustomEvents:
    """``CUSTOM`` carries ``name`` + ``value``; keys inside ``value`` are passed as-is."""

    @pytest.mark.parametrize(
        "value",
        [
            None,
            {},
            [],
            0,
            False,
            "",
            {"snake_key": {"nested": [1.5, None, {"deep": None}]}, "camelKey": True},
            ["a", None, {"b": None}],
        ],
        ids=["null", "empty-object", "empty-list", "zero", "false", "empty-string", "nested-with-nulls", "list"],
    )
    async def test_the_value_arrives_untouched_nulls_and_falsy_included(
        self, ctx: ModuleContext, wire: Wire, value: Any
    ) -> None:
        """``CUSTOM.value`` is required and is application data: a null inside it carries meaning."""
        await _Trigger().send_message(ctx, CustomEvent(name="ping", value=value))

        assert wire.events == [{"type": "CUSTOM", "name": "ping", "value": value}]

    async def test_attribution_appears_only_for_an_event_produced_by_a_subagent(
        self, ctx: ModuleContext, wire: Wire
    ) -> None:
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        mark = len(wire.frames)

        await trigger.send_message(ctx, CustomEvent(name="live_view", value={"url": "https://x.io/a"}))
        await trigger.send_message(
            ctx,
            CustomEvent(
                name="live_view",
                value={"url": "https://x.io/b"},
                subagent_run_id="member-r1",
                metadata={"name": "Alice"},
            ),
        )

        assert wire.since(mark).events == [
            {"type": "CUSTOM", "name": "live_view", "value": {"url": "https://x.io/a"}},
            {
                "type": "CUSTOM",
                "name": "live_view",
                "value": {"url": "https://x.io/b"},
                "subagentRunId": "member-r1",
                "metadata": {"digitalkin": {"name": "Alice"}},
            },
        ]
        assert wire.since(mark).frames[0]["protocol"] == "agui_custom"

    async def test_a_model_value_is_sent_as_its_json_form(self, ctx: ModuleContext, wire: Wire) -> None:
        """The model's own JSON serialisers apply, not a Python dump re-encoded later by the transport."""
        when = dt.datetime(2026, 9, 29, 10, 14, 3, tzinfo=dt.timezone.utc)
        value = _Progress(step=2, eta=when, code=RunErrorCode.MODEL_TIMEOUT, budget=Decimal("12.34"))

        await _Trigger().send_message(ctx, CustomEvent(name="progress", value=value))

        assert wire.events == [
            {
                "type": "CUSTOM",
                "name": "progress",
                "value": {"step": 2, "eta": "2026-09-29T10:14:03Z", "code": "MODEL_TIMEOUT", "budget": 1234},
            }
        ]

    async def test_a_null_field_of_a_model_value_is_kept(self, ctx: ModuleContext, wire: Wire) -> None:
        """A null title tells the back that none will come; ``{}`` tells it nothing."""
        await _Trigger().send_message(ctx, MissionTitleEvent(value=MissionTitle(title=None)))

        assert wire.events == [{"type": "CUSTOM", "name": "mission_title", "value": {"title": None}}]

    async def test_custom_events_do_not_disturb_the_run(self, ctx: ModuleContext, wire: Wire) -> None:
        """The front routes on ``name`` and ignores names it does not know: no state change, no ending."""
        trigger = _Trigger()
        await trigger.send_message(ctx, RunStartedEvent(run_id="r1", thread_id="t1"))
        snapshot = wire.events[1]["snapshot"]

        await trigger.send_message(ctx, CustomEvent(name="run_error", value={"status": "failed"}))
        await trigger.send_message(ctx, CustomEvent(name="mission_title", value={"title": "From the module"}))

        assert wire.types == ["RUN_STARTED", "STATE_SNAPSHOT", "CUSTOM", "CUSTOM"]
        front = Front().replay(wire)
        assert (front.terminal, front.state) == (None, snapshot)
        assert ctx.agui_run.open is True
