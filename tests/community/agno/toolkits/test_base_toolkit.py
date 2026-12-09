"""DkToolkit: the canonical envelope, call labels, action-shape normalisation and best-effort AG-UI events.

Events are emitted on a real ``ModuleContext`` (:class:`World`) and read back as the JSON the
module runner dumps, so the assertions are on what the front receives.
"""

import json
from typing import Annotated, Any, ClassVar, Literal

import pytest
from agno.tools.function import Function
from pydantic import BaseModel, Field

from digitalkin.community.agno.toolkits import DkToolkit
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.events import ToolInfo
from tests.community.agno.toolkits.toolkit_world import World

pytestmark = [pytest.mark.comp_community]


@pytest.fixture(autouse=True)
def _scratch_cwd(tmp_path: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` writes beside the working directory: keep it out of the repo."""
    monkeypatch.chdir(tmp_path)


class Kit(DkToolkit):
    """A toolkit with a titled async function, an untitled async one and a sync one."""

    def __init__(self, context: Any = None, *, name: str = "x", display_name: str | None = "History") -> None:
        """Register the three functions."""

        async def _noop() -> str:  # ruff: ignore[unused-async]
            return ""

        def _sync() -> str:
            return ""

        super().__init__(
            name=name,
            tools=[
                Function(name="read", title="Read message", entrypoint=_noop, skip_entrypoint_processing=True),
                Function(name="rag__outline_thread", entrypoint=_noop, skip_entrypoint_processing=True),
                Function(name="count_rows", entrypoint=_sync, skip_entrypoint_processing=True),
            ],
            context=context,
            display_name=display_name,
        )


class SingleKit(DkToolkit):
    """A toolkit with one function."""

    def __init__(self, title: str | None = None) -> None:
        """Register the one function."""

        async def _noop() -> str:  # ruff: ignore[unused-async]
            return ""

        super().__init__(
            name="single",
            tools=[Function(name="only", title=title, entrypoint=_noop, skip_entrypoint_processing=True)],
        )


class CreateAction(BaseModel):
    """An action without a label."""

    display_name: ClassVar[str | None] = None
    action: Literal["create"] = "create"


class DeleteAction(BaseModel):
    """A labelled action, second in its union."""

    display_name: ClassVar[str | None] = "Delete a setup"
    action: Literal["delete"] = "delete"


class ListVersionsAction(BaseModel):
    """A labelled action, last in its union."""

    display_name: ClassVar[str | None] = "Version history"
    action: Literal["list_versions"] = "list_versions"


Actions = Annotated[CreateAction | DeleteAction | ListVersionsAction, Field(discriminator="action")]


@pytest.mark.contract
class TestEnvelope:
    """Every toolkit answers ``{"output"|"error", "metadata": {"success", ...}}`` as one JSON string."""

    def test_success_envelope(self) -> None:
        raw = DkToolkit._ok({"rows": [1, 2.5, None], "name": "Zoë"}, tool="t", page=2)

        assert json.loads(raw) == {
            "output": {"rows": [1, 2.5, None], "name": "Zoë"},
            "metadata": {"success": True, "tool": "t", "page": 2},
        }
        assert "Zoë" in raw, "text is not \\u-escaped: the model reads it as written"

    def test_error_envelope(self) -> None:
        raw = DkToolkit._fail("accès refusé", tool="t")

        assert json.loads(raw) == {"error": "accès refusé", "metadata": {"success": False, "tool": "t"}}
        assert "output" not in json.loads(raw)
        assert "accès refusé" in raw

    @pytest.mark.parametrize("output", [None, [], "", 0, False])
    def test_a_falsy_output_is_still_a_success(self, output: Any) -> None:
        envelope = json.loads(DkToolkit._ok(output))

        assert envelope == {"output": output, "metadata": {"success": True}}


@pytest.mark.unit
class TestDisplayLabels:
    """``display_labels`` resolves the human labels of one call: the toolkit's, then the function's."""

    @pytest.mark.parametrize(
        ("function_name", "labels"),
        [
            ("read", ("History", "Read message")),
            ("rag__outline_thread", ("History", "Outline thread")),
            ("count_rows", ("History", "Count rows")),
            ("nope", ("History", None)),
            ("", ("History", None)),
        ],
        ids=["declared-title", "humanized-after-the-slug", "sync-function", "unknown-function", "empty-name"],
    )
    def test_labels_of_a_toolkit_with_several_functions(
        self, function_name: str, labels: tuple[str, str | None]
    ) -> None:
        assert Kit().display_labels(function_name, None) == labels

    def test_a_single_function_has_no_label_unless_it_declares_a_title(self) -> None:
        assert SingleKit().display_labels("only", None) == ("Single", None)
        assert SingleKit(title="The one").display_labels("only", None) == ("Single", "The one")

    @pytest.mark.parametrize(
        ("name", "display_name", "label"),
        [
            ("chat_history_tools", None, "Chat history tools"),
            ("chat_history_tools", "", "Chat history tools"),
            ("chat_history_tools", "Chat history", "Chat history"),
        ],
    )
    def test_the_toolkit_label_defaults_to_its_humanized_name(
        self, name: str, display_name: str | None, label: str
    ) -> None:
        assert Kit(name=name, display_name=display_name).display_name == label

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("rag_search", "Rag search"),
            ("rag__search", "Search"),
            ("a__b__read_file", "Read file"),
            ("ask_form", "Ask form"),
            ("Search", "Search"),
            ("rag__", "Rag"),
            ("__private__", "Private"),
            ("éclair_tool", "Éclair tool"),
            ("", ""),
        ],
    )
    def test_humanize(self, raw: str, expected: str) -> None:
        assert ToolInfo.humanize(raw) == expected


@pytest.mark.validation
class TestActionShapes:
    """The shapes a model sends a manager's nested ``action`` in, and the label each one selects."""

    @pytest.mark.parametrize(
        ("actions", "members"),
        [
            (CreateAction, (CreateAction,)),
            (Annotated[CreateAction, Field(discriminator="action")], (CreateAction,)),
            (Actions, (CreateAction, DeleteAction, ListVersionsAction)),
        ],
        ids=["one-class", "annotated-single", "discriminated-union"],
    )
    def test_action_members_unwraps_the_discriminated_union(self, actions: Any, members: tuple[type, ...]) -> None:
        assert DkToolkit.action_members(actions) == members

    @pytest.mark.parametrize(
        ("tool_args", "expected"),
        [
            ({"action": "delete"}, "Delete a setup"),
            ({"action": {"action": "list_versions"}}, "Version history"),
            ({"action": '{"action": "delete", "setup_id": "s1"}'}, "Delete a setup"),
            ({"action": '  {"action": "list_versions"}'}, "Version history"),
            ({"action": "create"}, "Create"),
            ({"action": "set_version"}, "Set version"),
            ({"action": {"action": "delete", "display_name": "Injected label"}}, "Delete a setup"),
            (None, None),
            ('{"action": "delete"}', None),
            ({}, None),
            ({"action": None}, None),
            ({"action": 3}, None),
            ({"action": ["delete"]}, None),
            ({"action": {"action": None}}, None),
            ({"action": {"action": {"action": "delete"}}}, None),
            ({"action": '{"action": '}, None),
            ({"action": "{not json"}, None),
            ({"action": '{"action": "drop table;"}'}, None),
            ({"action": "drop table;"}, None),
            ({"action": "delete "}, None),
            ({"action": "<b>delete</b>"}, None),
        ],
    )
    def test_action_label(self, tool_args: Any, expected: str | None) -> None:
        """Only a clean identifier is ever labelled, never a raw payload."""
        assert DkToolkit.action_label(tool_args, Actions) == expected

    def test_action_label_of_a_single_action_manager(self) -> None:
        assert DkToolkit.action_label({"action": "delete"}, DeleteAction) == "Delete a setup"
        assert DkToolkit.action_label({"action": "create"}, DeleteAction) == "Create"

    @pytest.mark.parametrize(
        ("action", "fields", "payload"),
        [
            ({"action": "search", "query": "a"}, {}, {"action": "search", "query": "a"}),
            ("search", {"query": ""}, {"action": "search", "query": ""}),
            ("search", {}, {"action": "search"}),
            ('{"action": "search", "query": "a"}', {}, '{"action": "search", "query": "a"}'),
            ('  {"action": "search"}', {"ignored": 1}, '  {"action": "search"}'),
            ({"action": "search"}, {"query": "a"}, {"action": "search", "query": "a"}),
            ({"action": "search", "query": "old"}, {"query": "new"}, {"action": "search", "query": "new"}),
            (None, {"query": "a"}, {"query": "a"}),
            (None, {}, None),
            (7, {"query": "a"}, 7),
        ],
        ids=[
            "nested-object",
            "flattened-with-fields",
            "flattened-bare-discriminator",
            "json-string-is-passed-through",
            "json-string-after-whitespace",
            "object-with-sibling-fields",
            "sibling-field-wins",
            "fields-without-action",
            "nothing",
            "neither-string-nor-object",
        ],
    )
    def test_nest_action(self, action: Any, fields: dict[str, Any], payload: Any) -> None:
        assert DkToolkit._nest_action(action, fields) == payload


@pytest.mark.contract
class TestNotify:
    """``_notify`` pushes one AG-UI custom event on the agent's stream, best-effort."""

    async def test_the_front_receives_a_custom_event_with_name_and_value(self) -> None:
        world = World()

        await Kit(world.context)._notify("live_view", {"url": "https://x", "size": [1024, 768]})

        assert [message.model_dump(mode="json")["root"]["protocol"] for message in world.sent] == ["agui_custom"]
        assert world.sent_events() == [
            {"type": "CUSTOM", "name": "live_view", "value": {"url": "https://x", "size": [1024, 768]}}
        ]

    @pytest.mark.edge_case
    async def test_without_a_context_or_a_running_job_nothing_is_sent_and_nothing_raises(self) -> None:
        idle = World(callbacks={})

        await Kit(None)._notify("x", 1)
        await Kit(idle.context)._notify("x", 1)

        assert idle.sent == []

    @pytest.mark.edge_case
    async def test_a_closed_stream_is_swallowed(self) -> None:
        attempts: list[Any] = []

        async def closed(message: Any) -> None:  # ruff: ignore[unused-async]
            attempts.append(message)
            msg = "stream down"
            raise RuntimeError(msg)

        await Kit(World(callbacks={"send_message": closed}).context)._notify("x", 1)

        assert len(attempts) == 1


@pytest.mark.contract
class TestCite:
    """``_cite`` adds one source to the run's ``sources`` activity, or emits it for the calling agent's relay."""

    async def test_inside_a_run_sources_join_its_single_activity(self) -> None:
        world = World()
        run = world.context.agui_run = AgUiRunState()
        kit = Kit(world.context)

        await kit._cite("https://docs.digitalkin.ai/pricing", description="Pro is 49 €")
        await kit._cite("https://docs.digitalkin.ai/limits", title="Limits")
        await kit._cite("https://docs.digitalkin.ai/pricing#pro", title="Pricing")

        events = world.sent_events()
        assert {event["messageId"] for event in events} == {f"sources-{run.sources_id}"}
        assert [event["activityType"] for event in events] == ["sources"] * 3
        assert events[-1]["content"] == {
            "sources": [
                {"url": "https://docs.digitalkin.ai/pricing", "description": "Pro is 49 €", "title": "Pricing"},
                {"url": "https://docs.digitalkin.ai/limits", "title": "Limits"},
            ]
        }

    async def test_a_tool_module_without_a_run_emits_one_snapshot_per_source(self) -> None:
        world = World()
        kit = Kit(world.context)

        await kit._cite("https://docs.digitalkin.ai/pricing", title="Pricing")
        await kit._cite("https://docs.digitalkin.ai/limits")

        first, second = world.sent_events()
        assert [message.model_dump(mode="json")["root"]["protocol"] for message in world.sent] == [
            "agui_activity_snapshot",
            "agui_activity_snapshot",
        ]
        assert first["messageId"].startswith("sources-")
        assert first["messageId"] != second["messageId"]
        assert {key: value for key, value in first.items() if key != "messageId"} == {
            "type": "ACTIVITY_SNAPSHOT",
            "activityType": "sources",
            "content": {"sources": [{"url": "https://docs.digitalkin.ai/pricing", "title": "Pricing"}]},
            "replace": True,
        }
        assert second["content"] == {"sources": [{"url": "https://docs.digitalkin.ai/limits"}]}

    @pytest.mark.security
    @pytest.mark.parametrize(
        "url",
        ["javascript:alert(1)", "data:text/html,<script>1</script>", "file:///etc/passwd", "ftp://a.io/x", "nope", ""],
    )
    @pytest.mark.parametrize("with_run", [True, False])
    async def test_a_source_that_is_not_an_http_link_is_dropped(self, url: str, with_run: bool) -> None:
        world = World()
        if with_run:
            world.context.agui_run = AgUiRunState()

        await Kit(world.context)._cite(url, title="bad")

        assert world.sent == []

    @pytest.mark.edge_case
    async def test_citing_is_best_effort(self) -> None:
        """A failing sources write, a missing callback or a missing context never reaches the tool call."""

        async def closed(_message: Any) -> None:  # ruff: ignore[unused-async]
            msg = "stream closed"
            raise RuntimeError(msg)

        in_run = World(callbacks={"send_message": closed})
        in_run.context.agui_run = AgUiRunState()
        idle = World(callbacks={})

        await Kit(in_run.context)._cite("https://a.io/")
        await Kit(World(callbacks={"send_message": closed}).context)._cite("https://a.io/")
        await Kit(idle.context)._cite("https://a.io/")
        await Kit(None)._cite("https://a.io/")

        assert idle.sent == []
