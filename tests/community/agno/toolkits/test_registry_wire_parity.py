"""``services_manager`` over a setup backend that answers through the protobuf wire.

``DefaultSetup`` returns the objects it stores, so a number never changes type and a receipt can be matched
to a stored version by plain equality. Production reads a ``Struct``: every number is a double. These tests
run the same calls over ``WireSetup`` and hold the answers to what the action descriptions promise.
"""

import json
from typing import Any, ClassVar

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from digitalkin.community.agno.toolkits import ServicesManager
from digitalkin.community.agno.toolkits.registry.base import RegistryActionCtx
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.setup_strategy import SetupData
from tests.community.agno.toolkits.registry_wire_setup import RegistryWorld, WireSetup

pytestmark = [pytest.mark.comp_community]


async def _call(world: RegistryWorld, **action: Any) -> dict[str, Any]:
    """Send one raw action to ``services_manager``.

    Returns:
        The parsed envelope.
    """
    return json.loads(await ServicesManager(world.setup, world.registry).services_manager(action))


async def _created(world: RegistryWorld, content: dict[str, Any], structure: dict[str, str] | None = None) -> str:
    env = await _call(world, action="create", name="Made", content=content, structure=structure or {})
    assert env["metadata"]["success"] is True, env
    return env["output"]["setup_id"]


def _staged_writes(content: dict[str, Any]) -> list[Any]:
    """One staged write of each kind that ends on ``content``."""
    key, value = next(reversed(content.items()))
    return [
        pytest.param({"action": "update", "name": "Made", "content": content, "structure": {}}, id="update"),
        pytest.param({"action": "patch", "path": key, "value": value, "structure": {}}, id="patch"),
        pytest.param({"action": "remove", "path": "scratch"}, id="remove"),
    ]


@pytest.mark.wire
class TestStagedReceiptOverTheWire:
    """A staged write answers the version it cut, read back from a history that crossed a ``Struct``."""

    _CONTENT: ClassVar[dict[str, Any]] = {
        "whole": 3,
        "negative": -7,
        "ratio": 0.1,
        "largest exact": 2**53 - 1,
        "nested": {"rows": [1, 2.5, {"deep": 10**15}], "none": None, "flag": False},
        "text": "é\nligne",
        "last": 41,
    }

    @pytest.mark.parametrize("write", _staged_writes(_CONTENT))
    async def test_numbers_a_double_holds_exactly_do_not_hide_the_staged_version(self, write: dict[str, Any]) -> None:
        world = RegistryWorld()
        base = (
            {**self._CONTENT, "scratch": 1}
            if write["action"] == "remove"
            else {**self._CONTENT, "last": 0}
            if write["action"] == "patch"
            else {"old": 1}
        )
        setup_id = await _created(world, base)
        serving = world.setup.setups[setup_id].current_setup_version.id

        env = await _call(world, setup_id=setup_id, set_as_current=False, **write)

        staged_id = env["output"]["setup_version_id"]
        assert staged_id == world.setup.versions[setup_id][-1].id
        assert staged_id != serving
        assert world.setup.setups[setup_id].current_setup_version.id == serving, "a staged write serves nothing new"
        activated = await _call(world, action="set_version", setup_id=setup_id, setup_version_id=staged_id)
        loaded = await _call(world, action="load", setup_id=setup_id)
        assert activated["output"]["setup_version_id"] == staged_id
        assert loaded["output"] == self._CONTENT
        assert json.dumps(loaded["output"], sort_keys=True) == json.dumps(self._CONTENT, sort_keys=True), (
            "whole numbers read back as integers, not as 3.0"
        )

    @pytest.mark.parametrize("number", [2**53 + 1, 12345678901234567891, -(2**63) + 1])
    @pytest.mark.parametrize("action", ["update", "patch", "append"])
    async def test_an_integer_a_double_cannot_hold_still_gets_its_receipt(self, action: str, number: int) -> None:
        world = RegistryWorld()
        setup_id = await _created(world, {"id": 1, "rows": []})
        write: dict[str, Any] = {
            "update": {"name": "Made", "content": {"id": number, "rows": []}, "structure": {}},
            "patch": {"path": "id", "value": number, "structure": {}},
            "append": {"path": "rows", "value": {"id": number}, "structure": {}},
        }[action]

        env = await _call(world, action=action, setup_id=setup_id, set_as_current=False, **write)

        assert env["metadata"] == {"success": True, "tool": action}
        assert env["output"]["setup_version_id"] == world.setup.versions[setup_id][-1].id

    @pytest.mark.parametrize("number", [2**53 + 1, 12345678901234567891])
    async def test_the_same_integer_written_as_the_served_version_answers_its_receipt(self, number: int) -> None:
        """An activated write needs no history read: the reference the staged write must match."""
        world = RegistryWorld()
        setup_id = await _created(world, {"id": 1})
        history = world.setup.list_setup_versions
        reads: list[dict[str, Any]] = []

        async def counted(data: dict[str, Any]) -> Any:
            reads.append(data)
            return await history(data)

        world.setup.list_setup_versions = counted  # type: ignore[method-assign]

        env = await _call(world, action="patch", setup_id=setup_id, path="id", value=number, structure={})

        assert env["output"]["setup_version_id"] == world.setup.versions[setup_id][-1].id
        assert reads == []

    @staticmethod
    def _second_gateway(world: RegistryWorld, setup_id: str, count: int, content: dict[str, Any]) -> None:
        """Make another gateway stage ``count`` versions right after each write of this one."""
        save = world.setup.update_setup

        async def save_then_other_gateway(data: dict[str, Any]) -> SetupData:
            saved = await save(data)
            for index in range(count):
                await save({
                    "setup_id": setup_id,
                    "name": data["name"],
                    "content": {**content, "theirs": index},
                    "set_as_current": False,
                })
            return saved

        world.setup.update_setup = save_then_other_gateway  # type: ignore[method-assign]

    @pytest.mark.parametrize("theirs", [1, 5, 19])
    async def test_another_gateway_staging_right_after_is_not_answered_as_this_write(self, theirs: int) -> None:
        """The lock holds within one process only: the newest version is not necessarily this write's."""
        world = RegistryWorld()
        setup_id = await _created(world, {"n": 1})
        self._second_gateway(world, setup_id, theirs, {"n": 2})

        env = await _call(
            world, action="patch", setup_id=setup_id, path="n", value=2, structure={}, set_as_current=False
        )

        mine = world.setup.versions[setup_id][1]
        assert mine.content == {"n": 2}
        assert env["output"]["setup_version_id"] == mine.id
        assert env["output"]["version"] == mine.version
        assert env["output"]["content_chars"] == len('{"n": 2}')
        assert len(world.setup.versions[setup_id]) == 2 + theirs

    async def test_a_staged_version_pushed_out_of_the_recent_history_is_reported_not_guessed(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The write is saved; the answer says so and never names another gateway's version."""
        world = RegistryWorld()
        setup_id = await _created(world, {"n": 1})
        self._second_gateway(world, setup_id, 20, {"n": 2})

        with caplog.at_level("ERROR"):
            env = await _call(
                world, action="patch", setup_id=setup_id, path="n", value=2, structure={}, set_as_current=False
            )

        assert env == {
            "error": f"the staged version of {setup_id} was saved but could not be identified: "
            "find it with list_versions",
            "metadata": {"success": False, "tool": "patch"},
        }
        assert world.setup.versions[setup_id][1].content == {"n": 2}, "the write itself is saved"
        assert f"Staged revision of {setup_id} not found among its 20 newest versions" in caplog.text

    @pytest.mark.parametrize("action", ["patch", "update"])
    async def test_the_same_content_staged_twice_answers_each_write_its_own_version(self, action: str) -> None:
        """A retried staged write holds the content of the first one: the newest holder is the retry's version."""
        world = RegistryWorld()
        setup_id = await _created(world, {"n": 1})
        write: dict[str, Any] = {
            "patch": {"path": "n", "value": 2, "structure": {}},
            "update": {"name": "Made", "content": {"n": 2}, "structure": {}},
        }[action]

        first = await _call(world, action=action, setup_id=setup_id, set_as_current=False, **write)
        retry = await _call(world, action=action, setup_id=setup_id, set_as_current=False, **write)

        history = world.setup.versions[setup_id]
        assert [version.content for version in history] == [{"n": 1}, {"n": 2}, {"n": 2}]
        assert first["output"]["setup_version_id"] == history[1].id
        assert (retry["output"]["setup_version_id"], retry["output"]["version"]) == (history[2].id, history[2].version)

    async def test_a_staged_write_equal_to_the_served_content_is_not_answered_as_the_served_version(self) -> None:
        """An update_structure stages the very content the service serves: only the version id tells them apart."""
        world = RegistryWorld()
        setup_id = await _created(world, {"n": 1, "m": 2}, {"n": "old"})
        serving = world.setup.setups[setup_id].current_setup_version.id

        env = await _call(
            world, action="update_structure", setup_id=setup_id, entries={"m": "new"}, set_as_current=False
        )

        staged = world.setup.versions[setup_id][-1]
        assert env["output"]["setup_version_id"] == staged.id != serving
        assert staged.structure == {"n": "old", "m": "new"}
        assert world.setup.setups[setup_id].current_setup_version.structure == {"n": "old"}

    async def test_a_direct_lookup_skips_the_served_version_and_newer_foreign_ones(self) -> None:
        world = RegistryWorld()
        setup_id = await _created(world, {"n": 1})
        for content in ({"n": 2}, {"n": 1}, {"n": 3}):
            await world.setup.update_setup({
                "setup_id": setup_id,
                "name": "Made",
                "content": content,
                "set_as_current": False,
            })
        saved = await world.setup.get_setup({"setup_id": setup_id})
        ctx = RegistryActionCtx(setup=world.setup, registry=world.registry, module_type=ServicesManager.module_type)

        same_as_served = await ctx.written_version(saved, {"n": 1}, current=False)
        older = await ctx.written_version(saved, {"n": 2}, current=False)
        activated = await ctx.written_version(saved, {"n": 3}, current=True)

        history = world.setup.versions[setup_id]
        assert same_as_served.id == history[2].id, "the staged copy, never the served version holding the same content"
        assert older.id == history[1].id
        assert activated.id == history[0].id == saved.current_setup_version.id

    async def test_a_newer_served_version_holding_the_same_content_is_not_the_staged_write(self) -> None:
        """Another gateway cut and activated the same content after this write: the staged one is still this write's."""
        world = RegistryWorld()
        setup_id = await _created(world, {"n": 1})
        revision = {"setup_id": setup_id, "name": "Made", "content": {"n": 2}}
        await world.setup.update_setup({**revision, "set_as_current": False})
        saved = await world.setup.update_setup({**revision, "set_as_current": True})
        ctx = RegistryActionCtx(setup=world.setup, registry=world.registry, module_type=ServicesManager.module_type)

        staged = await ctx.written_version(saved, {"n": 2}, current=False)

        mine, theirs = world.setup.versions[setup_id][1:]
        assert saved.current_setup_version.id == theirs.id
        assert staged.id == mine.id


_JSON_NUMBERS = st.one_of(
    st.integers(min_value=-(2**53), max_value=2**53),
    st.floats(allow_nan=False, allow_infinity=False, width=64),
)
_JSON_LEAVES = st.one_of(st.none(), st.booleans(), _JSON_NUMBERS, st.text(alphabet="abc é", max_size=6))
_JSON_VALUES = st.recursive(
    _JSON_LEAVES,
    lambda children: st.one_of(
        st.lists(children, max_size=3), st.dictionaries(st.sampled_from(["a", "b", "c"]), children, max_size=3)
    ),
    max_leaves=8,
)


@pytest.mark.property
class TestStagedReceiptForAnyJson:
    """Whatever JSON a double carries exactly, a staged write is answered with the version that holds it."""

    @settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(value=_JSON_VALUES)
    async def test_the_receipt_names_the_version_holding_the_value(self, value: Any) -> None:
        RegistryActionCtx.kinds.clear()
        world = RegistryWorld()
        setup_id = await _created(world, {"keep": "é", "slot": "before"})

        env = await _call(
            world,
            action="patch",
            setup_id=setup_id,
            path="slot",
            value=value,
            structure={},
            set_as_current=False,
            literal_escapes=True,
        )

        staged = world.setup.versions[setup_id][-1]
        assert env["metadata"] == {"success": True, "tool": "patch"}, env
        assert env["output"]["setup_version_id"] == staged.id
        assert staged.content == {"keep": "é", "slot": value}


@pytest.mark.parity
class TestEditLoopParity:
    """One edit loop gives the same answers over ``DefaultSetup`` and over the wire."""

    _SCRIPT: ClassVar[list[dict[str, Any]]] = [
        {
            "action": "patch",
            "path": "llm.model",
            "value": "large",
            "structure": {"llm.model": "which model answers"},
        },
        {"action": "append", "path": "llm.temperature", "value": 1.0, "structure": {"llm.temperature": "heat"}},
        {
            "action": "append",
            "path": "products",
            "items": [{"id": 2, "name": "é"}, {"id": 3, "name": "ü"}],
            "structure": {"products": "the catalog", "products.2.name": "third name"},
        },
        {"action": "remove", "path": "products.0"},
        {"action": "update_structure", "entries": {"products.0.id": "first id", "llm.temperature": ""}},
        {"action": "append", "path": "notes", "value": " suite", "structure": {}},
        {"action": "patch", "path": "count", "value": 3, "structure": {}, "set_as_current": False},
    ]

    @staticmethod
    async def _run(backend: type[DefaultSetup]) -> dict[str, Any]:
        RegistryActionCtx.kinds.clear()
        world = RegistryWorld(backend)
        setup_id = await _created(
            world,
            {"llm": {"model": "small"}, "products": [{"id": 0}, {"id": 1}], "notes": "début", "count": 2},
            {"llm.model": "old", "products[1]": "second product", "notes": "free text"},
        )
        receipts = [(await _call(world, setup_id=setup_id, **step))["output"] for step in TestEditLoopParity._SCRIPT]
        got = (await _call(world, action="get", setup_id=setup_id))["output"]
        history = (await _call(world, action="list_versions", setup_id=setup_id))["output"]
        return {
            "paths": [receipt["path"] for receipt in receipts],
            "chars": [receipt["content_chars"] for receipt in receipts],
            "labels": [receipt["version"] for receipt in receipts],
            "content": (await _call(world, action="load", setup_id=setup_id))["output"],
            "structure": (await _call(world, action="structure", setup_id=setup_id))["output"],
            "served": got["current_setup_version"]["version"],
            "content_chars": got["current_setup_version"]["content_chars"],
            "name": got["name"],
            "documentation": got["current_setup_version"]["documentation"],
            "total": history["total_count"],
            "current_flags": [row["is_current"] for row in history["versions"]],
            "staged_is_newest": receipts[-1]["setup_version_id"] == history["versions"][0]["setup_version_id"],
        }

    async def test_the_loop_ends_on_the_documented_state(self) -> None:
        state = await self._run(WireSetup)

        assert state["paths"] == ["llm.model", "llm.temperature", "products[3]", "products[0]", "", "notes", "count"]
        assert state["content"] == {
            "llm": {"model": "large", "temperature": 1},
            "products": [{"id": 1}, {"id": 2, "name": "é"}, {"id": 3, "name": "ü"}],
            "notes": "début suite",
            "count": 2,
        }
        assert state["structure"] == {
            "llm.model": "which model answers",
            "products[0]": "second product",
            "products": "the catalog",
            "products[1].name": "third name",
            "products[0].id": "first id",
            "notes": "free text",
        }
        assert (state["name"], state["documentation"]) == ("Made", "")
        assert (state["total"], state["served"]) == (8, "1.0.6")
        assert state["current_flags"] == [False, True, False, False, False, False, False, False]
        assert state["staged_is_newest"] is True

    async def test_default_setup_answers_what_the_wire_answers(self) -> None:
        local, wire = await self._run(DefaultSetup), await self._run(WireSetup)

        assert {key: value for key, value in local.items() if key != "structure"} == {
            key: value for key, value in wire.items() if key != "structure"
        }
        assert local["structure"] == wire["structure"]

    async def test_a_receipt_and_get_agree_on_the_size_of_one_version(self) -> None:
        world = RegistryWorld()

        created = await _call(
            world, action="create", name="Made", content={"ratio": 1.0, "rows": [2.0, 3.5]}, structure={}
        )
        got = await _call(world, action="get", setup_id=created["output"]["setup_id"])

        assert got["output"]["current_setup_version"]["id"] == created["output"]["setup_version_id"]
        assert created["output"]["content_chars"] == got["output"]["current_setup_version"]["content_chars"]

    async def test_a_receipt_and_get_agree_on_accents_and_whole_integers(self) -> None:
        world = RegistryWorld()
        content = {"titre": "é" * 30, "rows": [1, 2, {"clé": "ü"}], "n": 2**40}

        created = await _call(world, action="create", name="Made", content=content, structure={})
        got = await _call(world, action="get", setup_id=created["output"]["setup_id"])

        expected = len(json.dumps(content, ensure_ascii=False))
        assert expected < len(json.dumps(content)), "the content must tell characters from escapes"
        assert created["output"]["content_chars"] == expected
        assert got["output"]["current_setup_version"]["content_chars"] == expected

    async def test_an_empty_map_reads_as_an_empty_map_whether_the_backend_sends_it_or_not(self) -> None:
        """A version cut without a map arrives with none over the wire; the service reads still answer a map."""
        world = RegistryWorld()
        setup_id = await _created(world, {"a": 1})
        world.setup.setups[setup_id].current_setup_version.structure = None

        shape = await _call(world, action="structure", setup_id=setup_id)
        paged = await _call(world, action="structure", setup_id=setup_id, offset=0)
        found = await _call(world, action="search_structure", setup_id=setup_id, query="a")
        counted = await _call(world, action="get", setup_id=setup_id, structure=False)
        edited = await _call(world, action="update_structure", setup_id=setup_id, entries={"a": "the a knob"})

        assert shape["output"] == {}
        assert paged["output"] == {"entries": {}, "offset": 0, "total": 0, "next_offset": None}
        assert found["output"] == {"entries": {}, "offset": 0, "total": 0, "next_offset": None}
        assert counted["output"]["current_setup_version"]["structure_entries"] == 0
        assert edited["metadata"]["success"] is True
        assert world.setup.setups[setup_id].current_setup_version.structure == {"a": "the a knob"}
