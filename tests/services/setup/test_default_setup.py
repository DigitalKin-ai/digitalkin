"""DefaultSetup: the in-memory strategy a module runs against when no backend is wired.

A method of this class returns the live record it stores, so asserting on the returned object
alone passes for a method that never stored anything. Each test therefore reads the outcome back
through another call, and a refused write is checked against what the store held before it.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import operator
import time
from typing import Any

import pytest

from digitalkin.models.services.registry import RegistrySetupStatus
from digitalkin.models.services.storage import Visibility
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.exceptions import SetupNotFoundError, SetupServiceError

pytestmark = [pytest.mark.comp_services]


class Stored:
    """What a ``DefaultSetup`` holds, as plain data."""

    @staticmethod
    def snapshot(store: DefaultSetup) -> tuple[dict[str, Any], dict[str, Any]]:
        """Every setup and every version of the store, detached from the live records."""
        return (
            {setup_id: setup.model_dump() for setup_id, setup in store.setups.items()},
            {setup_id: [version.model_dump() for version in history] for setup_id, history in store.versions.items()},
        )


@pytest.fixture
def store() -> DefaultSetup:
    return DefaultSetup()


@pytest.mark.unit
class TestCreateAndRead:
    """A created setup is stored whole, under ids of its own."""

    async def test_a_setup_is_stored_with_local_identity_and_its_first_version(self, store: DefaultSetup) -> None:
        before = dt.datetime.now(dt.timezone.utc)
        await store.create_setup({"name": "first", "content": {"which": "first"}})
        created = await store.create_setup({
            "name": "Brand voice",
            "content": {"llm": {"provider": "litellm"}, "tools": [{"name": "a"}]},
            "documentation": "the house voice",
            "structure": {"llm.provider": "which backend routes the call", "absent.key": "kept unjudged"},
        })
        after = dt.datetime.now(dt.timezone.utc)

        read = await store.get_setup({"setup_id": created.id})

        version = read.current_setup_version
        assert read.model_dump(exclude={"id", "current_setup_version"}) == {
            "name": "Brand voice",
            "organisation_id": "local",
            "owner_id": "local",
            "module_id": "local",
            "status": RegistrySetupStatus.READY,
            "visibility": Visibility.PRIVATE,
            "draft_setup_version_id": None,
            "draft_mission_id": None,
            "draft_expires_at": None,
        }
        assert version.model_dump(exclude={"id", "creation_date"}) == {
            "setup_id": created.id,
            "version": "1.0.0",
            "draft": False,
            "documentation": "the house voice",
            "content": {"llm": {"provider": "litellm"}, "tools": [{"name": "a"}]},
            "structure": {"llm.provider": "which backend routes the call", "absent.key": "kept unjudged"},
        }
        assert before <= version.creation_date <= after
        assert version.creation_date.utcoffset() == dt.timedelta(0)
        ids = [*store.setups, *(v.id for history in store.versions.values() for v in history)]
        assert len(set(ids)) == 4
        assert all(len(identifier) == 16 and identifier.isalnum() for identifier in ids)
        assert [v.id for v in store.versions[created.id]] == [version.id]

    async def test_create_service_setup_stores_its_four_arguments(self, store: DefaultSetup) -> None:
        created = await store.create_service_setup(
            "Nikita", {"branding": True}, "brand voice service", {"branding": "on or off"}
        )
        bare = await store.create_service_setup("Bare", {"k": 1})

        read = (await store.get_setup({"setup_id": created.id})).current_setup_version
        assert (read.content, read.documentation, read.structure) == (
            {"branding": True},
            "brand voice service",
            {"branding": "on or off"},
        )
        assert (await store.get_setup({"setup_id": created.id})).name == "Nikita"
        bare_version = (await store.get_setup({"setup_id": bare.id})).current_setup_version
        assert (bare_version.content, bare_version.documentation) == ({"k": 1}, "")

    @pytest.mark.parametrize(("length", "stored_length", "ends"), [(512, 512, "x"), (513, 512, "…")])
    @pytest.mark.parametrize("method", ["create_setup", "update_setup", "create_setup_version", "update_setup_version"])
    async def test_a_description_is_bounded_to_512_characters_on_every_write(
        self, store: DefaultSetup, method: str, length: int, stored_length: int, ends: str
    ) -> None:
        seeded = await store.create_setup({"name": "seeded", "content": {"a": 1}})

        await operator.methodcaller(
            method,
            {
                "setup_id": seeded.id,
                "setup_version_id": seeded.current_setup_version.id,
                "name": "n",
                "version": "2.0.0",
                "content": {"a": 2},
                "structure": {"a": "x" * length, "b": "short"},
                "set_as_current": True,
            },
        )(store)

        target = seeded.id if method != "create_setup" else list(store.setups)[-1]
        structure = (await store.get_setup({"setup_id": target})).current_setup_version.structure
        assert structure is not None
        assert (len(structure["a"]), structure["a"][-1], structure["b"]) == (stored_length, ends, "short")

    @pytest.mark.parametrize("method", ["create_setup", "update_setup", "create_setup_version"])
    async def test_a_version_written_without_a_map_has_none(self, store: DefaultSetup, method: str) -> None:
        """``SetupVersionData``: "None means the version was cut without one, as opposed to {}"."""
        seeded = await store.create_setup({"name": "seeded", "content": {"a": 1}, "structure": {"a": "knob"}})

        await operator.methodcaller(
            method,
            {"setup_id": seeded.id, "name": "n", "version": "2.0.0", "content": {"a": 2}, "set_as_current": True},
        )(store)

        target = seeded.id if method != "create_setup" else list(store.setups)[-1]
        assert (await store.get_setup({"setup_id": target})).current_setup_version.structure is None


@pytest.mark.contract
class TestProjection:
    """``get_setup`` with a ``structure_key`` narrows the content to that one path."""

    @pytest.mark.parametrize(
        ("key", "value"),
        [
            ("llm.provider", "litellm"),
            ("llm", {"provider": "litellm", "a": {"b": 2}}),
            ('limits["max.tokens"]', 8000),
            ("tools[1].name", "second"),
            ("tools[1]", {"name": "second"}),
            # A dotted key and the nested path spelled the same way are two different places.
            ('["a.b"]', 1),
            ("llm.a.b", 2),
            ('["quote\\"d"]', "escaped"),
            ('[""]', "empty key"),
            # A falsy value is a value: only a missing path is refused.
            ("enabled", False),
            ("count", 0),
            ("note", None),
            ("empty", {}),
        ],
    )
    async def test_a_path_of_the_grammar_reads_exactly_that_value(
        self, store: DefaultSetup, key: str, value: object
    ) -> None:
        content = {
            "llm": {"provider": "litellm", "a": {"b": 2}},
            "limits": {"max.tokens": 8000},
            "tools": [{"name": "first"}, {"name": "second"}],
            "a.b": 1,
            'quote"d': "escaped",
            "": "empty key",
            "enabled": False,
            "count": 0,
            "note": None,
            "empty": {},
        }
        await store.create_setup({"name": "decoy", "content": {"llm": {"provider": "decoy"}, "count": 9}})
        created = await store.create_setup({"name": "n", "content": content, "structure": {"llm.provider": "which"}})
        held = Stored.snapshot(store)

        read = await store.get_setup({"setup_id": created.id, "structure_key": key})

        assert read.current_setup_version.content == {key: value}
        assert read.model_dump(exclude={"current_setup_version": {"content"}}) == created.model_dump(
            exclude={"current_setup_version": {"content"}}
        )
        # The projection is a copy: the next plain read still holds the whole document.
        assert Stored.snapshot(store) == held
        assert (await store.get_setup({"setup_id": created.id})).current_setup_version.content == content

    @pytest.mark.parametrize("key", ["llm.model", "tools[2]", "tools.name", "llm.provider.deep", "a.b", "nope"])
    async def test_a_path_the_content_lacks_is_refused_as_not_found(self, store: DefaultSetup, key: str) -> None:
        created = await store.create_setup({
            "name": "n",
            "content": {"llm": {"provider": "litellm"}, "tools": [{"name": "first"}, {"name": "second"}]},
        })

        with pytest.raises(SetupServiceError) as refused:
            await store.get_setup({"setup_id": created.id, "structure_key": key})

        assert str(refused.value) == f"setup_id = {created.id}: no path {key} in the configuration"

    @pytest.mark.parametrize("payload", [{}, {"structure_key": ""}, {"structure_key": None}])
    async def test_no_key_is_the_whole_document(self, store: DefaultSetup, payload: dict[str, Any]) -> None:
        created = await store.create_setup({"name": "n", "content": {"a": {"b": 1}, "c": [1, 2]}})

        read = await store.get_setup({"setup_id": created.id, **payload})

        assert read.current_setup_version.content == {"a": {"b": 1}, "c": [1, 2]}

    async def test_a_version_label_pins_the_read_to_the_version_carrying_it(self, store: DefaultSetup) -> None:
        """``get_setup`` takes an optional 'version'; the wire sends it as the label to read."""
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        await store.update_setup({"setup_id": created.id, "name": "n", "content": {"v": 1}})
        await store.update_setup({"setup_id": created.id, "name": "n", "content": {"v": 2}})

        pinned = await store.get_setup({"setup_id": created.id, "version": "1.0.1"})

        assert (pinned.current_setup_version.version, pinned.current_setup_version.content) == ("1.0.1", {"v": 1})

    async def test_a_label_no_version_carries_is_refused(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})

        with pytest.raises(SetupServiceError):
            await store.get_setup({"setup_id": created.id, "version": "9.9.9"})


@pytest.mark.lifecycle
class TestVersionHistory:
    """Cutting, staging, activating, editing and deleting versions."""

    async def test_an_update_cuts_a_version_that_inherits_nothing(self, store: DefaultSetup) -> None:
        """A revision carries only what its own call supplied: no documentation, no map."""
        other = await store.create_setup({"name": "other", "content": {"which": "other"}})
        created = await store.create_setup({
            "name": "old",
            "content": {"v": 0},
            "documentation": "first",
            "structure": {"v": "the v knob"},
        })

        await store.update_setup({"setup_id": created.id, "name": "new", "content": {"v": 1}})
        await store.update_setup({
            "setup_id": created.id,
            "name": "newer",
            "content": {"v": 2},
            "documentation": "third",
            "structure": {"v": "rewritten"},
        })

        read = await store.get_setup({"setup_id": created.id})
        page = await store.list_setup_versions({"setup_id": created.id})
        assert read.name == "newer"
        assert [(v.version, v.content, v.documentation, v.structure) for v in page.setup_versions] == [
            ("1.0.2", {"v": 2}, "third", {"v": "rewritten"}),
            ("1.0.1", {"v": 1}, "", None),
            ("1.0.0", {"v": 0}, "first", {"v": "the v knob"}),
        ]
        assert (page.total_count, page.current_setup_version_id) == (3, read.current_setup_version.id)
        assert len({v.id for v in page.setup_versions}) == 3
        assert {v.setup_id for v in page.setup_versions} == {created.id}
        untouched = await store.get_setup({"setup_id": other.id})
        assert (untouched.name, untouched.current_setup_version.content) == ("other", {"which": "other"})
        assert (await store.list_setup_versions({"setup_id": other.id})).total_count == 1

    async def test_a_staged_update_renames_at_once_but_keeps_serving_the_old_version(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "old", "content": {"v": 0}, "documentation": "first"})
        first = created.current_setup_version.id

        await store.update_setup({
            "setup_id": created.id,
            "name": "new",
            "content": {"v": 1},
            "documentation": "staged",
            "set_as_current": False,
        })

        read = await store.get_setup({"setup_id": created.id})
        page = await store.list_setup_versions({"setup_id": created.id})
        assert (read.name, read.current_setup_version.id, read.current_setup_version.content) == (
            "new",
            first,
            {"v": 0},
        )
        assert read.current_setup_version.documentation == "first"
        assert [v.content for v in page.setup_versions] == [{"v": 1}, {"v": 0}]
        assert page.current_setup_version_id == first

    @pytest.mark.parametrize(("flag", "serves"), [({}, {"v": 0}), ({"set_as_current": True}, {"v": 9})])
    async def test_a_cut_version_is_staged_unless_activated(
        self, store: DefaultSetup, flag: dict[str, bool], serves: dict[str, int]
    ) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})

        cut = await store.create_setup_version({
            "setup_id": created.id,
            "version": "9.0.0",
            "content": {"v": 9},
            "documentation": "ninth",
            "structure": {"v": "the v knob"},
            **flag,
        })

        fetched = await store.get_setup_version({"setup_version_id": cut.id})
        assert fetched.model_dump(exclude={"id", "creation_date"}) == {
            "setup_id": created.id,
            "version": "9.0.0",
            "draft": False,
            "documentation": "ninth",
            "content": {"v": 9},
            "structure": {"v": "the v knob"},
        }
        assert (await store.get_setup({"setup_id": created.id})).current_setup_version.content == serves
        assert [v.version for v in (await store.list_setup_versions({"setup_id": created.id})).setup_versions] == [
            "9.0.0",
            "1.0.0",
        ]

    @pytest.mark.parametrize(
        ("edit", "expected"),
        [
            ({"version": "2.0.1"}, ("2.0.1", {"v": 1}, "staged text", {"v": "knob"})),
            ({"content": {"w": 5}}, ("2.0.0", {"w": 5}, "staged text", {"v": "knob"})),
            ({"content": {}}, ("2.0.0", {}, "staged text", {"v": "knob"})),
            ({"documentation": ""}, ("2.0.0", {"v": 1}, "", {"v": "knob"})),
            ({"structure": {}}, ("2.0.0", {"v": 1}, "staged text", {})),
            ({"structure": {"w": "new"}, "documentation": None}, ("2.0.0", {"v": 1}, "staged text", {"w": "new"})),
            # An empty label is no label; the other supplied field is still applied.
            ({"version": "", "documentation": "relabelled"}, ("2.0.0", {"v": 1}, "relabelled", {"v": "knob"})),
            (
                {"version": "3", "content": {"x": 1}, "documentation": "all", "structure": {"x": "y"}},
                ("3", {"x": 1}, "all", {"x": "y"}),
            ),
        ],
    )
    async def test_an_edit_changes_only_the_supplied_fields_of_that_one_version(
        self, store: DefaultSetup, edit: dict[str, Any], expected: tuple[Any, ...]
    ) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}, "documentation": "serving text"})
        staged = await store.create_setup_version({
            "setup_id": created.id,
            "version": "2.0.0",
            "content": {"v": 1},
            "documentation": "staged text",
            "structure": {"v": "knob"},
        })
        serving = (await store.get_setup({"setup_id": created.id})).current_setup_version.model_dump()

        await store.update_setup_version({"setup_version_id": staged.id, **edit})

        read = await store.get_setup_version({"setup_version_id": staged.id})
        assert (read.version, read.content, read.documentation, read.structure) == expected
        # Edited in place: no version was cut, and the serving one did not move.
        page = await store.list_setup_versions({"setup_id": created.id})
        assert [v.id for v in page.setup_versions] == [staged.id, created.current_setup_version.id]
        assert (await store.get_setup({"setup_id": created.id})).current_setup_version.model_dump() == serving

    async def test_an_edit_of_the_serving_version_is_what_the_setup_serves(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})

        await store.update_setup_version({
            "setup_version_id": created.current_setup_version.id,
            "content": {"v": 10},
        })

        read = await store.get_setup({"setup_id": created.id})
        assert (read.current_setup_version.id, read.current_setup_version.content) == (
            created.current_setup_version.id,
            {"v": 10},
        )

    async def test_a_rollback_moves_only_the_serving_id(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}, "structure": {"v": "first map"}})
        first = created.current_setup_version.id
        for value in (1, 2):
            await store.update_setup({"setup_id": created.id, "name": "n", "content": {"v": value}})

        await store.set_current_setup_version({"setup_id": created.id, "setup_version_id": first})

        read = await store.get_setup({"setup_id": created.id})
        page = await store.list_setup_versions({"setup_id": created.id, "limit": 2})
        assert (read.current_setup_version.content, read.current_setup_version.structure) == (
            {"v": 0},
            {"v": "first map"},
        )
        # Still most recent first: activating an old version does not reorder the history.
        assert [v.content for v in page.setup_versions] == [{"v": 2}, {"v": 1}]
        assert (page.total_count, page.current_setup_version_id) == (3, first)

    async def test_a_version_of_another_setup_is_not_activated(self, store: DefaultSetup) -> None:
        mine = await store.create_setup({"name": "mine", "content": {"owner": "me"}})
        theirs = await store.create_setup({"name": "theirs", "content": {"owner": "them"}})

        with pytest.raises(SetupServiceError) as refused:
            await store.set_current_setup_version({
                "setup_id": mine.id,
                "setup_version_id": theirs.current_setup_version.id,
            })

        assert str(refused.value) == (
            f"setup version '{theirs.current_setup_version.id}' not found on setup '{mine.id}'"
        )
        assert (await store.get_setup({"setup_id": mine.id})).current_setup_version.content == {"owner": "me"}

    @pytest.mark.parametrize(
        ("offset", "limit", "labels"),
        [
            (None, None, ["4", "3", "2", "1", "1.0.0"]),
            (0, 2, ["4", "3"]),
            (1, 3, ["3", "2", "1"]),
            (4, 5, ["1.0.0"]),
            (5, 5, []),
            (0, 0, ["4", "3", "2", "1", "1.0.0"]),
        ],
    )
    async def test_versions_are_paged_most_recent_first_with_the_total_and_the_serving_id(
        self, store: DefaultSetup, offset: int | None, limit: int | None, labels: list[str]
    ) -> None:
        created = await store.create_setup({"name": "n", "content": {}})
        cut = [
            await store.create_setup_version({"setup_id": created.id, "version": str(n), "content": {"n": n}})
            for n in (1, 2, 3, 4)
        ]
        await store.set_current_setup_version({"setup_id": created.id, "setup_version_id": cut[1].id})

        page = await store.list_setup_versions({"setup_id": created.id, "offset": offset, "limit": limit})

        assert [v.version for v in page.setup_versions] == labels
        # The serving version is neither the newest nor the first of the page.
        assert (page.total_count, page.current_setup_version_id) == (5, cut[1].id)

    async def test_a_published_version_cannot_be_deleted(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        first = created.current_setup_version.id
        staged = [
            await store.create_setup_version({"setup_id": created.id, "version": str(n), "content": {"n": n}})
            for n in (1, 2)
        ]

        # The backend deletes drafts only: serving, staged or former, a published version stays.
        assert await store.delete_setup_version({"setup_version_id": first}) is False
        assert await store.delete_setup_version({"setup_version_id": staged[0].id}) is False
        assert await store.delete_setup_version({"setup_version_id": "never-existed"}) is False
        await store.set_current_setup_version({"setup_id": created.id, "setup_version_id": staged[1].id})
        assert await store.delete_setup_version({"setup_version_id": first}) is False

        page = await store.list_setup_versions({"setup_id": created.id})
        assert ([v.id for v in page.setup_versions], page.total_count) == ([staged[1].id, staged[0].id, first], 3)

    async def test_a_version_is_judged_against_its_own_setup_not_the_first_one_stored(
        self, store: DefaultSetup
    ) -> None:
        """The serving check and the removal both use the setup the version belongs to.

        The target is the second setup stored, behind a bystander with a staged version of its own.
        """
        bystander = await store.create_setup({"name": "bystander", "content": {"b": 0}})
        bystander_staged = await store.create_setup_version({"setup_id": bystander.id, "version": "2", "content": {}})
        target = await store.create_setup({"name": "target", "content": {"t": 0}})
        serving = target.current_setup_version.id
        staged = await store.create_setup_version({"setup_id": target.id, "version": "2", "content": {"t": 1}})

        assert await store.delete_setup_version({"setup_version_id": serving}) is False
        assert await store.delete_setup_version({"setup_version_id": staged.id}) is False

        target_page = await store.list_setup_versions({"setup_id": target.id})
        bystander_page = await store.list_setup_versions({"setup_id": bystander.id})
        assert ([v.id for v in target_page.setup_versions], target_page.current_setup_version_id) == (
            [staged.id, serving],
            serving,
        )
        assert [v.id for v in bystander_page.setup_versions] == [
            bystander_staged.id,
            bystander.current_setup_version.id,
        ]

    async def test_deleting_a_setup_archives_it_with_its_versions_and_nothing_else(self, store: DefaultSetup) -> None:
        """As the backend's soft delete: the setup stays ARCHIVED, and deleting it again is True."""
        kept = await store.create_setup({"name": "kept", "content": {"k": 1}})
        gone = await store.create_setup({"name": "gone", "content": {"g": 1}})
        staged = await store.create_setup_version({"setup_id": gone.id, "version": "2", "content": {}})

        assert await store.delete_setup({"setup_id": gone.id}) is True
        assert await store.delete_setup({"setup_id": gone.id}) is True
        assert await store.delete_setup({"setup_id": "never-existed"}) is False

        assert [s.name for s in (await store.list_setups({})).setups] == ["kept"]
        assert [s.name for s in (await store.list_setups({"statuses": [RegistrySetupStatus.ARCHIVED]})).setups] == [
            "gone"
        ]
        with pytest.raises(SetupServiceError, match=f"^setup_id = {gone.id}: DOESN'T EXIST$"):
            await store.get_setup({"setup_id": gone.id})
        assert (
            await store.change_visibility({"setup_id": gone.id, "visibility": "public"})
        ).status == RegistrySetupStatus.ARCHIVED
        assert (await store.get_setup({"setup_id": kept.id})).current_setup_version.content == {"k": 1}
        for version_id in (gone.current_setup_version.id, staged.id):
            with pytest.raises(SetupServiceError, match=r"DOESN'T EXIST$"):
                await store.get_setup_version({"setup_version_id": version_id})
        with pytest.raises(SetupServiceError, match=f"^setup_id = {gone.id}: DOESN'T EXIST$"):
            await store.list_setup_versions({"setup_id": gone.id})


@pytest.mark.edge_case
class TestListing:
    """Filters and page bounds of ``list_setups``, over a store where most setups do not match."""

    @pytest.fixture
    async def populated(self, store: DefaultSetup) -> DefaultSetup:
        """Six setups in creation order; five differ from the local defaults in exactly one field."""
        for name in ("plain", "org", "owner", "module", "paused", "draft"):
            await store.create_setup({"name": name, "content": {"name": name}})
        by_name = {setup.name: setup for setup in store.setups.values()}
        by_name["org"].organisation_id = "organizations:other"
        by_name["owner"].owner_id = "users:other"
        by_name["module"].module_id = "modules:other"
        by_name["paused"].status = RegistrySetupStatus.PAUSED
        by_name["draft"].status = RegistrySetupStatus.DRAFT
        return store

    @pytest.mark.parametrize(
        ("filters", "names"),
        [
            ({}, ["plain", "org", "owner", "module", "paused", "draft"]),
            ({"organization_id": "organizations:other"}, ["org"]),
            ({"organization_id": "local"}, ["plain", "owner", "module", "paused", "draft"]),
            ({"owner_id": "users:other"}, ["owner"]),
            ({"module_id": "modules:other"}, ["module"]),
            ({"module_id": "local", "owner_id": "local"}, ["plain", "org", "paused", "draft"]),
            ({"owner_id": "users:other", "module_id": "modules:other"}, []),
            ({"statuses": [RegistrySetupStatus.PAUSED]}, ["paused"]),
            ({"statuses": ["draft", "PAUSED"]}, ["paused", "draft"]),
            ({"statuses": ["Ready"], "organization_id": "local"}, ["plain", "owner", "module"]),
            ({"statuses": ["archived"]}, []),
            # An empty filter is no filter.
            (
                {"organization_id": "", "owner_id": None, "statuses": []},
                ["plain", "org", "owner", "module", "paused", "draft"],
            ),
        ],
    )
    async def test_a_filter_keeps_exactly_the_matching_setups_in_creation_order(
        self, populated: DefaultSetup, filters: dict[str, Any], names: list[str]
    ) -> None:
        page = await populated.list_setups(filters)

        assert ([s.name for s in page.setups], page.total_count) == (names, len(names))

    @pytest.mark.parametrize(
        ("limit", "offset", "names", "total"),
        [
            (2, 0, ["plain", "org"], 3),
            (2, 2, ["draft"], 3),
            (1, 1, ["org"], 3),
            (5, 3, [], 3),
        ],
    )
    async def test_a_page_is_a_window_of_the_filtered_setups_and_the_total_counts_them_all(
        self, populated: DefaultSetup, limit: int, offset: int, names: list[str], total: int
    ) -> None:
        """The filter leaves plain, org and draft: the window is cut from those, not from the store."""
        page = await populated.list_setups({
            "owner_id": "local",
            "module_id": "local",
            "statuses": ["ready", "draft"],
            "limit": limit,
            "offset": offset,
        })

        assert ([s.name for s in page.setups], page.total_count) == (names, total)

    @pytest.mark.parametrize(
        ("limit", "served"),
        [(None, 20), (0, 20), (1, 1), (100, 100), (101, 100), (5000, 100), ("7", 7)],
    )
    async def test_the_limit_is_clamped_to_one_hundred_and_defaults_to_twenty(
        self, store: DefaultSetup, limit: object, served: int
    ) -> None:
        for index in range(103):
            await store.create_setup({"name": f"s{index:03d}", "content": {}})

        page = await store.list_setups({"limit": limit, "offset": 2})

        assert [s.name for s in page.setups] == [f"s{index:03d}" for index in range(2, 2 + served)]
        assert page.total_count == 103

    @pytest.mark.parametrize(
        ("limit", "served"),
        [(None, 20), (0, 20), (1, 1), (100, 100), (101, 100), (5000, 100), ("7", 7)],
    )
    async def test_the_version_page_is_clamped_to_one_hundred_and_defaults_to_twenty(
        self, store: DefaultSetup, limit: object, served: int
    ) -> None:
        """AIP-158, as on the wire: 101 no longer returns every version."""
        created = await store.create_setup({"name": "n", "content": {}})
        for index in range(1, 103):
            await store.create_setup_version({"setup_id": created.id, "version": f"{index}", "content": {}})

        page = await store.list_setup_versions({"setup_id": created.id, "limit": limit, "offset": 1})

        assert [v.version for v in page.setup_versions] == [f"{index}" for index in range(101, 101 - served, -1)]
        assert page.total_count == 103

    @pytest.mark.parametrize("limit", [-1, -3, "-7"])
    @pytest.mark.parametrize("method", ["list_setups", "list_setup_versions"])
    async def test_a_negative_limit_is_refused(self, store: DefaultSetup, method: str, limit: object) -> None:
        """-1 used to serve every version but the oldest."""
        created = await store.create_setup({"name": "n", "content": {}})
        await store.create_setup_version({"setup_id": created.id, "version": "2", "content": {}})

        with pytest.raises(ValueError, match=r"^limit is -\d+; a page holds 1 to 100 items"):
            await operator.methodcaller(method, {"setup_id": created.id, "limit": limit})(store)

    @pytest.mark.parametrize(
        "statuses",
        [
            [RegistrySetupStatus.READY, RegistrySetupStatus.UNSPECIFIED],
            ["ready", "bogus"],
            ["unspecified"],
            ["ready "],
            # A proto number is not a name.
            [3],
            # A bare string is not a list of names.
            "ready",
        ],
    )
    async def test_an_undefined_status_is_refused_rather_than_widening_the_filter(
        self, populated: DefaultSetup, statuses: object
    ) -> None:
        with pytest.raises(ValueError, match="each must name a defined setup status") as refused:
            await populated.list_setups({"statuses": statuses})

        assert type(refused.value) is ValueError


@pytest.mark.validation
class TestRefusedWrites:
    """An invalid write is refused and the store holds exactly what it held before."""

    @pytest.mark.parametrize(
        ("method", "payload", "error", "message"),
        [
            ("create_setup", {"content": {"a": 1}}, ValueError, "name is required"),
            ("create_setup", {"name": "", "content": {"a": 1}}, ValueError, "name is required"),
            ("create_setup", {"name": "x", "content": '{"a": 1}'}, ValueError, "Validation failed for SetupData"),
            ("create_setup", {"name": 7, "content": {}}, ValueError, "Validation failed for SetupData"),
            (
                "create_setup",
                {
                    "name": "x",
                    "content": {"agents": [{"output_format_spec": "ok"}, {"output_format_spec": "x" * 4096}]},
                },
                ValueError,
                "content field 'agents.output_format_spec' is 4096 characters; it must stay under 4096",
            ),
            (
                "create_setup",
                {"name": "x", "content": {}, "documentation": "d" * 301},
                ValueError,
                "documentation is 301 characters; the protocol caps it at 300",
            ),
            (
                "update_setup",
                {"setup_id": "{setup}", "name": "", "content": {}},
                ValueError,
                "setup_id, name and content (object) are required",
            ),
            (
                "update_setup",
                {"setup_id": "{setup}", "name": "renamed"},
                ValueError,
                "setup_id, name and content (object) are required",
            ),
            (
                "update_setup",
                {"setup_id": "{setup}", "name": "renamed", "content": [1]},
                ValueError,
                "setup_id, name and content (object) are required",
            ),
            (
                "update_setup",
                {"setup_id": "{setup}", "name": "renamed", "content": {"output_format_spec": "x" * 4096}},
                ValueError,
                "it must stay under 4096",
            ),
            (
                "update_setup",
                {"setup_id": "{setup}", "name": "renamed", "content": {}, "documentation": "d" * 301},
                ValueError,
                "the protocol caps it at 300",
            ),
            (
                "update_setup",
                {"setup_id": "never-existed", "name": "renamed", "content": {}},
                SetupNotFoundError,
                "setup_id = never-existed: DOESN'T EXIST",
            ),
            (
                "change_visibility",
                {"setup_id": "{setup}", "visibility": "unspecified"},
                ValueError,
                "invalid visibility 'unspecified'; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "{setup}", "visibility": "org"},
                ValueError,
                "invalid visibility 'org'; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "{setup}"},
                ValueError,
                "invalid visibility 'None'; use 'public', 'private' or 'internal'",
            ),
            (
                "change_visibility",
                {"setup_id": "never-existed", "visibility": "public"},
                SetupNotFoundError,
                "setup_id = never-existed: DOESN'T EXIST",
            ),
            (
                "create_setup_version",
                {"setup_id": "{setup}", "content": {}},
                ValueError,
                "setup_id, version and content (object) are required",
            ),
            (
                "create_setup_version",
                {"setup_id": "{setup}", "version": "2", "content": "text"},
                ValueError,
                "setup_id, version and content (object) are required",
            ),
            (
                "create_setup_version",
                {"version": "2", "content": {}},
                ValueError,
                "setup_id, version and content (object) are required",
            ),
            (
                "create_setup_version",
                {"setup_id": "{setup}", "version": "2", "content": {"output_format_spec": "x" * 4096}},
                ValueError,
                "it must stay under 4096",
            ),
            (
                "create_setup_version",
                {"setup_id": "{setup}", "version": "2", "content": {}, "documentation": "d" * 301},
                ValueError,
                "the protocol caps it at 300",
            ),
            (
                "create_setup_version",
                {"setup_id": "never-existed", "version": "2", "content": {}},
                SetupNotFoundError,
                "setup_id = never-existed: DOESN'T EXIST",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "{version}"},
                ValueError,
                "at least one of version, content, documentation or structure is required",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "{version}", "version": "", "content": None},
                ValueError,
                "at least one of version, content, documentation or structure is required",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "{version}", "version": "9", "content": "text"},
                ValueError,
                "content must be an object",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "{version}", "version": "9", "content": {"output_format_spec": "x" * 4096}},
                ValueError,
                "it must stay under 4096",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "{version}", "version": "9", "documentation": "d" * 301},
                ValueError,
                "the protocol caps it at 300",
            ),
            (
                "update_setup_version",
                {"setup_version_id": "never-existed", "version": "9"},
                SetupNotFoundError,
                "setup_version_id = never-existed: DOESN'T EXIST",
            ),
            (
                "set_current_setup_version",
                {"setup_id": "{setup}", "setup_version_id": "never-existed"},
                SetupNotFoundError,
                "setup version 'never-existed' not found on setup",
            ),
            (
                "set_current_setup_version",
                {"setup_id": "never-existed", "setup_version_id": "{version}"},
                SetupNotFoundError,
                "setup_id = never-existed: DOESN'T EXIST",
            ),
        ],
    )
    async def test_a_refused_write_changes_nothing(
        self, store: DefaultSetup, method: str, payload: dict[str, Any], error: type[Exception], message: str
    ) -> None:
        await store.create_setup({"name": "bystander", "content": {"b": 1}})
        seeded = await store.create_setup({"name": "seeded", "content": {"a": 1}, "documentation": "kept"})
        staged = await store.create_setup_version({"setup_id": seeded.id, "version": "2", "content": {"a": 2}})
        held = Stored.snapshot(store)
        ids = {"{setup}": seeded.id, "{version}": staged.id}

        with pytest.raises(error) as refused:
            await operator.methodcaller(
                method,
                {key: ids.get(value, value) if isinstance(value, str) else value for key, value in payload.items()},
            )(store)

        assert type(refused.value) is error
        assert message in str(refused.value)
        assert Stored.snapshot(store) == held

    @pytest.mark.parametrize("method", ["create_setup", "update_setup", "create_setup_version", "update_setup_version"])
    async def test_the_largest_spec_and_documentation_are_stored_as_given(
        self, store: DefaultSetup, method: str
    ) -> None:
        """One character under each cap is not refused; a non-string spec is not this guard's concern."""
        seeded = await store.create_setup({"name": "seeded", "content": {"a": 1}})
        content = {"output_format_spec": "s" * 4095, "nested": [{"output_format_spec": ["x"] * 5000}]}

        await operator.methodcaller(
            method,
            {
                "setup_id": seeded.id,
                "setup_version_id": seeded.current_setup_version.id,
                "name": "n",
                "version": "2.0.0",
                "content": content,
                "documentation": "d" * 300,
                "set_as_current": True,
            },
        )(store)

        target = seeded.id if method != "create_setup" else list(store.setups)[-1]
        version = (await store.get_setup({"setup_id": target})).current_setup_version
        assert (version.content, version.documentation) == (content, "d" * 300)

    @pytest.mark.parametrize(
        ("scope", "expected"),
        [("public", Visibility.PUBLIC), ("Internal", Visibility.INTERNAL), ("PRIVATE", Visibility.PRIVATE)],
    )
    async def test_a_visibility_change_touches_that_setup_only(
        self, store: DefaultSetup, scope: str, expected: Visibility
    ) -> None:
        bystander = await store.create_setup({"name": "bystander", "content": {}})
        target = await store.create_setup({"name": "target", "content": {"a": 1}})
        await store.change_visibility({"setup_id": target.id, "visibility": "public"})
        await store.change_visibility({"setup_id": bystander.id, "visibility": "internal"})

        await store.change_visibility({"setup_id": target.id, "visibility": scope})

        read = await store.get_setup({"setup_id": target.id})
        assert (read.visibility, read.name, read.current_setup_version.content) == (expected, "target", {"a": 1})
        assert (await store.get_setup({"setup_id": bystander.id})).visibility is Visibility.INTERNAL


@pytest.mark.regression
class TestAFailedWriteLeavesNoTrace:
    """A write that raises part-way must not have applied its first half."""

    @pytest.mark.parametrize(
        "broken",
        [
            pytest.param({"content": {1: "an int key is not JSON"}}, id="content-refused-by-the-model"),
            pytest.param({"content": {"a": 2}, "structure": {"a": 5}}, id="description-not-text"),
            pytest.param({"content": {"a": 2}, "structure": ["a"]}, id="map-not-an-object"),
        ],
    )
    async def test_an_update_whose_version_is_refused_does_not_rename_the_setup(
        self, store: DefaultSetup, broken: dict[str, Any]
    ) -> None:
        seeded = await store.create_setup({"name": "seeded", "content": {"a": 1}})
        held = Stored.snapshot(store)

        with contextlib.suppress(ValueError, TypeError, AttributeError):
            await store.update_setup({"setup_id": seeded.id, "name": "renamed", **broken})

        assert Stored.snapshot(store) == held

    async def test_an_edit_whose_map_is_refused_applies_none_of_its_fields(self, store: DefaultSetup) -> None:
        seeded = await store.create_setup({"name": "seeded", "content": {"a": 1}, "documentation": "kept"})
        held = Stored.snapshot(store)

        with pytest.raises((TypeError, ValueError)):
            await store.update_setup_version({
                "setup_version_id": seeded.current_setup_version.id,
                "version": "9",
                "content": {"a": 9},
                "documentation": "overwritten",
                "structure": {"a": 5},
            })

        assert Stored.snapshot(store) == held

    async def test_a_creation_whose_version_is_refused_stores_no_setup(self, store: DefaultSetup) -> None:
        """Creation builds the whole record before storing it: the same broken inputs leave nothing."""
        await store.create_setup({"name": "seeded", "content": {"a": 1}})
        held = Stored.snapshot(store)

        for broken in ({"content": {1: "x"}}, {"content": {"a": 2}, "structure": {"a": 5}}):
            with contextlib.suppress(ValueError, TypeError, AttributeError):
                await store.create_setup({"name": "refused", **broken})

        assert Stored.snapshot(store) == held


@pytest.mark.unit
class TestDrafts:
    """A draft is the one unversioned working copy of a setup, edited in place and published as one version."""

    @staticmethod
    async def _open(store: DefaultSetup, setup_id: str, mission: str = "m1", **fields: Any) -> Any:
        return await store.write_revision({
            "setup_id": setup_id,
            "name": "n",
            "content": {"v": 0},
            "draft": True,
            "mission_id": mission,
            **fields,
        })

    async def test_draft_written_n_times_leaves_one_published_version(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        before = (await store.list_setup_versions({"setup_id": created.id})).total_count

        opened = await self._open(store, created.id, content={"v": 1})
        assert (opened.draft, opened.version) == (True, "")
        for n in (2, 3, 4):
            again = await self._open(store, created.id, setup_version_id=opened.setup_version_id, content={"v": n})
            assert again.setup_version_id == opened.setup_version_id
        published = await store.write_revision({
            "setup_id": created.id,
            "name": "n",
            "content": {"v": 5},
            "draft": False,
            "set_as_current": True,
            "setup_version_id": opened.setup_version_id,
            "mission_id": "m1",
        })

        page = await store.list_setup_versions({"setup_id": created.id})
        assert page.total_count == before + 1
        assert (published.draft, published.version) == (False, f"1.0.{before}")
        read = await store.get_setup({"setup_id": created.id})
        assert read.current_setup_version.content == {"v": 5}
        assert read.draft_setup_version_id is None

    async def test_draft_does_not_change_current_before_publish(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id, content={"v": 1})

        read = await store.get_setup({"setup_id": created.id})

        assert read.current_setup_version.id == created.current_setup_version.id
        assert read.current_setup_version.content == {"v": 0}
        assert (read.draft_setup_version_id, read.draft_mission_id) == (opened.setup_version_id, "m1")
        assert read.draft_expires_at is not None
        draft = await store.get_setup_version({"setup_version_id": opened.setup_version_id})
        assert (draft.draft, draft.version, draft.content) == (True, "", {"v": 1})

    async def test_draft_resumed_by_same_mission(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})

        first = await self._open(store, created.id)
        second = await self._open(store, created.id, content={"v": 2})

        assert second.setup_version_id == first.setup_version_id

    async def test_draft_of_other_mission_refuses_writes(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id, mission="m1")

        with pytest.raises(SetupServiceError, match=f"already being edited.*{opened.setup_version_id}"):
            await self._open(store, created.id, mission="m2")
        with pytest.raises(SetupServiceError, match=f"already being edited.*{opened.setup_version_id}"):
            await store.write_revision({
                "setup_id": created.id,
                "name": "n",
                "content": {"v": 9},
                "draft": False,
                "set_as_current": True,
                "mission_id": "m2",
            })

    async def test_expired_draft_is_replaced(self, store: DefaultSetup, monkeypatch: pytest.MonkeyPatch) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id)
        now = time.time()
        monkeypatch.setattr("digitalkin.services.setup.default_setup.time.time", lambda: now + 3601)

        read = await store.get_setup({"setup_id": created.id})
        assert (read.draft_setup_version_id, read.draft_mission_id) == (opened.setup_version_id, "m1")
        assert read.draft_expires_at is not None
        assert read.draft_expires_at.timestamp() < now + 3601
        replaced = await self._open(store, created.id, mission="m2")

        assert replaced.setup_version_id != opened.setup_version_id
        with pytest.raises(SetupNotFoundError):
            await store.get_setup_version({"setup_version_id": opened.setup_version_id})

    async def test_holder_keeps_writing_expired_draft(
        self, store: DefaultSetup, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id)
        now = time.time()
        monkeypatch.setattr("digitalkin.services.setup.default_setup.time.time", lambda: now + 3601)

        resumed = await self._open(store, created.id, content={"v": 1})
        in_place = await self._open(store, created.id, content={"v": 2}, setup_version_id=opened.setup_version_id)
        published = await store.write_revision({
            "setup_id": created.id,
            "name": "n",
            "content": {"v": 3},
            "setup_version_id": opened.setup_version_id,
            "mission_id": "m1",
        })

        assert resumed.setup_version_id == in_place.setup_version_id == opened.setup_version_id
        read = await store.get_setup({"setup_id": created.id})
        assert (published.draft, read.draft_setup_version_id) == (False, None)
        assert read.current_setup_version.content == {"v": 3}

    async def test_stale_draft_id_not_found(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})

        with pytest.raises(SetupNotFoundError):
            await self._open(store, created.id, setup_version_id="gone")
        opened = await self._open(store, created.id)
        with pytest.raises(SetupNotFoundError):
            await store.write_revision({
                "setup_id": created.id,
                "name": "n",
                "content": {"v": 1},
                "draft": False,
                "set_as_current": True,
                "setup_version_id": "not-" + opened.setup_version_id,
                "mission_id": "m1",
            })

    async def test_delete_setup_version_discards_draft_only(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id)

        assert await store.delete_setup_version({"setup_version_id": created.current_setup_version.id}) is False
        assert await store.delete_setup_version({"setup_version_id": opened.setup_version_id}) is True

        assert (await store.get_setup({"setup_id": created.id})).draft_setup_version_id is None
        assert await store.delete_setup_version({"setup_version_id": opened.setup_version_id}) is False
        reopened = await self._open(store, created.id, mission="m2")
        assert reopened.setup_version_id != opened.setup_version_id

    async def test_a_refused_version_deletion_raises_its_text_only_on_request(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        published = {"setup_version_id": created.current_setup_version.id}

        with pytest.raises(SetupServiceError, match="is published; deletion refused"):
            await store.delete_setup_version({**published, "raise_refusal": True})
        with pytest.raises(SetupNotFoundError, match="DOESN'T EXIST"):
            await store.delete_setup_version({"setup_version_id": "gone", "raise_refusal": True})
        assert await store.delete_setup_version(published) is False

    async def test_a_draft_write_keeps_the_name_and_a_publish_renames(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id, name="draft name")

        assert (await store.get_setup({"setup_id": created.id})).name == "n"
        await store.write_revision({
            "setup_id": created.id,
            "name": "published name",
            "content": {"v": 1},
            "setup_version_id": opened.setup_version_id,
            "mission_id": "m1",
        })
        assert (await store.get_setup({"setup_id": created.id})).name == "published name"

    async def test_set_current_refuses_draft(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id)

        with pytest.raises(SetupServiceError, match="draft"):
            await store.set_current_setup_version({
                "setup_id": created.id,
                "setup_version_id": opened.setup_version_id,
            })

        listed = await store.list_setup_versions({"setup_id": created.id})
        assert [v.draft for v in listed.setup_versions] == [False]

    async def test_a_live_draft_refuses_update_and_version_cut(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id)

        with pytest.raises(SetupServiceError, match=f"already being edited.*{opened.setup_version_id}"):
            await store.update_setup({"setup_id": created.id, "name": "n", "content": {"v": 1}})
        with pytest.raises(SetupServiceError, match="already being edited"):
            await store.create_setup_version({"setup_id": created.id, "version": "2.0.0", "content": {"v": 1}})

        assert (await store.list_setup_versions({"setup_id": created.id})).total_count == 1

    async def test_an_expired_draft_is_dropped_by_update_and_version_cut(
        self, store: DefaultSetup, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        await self._open(store, created.id)
        now = time.time()
        monkeypatch.setattr("digitalkin.services.setup.default_setup.time.time", lambda: now + 3601)

        await store.update_setup({"setup_id": created.id, "name": "n", "content": {"v": 1}})

        assert store.drafts == {}
        await self._open(store, created.id, mission="m2")
        monkeypatch.setattr("digitalkin.services.setup.default_setup.time.time", lambda: now + 7300)
        await store.create_setup_version({"setup_id": created.id, "version": "2.0.0", "content": {"v": 2}})
        assert store.drafts == {}

    @pytest.mark.parametrize("fields", [{}, {"draft": False, "setup_version_id": "x"}])
    async def test_a_draft_write_without_a_mission_is_refused(
        self, store: DefaultSetup, fields: dict[str, Any]
    ) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        payload = {"setup_id": created.id, "name": "n", "content": {"v": 1}, "draft": True, **fields}

        with pytest.raises(ValueError, match="mission_id"):
            await store.write_revision(payload)

        assert store.drafts == {}

    async def test_publish_without_set_as_current_keeps_the_serving_version(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id)

        published = await store.write_revision({
            "setup_id": created.id,
            "name": "n",
            "content": {"v": 1},
            "set_as_current": False,
            "setup_version_id": opened.setup_version_id,
            "mission_id": "m1",
        })

        page = await store.list_setup_versions({"setup_id": created.id})
        assert page.current_setup_version_id == created.current_setup_version.id
        assert published.setup_version_id in [v.id for v in page.setup_versions]
        assert page.total_count == 2

    async def test_a_draft_cannot_be_edited_as_a_version(self, store: DefaultSetup) -> None:
        created = await store.create_setup({"name": "n", "content": {"v": 0}})
        opened = await self._open(store, created.id)

        with pytest.raises(SetupServiceError, match="draft"):
            await store.update_setup_version({"setup_version_id": opened.setup_version_id, "content": {"v": 9}})

        draft = await store.get_setup_version({"setup_version_id": opened.setup_version_id})
        assert draft.content == {"v": 0}
