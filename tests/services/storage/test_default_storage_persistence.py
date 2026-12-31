"""DefaultStorage on disk: what a second instance, another mission or another writer finds.

The contract shared with the service runs in ``test_storage_parity.py``. This file covers what
only the local strategy has: its JSON file. Records are judged through a fresh instance that
reloads the file, never through the instance that wrote them.
"""

import contextlib
import datetime as dt
import json
import logging
import re
from pathlib import Path

import pytest
from pydantic import BaseModel, Field
from tests.services.storage.storage_backend import SdkLogTap

from digitalkin.models.services.filesystem import FileType
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import DataType, Visibility
from digitalkin.services.storage.default_storage import DefaultStorage

pytestmark = [pytest.mark.comp_services]


class Note(BaseModel):
    title: str
    rank: int = 0


class StrictNote(BaseModel):
    title: str
    reviewer: str


class Visit(BaseModel):
    page: str
    seen_at: dt.datetime


class Upload(BaseModel):
    name: str
    file_type: FileType


class Aliased(BaseModel):
    mission: str = Field(alias="mission-id")


class Disk:
    """Opens local storages over the current directory."""

    @staticmethod
    def names(workdir: Path) -> list[str]:
        """Return the names of the files in ``workdir``, sorted."""
        return sorted(path.name for path in workdir.iterdir())

    @staticmethod
    async def reloaded() -> list[tuple[str, str, str]]:
        """Return (collection, record id, title or page) of every mission record a fresh instance loads."""
        fresh = Disk.open()
        notes = [("notes", r.record_id, r.data.title) for r in await fresh.list("notes")]
        return notes + [("visits", r.record_id, r.data.page) for r in await fresh.list("visits")]

    @staticmethod
    def open(mission_id: str = "missions:m1", schemas: dict[str, type[BaseModel]] | None = None) -> DefaultStorage:
        return DefaultStorage(
            mission_id,
            "setups:s1",
            "setup_versions:sv1",
            {"notes": Note, "visits": Visit, "uploads": Upload} if schemas is None else schemas,
        )


@pytest.fixture
def workdir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.mark.lifecycle
class TestReload:
    """A new instance over the same directory continues where the previous one stopped."""

    async def test_every_field_of_every_record_survives_a_reload(self, workdir: Path) -> None:
        first = Disk.open()
        await first.store(
            "notes", "r1", {"title": "a", "rank": 1}, data_type=DataType.VIEW, visibility=Visibility.PUBLIC
        )
        await first.store("notes", "r1", {"title": "setup"}, context=Context.SETUP, visibility=Visibility.INTERNAL)
        await first.store(
            "visits", "v1", {"page": "/home", "seen_at": dt.datetime(2026, 1, 1, 12, 30, tzinfo=dt.timezone.utc)}
        )
        await first.store("notes", "r2", {"title": "b"}, data_type=DataType.LOGS)
        await first.update("notes", "r1", {"title": "a2", "rank": 5}, visibility=Visibility.PRIVATE)
        written = {
            (kind, collection, record_id): (await first.read(collection, record_id, context=kind)).model_dump(
                exclude={"storage_id"}
            )
            for kind, collection, record_id in (
                (Context.MISSIONS, "notes", "r1"),
                (Context.SETUP, "notes", "r1"),
                (Context.MISSIONS, "visits", "v1"),
                (Context.MISSIONS, "notes", "r2"),
            )
        }

        second = Disk.open()

        for (kind, collection, record_id), expected in written.items():
            reloaded = await second.read(collection, record_id, context=kind)
            assert reloaded.model_dump(exclude={"storage_id"}) == expected
        assert (await second.read("notes", "r1")).data == Note(title="a2", rank=5)
        assert (await second.read("visits", "v1")).data.seen_at == dt.datetime(
            2026, 1, 1, 12, 30, tzinfo=dt.timezone.utc
        )
        assert [(r.record_id, r.data_type) for r in await second.list("notes")] == [
            ("r1", DataType.VIEW),
            ("r2", DataType.LOGS),
        ]
        assert [r.data.title for r in await second.list("notes", context=Context.SETUP)] == ["setup"]

    async def test_a_storage_id_survives_a_reload(self, workdir: Path) -> None:
        stored_id = (await Disk.open().store("notes", "r1", {"title": "a"})).storage_id

        second = Disk.open()

        assert (await second.read("notes", "r1")).storage_id == stored_id
        assert (await second.read("notes", "r1", storage_id=stored_id)).data == Note(title="a")

    async def test_every_change_is_on_disk_when_its_call_returns(self, workdir: Path) -> None:
        # A later save must not be what persists an earlier change: the file is read after each call.
        storage = Disk.open()
        seen: list[list[tuple[str, str, str]]] = []

        await storage.store("notes", "r1", {"title": "a"})
        await storage.store("notes", "r2", {"title": "b"})
        await storage.store("visits", "v1", {"page": "/", "seen_at": dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)})
        seen.append(await Disk.reloaded())
        await storage.update("notes", "r1", {"title": "a2", "rank": 3})
        seen.append(await Disk.reloaded())
        await storage.upsert("notes", "r3", {"title": "c"})
        seen.append(await Disk.reloaded())
        await storage.remove("notes", "r2")
        seen.append(await Disk.reloaded())
        await storage.remove_collection("visits")
        seen.append(await Disk.reloaded())

        assert seen == [
            [("notes", "r1", "a"), ("notes", "r2", "b"), ("visits", "v1", "/")],
            [("notes", "r1", "a2"), ("notes", "r2", "b"), ("visits", "v1", "/")],
            [("notes", "r1", "a2"), ("notes", "r2", "b"), ("notes", "r3", "c"), ("visits", "v1", "/")],
            [("notes", "r1", "a2"), ("notes", "r3", "c"), ("visits", "v1", "/")],
            [("notes", "r1", "a2"), ("notes", "r3", "c")],
        ]
        assert (await Disk.open().read("notes", "r1")).data == Note(title="a2", rank=3)

    async def test_each_mission_keeps_its_own_file(self, workdir: Path) -> None:
        mine = Disk.open("missions:m1")
        theirs = Disk.open("missions:m2")
        await mine.store("notes", "r1", {"title": "m1"})
        await theirs.store("notes", "r1", {"title": "m2"})
        await mine.store("notes", "r2", {"title": "m1 again"})

        assert Disk.names(workdir) == [
            "missions:m1_local_storage.json",
            "missions:m2_local_storage.json",
        ]
        assert [r.data.title for r in await Disk.open("missions:m1").list("notes")] == ["m1", "m1 again"]
        assert [r.data.title for r in await Disk.open("missions:m2").list("notes")] == ["m2"]

    async def test_a_setup_scoped_record_is_shared_by_the_missions_of_that_setup_version(self, workdir: Path) -> None:
        await Disk.open("missions:m1").store("notes", "shared", {"title": "for every mission"}, context=Context.SETUP)

        other_mission = Disk.open("missions:m2")

        assert (await other_mission.read("notes", "shared", context=Context.SETUP)).data == Note(
            title="for every mission"
        )

    async def test_two_missions_of_one_setup_version_keep_each_other_s_setup_records(self, workdir: Path) -> None:
        """Each instance rewrites the setup-version file whole: it reads it again before each write."""
        mine, theirs = Disk.open("missions:m1"), Disk.open("missions:m2")

        await mine.store("notes", "a", {"title": "from m1"}, context=Context.SETUP)
        await theirs.store("notes", "b", {"title": "from m2"}, context=Context.SETUP)
        await mine.update("notes", "a", {"title": "from m1 again"}, context=Context.SETUP)
        await theirs.remove("notes", "missing", context=Context.SETUP)

        fresh = Disk.open("missions:m3")
        assert [(r.record_id, r.data.title) for r in await fresh.list("notes", context=Context.SETUP)] == [
            ("a", "from m1 again"),
            ("b", "from m2"),
        ]
        assert (await mine.read("notes", "b", context=Context.SETUP)).data == Note(title="from m2")

    async def test_a_custom_file_name_is_prefixed_with_the_mission(self, workdir: Path) -> None:
        named = DefaultStorage("missions:m1", "setups:s1", "setup_versions:sv1", {"notes": Note}, "scratch")
        await named.store("notes", "r1", {"title": "a"})

        assert Disk.names(workdir) == ["missions:m1_scratch.json"]
        assert await Disk.open().list("notes") == []


@pytest.mark.regression
class TestPayloadsOnDisk:
    """Payload types the service accepts must reach the local file too."""

    async def test_a_datetime_payload_is_written_and_reloaded_as_the_same_instant(self, workdir: Path) -> None:
        seen_at = dt.datetime(2026, 3, 29, 2, 30, 15, 250000, tzinfo=dt.timezone(dt.timedelta(hours=-5)))
        await Disk.open().store("visits", "v1", {"page": "/a", "seen_at": seen_at})

        reloaded = await Disk.open().read("visits", "v1")

        assert reloaded.data == Visit(page="/a", seen_at=seen_at)
        assert reloaded.data.seen_at.utcoffset() == dt.timedelta(hours=-5)

    async def test_a_payload_holding_an_enum_is_written_and_does_not_block_later_saves(self, workdir: Path) -> None:
        first = Disk.open()
        await first.store("uploads", "u1", {"name": "a.png", "file_type": FileType.IMAGE})
        await first.store("notes", "r1", {"title": "stored after the enum"})

        second = Disk.open()

        assert Disk.names(workdir) == ["missions:m1_local_storage.json"]
        assert (await second.read("uploads", "u1")).data == Upload(name="a.png", file_type=FileType.IMAGE)
        assert (await second.read("notes", "r1")).data == Note(title="stored after the enum")

    async def test_a_model_with_an_aliased_field_reloads_with_the_rest_of_the_file(self, workdir: Path) -> None:
        schemas = {"notes": Note, "aliased": Aliased}
        first = Disk.open(schemas=schemas)
        await first.store("notes", "r1", {"title": "written before"})
        await first.store("aliased", "a1", {"mission-id": "m-7"})

        second = Disk.open(schemas=schemas)

        assert (await second.read("aliased", "a1")).data == Aliased(**{"mission-id": "m-7"})
        assert (await second.read("notes", "r1")).data == Note(title="written before")

    async def test_no_temporary_file_outlives_a_save(self, workdir: Path) -> None:
        storage = Disk.open()
        for index in range(12):
            await storage.upsert("notes", f"r{index % 4}", {"title": f"t{index}", "rank": index})
        await storage.remove("notes", "r0")
        await storage.remove_collection("notes")

        assert Disk.names(workdir) == ["missions:m1_local_storage.json"]
        assert json.loads((workdir / "missions:m1_local_storage.json").read_text(encoding="utf-8")) == []


@pytest.mark.wire
class TestFilesFromElsewhere:
    """Files this instance did not write: an older layout, another schema, a damaged file."""

    @staticmethod
    def write(workdir: Path, content: dict) -> None:
        (workdir / "missions:m1_local_storage.json").write_text(json.dumps(content), encoding="utf-8")

    async def test_a_record_without_scope_or_dates_loads_with_unset_defaults(self, workdir: Path) -> None:
        self.write(
            workdir,
            {
                "missions:m1|notes:new": {
                    "context": "missions:m1",
                    "collection": "notes",
                    "record_id": "new",
                    "data_type": "OTHER",
                    "visibility": "INTERNAL",
                    "data": {"title": "current layout", "rank": 2},
                    "creation_date": "2026-01-01T10:00:00+00:00",
                    "update_date": "2026-01-02T10:00:00+00:00",
                },
                "missions:m1|notes:old": {
                    "context": "missions:m1",
                    "collection": "notes",
                    "record_id": "old",
                    "data_type": "LOGS",
                    "data": {"title": "older layout"},
                },
            },
        )

        loaded = await Disk.open().list("notes")

        assert [record.model_dump(exclude={"data", "storage_id"}) for record in loaded] == [
            {
                "context": "missions:m1",
                "collection": "notes",
                "record_id": "new",
                "data_type": DataType.OTHER,
                "visibility": Visibility.INTERNAL,
                "creation_date": dt.datetime(2026, 1, 1, 10, tzinfo=dt.timezone.utc),
                "update_date": dt.datetime(2026, 1, 2, 10, tzinfo=dt.timezone.utc),
            },
            {
                "context": "missions:m1",
                "collection": "notes",
                "record_id": "old",
                "data_type": DataType.LOGS,
                "visibility": Visibility.UNSPECIFIED,
                "creation_date": None,
                "update_date": None,
            },
        ]
        assert [record.data for record in loaded] == [Note(title="current layout", rank=2), Note(title="older layout")]

    async def test_entries_of_an_unregistered_collection_are_named_and_survive_a_save(self, workdir: Path) -> None:
        """Two modules of a mission share the file: one's collections must not vanish at the other's first write."""
        first = Disk.open()
        await first.store("visits", "v1", {"page": "/", "seen_at": dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)})
        await first.store("notes", "r1", {"title": "kept"})
        entry = json.loads((workdir / "missions:m1_local_storage.json").read_text(encoding="utf-8"))[0]

        with SdkLogTap() as log:
            second = Disk.open(schemas={"notes": Note})
        await second.store("notes", "r2", {"title": "written by the other module"})
        await second.remove_collection("notes")

        # Named by collection and id with its size: the entry's data never reaches the log.
        assert log.messages(logging.WARNING) == [
            (
                f"Record visits:v1 ({len(json.dumps(entry))} characters) of missions:m1_local_storage.json not loaded, "
                "kept in the file as it is: KeyError"
            )
        ]
        third = Disk.open()
        assert [(r.record_id, r.data.page) for r in await third.list("visits")] == [("v1", "/")]
        assert (await third.read("visits", "v1")).storage_id == entry["storage_id"]
        assert await third.list("notes") == []

    @pytest.mark.parametrize(
        ("damaged", "found"),
        [
            ('{"missions:m1|notes:r1": {"context": ', "JSONDecodeError"),
            ("", "JSONDecodeError"),
            ("5", "int found"),
            ('"a list of records"', "str found"),
            ("null", "NoneType found"),
            ("\udcff", "UnicodeDecodeError"),
        ],
        ids=["truncated", "empty", "a-number", "a-string", "null", "not-utf-8"],
    )
    async def test_a_damaged_file_is_moved_aside_whole_and_the_storage_starts_empty(
        self, workdir: Path, damaged: str, found: str
    ) -> None:
        content = damaged.encode("utf-8", "surrogateescape")
        (workdir / "missions:m1_local_storage.json").write_bytes(content)

        with SdkLogTap() as log:
            storage = Disk.open()

        assert await storage.list("notes") == []
        (backup,) = [name for name in Disk.names(workdir) if name.endswith(".bak")]
        assert re.fullmatch(r"missions:m1_local_storage\.json\.\d{8}T\d{12}Z\.bak", backup)
        assert (workdir / backup).read_bytes() == content
        assert log.messages(logging.ERROR) == [
            f"Storage file missions:m1_local_storage.json holds no readable list of records ({found}), "
            f"moved to {backup}"
        ]
        assert (await storage.store("notes", "r1", {"title": "fresh"})).data == Note(title="fresh")
        assert [r.data.title for r in await Disk.open().list("notes")] == ["fresh"]
        assert (workdir / backup).read_bytes() == content

    async def test_a_second_damaged_file_does_not_overwrite_the_first_backup(self, workdir: Path) -> None:
        for content in ("{first", "{second"):
            (workdir / "missions:m1_local_storage.json").write_text(content, encoding="utf-8")
            Disk.open()

        backups = [name for name in Disk.names(workdir) if name.endswith(".bak")]
        assert sorted((workdir / name).read_text(encoding="utf-8") for name in backups) == ["{first", "{second"]

    async def test_one_record_the_schema_now_rejects_does_not_empty_the_other_collections(self, workdir: Path) -> None:
        first = Disk.open()
        await first.store("visits", "v1", {"page": "/", "seen_at": dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)})
        await first.store("notes", "r1", {"title": "written before the schema change"})
        await first.store("visits", "v2", {"page": "/b", "seen_at": dt.datetime(2026, 1, 2, tzinfo=dt.timezone.utc)})

        second = Disk.open(schemas={"notes": StrictNote, "visits": Visit})
        await second.store("visits", "v3", {"page": "/c", "seen_at": dt.datetime(2026, 1, 3, tzinfo=dt.timezone.utc)})

        assert [record.record_id for record in await second.list("visits")] == ["v1", "v2", "v3"]
        assert await second.read("notes", "r1") is None
        # The note the new schema refuses is still on disk, for the schema that reads it.
        assert (await Disk.open().read("notes", "r1")).data == Note(title="written before the schema change")

    async def test_a_record_written_since_under_the_key_of_a_kept_entry_wins_at_the_next_load(
        self, workdir: Path
    ) -> None:
        await Disk.open().store("notes", "r1", {"title": "old shape"})
        strict = Disk.open(schemas={"notes": StrictNote})

        await strict.store("notes", "r1", {"title": "new shape", "reviewer": "ada"})

        assert (await Disk.open(schemas={"notes": StrictNote}).read("notes", "r1")).data == StrictNote(
            title="new shape", reviewer="ada"
        )
        assert (await Disk.open().read("notes", "r1")).data == Note(title="new shape")

    async def test_an_entry_of_the_setup_version_file_is_written_back_to_that_file(self, workdir: Path) -> None:
        seen_at = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        await Disk.open().store("visits", "v1", {"page": "/", "seen_at": seen_at}, context=Context.SETUP)
        notes_only = Disk.open("missions:m2", schemas={"notes": Note})

        await notes_only.store("notes", "s1", {"title": "setup note"}, context=Context.SETUP)
        await notes_only.store("notes", "m1", {"title": "mission note"})

        reader = Disk.open("missions:m3")
        assert [r.data.page for r in await reader.list("visits", context=Context.SETUP)] == ["/"]
        assert [r.data.title for r in await reader.list("notes", context=Context.SETUP)] == ["setup note"]
        mission_file = json.loads((workdir / "missions:m2_local_storage.json").read_text(encoding="utf-8"))
        assert [entry["record_id"] for entry in mission_file] == ["m1"]


@pytest.mark.contract
class TestCrossOwnerScopes:
    """USERS is a read-only listing scope that holds nothing locally; ORGANIZATIONS is no storage scope."""

    async def test_a_cross_owner_listing_is_empty_whatever_the_mission_holds(self, workdir: Path) -> None:
        storage = Disk.open()
        await storage.store("notes", "r1", {"title": "public"}, visibility=Visibility.PUBLIC)
        await storage.store("notes", "r2", {"title": "setup"}, context=Context.SETUP, visibility=Visibility.PUBLIC)

        assert await storage.list("notes", context=Context.USERS) == []
        assert await storage.read("notes", "r1", context=Context.USERS) is None

    async def test_a_write_under_a_read_only_scope_leaves_nothing_to_list(self, workdir: Path) -> None:
        storage = Disk.open()

        # Whether the write raises or is ignored is not specified; that it stores nothing is.
        with contextlib.suppress(Exception):
            await storage.store("notes", "r1", {"title": "written across owners"}, context=Context.USERS)
        with contextlib.suppress(Exception):
            await storage.upsert("notes", "r2", {"title": "upserted across owners"}, context=Context.USERS)

        assert await storage.list("notes", context=Context.USERS) == []
        assert await Disk.open().list("notes", context=Context.USERS) == []

    @pytest.mark.parametrize("kind", [Context.ORGANIZATIONS, Context.UNSPECIFIED])
    async def test_a_scope_the_service_refuses_raises_and_writes_no_file(self, workdir: Path, kind: Context) -> None:
        storage = Disk.open()

        for call in (
            storage.store("notes", "r1", {"title": "a"}, context=kind),
            storage.upsert("notes", "r1", {"title": "a"}, context=kind),
            storage.list("notes", context=kind),
            storage.remove_collection("notes", context=kind),
        ):
            with pytest.raises(ValueError, match=rf"^Storage has no {kind.name} context"):
                await call

        assert Disk.names(workdir) == []
