"""One storage contract, two backends.

Each test states something ``storage_strategy.py`` or the storage docs promise and runs it on
``DefaultStorage`` and on ``GrpcStorage`` (real client against ``StorageBackend``, a validating
``grpc.aio`` service). A statement one backend breaks is a strict xfail on that backend only.
"""

import asyncio
import contextlib
import datetime as dt
import logging
import re
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import pytest
from pydantic import BaseModel, Field
from tests.services.storage.storage_backend import SdkLogTap, StorageBackend

from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.models.services.filesystem import FileType
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import DataType, Visibility
from digitalkin.services.storage.default_storage import DefaultStorage
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.grpc_storage import GrpcStorage
from digitalkin.services.storage.storage_strategy import StorageStrategy

pytestmark = [pytest.mark.comp_services, pytest.mark.parity, pytest.mark.timeout(30)]


class Note(BaseModel):
    title: str
    rank: int = 0


class Free(BaseModel, extra="allow"):
    pass


class Report(BaseModel):
    name: str
    file_type: FileType
    seen_at: dt.datetime
    lines: list[int] = Field(default_factory=list)


class Aliased(BaseModel):
    mission: str = Field(alias="mission-id")
    rank: int = 0


@pytest.fixture
def request_ids() -> Iterator[None]:
    token = RequestContext.bind(task_id="tasks:t1", setup_id="setups:s1", mission_id="missions:m1")
    yield
    RequestContext.reset(token)


@pytest.fixture(params=["default", "grpc"])
async def strategy(
    request: pytest.FixtureRequest, request_ids: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[StorageStrategy]:
    schemas = {
        "notes": Note,
        "notes2": Note,
        "notes:archive": Note,
        "free": Free,
        "reports": Report,
        "aliased": Aliased,
    }
    if request.param == "default":
        monkeypatch.chdir(tmp_path)
        yield DefaultStorage("missions:m1", "setups:s1", "setup_versions:s1", schemas)
        return
    async with StorageBackend() as backend:
        client = GrpcStorage("missions:m1", "setups:s1", "setup_versions:s1", schemas, backend.client_config())
        yield client
        await client.close()


@pytest.mark.contract
class TestStoredRecord:
    """What ``store``, ``read``, ``update`` and ``remove`` promise about one record."""

    async def test_a_stored_record_gets_an_id_and_dates_and_reads_back_identical(
        self, strategy: StorageStrategy
    ) -> None:
        await strategy.store("notes", "decoy", {"title": "decoy"})

        stored = await strategy.store(
            "notes", "r1", {"title": "a", "rank": 3}, data_type=DataType.VIEW, visibility=Visibility.PUBLIC
        )
        read = await strategy.read("notes", "r1")

        assert re.fullmatch(r"storage:[0-9a-f-]{32,36}", stored.storage_id)
        assert stored.creation_date is not None
        assert stored.creation_date == stored.update_date
        assert stored.model_dump(exclude={"data", "creation_date", "update_date", "storage_id"}) == {
            "context": "missions:m1",
            "collection": "notes",
            "record_id": "r1",
            "data_type": DataType.VIEW,
            "visibility": Visibility.PUBLIC,
        }
        assert read.model_dump(exclude={"data"}) == stored.model_dump(exclude={"data"})
        assert read.data == stored.data == Note(title="a", rank=3)

    async def test_a_record_stored_without_a_scope_carries_a_concrete_one(self, strategy: StorageStrategy) -> None:
        stored = await strategy.store("notes", "r1", {"title": "a"})

        concrete = [Visibility.PUBLIC, Visibility.PRIVATE, Visibility.INTERNAL]
        assert stored.visibility in concrete
        assert (await strategy.read("notes", "r1")).visibility is stored.visibility
        # Every stored record carries a concrete scope, so the three scopes together select it.
        assert [record.record_id for record in await strategy.list("notes", visibilities=concrete)] == ["r1"]

    async def test_record_dates_are_utc_aware(self, strategy: StorageStrategy) -> None:
        before = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=5)

        stored = await strategy.store("notes", "r1", {"title": "a"})
        updated = await strategy.update("notes", "r1", {"title": "b"})
        read = await strategy.read("notes", "r1")
        (listed,) = await strategy.list("notes")

        for record in (stored, updated, read, listed):
            assert record.creation_date.utcoffset() == dt.timedelta(0)
            assert record.update_date.utcoffset() == dt.timedelta(0)
        # Aware datetimes compare with an aware "now"; a naive one would raise TypeError here.
        assert before < stored.creation_date <= updated.update_date == read.update_date == listed.update_date

    async def test_a_store_of_an_existing_key_replaces_the_record_and_keeps_its_identity(
        self, strategy: StorageStrategy
    ) -> None:
        """Horizon's CreateRecord is an upsert (``storage.repository.ts:119-123``), resetting the scope."""
        first = await strategy.store(
            "notes", "r1", {"title": "first", "rank": 1}, data_type=DataType.VIEW, visibility=Visibility.PUBLIC
        )
        await asyncio.sleep(0.002)

        second = await strategy.store("notes", "r1", {"title": "second"}, data_type=DataType.LOGS)

        assert (second.storage_id, second.creation_date) == (first.storage_id, first.creation_date)
        assert second.update_date > first.update_date
        assert (second.data, second.data_type, second.visibility) == (
            Note(title="second"),
            DataType.LOGS,
            Visibility.PRIVATE,
        )
        read = await strategy.read("notes", "r1")
        assert read.model_dump() == second.model_dump()
        assert len(await strategy.list("notes")) == 1

    async def test_an_empty_payload_is_refused_on_create_and_update(self, strategy: StorageStrategy) -> None:
        """Horizon refuses ``Data cannot be empty`` (``storage.schema.ts:88-90,104-106``) as INVALID_ARGUMENT."""
        await strategy.store("free", "kept", {"kept": 1})

        with pytest.raises(StorageServiceError, match="Data cannot be empty"):
            await strategy.store("free", "empty", {})
        with pytest.raises(StorageServiceError, match="Data cannot be empty"):
            await strategy.update("free", "kept", {})

        assert [(r.record_id, r.data.model_dump()) for r in await strategy.list("free")] == [("kept", {"kept": 1})]

    async def test_an_update_keeps_identity_and_the_scope_it_was_not_given(self, strategy: StorageStrategy) -> None:
        first = await strategy.store(
            "notes", "r1", {"title": "a"}, data_type=DataType.LOGS, visibility=Visibility.PUBLIC
        )
        first_id, created, first_update = first.storage_id, first.creation_date, first.update_date
        await asyncio.sleep(0.002)

        updated = await strategy.update("notes", "r1", {"title": "b", "rank": 2})
        rescoped = await strategy.update("notes", "r1", {"title": "c"}, visibility=Visibility.INTERNAL)

        assert (updated.storage_id, updated.creation_date) == (first_id, created)
        assert updated.update_date > first_update
        assert updated.data_type is DataType.LOGS
        assert rescoped.visibility is Visibility.INTERNAL
        read = await strategy.read("notes", "r1")
        assert (read.data, read.visibility, read.storage_id) == (Note(title="c"), Visibility.INTERNAL, first_id)

    async def test_an_update_without_a_scope_leaves_the_scope_unchanged(self, strategy: StorageStrategy) -> None:
        await strategy.store("notes", "r1", {"title": "a"}, visibility=Visibility.PUBLIC)

        updated = await strategy.update("notes", "r1", {"title": "b"})

        assert updated.visibility is Visibility.PUBLIC
        assert [r.record_id for r in await strategy.list("notes", visibilities=[Visibility.PUBLIC])] == ["r1"]

    async def test_a_missing_record_reads_none_updates_none_and_removes_false(self, strategy: StorageStrategy) -> None:
        await strategy.store("notes", "r1", {"title": "present"})
        await strategy.store("notes", "ghost", {"title": "setup scope"}, context=Context.SETUP)

        assert await strategy.read("notes", "ghost") is None
        assert await strategy.update("notes", "ghost", {"title": "x"}) is None
        assert await strategy.remove("notes", "ghost") is False

        # The missed update created nothing, and the same id in another scope is untouched.
        assert [record.record_id for record in await strategy.list("notes")] == ["r1"]
        assert (await strategy.read("notes", "ghost", context=Context.SETUP)).data == Note(title="setup scope")

    async def test_a_storage_id_addresses_one_incarnation_of_a_record(self, strategy: StorageStrategy) -> None:
        first_id = (await strategy.store("notes", "r1", {"title": "first"})).storage_id
        assert await strategy.remove("notes", "r1") is True
        assert await strategy.read("notes", "r1") is None
        second = await strategy.store("notes", "r1", {"title": "second"})

        assert second.storage_id != first_id
        assert await strategy.read("notes", "r1", storage_id=first_id) is None
        assert (await strategy.read("notes", "r1", storage_id=second.storage_id)).data == Note(title="second")

    async def test_a_payload_with_an_enum_and_a_datetime_reads_back_typed(self, strategy: StorageStrategy) -> None:
        seen_at = dt.datetime(2026, 1, 1, 12, 30, tzinfo=dt.timezone(dt.timedelta(hours=2)))
        payload = {"name": "a.png", "file_type": FileType.IMAGE, "seen_at": seen_at, "lines": [3, 1, 2]}

        stored = await strategy.store("reports", "rep-1", payload)
        read = await strategy.read("reports", "rep-1")

        assert stored.data == read.data == Report(**payload)
        assert read.data.file_type is FileType.IMAGE
        assert read.data.seen_at == seen_at

    async def test_a_model_with_an_aliased_field_round_trips(self, strategy: StorageStrategy) -> None:
        stored = await strategy.store("aliased", "r1", {"mission-id": "m-7", "rank": 2})
        read = await strategy.read("aliased", "r1")

        assert stored.data == read.data == Aliased(**{"mission-id": "m-7", "rank": 2})
        assert [record.record_id for record in await strategy.list("aliased")] == ["r1"]

    async def test_changing_a_returned_record_does_not_change_the_stored_one(self, strategy: StorageStrategy) -> None:
        stored = await strategy.store("notes", "r1", {"title": "original", "rank": 1})
        read = await strategy.read("notes", "r1")

        stored.data.title = "changed through the store result"
        read.data.rank = 99

        assert (await strategy.read("notes", "r1")).data == Note(title="original", rank=1)


@pytest.mark.edge_case
class TestListing:
    """Pages, filters and scopes of ``list``."""

    @staticmethod
    async def seed(strategy: StorageStrategy, count: int) -> list[str]:
        """Store ``count`` notes, every third one PUBLIC and every seventh INTERNAL, the rest PRIVATE."""
        for index in range(count):
            scope = Visibility.PUBLIC if index % 3 == 2 else Visibility.PRIVATE
            if index % 7 == 6:
                scope = Visibility.INTERNAL
            await strategy.store("notes", f"n{index:03d}", {"title": f"t{index}", "rank": index}, visibility=scope)
        return [f"n{index:03d}" for index in range(count)]

    async def test_pages_are_windows_of_the_collection_in_insertion_order(self, strategy: StorageStrategy) -> None:
        ids = await self.seed(strategy, 130)

        assert [r.record_id for r in await strategy.list("notes")] == ids[:20]
        assert [r.record_id for r in await strategy.list("notes", offset=15)] == ids[15:35]
        assert [r.record_id for r in await strategy.list("notes", limit=7, offset=3)] == ids[3:10]
        assert [r.record_id for r in await strategy.list("notes", limit=100)] == ids[:100]
        assert [r.record_id for r in await strategy.list("notes", limit=100, offset=60)] == ids[60:]
        assert await strategy.list("notes", limit=5, offset=130) == []

    async def test_a_page_never_holds_more_than_100_records_and_the_cap_is_said(
        self, strategy: StorageStrategy
    ) -> None:
        ids = await self.seed(strategy, 121)

        with SdkLogTap() as log:
            assert [r.record_id for r in await strategy.list("notes", limit=250)] == ids[:100]
            assert [r.record_id for r in await strategy.list("notes", limit=101, offset=20)] == ids[20:120]
            assert [r.record_id for r in await strategy.list("notes", limit=100, offset=100)] == ids[100:]

        assert log.messages(logging.WARNING) == [
            "[VALIDATE STORAGE-LIST-CAP] ListRecords limit 250 on notes capped to 100 (proto maximum)",
            "[VALIDATE STORAGE-LIST-CAP] ListRecords limit 101 on notes capped to 100 (proto maximum)",
        ]

    @pytest.mark.parametrize(("count", "limit"), [(130, 50), (100, 50), (7, 0), (0, 100), (205, 250)])
    async def test_reading_pages_until_no_next_offset_lists_the_whole_collection(
        self, strategy: StorageStrategy, count: int, limit: int
    ) -> None:
        ids = await self.seed(strategy, count)
        listed: list[str] = []

        offset: int | None = 0
        while offset is not None:
            records, offset = await strategy.list_page("notes", limit=limit, offset=offset)
            listed += [record.record_id for record in records]

        assert listed == ids

    @pytest.mark.parametrize(("limit", "offset"), [(-1, 0), (-2, 0), (0, -1), (5, -2)])
    async def test_a_negative_limit_or_offset_never_returns_records(
        self, strategy: StorageStrategy, limit: int, offset: int
    ) -> None:
        await self.seed(strategy, 3)

        # The service refuses such a page; refusing and returning nothing both honour "max records".
        with contextlib.suppress(StorageServiceError, ValueError):
            assert await strategy.list("notes", limit=limit, offset=offset) == []

    async def test_a_scope_filter_applies_before_the_page_is_cut(self, strategy: StorageStrategy) -> None:
        await self.seed(strategy, 45)
        public = [f"n{i:03d}" for i in range(45) if i % 3 == 2 and i % 7 != 6]
        internal = [f"n{i:03d}" for i in range(45) if i % 7 == 6]
        either = [f"n{i:03d}" for i in range(45) if i % 3 == 2 or i % 7 == 6]

        assert [r.record_id for r in await strategy.list("notes", visibilities=[Visibility.INTERNAL])] == internal
        assert [
            r.record_id for r in await strategy.list("notes", visibilities=[Visibility.PUBLIC], limit=4, offset=2)
        ] == public[2:6]
        assert [
            r.record_id
            for r in await strategy.list("notes", visibilities=[Visibility.INTERNAL, Visibility.PUBLIC], limit=100)
        ] == either
        # UNSPECIFIED constrains nothing; an empty filter is no filter either.
        assert len(await strategy.list("notes", visibilities=[Visibility.UNSPECIFIED], limit=100)) == 45
        assert len(await strategy.list("notes", visibilities=[], limit=100)) == 45

    async def test_a_record_id_filter_matches_the_whole_id(self, strategy: StorageStrategy) -> None:
        for record_id in ("r1", "r10", "r11", "ar1"):
            await strategy.store("notes", record_id, {"title": record_id})
        await strategy.store("notes", "r1", {"title": "setup r1"}, context=Context.SETUP)

        assert [(r.record_id, r.data.title) for r in await strategy.list("notes", record_id="r1")] == [("r1", "r1")]
        assert await strategy.list("notes", record_id="r") == []

    async def test_each_scope_and_collection_lists_only_its_own_records(self, strategy: StorageStrategy) -> None:
        await strategy.store("notes", "r1", {"title": "mission"})
        await strategy.store("notes", "r1", {"title": "setup"}, context=Context.SETUP)
        await strategy.store("notes", "r2", {"title": "setup only"}, context=Context.SETUP)
        await strategy.store("free", "r1", {"title": "another collection"})

        assert [(r.record_id, r.data.title) for r in await strategy.list("notes")] == [("r1", "mission")]
        assert [(r.record_id, r.data.title) for r in await strategy.list("notes", context=Context.SETUP)] == [
            ("r1", "setup"),
            ("r2", "setup only"),
        ]
        assert (await strategy.read("notes", "r2")) is None
        # Nothing here is readable across owners, so the cross-owner scope lists nothing.
        assert await strategy.list("notes", context=Context.USERS) == []

    @pytest.mark.parametrize("kind", [Context.UNSPECIFIED, Context.ORGANIZATIONS])
    async def test_a_context_the_service_refuses_raises_value_error_on_both_backends(
        self, strategy: StorageStrategy, kind: Context
    ) -> None:
        await strategy.store("notes", "r1", {"title": "kept"})

        for call in (
            strategy.list("notes", context=kind),
            strategy.store("notes", "r2", {"title": "x"}, context=kind),
            strategy.read("notes", "r1", context=kind),
            strategy.remove_collection("notes", context=kind),
        ):
            with pytest.raises(ValueError, match=rf"^Storage has no {kind.name} context"):
                await call

        assert [(r.record_id, r.data.title) for r in await strategy.list("notes")] == [("r1", "kept")]

    async def test_a_collection_whose_name_extends_another_is_a_separate_collection(
        self, strategy: StorageStrategy
    ) -> None:
        await strategy.store("notes", "r1", {"title": "live"})
        await strategy.store("notes:archive", "r1", {"title": "archived"})
        await strategy.store("notes:archive", "r2", {"title": "archived too"})

        assert [r.data.title for r in await strategy.list("notes")] == ["live"]
        assert await strategy.remove_collection("notes") is True
        assert [r.data.title for r in await strategy.list("notes:archive")] == ["archived", "archived too"]

    async def test_an_id_holding_a_colon_names_a_record_of_its_own_collection(self, strategy: StorageStrategy) -> None:
        # A listing filtered on the collection field would pass the test above, not this one.
        await strategy.store("notes", "archive:r1", {"title": "a note"})
        await strategy.store("notes:archive", "r1", {"title": "an archived note"})

        assert [(r.collection, r.record_id, r.data.title) for r in await strategy.list("notes")] == [
            ("notes", "archive:r1", "a note")
        ]
        assert (await strategy.read("notes:archive", "r1")).data == Note(title="an archived note")
        assert await strategy.remove("notes:archive", "r1") is True
        assert (await strategy.read("notes", "archive:r1")).data == Note(title="a note")


@pytest.mark.regression
class TestPayloadNumbers:
    """A payload reads back the same on both backends, although the service stores doubles."""

    async def test_numbers_read_back_as_the_service_returns_them(self, strategy: StorageStrategy) -> None:
        await strategy.store("free", "n", {"whole": 1.0, "big": 2**60, "small": 7, "ratio": 0.5, "flag": True})

        data = (await strategy.read("free", "n")).data.model_dump()

        assert {key: (type(value).__name__, value) for key, value in data.items()} == {
            "whole": ("int", 1),
            "big": ("float", float(2**60)),
            "small": ("int", 7),
            "ratio": ("float", 0.5),
            "flag": ("bool", True),
        }


@pytest.mark.idempotency
class TestUpsertAndRemoval:
    """``upsert`` and the two deletions."""

    async def test_upsert_creates_once_then_overwrites_the_same_record(self, strategy: StorageStrategy) -> None:
        await strategy.store("notes", "neighbour", {"title": "untouched"})

        created = await strategy.upsert(
            "notes", "r1", {"title": "a"}, data_type=DataType.LOGS, visibility=Visibility.INTERNAL
        )
        created_id = created.storage_id
        updated = await strategy.upsert("notes", "r1", {"title": "b", "rank": 2}, data_type=DataType.OTHER)

        assert (created.data_type, created.visibility) == (DataType.LOGS, Visibility.INTERNAL)
        assert (updated.storage_id, updated.data) == (created_id, Note(title="b", rank=2))
        # The type belongs to the creation; a later upsert does not rewrite it.
        assert (updated.data_type, updated.visibility) == (DataType.LOGS, Visibility.INTERNAL)
        assert [(r.record_id, r.data.title) for r in await strategy.list("notes")] == [
            ("neighbour", "untouched"),
            ("r1", "b"),
        ]

    @pytest.mark.concurrency
    async def test_concurrent_upserts_of_a_new_record_leave_one_record(self, strategy: StorageStrategy) -> None:
        results = await asyncio.gather(
            *(strategy.upsert("notes", "r1", {"title": f"writer-{i}", "rank": i}) for i in range(8)),
            return_exceptions=True,
        )

        assert [result for result in results if isinstance(result, Exception)] == []
        assert len({result.storage_id for result in results}) == 1
        assert [(r.record_id, r.data) for r in await strategy.list("notes")] == [("r1", Note(title="writer-7", rank=7))]

    async def test_removing_a_collection_leaves_other_collections_and_scopes(self, strategy: StorageStrategy) -> None:
        for record_id in ("r1", "r2", "r3"):
            await strategy.store("notes", record_id, {"title": record_id})
        await strategy.store("free", "f1", {"kept": 1})
        # A collection whose name merely starts with the removed one is another collection.
        await strategy.store("notes2", "r1", {"title": "notes2 kept"})
        await strategy.store("notes", "r1", {"title": "setup"}, context=Context.SETUP)
        assert [r.collection for r in await strategy.list("notes")] == ["notes"] * 3

        assert await strategy.remove_collection("notes") is True

        assert await strategy.list("notes") == []
        assert await strategy.read("notes", "r2") is None
        assert [r.record_id for r in await strategy.list("free")] == ["f1"]
        assert [(r.record_id, r.data.title) for r in await strategy.list("notes2")] == [("r1", "notes2 kept")]
        assert [r.data.title for r in await strategy.list("notes", context=Context.SETUP)] == ["setup"]
        # A removed id can be stored again as a new record.
        assert (await strategy.store("notes", "r2", {"title": "again"})).data == Note(title="again")
