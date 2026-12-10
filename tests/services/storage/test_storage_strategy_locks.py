"""StorageStrategy orchestration: context resolution, validation, paging, per-record locks and upsert.

A traced in-memory strategy stands in for the backend only: every decision under test
(``_resolve_context``, ``_validate_data``, the lock taken around each backend call, the
update-then-create of ``upsert``) is the real ``StorageStrategy`` code.
"""

import asyncio
import logging
import re

import pytest
from pydantic import BaseModel, ValidationError
from tests.services.storage.storage_backend import SdkLogTap

from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import DataType, Visibility
from digitalkin.services.storage.storage_strategy import StorageRecord, StorageStrategy

pytestmark = [pytest.mark.comp_services]


class Note(BaseModel):
    title: str
    rank: int = 0


class TracedStorage(StorageStrategy):
    """Dict-backed strategy that records every backend call and can hold one open.

    Attributes:
        rows: Stored records by (context, collection, record id).
        trace: Every backend call entered, in order, with the arguments the strategy passed.
        gates: Events a backend call waits for, by (operation, context, collection, record id).
        entered: Set once a gated call is waiting.
        failures: Exception raised by an operation, by operation name.
        collection_removed: What ``_remove_collection`` answers.
    """

    def __init__(self) -> None:
        super().__init__("missions:m1", "setups:s1", "setup_versions:sv1", {"notes": Note, "notes2": Note})
        self.rows: dict[tuple[str, str, str], StorageRecord] = {}
        self.trace: list[tuple] = []
        self.gates: dict[tuple[str, str, str, str], asyncio.Event] = {}
        self.entered = asyncio.Event()
        self.failures: dict[str, Exception] = {}
        self.collection_removed = True

    async def _enter(self, operation: str, context: str, collection: str, record_id: str, *extra: object) -> None:
        self.trace.append((operation, context, collection, record_id, *extra))
        gate = self.gates.get((operation, context, collection, record_id))
        if gate is not None:
            self.entered.set()
            await gate.wait()
        # Yield twice: without a lock, a concurrent caller on the same record gets in here.
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        if operation in self.failures:
            raise self.failures[operation]

    async def _store(self, record: StorageRecord) -> StorageRecord:
        await self._enter("store", record.context, record.collection, record.record_id)
        key = (record.context, record.collection, record.record_id)
        if key in self.rows:
            msg = f"{key} already exists"
            raise ValueError(msg)
        self.rows[key] = record
        return record

    async def _read(self, collection: str, record_id: str, context: str, storage_id: str = "") -> StorageRecord | None:
        await self._enter("read", context, collection, record_id, storage_id)
        return self.rows.get((context, collection, record_id))

    async def _update(
        self,
        collection: str,
        record_id: str,
        data: BaseModel,
        context: str,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord | None:
        await self._enter("update", context, collection, record_id, visibility)
        row = self.rows.get((context, collection, record_id))
        if row is None:
            return None
        row.data = data
        return row

    async def _remove(self, collection: str, record_id: str, context: str) -> bool:
        await self._enter("remove", context, collection, record_id)
        return self.rows.pop((context, collection, record_id), None) is not None

    async def _list(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> list[StorageRecord]:
        await self._enter("list", context, collection, record_id, visibilities, limit, offset)
        rows = [row for (ctx, coll, _), row in self.rows.items() if (ctx, coll) == (context, collection)]
        return rows[offset : offset + (limit or 20)]

    async def _remove_collection(self, collection: str, context: str) -> bool:
        await self._enter("remove_collection", context, collection, "")
        if self.collection_removed:
            for key in [key for key in self.rows if key[:2] == (context, collection)]:
                del self.rows[key]
        return self.collection_removed


@pytest.mark.contract
class TestContextResolution:
    """Each public operation reaches the backend under the context its kind resolves to."""

    @pytest.mark.parametrize(
        ("kind", "resolved"),
        [
            (Context.MISSIONS, "missions:m1"),
            # The setup *version* owns the records, not the setup ("setups:s1").
            (Context.SETUP, "setup_versions:sv1"),
            (Context.USERS, "user:"),
        ],
    )
    async def test_every_operation_passes_the_resolved_context(self, kind: Context, resolved: str) -> None:
        storage = TracedStorage()

        stored = await storage.store("notes", "r1", {"title": "a"}, context=kind)
        await storage.read("notes", "r1", context=kind, storage_id="storage:abc")
        await storage.update("notes", "r1", {"title": "b"}, context=kind)
        await storage.upsert("notes", "r2", {"title": "c"}, context=kind)
        await storage.list("notes", context=kind)
        await storage.remove("notes", "r1", context=kind)
        await storage.remove_collection("notes", context=kind)

        assert stored.context == resolved
        assert [(call[0], call[1]) for call in storage.trace] == [
            ("store", resolved),
            ("read", resolved),
            ("update", resolved),
            ("update", resolved),
            ("store", resolved),
            ("list", resolved),
            ("remove", resolved),
            ("remove_collection", resolved),
        ]
        assert storage.trace[1] == ("read", resolved, "notes", "r1", "storage:abc")

    @pytest.mark.parametrize("kind", [Context.UNSPECIFIED, Context.ORGANIZATIONS])
    @pytest.mark.parametrize(
        "operation", ["store", "read", "update", "upsert", "remove", "list", "list_page", "remove_collection"]
    )
    async def test_a_context_the_service_refuses_raises_before_the_backend(self, kind: Context, operation: str) -> None:
        """The storage service refuses both kinds (``not_in: 0``; no organization scope): nothing is sent."""
        storage = TracedStorage()
        calls = {
            "store": lambda: storage.store("notes", "r1", {"title": "a"}, context=kind),
            "read": lambda: storage.read("notes", "r1", context=kind),
            "update": lambda: storage.update("notes", "r1", {"title": "a"}, context=kind),
            "upsert": lambda: storage.upsert("notes", "r1", {"title": "a"}, context=kind),
            "remove": lambda: storage.remove("notes", "r1", context=kind),
            "list": lambda: storage.list("notes", context=kind),
            "list_page": lambda: storage.list_page("notes", context=kind),
            "remove_collection": lambda: storage.remove_collection("notes", context=kind),
        }

        with SdkLogTap() as log, pytest.raises(ValueError) as refusal:
            await calls[operation]()

        assert str(refusal.value) == (
            f"Storage has no {kind.name} context: use MISSIONS, SETUP or (listing only) USERS"
        )
        assert log.messages(logging.WARNING) == [
            f"[VALIDATE STORAGE-CONTEXT-REFUSED] storage context {kind.name} refused"
        ]
        assert storage.trace == []
        assert storage._record_locks == {}

    async def test_the_default_context_is_the_mission(self) -> None:
        storage = TracedStorage()

        await storage.store("notes", "r1", {"title": "a"})
        await storage.read("notes", "r1")
        await storage.update("notes", "r1", {"title": "b"})
        await storage.upsert("notes", "r1", {"title": "c"})
        await storage.list("notes")
        await storage.remove("notes", "r1")
        await storage.remove_collection("notes")

        assert {call[1] for call in storage.trace} == {"missions:m1"}
        assert storage.trace[1] == ("read", "missions:m1", "notes", "r1", "")


@pytest.mark.validation
class TestPayloadValidation:
    """A payload is validated against the collection's model before anything reaches the backend."""

    @pytest.mark.parametrize("operation", ["store", "update", "upsert"])
    async def test_an_unregistered_collection_is_refused_before_the_backend(self, operation: str) -> None:
        storage = TracedStorage()
        calls = {
            "store": lambda: storage.store("ghost", "r1", {"title": "a"}),
            "update": lambda: storage.update("ghost", "r1", {"title": "a"}),
            "upsert": lambda: storage.upsert("ghost", "r1", {"title": "a"}),
        }

        with pytest.raises(ValueError, match=r"^No schema registered for collection 'ghost'$"):
            await calls[operation]()

        assert storage.trace == []
        assert storage._record_locks == {}

    @pytest.mark.parametrize("operation", ["store", "update", "upsert"])
    @pytest.mark.parametrize("payload", [{"rank": 3}, {"title": "a", "rank": "not a number"}, {"title": None}])
    async def test_an_invalid_payload_is_refused_before_the_backend(self, operation: str, payload: dict) -> None:
        storage = TracedStorage()
        await storage.store("notes", "r1", {"title": "kept", "rank": 1})
        calls = {
            "store": lambda: storage.store("notes", "r2", payload),
            "update": lambda: storage.update("notes", "r1", payload),
            "upsert": lambda: storage.upsert("notes", "r1", payload),
        }

        with pytest.raises(ValueError, match=r"^Validation failed for 'notes': ") as refused:
            await calls[operation]()

        assert isinstance(refused.value.__cause__, ValidationError)
        # The message names the fields and why, never the values: callers log it and show it to the model.
        assert "input_value" not in str(refused.value)
        assert "not a number" not in str(refused.value)
        assert [call[0] for call in storage.trace] == ["store"]
        assert storage.rows["missions:m1", "notes", "r1"].data == Note(title="kept", rank=1)

    async def test_the_backend_receives_the_validated_model_not_the_raw_mapping(self) -> None:
        storage = TracedStorage()

        stored = await storage.store("notes", "r1", {"title": "a", "rank": "7", "unknown": "dropped"})
        updated = await storage.update("notes", "r1", {"title": "b", "rank": "8"})

        assert stored.data is storage.rows["missions:m1", "notes", "r1"].data
        assert updated is not None
        assert updated.data == Note(title="b", rank=8)
        assert type(updated.data.rank) is int

    @pytest.mark.parametrize("operation", ["store", "upsert"])
    async def test_an_invalid_data_type_raises_value_error(self, operation: str) -> None:
        storage = TracedStorage()
        calls = {
            "store": lambda: storage.store("notes", "r1", {"title": "a"}, data_type="BOGUS"),  # type: ignore[arg-type]
            "upsert": lambda: storage.upsert("notes", "r1", {"title": "a"}, data_type="BOGUS"),  # type: ignore[arg-type]
        }

        with pytest.raises(ValueError, match="Invalid data type"):
            await calls[operation]()

        assert storage.trace == []


@pytest.mark.unit
class TestRecordIdGeneration:
    """``store`` generates an id only when none is given."""

    @pytest.mark.parametrize("missing", [None, ""])
    async def test_a_missing_id_becomes_a_fresh_uuid_hex(self, missing: str | None) -> None:
        storage = TracedStorage()

        first = await storage.store("notes", missing, {"title": "a"})
        second = await storage.store("notes", missing, {"title": "b"})

        assert re.fullmatch(r"[0-9a-f]{32}", first.record_id)
        assert re.fullmatch(r"[0-9a-f]{32}", second.record_id)
        assert first.record_id != second.record_id
        # The id the caller gets is the id the record is stored under.
        assert [call[3] for call in storage.trace] == [first.record_id, second.record_id]
        assert (await storage.read("notes", second.record_id)).data == Note(title="b")

    async def test_a_given_id_is_kept_verbatim(self) -> None:
        storage = TracedStorage()

        stored = await storage.store("notes", "Run 7/attempt:2", {"title": "a"})

        assert stored.record_id == "Run 7/attempt:2"
        assert storage.trace == [("store", "missions:m1", "notes", "Run 7/attempt:2")]


@pytest.mark.regression
class TestVisibilityFilterNormalization:
    """``list`` drops UNSPECIFIED from the filter (the service refuses it) and forwards the rest untouched."""

    @pytest.mark.parametrize(
        ("given", "forwarded"),
        [
            (None, None),
            ([], []),
            ([Visibility.PUBLIC], [Visibility.PUBLIC]),
            ([Visibility.UNSPECIFIED], []),
            ([Visibility.UNSPECIFIED, Visibility.UNSPECIFIED], []),
            ([Visibility.PRIVATE, Visibility.UNSPECIFIED, Visibility.PUBLIC], [Visibility.PRIVATE, Visibility.PUBLIC]),
            (
                [Visibility.INTERNAL, Visibility.PUBLIC, Visibility.PRIVATE],
                [Visibility.INTERNAL, Visibility.PUBLIC, Visibility.PRIVATE],
            ),
        ],
    )
    async def test_the_backend_receives_the_filter_without_unspecified(
        self, given: list[Visibility] | None, forwarded: list[Visibility] | None
    ) -> None:
        storage = TracedStorage()
        original = None if given is None else list(given)

        await storage.list("notes", context=Context.SETUP, visibilities=given, record_id="r7", limit=37, offset=12)

        assert storage.trace == [("list", "setup_versions:sv1", "notes", "r7", forwarded, 37, 12)]
        # The caller's own list is left as it was.
        assert given == original

    async def test_the_dropped_scope_is_logged_with_the_collection_and_the_filter(self) -> None:
        storage = TracedStorage()

        with SdkLogTap() as log:
            await storage.list("notes", visibilities=[Visibility.UNSPECIFIED, Visibility.INTERNAL])
            await storage.list("notes2", visibilities=[Visibility.INTERNAL])
            await storage.list("notes2", visibilities=None)

        dropped = log.messages(logging.INFO, "dropped from the visibility filter")
        assert len(dropped) == 1
        assert "collection=notes " in dropped[0]
        assert "Visibility.UNSPECIFIED" in dropped[0]
        assert "Visibility.INTERNAL" in dropped[0]


@pytest.mark.edge_case
class TestPaging:
    """``list`` and ``list_page`` hold every strategy to the service's page: 100 records at most."""

    @staticmethod
    async def seeded(count: int) -> TracedStorage:
        storage = TracedStorage()
        for index in range(count):
            await storage.store("notes", f"n{index:03d}", {"title": f"t{index}", "rank": index})
        storage.trace.clear()
        return storage

    @pytest.mark.parametrize(("asked", "sent"), [(100, 100), (101, 100), (250, 100), (37, 37), (0, 0)])
    async def test_a_limit_above_100_reaches_the_backend_as_100_and_says_so(self, asked: int, sent: int) -> None:
        storage = await self.seeded(3)

        with SdkLogTap() as log:
            await storage.list("notes", limit=asked, offset=1)

        assert [call[-2:] for call in storage.trace] == [(sent, 1)]
        assert log.messages(logging.WARNING) == (
            [f"[VALIDATE STORAGE-LIST-CAP] ListRecords limit {asked} on notes capped to 100 (proto maximum)"]
            if asked > 100
            else []
        )

    @pytest.mark.parametrize(
        ("count", "limit", "pages"),
        [
            (45, 20, [(20, 20), (20, 40), (5, None)]),
            # A full last page cannot know it is the last: one more call answers an empty page.
            (40, 20, [(20, 20), (20, 40), (0, None)]),
            (0, 20, [(0, None)]),
            (3, 0, [(3, None)]),
            (250, 250, [(100, 100), (100, 200), (50, None)]),
        ],
    )
    async def test_list_page_says_where_the_next_page_starts_until_a_short_page(
        self, count: int, limit: int, pages: list[tuple[int, int | None]]
    ) -> None:
        storage = await self.seeded(count)
        seen: list[tuple[int, int | None]] = []
        listed: list[str] = []

        offset: int | None = 0
        while offset is not None:
            records, offset = await storage.list_page("notes", limit=limit, offset=offset)
            seen.append((len(records), offset))
            listed += [record.record_id for record in records]

        assert seen == pages
        assert listed == [f"n{index:03d}" for index in range(count)]

    async def test_list_returns_the_records_of_the_same_page(self) -> None:
        storage = await self.seeded(30)

        listed = await storage.list("notes", limit=7, offset=21)
        page, next_offset = await storage.list_page("notes", limit=7, offset=21)

        assert [r.record_id for r in listed] == [r.record_id for r in page] == [f"n{i:03d}" for i in range(21, 28)]
        assert next_offset == 28


@pytest.mark.concurrency
class TestPerRecordSerialization:
    """One record is worked on by one operation at a time; other records are never held up."""

    async def test_concurrent_upserts_of_a_new_record_create_it_once(self) -> None:
        storage = TracedStorage()

        results = await asyncio.gather(
            *(storage.upsert("notes", "r1", {"title": f"writer-{i}"}) for i in range(8)), return_exceptions=True
        )

        assert [r for r in results if isinstance(r, Exception)] == []
        assert [call[0] for call in storage.trace].count("store") == 1
        assert [call[0] for call in storage.trace].count("update") == 8
        # Writers are served in arrival order, so the last one wins.
        assert storage.rows["missions:m1", "notes", "r1"].data == Note(title="writer-7")
        assert len(storage.rows) == 1

    async def test_a_second_operation_on_the_same_record_waits_for_the_first(self) -> None:
        storage = TracedStorage()
        await storage.store("notes", "r1", {"title": "old"})
        gate = storage.gates["update", "missions:m1", "notes", "r1"] = asyncio.Event()

        writer = asyncio.create_task(storage.update("notes", "r1", {"title": "new"}))
        await storage.entered.wait()
        reader = asyncio.create_task(storage.read("notes", "r1"))
        remover = asyncio.create_task(storage.remove("notes", "r1"))
        for _ in range(10):
            await asyncio.sleep(0)

        # While the update is in flight, neither the read nor the remove has reached the backend.
        assert [call[0] for call in storage.trace] == ["store", "update"]
        assert not reader.done()
        assert not remover.done()

        gate.set()
        seen = await asyncio.wait_for(reader, 2)
        assert await asyncio.wait_for(writer, 2) is not None
        assert await asyncio.wait_for(remover, 2) is True

        assert seen.data == Note(title="new")
        assert [call[0] for call in storage.trace] == ["store", "update", "read", "remove"]

    @pytest.mark.parametrize(
        ("collection", "record_id", "kind"),
        [
            ("notes", "r2", Context.MISSIONS),
            # "r1" must not hold "r10" (nor the reverse) through a prefix match.
            ("notes", "r10", Context.MISSIONS),
            ("notes2", "r1", Context.MISSIONS),
            ("notes", "r1", Context.SETUP),
        ],
    )
    async def test_another_record_is_not_held_up(self, collection: str, record_id: str, kind: Context) -> None:
        storage = TracedStorage()
        await storage.store("notes", "r1", {"title": "held"})
        gate = storage.gates["update", "missions:m1", "notes", "r1"] = asyncio.Event()
        held = asyncio.create_task(storage.update("notes", "r1", {"title": "still held"}))
        await storage.entered.wait()

        created = await asyncio.wait_for(storage.upsert(collection, record_id, {"title": "free"}, context=kind), 2)
        listed = await asyncio.wait_for(storage.list(collection, context=kind), 2)

        assert created.data == Note(title="free")
        assert [row.record_id for row in listed] == (
            [record_id] if (collection, kind) != ("notes", Context.MISSIONS) else ["r1", record_id]
        )
        assert not held.done()
        gate.set()
        assert (await asyncio.wait_for(held, 2)).data == Note(title="still held")

    async def test_listing_and_wiping_a_collection_do_not_wait_for_a_record(self) -> None:
        storage = TracedStorage()
        await storage.store("notes", "r1", {"title": "held"})
        gate = storage.gates["update", "missions:m1", "notes", "r1"] = asyncio.Event()
        held = asyncio.create_task(storage.update("notes", "r1", {"title": "still held"}))
        await storage.entered.wait()

        assert [row.record_id for row in await asyncio.wait_for(storage.list("notes"), 2)] == ["r1"]
        assert await asyncio.wait_for(storage.remove_collection("notes"), 2) is True

        gate.set()
        await asyncio.wait_for(held, 2)

    @pytest.mark.parametrize("removal", ["remove", "remove_collection"])
    async def test_a_removal_never_lets_two_writers_into_one_record(self, removal: str) -> None:
        storage = TracedStorage()
        await storage.store("notes", "r1", {"title": "old"})
        update_gate = storage.gates["update", "missions:m1", "notes", "r1"] = asyncio.Event()
        if removal == "remove":
            # The first writer queues behind a removal of the record, then holds the lock in its update.
            remove_gate = storage.gates["remove", "missions:m1", "notes", "r1"] = asyncio.Event()
            removed = asyncio.create_task(storage.remove("notes", "r1"))
            await storage.entered.wait()
            storage.entered.clear()
            first = asyncio.create_task(storage.upsert("notes", "r1", {"title": "first"}))
            for _ in range(10):
                await asyncio.sleep(0)
            remove_gate.set()
            assert await asyncio.wait_for(removed, 2) is True
            await asyncio.wait_for(storage.entered.wait(), 2)
        else:
            # The collection is wiped while the first writer holds the record lock in its update.
            first = asyncio.create_task(storage.upsert("notes", "r1", {"title": "first"}))
            await storage.entered.wait()
            assert await storage.remove_collection("notes") is True
        second = asyncio.create_task(storage.upsert("notes", "r1", {"title": "second"}))
        for _ in range(10):
            await asyncio.sleep(0)

        try:
            # While the first writer is inside its update, the second one has not reached the backend.
            assert [call[0] for call in storage.trace].count("update") == 1
        finally:
            update_gate.set()
            results = await asyncio.wait_for(asyncio.gather(first, second, return_exceptions=True), 2)
        assert [result for result in results if isinstance(result, Exception)] == []
        assert storage.rows["missions:m1", "notes", "r1"].data == Note(title="second")

    @pytest.mark.parametrize("operation", ["store", "read", "update", "remove", "upsert"])
    async def test_a_failed_operation_releases_the_record(self, operation: str) -> None:
        storage = TracedStorage()
        await storage.store("notes", "r1", {"title": "kept"})
        storage.failures[{"upsert": "update"}.get(operation, operation)] = ConnectionError("backend down")
        calls = {
            "store": lambda: storage.store("notes", "r1", {"title": "x"}),
            "read": lambda: storage.read("notes", "r1"),
            "update": lambda: storage.update("notes", "r1", {"title": "x"}),
            "remove": lambda: storage.remove("notes", "r1"),
            "upsert": lambda: storage.upsert("notes", "r1", {"title": "x"}),
        }

        with pytest.raises(ConnectionError, match="backend down"):
            await calls[operation]()
        storage.failures.clear()

        assert (await asyncio.wait_for(storage.upsert("notes", "r1", {"title": "after"}), 2)).data == Note(
            title="after"
        )


@pytest.mark.idempotency
class TestUpsertDecision:
    """``upsert`` tries the update first and creates only when the backend reports no record."""

    async def test_a_missing_record_is_updated_then_created_with_its_type_and_scope(self) -> None:
        storage = TracedStorage()

        created = await storage.upsert(
            "notes", "r1", {"title": "a", "rank": 2}, data_type=DataType.LOGS, visibility=Visibility.INTERNAL
        )

        assert storage.trace == [
            ("update", "missions:m1", "notes", "r1", Visibility.INTERNAL),
            ("store", "missions:m1", "notes", "r1"),
        ]
        assert created.model_dump(exclude={"data"}) == {
            "context": "missions:m1",
            "collection": "notes",
            "record_id": "r1",
            "data_type": DataType.LOGS,
            "visibility": Visibility.INTERNAL,
            "creation_date": None,
            "update_date": None,
            "storage_id": "",
        }
        assert created.data == Note(title="a", rank=2)
        assert storage.rows == {("missions:m1", "notes", "r1"): created}

    async def test_an_existing_record_is_updated_in_one_backend_call(self) -> None:
        storage = TracedStorage()
        await storage.store("notes", "other", {"title": "untouched"})
        await storage.store("notes", "r1", {"title": "a"}, data_type=DataType.VIEW)
        storage.trace.clear()

        updated = await storage.upsert("notes", "r1", {"title": "b"}, visibility=Visibility.PUBLIC)

        assert storage.trace == [("update", "missions:m1", "notes", "r1", Visibility.PUBLIC)]
        assert updated.data == Note(title="b")
        assert updated.data_type is DataType.VIEW
        assert storage.rows["missions:m1", "notes", "other"].data == Note(title="untouched")
        assert len(storage.rows) == 2

    async def test_a_failed_update_is_never_followed_by_a_create(self) -> None:
        storage = TracedStorage()
        storage.failures["update"] = TimeoutError("update timed out")

        with pytest.raises(TimeoutError, match="update timed out"):
            await storage.upsert("notes", "r1", {"title": "a"})

        assert [call[0] for call in storage.trace] == ["update"]
        assert storage.rows == {}

    async def test_a_create_refused_after_a_missed_update_surfaces(self) -> None:
        storage = TracedStorage()
        storage.failures["store"] = RuntimeError("create refused")

        with pytest.raises(RuntimeError, match="create refused"):
            await storage.upsert("notes", "r1", {"title": "a"})

        assert [call[0] for call in storage.trace] == ["update", "store"]
        assert storage.rows == {}


@pytest.mark.lifecycle
class TestLockRegistryCleanup:
    """The per-record lock registry is emptied when the records go away, and only then."""

    async def test_removing_a_record_drops_its_lock_and_no_other(self) -> None:
        storage = TracedStorage()
        for record_id in ("r1", "r10", "r2"):
            await storage.store("notes", record_id, {"title": record_id})
        await storage.store("notes", "r1", {"title": "setup"}, context=Context.SETUP)

        assert await storage.remove("notes", "r1") is True

        assert sorted(storage._record_locks) == [
            ("missions:m1", "notes", "r10"),
            ("missions:m1", "notes", "r2"),
            ("setup_versions:sv1", "notes", "r1"),
        ]

    async def test_wiping_a_collection_drops_its_locks_and_no_other(self) -> None:
        storage = TracedStorage()
        for collection in ("notes", "notes2"):
            for record_id in ("r1", "r2"):
                await storage.store(collection, record_id, {"title": record_id})
        await storage.store("notes", "r1", {"title": "setup"}, context=Context.SETUP)

        assert await storage.remove_collection("notes") is True

        assert sorted(storage._record_locks) == [
            ("missions:m1", "notes2", "r1"),
            ("missions:m1", "notes2", "r2"),
            ("setup_versions:sv1", "notes", "r1"),
        ]

    async def test_a_collection_the_backend_failed_to_wipe_keeps_its_locks(self) -> None:
        storage = TracedStorage()
        await storage.store("notes", "r1", {"title": "a"})
        await storage.store("notes", "r2", {"title": "b"})
        storage.collection_removed = False

        assert await storage.remove_collection("notes") is False

        assert sorted(storage._record_locks) == [("missions:m1", "notes", "r1"), ("missions:m1", "notes", "r2")]
