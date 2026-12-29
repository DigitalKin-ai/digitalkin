"""``FileHistoryMixin``: one file-history record per mission, re-read and merged before each write.

The storage is ``HorizonStorage``, a backend-shaped double: payloads cross a protobuf ``Struct`` both
ways, every call yields to the loop like a network hop, an update of an absent record finds nothing,
records carry write dates, and a create is Horizon's: the per-owner quota is counted first (10 records
per collection, 50 per mission), then the record is upserted. What a test calls "stored" is what that
backend holds, never the mixin's own cache.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import pytest
from pydantic import ValidationError

from digitalkin.mixins.file_history_mixin import FileHistoryMixin
from digitalkin.models.services.filesystem import FileMetadata, FileType
from digitalkin.models.services.storage import FileHistory
from digitalkin.models.settings.module import get_module_settings
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.filesystem.filesystem_strategy import FilesystemRecord
from digitalkin.services.storage.exceptions import StorageServiceError
from tests.mixins.agui_harness import Contexts, StructStorage

if TYPE_CHECKING:
    from digitalkin.models.module.module_context import ModuleContext
    from digitalkin.services.storage.storage_strategy import StorageRecord

pytestmark = [pytest.mark.comp_mixins]

KEY = "full_file_history_missions:m1"
OTHER_KEY = "full_file_history_missions:m2"


class HorizonStorage(StructStorage):
    """``StructStorage`` whose create is Horizon's CreateRecord.

    ``storage.service.ts:71-99`` counts the owner's rows in the context and in the collection before
    any write, so a create over the quota is refused even when it would replace a record;
    ``storage.repository.ts:119-123`` then upserts. The refusal is ``RESOURCE_EXHAUSTED``
    (``storage/index.ts:148-150``), raised as ``GrpcStorage._store`` raises it.
    """

    async def _store(self, record: StorageRecord) -> StorageRecord:
        await self._hop("store", record.record_id)
        key = (record.context, record.collection, record.record_id)
        in_context = sum(1 for row in self.rows if row[0] == record.context)
        in_collection = sum(1 for row in self.rows if row[:2] == key[:2])
        if in_context >= 50 or in_collection >= 10:
            msg = (
                "[gRPC-client:StorageService.CreateRecord] [RESOURCE_EXHAUSTED] Collection "
                f"{record.collection} for context {record.context} has reached the maximum of 10 records"
            )
            raise StorageServiceError(msg)
        self.kinds[key] = record.data_type
        return self._write(*key, record.data)


@pytest.fixture
def ctx() -> ModuleContext:
    """A real ``ModuleContext`` (task ``task-1``, mission ``missions:m1``) over a Horizon-shaped storage."""
    return Contexts.build(storage=HorizonStorage())


class _History(FileHistoryMixin):
    """A handler that uses the mixin as shipped."""


class _Files:
    """File entries and what the backend holds of them."""

    @staticmethod
    def of(*ids: str) -> list[FileMetadata]:
        return Contexts.files(*ids)

    @staticmethod
    def stored(ctx: ModuleContext, key: str = KEY) -> list[str] | None:
        """Ids of the files in a stored record, or None when the backend holds no such record."""
        history = ctx.storage.stored("file_history", key)  # type: ignore[attr-defined]
        return None if history is None else [file.id for file in history.files]

    @staticmethod
    async def seed(ctx: ModuleContext, files: list[FileMetadata], key: str = KEY) -> None:
        """Write a record the way another task, or an older SDK, left it."""
        await ctx.storage.upsert("file_history", key, FileHistory(files=files).model_dump())
        ctx.storage.calls.clear()  # type: ignore[attr-defined]

    @staticmethod
    def calls(ctx: ModuleContext) -> list[str]:
        """Backend operations so far, in order."""
        return [operation for operation, _ in ctx.storage.calls]  # type: ignore[attr-defined]

    @staticmethod
    def view(history: FileHistory) -> list[str]:
        return [file.id for file in history.files]

    @staticmethod
    def task(storage: HorizonStorage, index: int) -> ModuleContext:
        """The context of one more task of mission ``m1`` over the shared backend."""
        return Contexts.build(job_id=f"task-{index}", storage=storage)


@pytest.mark.contract
class TestLoad:
    """The mission record is read once per mission, then served from memory."""

    async def test_a_stored_history_is_read_once_with_every_field_intact(self, ctx: ModuleContext) -> None:
        files = [
            FileMetadata(id="files:1", name="report.pdf", type=FileType.DOCUMENT, content_type="application/pdf"),
            FileMetadata(
                id="files:2", name="chart.png", type=FileType.IMAGE, size_bytes=2**40 + 1, file_url="https://f.io/2"
            ),
            FileMetadata(id="files:3"),
        ]
        await _Files.seed(ctx, files)
        mixin = _History()

        first = await mixin.load_file_history(ctx)
        second = await mixin.load_file_history(ctx)

        assert first.files == files
        assert second is first
        assert ctx.storage.calls == [("read", KEY)]

    async def test_an_unreadable_history_answers_empty_and_is_read_again_once_storage_is_back(
        self, ctx: ModuleContext, sdk_log: Any
    ) -> None:
        """``File history object, empty if none exists or loading fails``.

        The failure is not remembered as "no history".
        """
        await _Files.seed(ctx, _Files.of("old"))
        mixin = _History()
        ctx.storage.failing["read"] = StorageServiceError("GetRecord failed: UNAVAILABLE")

        failed = await mixin.load_file_history(ctx)
        del ctx.storage.failing["read"]
        recovered = await mixin.load_file_history(ctx)

        assert failed.files == []
        assert _Files.view(recovered) == ["old"]
        assert any(f"File history {KEY} could not be read" in line for line in sdk_log.messages(logging.WARNING))

    @pytest.mark.security
    @pytest.mark.parametrize("step", ["load", "flush"])
    async def test_a_stored_value_the_model_refuses_stays_out_of_the_log(
        self, ctx: ModuleContext, caplog: pytest.LogCaptureFixture, step: str
    ) -> None:
        mixin = _History()
        if step == "flush":
            await mixin.append_files_history(ctx, _Files.of("a"))
        stored = {"files": [{"id": ["pr1vate"]}]}
        with pytest.raises(ValidationError) as refused:
            FileHistory.model_validate(stored)
        ctx.storage.failing["read"] = refused.value

        with caplog.at_level("INFO", logger="digitalkin"):
            await (mixin.load_file_history(ctx) if step == "load" else mixin.flush_file_history(ctx))

        assert KEY in caplog.text
        assert "ValidationError" in caplog.text
        assert "pr1vate" not in caplog.text

    async def test_a_mission_without_history_is_empty_and_not_asked_twice(self, ctx: ModuleContext) -> None:
        mixin = _History()

        first = await mixin.load_file_history(ctx)
        second = await mixin.load_file_history(ctx)

        assert (first.files, second is first) == ([], True)
        assert ctx.storage.calls == [("read", KEY)]
        assert _Files.stored(ctx) is None

    async def test_one_handler_serves_each_mission_its_own_history(self, ctx: ModuleContext) -> None:
        other = Contexts.build(job_id="task-2", mission_id="missions:m2", storage=HorizonStorage("missions:m2"))
        await _Files.seed(ctx, _Files.of("a1", "a2"))
        await _Files.seed(other, _Files.of("b1"), OTHER_KEY)
        mixin = _History()

        mine = await mixin.load_file_history(ctx)
        theirs = await mixin.load_file_history(other)

        assert _Files.view(mine) == ["a1", "a2"]
        assert _Files.view(theirs) == ["b1"]
        assert await mixin.load_file_history(ctx) is mine
        assert other.storage.calls == [("read", OTHER_KEY)]

    async def test_a_record_holding_a_file_twice_loads_one_entry_holding_the_later_one(
        self, ctx: ModuleContext
    ) -> None:
        """SDK 1.0.7 appended without replacing, so a stored record may hold a file id twice."""
        await _Files.seed(
            ctx,
            [FileMetadata(id="x", name="draft.md"), *_Files.of("y"), FileMetadata(id="x", name="final.md")],
        )

        view = await _History().load_file_history(ctx)

        assert [(file.id, file.name) for file in view.files] == [("x", "final.md"), ("y", "y.txt")]


@pytest.mark.regression
class TestQuota:
    """Horizon keeps 10 records per collection: the history of a mission must survive its 11th task."""

    async def test_twelve_tasks_of_one_mission_all_keep_their_files_in_one_record(self, sdk_log: Any) -> None:
        storage = HorizonStorage()
        for index in range(12):
            task = _Files.task(storage, index)
            handler = _History()
            await handler.append_files_history(task, _Files.of(f"f{index}"))
            await handler.flush_file_history(task)

        later = await _History().load_file_history(_Files.task(storage, 12))

        assert _Files.view(later) == [f"f{index}" for index in range(12)]
        assert [key for key in storage.rows if key[1] == "file_history"] == [("missions:m1", "file_history", KEY)]
        assert not any("Flush of file history" in message for message in sdk_log.messages(logging.WARNING))


@pytest.mark.contract
class TestFlush:
    """What a flush writes, and with how many backend calls."""

    async def test_a_flush_reads_the_record_again_then_creates_it_once_and_later_only_updates_it(
        self, ctx: ModuleContext, sdk_log: Any
    ) -> None:
        mixin = _History()

        await mixin.append_files_history(ctx, _Files.of("a", "b"))
        await mixin.flush_file_history(ctx)
        assert _Files.calls(ctx) == ["read", "read", "update", "store"]
        assert _Files.stored(ctx) == ["a", "b"]

        await mixin.append_files_history(ctx, _Files.of("c"))
        await mixin.append_files_history(ctx, _Files.of("d", "a"))
        await mixin.flush_file_history(ctx)

        assert _Files.calls(ctx) == ["read", "read", "update", "store", "read", "update"]
        # One entry per file id: appending "a" again replaces it where it stood.
        assert _Files.stored(ctx) == ["a", "b", "c", "d"]
        assert f"Writing file history {KEY}: 2 stored and 4 own entries merged into 4" in sdk_log.messages()

    async def test_a_file_written_again_keeps_one_entry_holding_the_later_write_in_record_and_view(
        self, ctx: ModuleContext
    ) -> None:
        await _Files.seed(ctx, [FileMetadata(id="files:1", name="draft.md", size_bytes=10), *_Files.of("other")])
        mixin = _History()

        await mixin.append_files_history(ctx, [FileMetadata(id="files:1", name="final.md", size_bytes=99)])
        await mixin.flush_file_history(ctx)

        stored = ctx.storage.stored("file_history", KEY).files  # type: ignore[attr-defined]
        assert [(file.id, file.name, file.size_bytes) for file in stored] == [
            ("files:1", "final.md", 99),
            ("other", "other.txt", 0),
        ]
        assert (await mixin.load_file_history(ctx)).files == stored

    async def test_a_flush_keeps_what_another_task_stored_since_the_load_and_shows_it(self, ctx: ModuleContext) -> None:
        await _Files.seed(ctx, _Files.of("old"))
        mixin = _History()
        await mixin.load_file_history(ctx)
        await _Files.seed(ctx, _Files.of("old", "from-another-task"))

        await mixin.append_files_history(ctx, _Files.of("new"))
        await mixin.flush_file_history(ctx)

        assert _Files.stored(ctx) == ["old", "new", "from-another-task"]
        assert _Files.view(await mixin.load_file_history(ctx)) == ["old", "new", "from-another-task"]

    async def test_the_stored_entries_keep_their_type_size_and_url(self, ctx: ModuleContext) -> None:
        """A payload holding an enum (``FileType``) is saved, not rejected, and reads back equal."""
        files = [
            FileMetadata(
                id="files:9",
                name="clip.mp4",
                type=FileType.VIDEO,
                content_type="video/mp4",
                size_bytes=123_456_789,
                file_url="https://f.io/9",
            ),
            FileMetadata(id="files:10", name="notes.txt"),
        ]
        mixin = _History()

        await mixin.append_files_history(ctx, files)
        await mixin.flush_file_history(ctx)

        assert ctx.storage.stored("file_history", KEY) == FileHistory(files=files)

    async def test_the_flush_after_a_write_only_reads_to_check_it_then_flushes_call_nothing(
        self, ctx: ModuleContext
    ) -> None:
        mixin = _History()
        await mixin.flush_file_history(ctx)
        await mixin.load_file_history(ctx)
        await mixin.flush_file_history(ctx)
        await mixin.append_files_history(ctx, _Files.of("a"))
        await mixin.flush_file_history(ctx)
        ctx.storage.calls.clear()

        await mixin.flush_file_history(ctx)
        await mixin.flush_file_history(ctx)

        assert ctx.storage.calls == [("read", KEY)]


@pytest.mark.edge_case
class TestBatching:
    """Appends stay in memory until the flush threshold is reached, exactly."""

    async def test_the_default_threshold_is_the_tenth_append_and_it_rearms(self, ctx: ModuleContext) -> None:
        mixin = _History()

        for index in range(9):
            await mixin.append_files_history(ctx, _Files.of(f"f{index}"))
        assert (_Files.calls(ctx), _Files.stored(ctx)) == (["read"], None)

        await mixin.append_files_history(ctx, _Files.of("f9"))
        assert _Files.stored(ctx) == [f"f{index}" for index in range(10)]

        for index in range(10, 19):
            await mixin.append_files_history(ctx, _Files.of(f"f{index}"))
        assert len(_Files.stored(ctx) or []) == 10

        await mixin.append_files_history(ctx, _Files.of("f19"))
        assert _Files.stored(ctx) == [f"f{index}" for index in range(20)]
        assert _Files.calls(ctx) == ["read", "read", "update", "store", "read", "update"]

    @pytest.mark.parametrize(("threshold", "writes_after"), [("1", [1, 2, 3, 4]), ("3", [0, 0, 3, 3])])
    async def test_the_threshold_follows_its_environment_variable(
        self, ctx: ModuleContext, monkeypatch: pytest.MonkeyPatch, threshold: str, writes_after: list[int]
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_MODULE_FILE_HISTORY_FLUSH_THRESHOLD", threshold)
        get_module_settings.cache_clear()  # the context fixture already read the settings
        mixin = _History()
        seen = []

        for index in range(4):
            await mixin.append_files_history(ctx, _Files.of(f"f{index}"))
            seen.append(len(_Files.stored(ctx) or []))

        assert seen == writes_after

    async def test_each_mission_counts_its_own_appends(
        self, ctx: ModuleContext, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_MODULE_FILE_HISTORY_FLUSH_THRESHOLD", "3")
        get_module_settings.cache_clear()  # the context fixture already read the settings
        other = Contexts.build(job_id="task-2", mission_id="missions:m2", storage=HorizonStorage("missions:m2"))
        mixin = _History()

        for index in range(2):
            await mixin.append_files_history(ctx, _Files.of(f"a{index}"))
            await mixin.append_files_history(other, _Files.of(f"b{index}"))
        assert (_Files.stored(ctx), _Files.stored(other, OTHER_KEY)) == (None, None)

        await mixin.append_files_history(other, _Files.of("b2"))

        assert _Files.stored(ctx) is None
        assert _Files.stored(other, OTHER_KEY) == ["b0", "b1", "b2"]

    async def test_one_append_holding_a_threshold_of_files_is_flushed(self, ctx: ModuleContext) -> None:
        """``Dirty-entry count that triggers a file-history flush``; ``files accumulate ... until the threshold``."""
        mixin = _History()

        await mixin.append_files_history(ctx, _Files.of(*(f"f{index}" for index in range(10))))

        assert _Files.stored(ctx) == [f"f{index}" for index in range(10)]


@pytest.mark.edge_case
class TestFlushFailure:
    """A failed write loses nothing: the files stay pending and the next flush writes all of them."""

    @pytest.mark.parametrize("operation", ["read", "update"])
    async def test_a_failed_flush_is_logged_kept_pending_and_retried_whole(
        self, ctx: ModuleContext, sdk_log: Any, operation: str
    ) -> None:
        mixin = _History()
        await mixin.load_file_history(ctx)
        ctx.storage.failing[operation] = StorageServiceError(f"{operation} failed: UNAVAILABLE")

        await mixin.append_files_history(ctx, _Files.of("a"))
        await mixin.flush_file_history(ctx)

        assert _Files.stored(ctx) is None
        assert f"Flush of file history {KEY} failed with 1 files pending" in sdk_log.messages(logging.WARNING)

        await mixin.append_files_history(ctx, _Files.of("b"))
        del ctx.storage.failing[operation]
        await mixin.flush_file_history(ctx)
        assert _Files.stored(ctx) == ["a", "b"]

        ctx.storage.calls.clear()
        await mixin.append_files_history(ctx, _Files.of("c"))
        await mixin.flush_file_history(ctx)
        assert _Files.calls(ctx) == ["read", "update"]
        assert _Files.stored(ctx) == ["a", "b", "c"]

    async def test_a_create_that_fails_after_the_missed_update_is_not_remembered_as_done(
        self, ctx: ModuleContext
    ) -> None:
        mixin = _History()
        ctx.storage.failing["store"] = StorageServiceError("CreateRecord failed: DEADLINE_EXCEEDED")

        await mixin.append_files_history(ctx, _Files.of("a"))
        await mixin.flush_file_history(ctx)
        del ctx.storage.failing["store"]
        await mixin.flush_file_history(ctx)

        assert _Files.calls(ctx) == ["read", "read", "update", "store", "read", "update", "store"]
        assert _Files.stored(ctx) == ["a"]

    async def test_a_threshold_flush_that_fails_does_not_break_the_append_and_is_retried_by_the_next(
        self, ctx: ModuleContext, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("DIGITALKIN_MODULE_FILE_HISTORY_FLUSH_THRESHOLD", "2")
        get_module_settings.cache_clear()  # the context fixture already read the settings
        mixin = _History()
        ctx.storage.failing["update"] = StorageServiceError("UpdateRecord failed: UNAVAILABLE")

        await mixin.append_files_history(ctx, _Files.of("a"))
        await mixin.append_files_history(ctx, _Files.of("b"))
        assert _Files.stored(ctx) is None
        del ctx.storage.failing["update"]
        await mixin.append_files_history(ctx, _Files.of("c"))

        assert _Files.stored(ctx) == ["a", "b", "c"]
        assert _Files.view(await mixin.load_file_history(ctx)) == ["a", "b", "c"]

    async def test_a_record_removed_since_it_was_written_is_written_again_whole(self, ctx: ModuleContext) -> None:
        """``update`` answers None for an absent record; the flush must not stop there."""
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a"))
        await mixin.flush_file_history(ctx)

        assert await ctx.storage.remove("file_history", KEY) is True
        await mixin.append_files_history(ctx, _Files.of("b"))
        await mixin.flush_file_history(ctx)

        assert _Files.stored(ctx) == ["a", "b"]


@pytest.mark.security
class TestMissionIsolation:
    """A handler shared by several missions never writes one mission's files into another's record."""

    async def test_flushing_one_mission_writes_only_its_files_and_leaves_the_other_pending(
        self, ctx: ModuleContext
    ) -> None:
        other = Contexts.build(job_id="task-2", mission_id="missions:m2", storage=HorizonStorage("missions:m2"))
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a1"))
        await mixin.append_files_history(other, _Files.of("b1", "b2"))
        await mixin.append_files_history(ctx, _Files.of("a2"))

        await mixin.flush_file_history(ctx)

        assert _Files.stored(ctx) == ["a1", "a2"]
        assert other.storage.rows == {}
        assert _Files.calls(other) == ["read"]

        await mixin.flush_file_history(other)
        assert _Files.stored(other, OTHER_KEY) == ["b1", "b2"]
        assert _Files.stored(ctx) == ["a1", "a2"]

    async def test_clearing_one_mission_drops_its_memory_only(self, ctx: ModuleContext) -> None:
        other = Contexts.build(job_id="task-2", mission_id="missions:m2", storage=HorizonStorage("missions:m2"))
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a1"))
        await mixin.flush_file_history(ctx)
        await mixin.append_files_history(ctx, _Files.of("a-unflushed"))
        await mixin.append_files_history(other, _Files.of("b-unflushed"))

        mixin.clear_fh_mission_cache(ctx)
        ctx.storage.calls.clear()
        await mixin.flush_file_history(ctx)
        reloaded = await mixin.load_file_history(ctx)
        await mixin.flush_file_history(other)

        assert _Files.calls(ctx) == ["read"]
        assert _Files.view(reloaded) == ["a1"]
        assert _Files.stored(other, OTHER_KEY) == ["b-unflushed"]


@pytest.mark.lifecycle
class TestClear:
    """``clear_fh_mission_cache`` forgets the mission's view and this handler's files, pending count, lock."""

    async def test_a_reloaded_handler_reads_the_record_and_updates_it(self, ctx: ModuleContext) -> None:
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a1"))
        await mixin.flush_file_history(ctx)
        mixin.clear_fh_mission_cache(ctx)
        ctx.storage.calls.clear()

        await mixin.append_files_history(ctx, _Files.of("a2"))
        await mixin.flush_file_history(ctx)

        assert _Files.calls(ctx) == ["read", "read", "update"]
        assert _Files.stored(ctx) == ["a1", "a2"]

    async def test_a_cleared_mission_counts_its_appends_from_zero(
        self, ctx: ModuleContext, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The appends whose files the clear dropped do not count toward the next threshold."""
        monkeypatch.setenv("DIGITALKIN_MODULE_FILE_HISTORY_FLUSH_THRESHOLD", "3")
        get_module_settings.cache_clear()  # the context fixture already read the settings
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("dropped-1"))
        await mixin.append_files_history(ctx, _Files.of("dropped-2"))

        mixin.clear_fh_mission_cache(ctx)
        await mixin.append_files_history(ctx, _Files.of("a"))
        await mixin.append_files_history(ctx, _Files.of("b"))
        assert _Files.stored(ctx) is None
        await mixin.append_files_history(ctx, _Files.of("c"))

        assert _Files.stored(ctx) == ["a", "b", "c"]

    async def test_a_mission_cleared_during_a_failing_flush_is_logged(self, ctx: ModuleContext, sdk_log: Any) -> None:
        """The log of the failure must not raise on the pending count the clear removed."""
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a1"))
        ctx.storage.gates["read"] = asyncio.Event()
        ctx.storage.arrived.clear()
        ctx.storage.failing["read"] = StorageServiceError("GetRecord failed: UNAVAILABLE")
        flush = asyncio.create_task(mixin.flush_file_history(ctx))
        await ctx.storage.arrived.wait()

        mixin.clear_fh_mission_cache(ctx)
        ctx.storage.gates["read"].set()
        await flush

        assert f"Flush of file history {KEY} failed with 0 files pending" in sdk_log.messages(logging.WARNING)

    async def test_a_record_removed_while_the_mission_was_cleared_is_created_again(self, ctx: ModuleContext) -> None:
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a1"))
        await mixin.flush_file_history(ctx)
        mixin.clear_fh_mission_cache(ctx)
        assert await ctx.storage.remove("file_history", KEY) is True

        await mixin.append_files_history(ctx, _Files.of("a2"))
        await mixin.flush_file_history(ctx)

        assert _Files.stored(ctx) == ["a2"]


@pytest.mark.concurrency
class TestConcurrency:
    """Appends and flushes that overlap on a storage that really awaits."""

    async def test_simultaneous_flushes_write_once(self, ctx: ModuleContext) -> None:
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a", "b"))

        await asyncio.gather(*(mixin.flush_file_history(ctx) for _ in range(5)))

        # The load, the flush's read and upsert, then one read checking the write; nothing after.
        assert _Files.calls(ctx) == ["read", "read", "update", "store", "read"]
        assert _Files.stored(ctx) == ["a", "b"]

    async def test_missions_appended_in_parallel_do_not_mix(self) -> None:
        mine = Contexts.build(mission_id="missions:m1", storage=HorizonStorage())
        other = Contexts.build(job_id="task-2", mission_id="missions:m2", storage=HorizonStorage("missions:m2"))
        mixin = _History()
        await mixin.load_file_history(mine)
        await mixin.load_file_history(other)

        # eight appends each: below the flush threshold, so only the mission routing is under test
        await asyncio.gather(
            *(mixin.append_files_history(mine, _Files.of(f"a{index}")) for index in range(8)),
            *(mixin.append_files_history(other, _Files.of(f"b{index}")) for index in range(8)),
        )
        await asyncio.gather(mixin.flush_file_history(mine), mixin.flush_file_history(other))

        assert _Files.stored(mine) == [f"a{index}" for index in range(8)]
        assert _Files.stored(other, OTHER_KEY) == [f"b{index}" for index in range(8)]

    async def test_parallel_first_appends_keep_every_file_and_share_one_load(self, ctx: ModuleContext) -> None:
        """Parallel tool calls each append their file before the history was ever loaded."""
        mixin = _History()

        await asyncio.gather(*(mixin.append_files_history(ctx, _Files.of(f"f{index}")) for index in range(4)))
        await mixin.flush_file_history(ctx)

        assert sorted(_Files.stored(ctx) or []) == ["f0", "f1", "f2", "f3"]
        assert _Files.calls(ctx) == ["read", "read", "update", "store"]

    async def test_a_file_appended_during_a_flush_is_written_by_the_next_flush(self, ctx: ModuleContext) -> None:
        mixin = _History()
        await mixin.append_files_history(ctx, _Files.of("a"))
        ctx.storage.gates["store"] = asyncio.Event()

        flushing = asyncio.create_task(mixin.flush_file_history(ctx))
        await ctx.storage.arrived.wait()
        await mixin.append_files_history(ctx, _Files.of("late"))
        ctx.storage.gates.pop("store").set()
        await flushing
        assert _Files.stored(ctx) == ["a"]
        await mixin.flush_file_history(ctx)

        assert _Files.stored(ctx) == ["a", "late"]

    async def test_a_task_flushing_after_another_keeps_the_other_tasks_files(self) -> None:
        """A HITL resume and a new message run at once on one mission, each with its own handler and stale view."""
        storage = HorizonStorage()
        resume, message = _Files.task(storage, 1), _Files.task(storage, 2)
        first, second = _History(), _History()
        await _Files.seed(resume, _Files.of("old"))
        await first.load_file_history(resume)
        await second.load_file_history(message)

        await first.append_files_history(resume, _Files.of("from-resume"))
        await first.flush_file_history(resume)
        await second.append_files_history(message, _Files.of("from-message"))
        await second.flush_file_history(message)
        await first.append_files_history(resume, _Files.of("resume-2"))
        await first.flush_file_history(resume)

        assert sorted(_Files.stored(resume) or []) == ["from-message", "from-resume", "old", "resume-2"]

    async def test_a_file_appended_as_the_filesystem_returns_it_is_not_written_again_by_the_stop_flush(
        self, ctx: ModuleContext, sdk_log: Any
    ) -> None:
        """Ada appends the ``FilesystemRecord`` that ``get_file`` returns; the record reads back as ``FileMetadata``."""
        mixin = _History()
        record = FilesystemRecord(
            id="files:1",
            name="note.txt",
            type=FileType.DOCUMENT,
            content_type="text/plain",
            size_bytes=48,
            context="missions:m1",
            status="ACTIVE",
            content=None,
        )
        await mixin.append_files_history(ctx, [record])
        await mixin.flush_file_history(ctx)  # the flush after ``handle``
        ctx.storage.calls.clear()  # type: ignore[attr-defined]

        await mixin.flush_file_history(ctx)  # the one ``stop()`` runs

        assert _Files.calls(ctx) == ["read"]
        assert sdk_log.messages(logging.WARNING) == []

    async def test_the_stop_flush_writes_again_the_files_a_crossing_flush_dropped(self, sdk_log: Any) -> None:
        """Two tasks end at once (``_base_module.py`` flushes after ``handle``), then each ``stop()`` flushes.

        Both flushes read the record before either writes, so the second write drops the first one's
        file. The stop flush, with nothing appended since, reads the record and writes the file again.
        """
        storage = HorizonStorage()
        resume, message = _Files.task(storage, 1), _Files.task(storage, 2)
        first, second = _History(), _History()
        await _Files.seed(resume, _Files.of("old"))
        await first.append_files_history(resume, _Files.of("from-resume"))
        await second.append_files_history(message, _Files.of("from-message"))
        storage.gates["update"] = asyncio.Event()
        flushes = asyncio.gather(first.flush_file_history(resume), second.flush_file_history(message))
        await storage.arrived.wait()
        await asyncio.sleep(0.01)  # both read the record before either writes
        storage.gates.pop("update").set()
        await flushes
        assert _Files.stored(resume) == ["old", "from-message"]
        storage.calls.clear()

        await first.flush_file_history(resume)
        await second.flush_file_history(message)

        assert sorted(_Files.stored(resume) or []) == ["from-message", "from-resume", "old"]
        assert [operation for operation, _ in storage.calls] == ["read", "update", "read"]
        assert sdk_log.messages(logging.WARNING) == [
            f"File history {KEY} no longer holds files ['from-resume'] of this task, writing them again"
        ]
        assert sorted(_Files.view(await _History().load_file_history(_Files.task(storage, 3)))) == [
            "from-message",
            "from-resume",
            "old",
        ]

    async def test_flushes_crossing_in_one_round_trip_lose_the_first_write_until_its_next_flush(self) -> None:
        """No compare-and-set on the service: the documented window, closed by the next flush of the loser."""
        storage = HorizonStorage()
        resume, message = _Files.task(storage, 1), _Files.task(storage, 2)
        first, second = _History(), _History()
        await _Files.seed(resume, _Files.of("old"))
        await first.append_files_history(resume, _Files.of("from-resume"))
        await second.append_files_history(message, _Files.of("from-message"))
        storage.gates["update"] = asyncio.Event()

        flushes = asyncio.gather(first.flush_file_history(resume), second.flush_file_history(message))
        await storage.arrived.wait()
        await asyncio.sleep(0.01)  # both read the record before either writes
        storage.gates.pop("update").set()
        await flushes
        assert _Files.stored(resume) == ["old", "from-message"]

        await first.append_files_history(resume, _Files.of("resume-2"))
        await first.flush_file_history(resume)

        assert sorted(_Files.stored(resume) or []) == ["from-message", "from-resume", "old", "resume-2"]


class _Input:
    protocol: Literal["test"] = "test"


class _Output:
    pass


class _GoodTrigger(TriggerHandler):
    """User handler that calls ``super().__init__()``."""

    protocol = "test"
    description: ClassVar[str] = ""
    input_format = _Input
    output_format = _Output

    async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
        """Not run by these tests."""


class _BadTrigger(_GoodTrigger):
    """User handler that forgets ``super().__init__()``: the production bug this state guards against."""

    def __init__(self, context: ModuleContext) -> None:
        self.marker = context.session.mission_id


@pytest.mark.regression
class TestHandlerInit:
    """The history works through a real ``TriggerHandler``, even one whose ``__init__`` chain is broken."""

    @pytest.mark.parametrize("handler_cls", [_GoodTrigger, _BadTrigger])
    async def test_a_handler_appends_and_flushes_whatever_its_init_did(
        self, ctx: ModuleContext, handler_cls: type[TriggerHandler]
    ) -> None:
        handler = handler_cls(ctx)

        await handler.flush_file_history(ctx)
        handler.clear_fh_mission_cache(ctx)
        await handler.append_files_history(ctx, _Files.of("a"))
        await handler.flush_file_history(ctx)

        assert _Files.stored(ctx) == ["a"]

    async def test_two_handlers_with_a_broken_init_do_not_share_one_history(self, ctx: ModuleContext) -> None:
        """The lazy state must land on the instance: a class-level dict would merge every task's files."""
        other = Contexts.build(job_id="task-2", mission_id="missions:m2", storage=HorizonStorage("missions:m2"))
        first, second = _BadTrigger(ctx), _BadTrigger(other)

        await first.append_files_history(ctx, _Files.of("mine"))
        mine_again = _BadTrigger(ctx)
        history = await mine_again.load_file_history(ctx)
        await second.append_files_history(other, _Files.of("theirs"))

        assert history.files == []
        assert [file.id for file in (await first.load_file_history(ctx)).files] == ["mine"]
        assert FileHistoryMixin._fh_cache is None
        assert first._fh_cache is not second._fh_cache
