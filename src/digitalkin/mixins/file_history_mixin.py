"""Context mixins providing ergonomic access to service strategies.

This module provides mixins that wrap service strategy calls with cleaner APIs,
following Django/FastAPI patterns where context is passed explicitly to each method.
"""

import asyncio

from digitalkin.logger import logger
from digitalkin.mixins.logger_mixin import LoggerMixin
from digitalkin.mixins.storage_mixin import StorageMixin
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.services.filesystem import FileMetadata
from digitalkin.models.services.storage import FileHistory
from digitalkin.models.settings.module import get_module_settings


class FileHistoryMixin(StorageMixin, LoggerMixin):
    """Mixin providing file history operations through storage strategy.

    File histories are cached in memory after first load to avoid redundant
    gRPC reads; concurrent first loads of a mission share one read.

    Writes are batched: files accumulate in the cache and are flushed when
    the batch threshold is reached or flush_file_history() is called.

    Layout: one record per mission, ``{history_key}``: the storage service keeps at most 10 records
    per collection and 50 per mission, so a record per task would be refused from the 11th task on.
    Several tasks of a mission write that record, each through its own handler (a HITL resume and a
    new message run at once), and the service has no compare-and-set. So a flush reads the record
    again right before its write and merges by file id: this handler's entries win, then the stored
    ones, then the rest of its view. Two flushes within the same round trip can still drop the
    entries of the first writer. So a write leaves the handler pending: its next flush (at the latest
    the one ``stop()`` runs) reads the record again and writes only if one of its entries is missing.
    A write landing after that last read can still drop them.

    Cost: one read per mission and handler for the view, one read and one update per flush, and one
    read by the flush after the last write.
    """

    FILE_HISTORY_COLLECTION = "file_history"
    FILE_HISTORY_RECORD_ID = "full_file_history"

    # Sentinel for lazy init — guards against broken super().__init__() chains
    _fh_cache: dict[str, FileHistory] = None  # type: ignore[assignment]
    _fh_own: dict[str, dict[str, FileMetadata]]
    _fh_dirty: dict[str, int]
    _fh_locks: dict[str, asyncio.Lock]

    def __init__(self) -> None:
        """Initialize file history state."""
        super().__init__()
        self._ensure_fh_state()

    def _ensure_fh_state(self) -> None:
        """Idempotent state initialization (defensive against broken __init__ chains)."""
        if self._fh_cache is not None:
            return
        self._fh_cache = {}
        self._fh_own = {}
        self._fh_dirty = {}
        self._fh_locks = {}

    def _get_fh_history_key(self, context: ModuleContext) -> str:
        """Get session-specific history key.

        Returns:
            Unique history key for the current session.
        """
        mission_id = context.session.mission_id or "default"
        return f"{self.FILE_HISTORY_RECORD_ID}_{mission_id}"

    async def _load_fh_key(self, context: ModuleContext, history_key: str) -> FileHistory:
        """Return the cached view of a mission, read from storage once.

        Args:
            context: Module context containing storage strategy.
            history_key: History key of the mission.

        Returns:
            The cached file history, one entry per file id (the later entry of a file wins).

        Raises:
            StorageServiceError: When the storage read fails; nothing is cached.
        """
        self._ensure_fh_state()
        if history_key not in self._fh_cache:
            async with self._fh_locks.setdefault(history_key, asyncio.Lock()):
                if history_key in self._fh_cache:
                    # TODO(validate): FILE-HISTORY-ONE-LOAD parallel first appends of a mission share one history
                    self.log_debug(
                        context, "[VALIDATE FILE-HISTORY-ONE-LOAD] %s loaded by a concurrent call", history_key
                    )
                    return self._fh_cache[history_key]
                record = await self.read_storage(context, self.FILE_HISTORY_COLLECTION, history_key)
                files = [] if record is None else FileHistory.model_validate(record.data).files
                self._fh_cache[history_key] = FileHistory(files=list({entry.id: entry for entry in files}.values()))
        return self._fh_cache[history_key]

    async def load_file_history(self, context: ModuleContext) -> FileHistory:
        """Load file history for the current session.

        Returns cached history on subsequent calls to avoid gRPC reads. A failed
        load is not cached: the next call reads again.

        Args:
            context: Module context containing storage strategy.

        Returns:
            File history object, empty if none exists or loading fails.
        """
        history_key = self._get_fh_history_key(context)
        try:
            return await self._load_fh_key(context, history_key)
        except Exception:
            # TODO(validate): FILE-HISTORY-LOAD-FAILED an unreadable history answers empty and is read again next call
            logger.warning(
                "[VALIDATE FILE-HISTORY-LOAD-FAILED] File history %s unreadable, answered empty and not cached",
                history_key,
                exc_info=True,
                extra=context.session.current_ids(),
            )
            return FileHistory(files=[])

    async def append_files_history(self, context: ModuleContext, files: list[FileMetadata]) -> None:
        """Append files to file history.

        Files are added to the in-memory cache immediately. A storage
        write is deferred until the pending files reach the batch threshold (default 10,
        env: DIGITALKIN_MODULE_FILE_HISTORY_FLUSH_THRESHOLD) or flush_file_history().

        Args:
            context: Module context containing storage strategy.
            files: Files to append.

        Raises:
            StorageServiceError: When the history cannot be read from storage; the files are not recorded.
        """
        history_key = self._get_fh_history_key(context)
        view = (await self._load_fh_key(context, history_key)).files
        own = self._fh_own.setdefault(history_key, {})
        for entry in files:
            own[entry.id] = entry
            for index, known in enumerate(view):
                if known.id == entry.id:
                    view[index] = entry
                    break
            else:
                view.append(entry)

        pending = self._fh_dirty.get(history_key, 0) + len(files)
        self._fh_dirty[history_key] = pending

        threshold = get_module_settings().file_history_flush_threshold
        if pending >= threshold:
            # TODO(validate): FILE-HISTORY-ENTRY-THRESHOLD the threshold counts pending files, not append calls
            self.log_debug(
                context,
                "[VALIDATE FILE-HISTORY-ENTRY-THRESHOLD] %s: %d pending files reach the threshold %d",
                history_key,
                pending,
                threshold,
            )
            await self._flush_fh_key(context, history_key)

    async def flush_file_history(self, context: ModuleContext) -> None:
        """Flush this handler's pending files of context's mission to storage.

        Only flushes the record of context's mission, preventing cross-mission
        contamination when handlers are shared.

        Args:
            context: Module context containing storage strategy.
        """
        self._ensure_fh_state()
        history_key = self._get_fh_history_key(context)
        if history_key in self._fh_dirty:
            await self._flush_fh_key(context, history_key)

    async def _flush_fh_key(self, context: ModuleContext, history_key: str) -> None:
        """Merge this handler's entries into the mission record read right before the write, then upsert it.

        The view takes the merged entries, so files another task stored meanwhile appear in it too.
        Files appended while the write is in flight stay pending for the next flush. After a write the
        handler stays pending with no file: the next flush only checks that the record still holds
        every entry of this handler, and writes them again if another task's write dropped one.
        """
        async with self._fh_locks.setdefault(history_key, asyncio.Lock()):
            if history_key not in self._fh_dirty:
                return

            # TODO(validate): FILE-HISTORY-UPSERT a flush whose update finds no record creates it again
            self.log_debug(
                context, "[VALIDATE FILE-HISTORY-UPSERT] Flushing file history %s through upsert", history_key
            )
            flushed = self._fh_dirty[history_key]
            view = self._fh_cache[history_key].files
            own = self._fh_own[history_key]
            try:  # ruff: ignore[too-many-statements-in-try-clause]
                stored = await self.read_storage(context, self.FILE_HISTORY_COLLECTION, history_key)
                others = {} if stored is None else {e.id: e for e in FileHistory.model_validate(stored.data).files}
                view[:] = {**{entry.id: entry for entry in view}, **others, **own}.values()
                # By id: an entry the filesystem returned (``FilesystemRecord``) reads back as ``FileMetadata``.
                missing = [file_id for file_id in own if file_id not in others]
                if not missing and not self._fh_dirty[history_key]:
                    del self._fh_dirty[history_key]
                    return
                if missing and not flushed:
                    # TODO(validate): FILE-HISTORY-REWRITTEN entries another task's write dropped are written again
                    logger.warning(
                        "[VALIDATE FILE-HISTORY-REWRITTEN] %s: own entries %s missing from the stored record,"
                        " written again",
                        history_key,
                        missing,
                        extra=context.session.current_ids(),
                    )
                # TODO(validate): FILE-HISTORY-MISSION-RECORD one record per mission, read again before each write
                logger.info(
                    "[VALIDATE FILE-HISTORY-MISSION-RECORD] %s: %d stored and %d own entries written as %d",
                    history_key,
                    len(others),
                    len(own),
                    len(view),
                    extra=context.session.current_ids(),
                )
                await self.upsert_storage(
                    context, self.FILE_HISTORY_COLLECTION, history_key, FileHistory(files=view).model_dump()
                )
            except Exception:
                logger.warning("Failed to flush file history for %s, continuing", history_key, exc_info=True)
                return  # leave dirty for retry on next flush

            # Pending even with no file left: the next flush checks the write was not dropped by another one.
            pending = self._fh_dirty[history_key] - flushed
            self._fh_dirty[history_key] = pending
            if pending > 0:
                # TODO(validate): FILE-HISTORY-LATE-APPEND files appended during a flush are written by the next one
                self.log_debug(
                    context,
                    "[VALIDATE FILE-HISTORY-LATE-APPEND] %s: %d files appended during the flush stay pending",
                    history_key,
                    pending,
                )

    def clear_fh_mission_cache(self, context: ModuleContext) -> None:
        """Remove a mission's view and this handler's pending state from in-memory caches after flush.

        Args:
            context: Module context identifying the mission to clear.
        """
        self._ensure_fh_state()
        history_key = self._get_fh_history_key(context)
        self._fh_cache.pop(history_key, None)
        self._fh_own.pop(history_key, None)
        self._fh_dirty.pop(history_key, None)
        self._fh_locks.pop(history_key, None)
