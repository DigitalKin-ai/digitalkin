"""This module implements the default storage strategy."""

import datetime as dt
import json
import tempfile
import uuid
from pathlib import Path
from typing import Any

from pydantic import BaseModel
from typing_extensions import deprecated

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.logger import logger
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import DataType, Visibility
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.storage_strategy import (
    StorageRecord,
    StorageStrategy,
)


@deprecated(
    "DefaultStorage is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcStorage)"
)
class DefaultStorage(StorageStrategy):
    """Deprecated: no longer kept equal to the storage service; use GrpcStorage.

    Persist records in local JSON files for quick local development.

    Mission records live in `<mission_id>_<name>.json`, setup-version records in
    `<setup_version_id>_<name>.json`, read by every mission of that setup version.
    A file is a JSON list of StorageRecord fields (an older file: an object of them).
    A payload goes through JSON as through the service: dumped by alias, every number read
    back as a `Struct` double. The service's database layer also rewrites a payload, which is
    not imitated here: it drops null fields and null list items, strips control characters
    from strings, and turns a list held in a list held in a list into an object keyed by index.

    Each save rewrites a file whole from this instance's memory. The setup-version file, written
    by every mission of the setup version, is read again before each read and write of that
    scope, so a write keeps the records other missions stored. The mission file has a single
    writer: two instances writing it (two modules of a mission run from the same directory)
    keep only the last writer's view. An entry this instance cannot load (another module's
    collection, a payload its schema now refuses) is written back as it was read. A file
    that holds no list of records is moved aside to `<file>.<UTC time>.bak`, never overwritten.
    A write under the read-only USERS scope is refused, so a USERS listing is empty here.
    """

    def _as_stored(self, collection: str, data: BaseModel) -> BaseModel:
        """Return a payload after its JSON round trip, refusing an empty one as the storage service does.

        The rewrites of the service's database layer (see the class docstring) are not applied.

        Args:
            collection: The collection the payload belongs to.
            data: The validated payload.

        Returns:
            A new model validated from the payload dumped as JSON by alias, every number read as a double.

        Raises:
            StorageServiceError: If the payload dumps to an object without any field.
        """
        payload = json.loads(
            data.model_dump_json(by_alias=True), parse_int=self._struct_number, parse_float=self._struct_number
        )
        if not payload:
            # TODO(validate): LOCAL-STORAGE-EMPTY-PAYLOAD an empty payload is refused locally as by the service
            logger.warning("[VALIDATE LOCAL-STORAGE-EMPTY-PAYLOAD] %s payload refused: empty", collection)
            msg = f"{collection}: [INVALID_ARGUMENT] Data cannot be empty"
            raise StorageServiceError(msg)
        # TODO(validate): LOCAL-STORAGE-PAYLOAD an enum, datetime or aliased payload saves and reloads; numbers as gRPC
        logger.debug("[VALIDATE LOCAL-STORAGE-PAYLOAD] %s payload round-tripped through JSON", collection)
        return self._validate_data(collection, payload)

    def _reload(self, context: str) -> None:
        """Read the setup-version file again before a read or write of that scope.

        Every mission of the setup version rewrites that file whole, so the records in memory are
        replaced by those on disk: a write then keeps what other missions stored since.

        Args:
            context: Owner context of the coming read or write; only the setup-version one is read again.
        """
        if context != self.setup_version_id:
            return
        for key in [key for key in self.storage if key[0] == context]:
            del self.storage[key]
        self.unloaded[self.setup_storage_file] = []
        self._load_from_file(self.setup_storage_file)
        # TODO(validate): LOCAL-STORAGE-SETUP-MERGE two missions of one setup version keep each other's setup records
        logger.debug("[VALIDATE LOCAL-STORAGE-SETUP-MERGE] %s read again", self.setup_storage_file)

    def _load_from_file(self, path: Path) -> None:
        """Load the records of one storage file.

        An entry that does not load (unregistered collection, payload the current schema refuses)
        is logged with its content and kept as read, to be written back with the file; the rest
        of the file loads. A file that holds no list of records is moved aside to a `.bak` file.

        Args:
            path: The storage file to read.
        """
        if not path.exists():
            return
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            logger.exception("Failed to load default storage file %s", path)
            raw = None
        rows = list(raw.values()) if isinstance(raw, dict) else raw
        if not isinstance(rows, list):
            backup = path.with_name(f"{path.name}.{dt.datetime.now(dt.UTC):%Y%m%dT%H%M%S%fZ}.bak")
            path.replace(backup)
            # TODO(validate): LOCAL-STORAGE-DAMAGED-FILE a damaged storage file is moved to .bak, never overwritten
            logger.error("[VALIDATE LOCAL-STORAGE-DAMAGED-FILE] %s holds no list of records, moved to %s", path, backup)
            return
        for rd in rows:
            try:
                record = StorageRecord(
                    context=rd["context"],
                    collection=rd["collection"],
                    record_id=rd["record_id"],
                    data=self.config[rd["collection"]].model_validate(rd["data"]),
                    data_type=DataType[rd["data_type"]],
                    visibility=Visibility[rd["visibility"]] if rd.get("visibility") else Visibility.UNSPECIFIED,
                    creation_date=dt.datetime.fromisoformat(rd["creation_date"]) if rd.get("creation_date") else None,
                    update_date=dt.datetime.fromisoformat(rd["update_date"]) if rd.get("update_date") else None,
                    storage_id=rd.get("storage_id", ""),
                )
            except Exception as exc:
                # TODO(validate): LOCAL-STORAGE-ENTRY-KEPT an entry this instance cannot load survives its next save
                logger.warning(
                    "[VALIDATE LOCAL-STORAGE-ENTRY-KEPT] Entry %s of %s not loaded (%s), kept as read: %d bytes",
                    (rd.get("collection"), rd.get("record_id")) if isinstance(rd, dict) else type(rd).__name__,
                    path,
                    type(exc).__name__,
                    len(json.dumps(rd, default=str)),
                )
                self.unloaded[path].append(rd)
                continue
            self.storage[record.context, record.collection, record.record_id] = record

    def _save_to_file(self, context: str) -> None:
        """Atomically write the file holding the records of `context` back to disk as JSON.

        The entries of the file this instance did not load come first, as they were read, so a
        record written since under the same key wins at the next load.

        Args:
            context: Owner context of the changed records; setup-version records have their own file.
        """
        setup = context == self.setup_version_id
        path = self.setup_storage_file if setup else self.storage_file
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            delete=False,
            dir=str(path.parent),
            suffix=".tmp",
        ) as temp:
            try:
                json.dump(
                    [
                        *self.unloaded[path],
                        *(
                            {
                                "context": record.context,
                                "collection": record.collection,
                                "record_id": record.record_id,
                                "storage_id": record.storage_id,
                                "data_type": record.data_type.name,
                                "visibility": record.visibility.name,
                                "data": record.data.model_dump(mode="json", by_alias=True),
                                "creation_date": record.creation_date.isoformat() if record.creation_date else None,
                                "update_date": record.update_date.isoformat() if record.update_date else None,
                            }
                            for record in self.storage.values()
                            if (record.context == self.setup_version_id) == setup
                        ),
                    ],
                    temp,
                    indent=2,
                )
                temp.flush()
                Path(temp.name).replace(path)
            except Exception:
                logger.exception("Unexpected error saving storage")
                Path(temp.name).unlink(missing_ok=True)
        # TODO(validate): LOCAL-STORAGE-FILES setup-version records sit in their own file and keep storage_id on reload
        logger.debug("[VALIDATE LOCAL-STORAGE-FILES] %s written", path)

    async def _store(self, record: StorageRecord) -> StorageRecord:
        """Create a record, or replace the one stored under its key, and persist to file.

        An upsert, like the service's CreateRecord: a replaced record keeps its ``storage_id`` and
        creation date and takes the new payload, data type and scope (UNSPECIFIED is PRIVATE).

        Args:
            record: The record to store

        Returns:
            A copy of the stored record.

        Raises:
            PermissionDeniedError: If the record is written under the read-only cross-owner USERS scope.
            StorageServiceError: If the payload is empty.
        """
        if record.context == f"{Context.USERS.value}:":
            # TODO(validate): LOCAL-STORAGE-READ-ONLY-SCOPE a write under USERS is refused, lists nothing
            logger.warning(
                "[VALIDATE LOCAL-STORAGE-READ-ONLY-SCOPE] %s:%s refused under read-only %s",
                record.collection,
                record.record_id,
                record.context,
            )
            msg = f"{record.context} is a read-only cross-owner scope: {record.collection}:{record.record_id}"
            raise PermissionDeniedError(msg)
        self._reload(record.context)
        key = (record.context, record.collection, record.record_id)
        record.data = self._as_stored(record.collection, record.data)
        if record.visibility is Visibility.UNSPECIFIED:
            # TODO(validate): LOCAL-STORAGE-DEFAULT-SCOPE a record stored without a scope is PRIVATE
            logger.debug(
                "[VALIDATE LOCAL-STORAGE-DEFAULT-SCOPE] %s:%s stored PRIVATE", record.collection, record.record_id
            )
            record.visibility = Visibility.PRIVATE
        now = dt.datetime.now(dt.UTC)
        replaced = self.storage.get(key)
        if replaced is None:
            record.creation_date = now
            record.storage_id = f"storage:{uuid.uuid4()}"
        else:
            # TODO(validate): LOCAL-STORAGE-UPSERT a store of an existing key replaces the record, as on the service
            logger.info("[VALIDATE LOCAL-STORAGE-UPSERT] %s replaced by a store", key)
            record.creation_date = replaced.creation_date
            record.storage_id = replaced.storage_id
        record.update_date = now
        self.storage[key] = record
        self._save_to_file(record.context)
        logger.debug("Stored %s", key)
        return record.model_copy(deep=True)

    async def _read(self, collection: str, record_id: str, context: str, storage_id: str = "") -> StorageRecord | None:
        """Get a record from the database scoped to a specific context.

        Args:
            collection: The unique name to retrieve data for
            record_id: The unique ID of the record
            context: Resolved owner context scoping the lookup.
            storage_id: Address a specific stored record; a mismatch reads as absent.

        Returns:
            StorageRecord: A copy of the corresponding record
        """
        self._reload(context)
        record = self.storage.get((context, collection, record_id))
        if record is None or (storage_id and record.storage_id != storage_id):
            return None
        # TODO(validate): LOCAL-STORAGE-COPY changing a returned record leaves the stored one as it was
        logger.debug("[VALIDATE LOCAL-STORAGE-COPY] %s:%s read as a copy", collection, record_id)
        return record.model_copy(deep=True)

    async def _update(
        self,
        collection: str,
        record_id: str,
        data: BaseModel,
        context: str,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord | None:
        """Update a record in the database scoped to a specific context.

        Args:
            collection: The unique name to retrieve data for
            record_id: The unique ID of the record
            data: The data to modify
            context: Resolved owner context scoping the update.
            visibility: New read-access scope; UNSPECIFIED leaves it unchanged.

        Returns:
            StorageRecord: A copy of the modified record

        Raises:
            StorageServiceError: If the payload is empty.
        """
        self._reload(context)
        key = (context, collection, record_id)
        record = self.storage.get(key)
        if record is None:
            return None
        record.data = self._as_stored(collection, data)
        if visibility is not Visibility.UNSPECIFIED:
            record.visibility = visibility
        record.update_date = dt.datetime.now(dt.UTC)
        self._save_to_file(context)
        logger.debug("Modified %s", key)
        return record.model_copy(deep=True)

    async def _remove(self, collection: str, record_id: str, context: str) -> bool:
        """Delete a record from the database scoped to a specific context.

        Args:
            collection: The unique name to retrieve data for
            record_id: The unique ID of the record
            context: Resolved owner context scoping the deletion.

        Returns:
            bool: True if the record was removed, False otherwise
        """
        self._reload(context)
        key = (context, collection, record_id)
        if self.storage.pop(key, None) is None:
            return False
        self._save_to_file(context)
        logger.debug("Removed %s", key)
        return True

    async def _list(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> list[StorageRecord]:
        """List records in a collection scoped to a specific context.

        Args:
            collection: The unique name to retrieve data for
            context: Resolved owner context scoping the listing.
            visibilities: Optional read-access scopes to filter by (None = no filter).
            record_id: Restrict to this record id; empty means no filter.
            limit: Max records to return (``list`` caps it at 100, as the service does); 0 applies the
                service default of 20.
            offset: Records to skip before returning results.

        Returns:
            Copies of the storage records

        Raises:
            ValueError: If limit or offset is negative, a page the service refuses.
        """
        if limit < 0 or offset < 0:
            # TODO(validate): LOCAL-STORAGE-PAGE a negative limit or offset is refused instead of cutting from the end
            logger.warning(
                "[VALIDATE LOCAL-STORAGE-PAGE] %s page refused: limit=%d offset=%d", collection, limit, offset
            )
            msg = f"Invalid page for {collection}: limit={limit} offset={offset} (neither may be negative)"
            raise ValueError(msg)
        self._reload(context)
        records = [
            record
            for record in self.storage.values()
            if record.context == context
            and record.collection == collection
            and (not record_id or record.record_id == record_id)
            and (not visibilities or record.visibility in visibilities)
        ]
        return [record.model_copy(deep=True) for record in records[offset : offset + (limit or 20)]]

    async def _remove_collection(self, collection: str, context: str) -> bool:
        """Wipe a collection scoped to a specific context.

        Args:
            collection: The unique name to retrieve data for
            context: Resolved owner context scoping the wipe.

        Returns:
            bool: True if the collection was removed, False otherwise
        """
        self._reload(context)
        to_delete = [key for key in self.storage if key[0] == context and key[1] == collection]
        for key in to_delete:
            del self.storage[key]
        self._save_to_file(context)
        # TODO(validate): LOCAL-STORAGE-FILES a collection whose name extends another one is left out of its removal
        logger.debug("[VALIDATE LOCAL-STORAGE-FILES] Removed collection %s: %s", collection, to_delete)
        return True

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        config: dict[str, type[BaseModel]],
        storage_file_path: str = "local_storage",
    ) -> None:
        """Initialize the storage."""
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id, config=config)
        self.storage_file_path = f"{self.mission_id}_{storage_file_path}.json"
        self.storage_file = Path(self.storage_file_path)
        self.setup_storage_file = Path(f"{self.setup_version_id}_{storage_file_path}.json")
        self.storage: dict[tuple[str, str, str], StorageRecord] = {}
        # Entries of each file this instance could not load, written back as read.
        self.unloaded: dict[Path, list[Any]] = {self.storage_file: [], self.setup_storage_file: []}
        self._load_from_file(self.storage_file)
        moved = any(record.context == self.setup_version_id for record in self.storage.values())
        self._load_from_file(self.setup_storage_file)
        if moved:
            # An older mission file kept the setup-version records: move them to the setup-version file.
            self._save_to_file(self.setup_version_id)
            self._save_to_file(self.mission_id)
