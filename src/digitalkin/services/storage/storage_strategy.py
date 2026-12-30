"""This module contains the abstract base class for storage strategies."""

import asyncio
import datetime as dt
from abc import ABC, abstractmethod
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, Field, ValidationError

from digitalkin.logger import logger
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import DataType, Visibility
from digitalkin.services.base_strategy import BaseStrategy


class StorageRecord(BaseModel):
    """A single record stored in a collection, with metadata."""

    context: str = Field(..., description="Owner context (`missions:<id>` or `setup_versions:<id>`)")
    collection: str = Field(..., description="Logical collection name")
    record_id: str = Field(..., description="Unique ID of this record in its collection")
    data_type: DataType = Field(default=DataType.OUTPUT, description="Category of the data of this record")
    visibility: Visibility = Field(
        default=Visibility.UNSPECIFIED,
        description="Read-access scope of this record (UNSPECIFIED = storage-service default)",
    )
    data: BaseModel = Field(..., description="The typed payload of this record")
    creation_date: dt.datetime | None = Field(default=None, description="When this record was first created")
    update_date: dt.datetime | None = Field(default=None, description="When this record was last modified")
    storage_id: str = Field(
        default="", description="Service-assigned `storage:<id>` for this record; empty until stored"
    )


class StorageStrategy(BaseStrategy, ABC):
    """Define CRUD + list/remove-collection against a collection/record store.

    Records are scoped by a `context` string (the proto field), which is either
    `self.mission_id` (mission scope, the default) or `self.setup_version_id`
    (setup-version scope). Both attributes are expected to already contain the
    full prefix (`missions:<id>` / `setup_versions:<id>`).

    Public methods accept a `context: Context` kind (default `Context.MISSIONS`);
    internally we resolve it to the matching context string and pass that to the
    abstract `_store/_read/_update/_remove/_list/_remove_collection`.
    `Context.USERS` is a read-only cross-owner scope, usable only for listing.
    `Context.UNSPECIFIED` and `Context.ORGANIZATIONS` name no storage scope (the storage
    service refuses both), so they raise `ValueError` before any call.

    The storage service keeps at most 10 records per collection and 50 per mission for each
    owner, and a payload of at most 4 MiB of JSON by default; it refuses an empty payload.

    `Context.SETUP` on the storage service:

    - A write goes to the current version of the setup the task's mission runs, whichever module
      writes; a read goes to the current version of the setup named in `x-setup-id`, which the SDK
      stamps with the calling module's own setup. A tool module run inside an archetype's mission
      therefore writes under the archetype's setup and reads under its own: it does not read back
      its own SETUP writes.
    - A chat mission cannot create a SETUP record (`store`, or `upsert` of an absent key) nor
      remove a SETUP collection: both raise `PermissionDeniedError`. Its `update` and `remove` of
      an existing SETUP record are not refused by that rule; the record owner's access applies.
    - Every SETUP record is stored PUBLIC, whatever scope is asked.
    - Each user writing a key holds a record of their own under it. `read` returns one of them,
      picked in no set order, and `update` or `upsert` of a record another user owns is refused
      with `PermissionDeniedError`. A module used by several users should not share a SETUP key.

    `DefaultStorage` keys SETUP records by this strategy's `setup_version_id`, one record per key.
    """

    def _resolve_context(self, context: Context) -> str:
        """Resolve a context kind to its storage context string.

        MISSIONS/SETUP map to the owner contexts this strategy was built with. USERS
        (read-only cross-owner) holds no concrete id here, so it returns the kind-only
        marker `user:`; the storage service resolves the id from the request metadata.

        Args:
            context: The context kind to resolve.

        Returns:
            The context string: `missions:<id>`, `setup_versions:<id>` or `user:`.

        Raises:
            ValueError: For `Context.UNSPECIFIED` and `Context.ORGANIZATIONS`, which the storage service refuses.
        """
        match context:
            case Context.MISSIONS:
                return self.mission_id
            case Context.SETUP:
                return self.setup_version_id
            case Context.USERS:
                return f"{context.value}:"
            case _:
                # TODO(validate): STORAGE-CONTEXT-REFUSED UNSPECIFIED/ORGANIZATIONS raise ValueError, no RPC is sent
                logger.warning("[VALIDATE STORAGE-CONTEXT-REFUSED] storage context %s refused", context.name)
                msg = f"Storage has no {context.name} context: use MISSIONS, SETUP or (listing only) USERS"
                raise ValueError(msg)

    def _validate_data(self, collection: str, data: dict[str, Any]) -> BaseModel:
        """Validate data against the model schema for the given key.

        Args:
            collection: The unique name for the record type
            data: The data to validate

        Returns:
            A validated model instance

        Raises:
            ValueError: If the key has no associated model or validation fails
        """
        model_cls = self.config.get(collection)
        if not model_cls:
            msg = f"No schema registered for collection '{collection}'"
            raise ValueError(msg)

        try:
            return model_cls.model_validate(data)
        except Exception as e:
            # Field paths and reasons only: pydantic's own text quotes the input, which the caller logs or shows.
            reason = (
                "; ".join(
                    f"{'.'.join(map(str, error['loc'])) or 'data'}: {error['msg']}"
                    for error in e.errors(include_url=False, include_input=False)
                )
                if isinstance(e, ValidationError)
                else type(e).__name__
            )
            msg = f"Validation failed for '{collection}': {reason}"
            raise ValueError(msg) from e

    @staticmethod
    def _create_storage_record(
        collection: str,
        record_id: str,
        validated_data: BaseModel,
        data_type: DataType,
        context: str,
        visibility: Visibility,
    ) -> StorageRecord:
        """Create a storage record stamped with the given context.

        Args:
            collection: The unique name for the record type
            record_id: The unique ID for the record
            validated_data: The validated data model
            data_type: The type of data
            context: Owner context to stamp on the record (mission or setup-version).
            visibility: Read-access scope for the record.

        Returns:
            A complete storage record with metadata
        """
        return StorageRecord(
            context=context,
            collection=collection,
            record_id=record_id,
            data=validated_data,
            data_type=data_type,
            visibility=visibility,
        )

    @staticmethod
    def _struct_number(value: float | str) -> int | float:
        """Return a payload number as the storage service hands it back.

        The service keeps every payload number as a double (protobuf ``Struct``). A whole number below
        2**53 in magnitude (the integers a double holds exactly and alone) reads back as int, any other
        as float: ±2**53 is also what ±(2**53 + 1) is stored as, so it may not be the number written.

        Args:
            value: The number, or its JSON text.

        Returns:
            The number as int or float.
        """
        number = float(value)
        if abs(number) == 2**53:
            # TODO(validate): STRUCT-SAFE-INT ±2**53 read from a Struct is a float, every whole number below it an int
            logger.debug("[VALIDATE STRUCT-SAFE-INT] %r read as a float: it may stand for its odd neighbour", number)
        return int(number) if number.is_integer() and abs(number) < 2**53 else number

    @abstractmethod
    async def _store(self, record: StorageRecord) -> StorageRecord:
        """Create a record, or replace the one stored under its key.

        Args:
            record: The record to store (context is encoded in record.context)

        Returns:
            The stored record.
        """

    @abstractmethod
    async def _read(self, collection: str, record_id: str, context: str, storage_id: str = "") -> StorageRecord | None:
        """Get records from storage scoped to a specific context.

        Args:
            collection: The unique name to retrieve data for
            record_id: The unique ID of the record
            context: Resolved owner context (e.g. `missions:<mission_id>` or `setup_versions:<setup_version_id>`).
            storage_id: Address a specific stored revision; empty lets the service pick.

        Returns:
            A storage record with validated data
        """

    @abstractmethod
    async def _update(
        self,
        collection: str,
        record_id: str,
        data: BaseModel,
        context: str,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord | None:
        """Overwrite an existing record's payload scoped to a specific context.

        Args:
            collection: The unique name for the record type
            record_id: The unique ID of the record
            data: The new data to store
            context: Owner context for the record being updated.
            visibility: New read-access scope; UNSPECIFIED leaves it unchanged.

        Returns:
            StorageRecord: The modified record
        """

    @abstractmethod
    async def _remove(self, collection: str, record_id: str, context: str) -> bool:
        """Delete a record from the storage scoped to a specific context.

        Args:
            collection: The unique name for the record type
            record_id: The unique ID of the record
            context: Owner context for the record being deleted.

        Returns:
            True if the deletion was successful, False otherwise
        """

    @abstractmethod
    async def _list(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> list[StorageRecord]:
        """List one page of a collection scoped to a specific context.

        Args:
            collection: The unique name for the record type
            context: Owner context filter.
            visibilities: Optional read-access scopes to filter by (None = no filter).
            record_id: Restrict to this record id; empty means no filter.
            limit: Max records to return (at most 100); 0 means the service default of 20.
            offset: Records to skip before returning results.

        Returns:
            A list of storage records
        """

    async def _list_page(
        self,
        collection: str,
        context: str,
        visibilities: list[Visibility] | None,
        record_id: str,
        limit: int,
        offset: int,
    ) -> tuple[list[StorageRecord], int | None]:
        """List one page through ``_list`` and tell where the next page starts.

        Fits a strategy whose ``_list`` returns every record of the page it cuts: only a full page
        may have a next one. A strategy that can leave a record out of a page overrides this to
        decide the end from the page the service cut.

        Args:
            collection: The unique name for the record type
            context: Owner context filter.
            visibilities: Optional read-access scopes to filter by (None = no filter).
            record_id: Restrict to this record id; empty means no filter.
            limit: Max records to return (at most 100); 0 means the service default of 20.
            offset: Records to skip before returning results.

        Returns:
            The records of the page, and the offset of the next page (None when this page is the last).
        """
        records = await self._list(collection, context, visibilities, record_id, limit, offset)
        return records, (offset + len(records) if len(records) == (limit or 20) else None)

    @abstractmethod
    async def _remove_collection(self, collection: str, context: str) -> bool:
        """Delete all records in a collection scoped to a specific context.

        Args:
            collection: The unique name for the record type
            context: Owner context for which to wipe records.

        Returns:
            True if the deletion was successful, False otherwise
        """

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        config: dict[str, type[BaseModel]],
    ) -> None:
        """Initialize the storage strategy.

        Args:
            mission_id: Already-prefixed mission context (`missions:<id>`).
            setup_id: The ID of the setup
            setup_version_id: Already-prefixed setup-version context (`setup_versions:<id>`).
            config: A dictionary mapping names to Pydantic model classes
        """
        super().__init__(mission_id, setup_id, setup_version_id)
        # Schema configuration mapping keys to model classes
        self.config: dict[str, type[BaseModel]] = config
        self._record_locks: dict[tuple[str, str, str], asyncio.Lock] = {}

    def _record_lock(self, context: str, collection: str, record_id: str) -> asyncio.Lock:
        """Get or create an asyncio.Lock for a specific record under a given context.

        Args:
            context: Resolved owner context string the record lives under.
            collection: The collection name
            record_id: The record ID

        Returns:
            An asyncio.Lock scoped to the given context:collection:record_id triple.
        """
        return self._record_locks.setdefault((context, collection, record_id), asyncio.Lock())

    def _drop_record_lock(self, key: tuple[str, str, str]) -> None:
        """Forget the lock of a removed record, unless an operation still holds or awaits it.

        Args:
            key: The (context, collection, record_id) of the removed record.
        """
        lock = self._record_locks[key]
        if lock.locked() or lock._waiters:  # ruff: ignore[private-member-access]
            # TODO(validate): RECORD-LOCK-KEPT a removal never lets two writers into one record (no "already exists")
            logger.debug("[VALIDATE RECORD-LOCK-KEPT] lock of %s kept: an operation still holds or awaits it", key)
            return
        del self._record_locks[key]

    async def store(
        self,
        collection: str,
        record_id: str | None,
        data: dict[str, Any],
        data_type: DataType = DataType.OUTPUT,
        context: Context = Context.MISSIONS,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord:
        """Create a record, or replace the one stored under the same key.

        The storage service's CreateRecord is an upsert. A replaced record keeps its ``storage_id``
        and creation date, and takes the new payload, data type and scope: UNSPECIFIED stores
        PRIVATE, even over a PUBLIC record. On the service the owner's quota is counted before the
        write, a replace included, so rewrite an existing record with ``update`` or ``upsert``.

        Args:
            collection: The unique name for the record type
            record_id: The unique ID for the record (optional)
            data: The data to store
            data_type: The type of data being stored (default: OUTPUT)
            context: ``Context.MISSIONS`` (default) or ``Context.SETUP`` (the setup-version scope).
            visibility: Read-access scope for the record (UNSPECIFIED = server default).

        Returns:
            The stored record.

        Raises:
            ValueError: If the data type is invalid, validation fails, or the context is UNSPECIFIED or ORGANIZATIONS.
            StorageServiceError: If the payload is empty, the quota is full (gRPC ``RESOURCE_EXHAUSTED``)
                or the call fails.
        """
        if not isinstance(data_type, DataType):
            # TODO(validate): DATA-TYPE-REFUSED a data_type that is not a DataType raises ValueError, not AttributeError
            logger.warning("[VALIDATE DATA-TYPE-REFUSED] %s:%s refused: data type %r", collection, record_id, data_type)
            msg = f"Invalid data type '{data_type}'. Must be one of {list(DataType.__members__.keys())}"
            raise ValueError(msg)  # ruff: ignore[type-check-without-type-error]
        record_id = record_id or uuid4().hex
        validated_data = self._validate_data(collection, data)
        record = self._create_storage_record(
            collection, record_id, validated_data, data_type, self._resolve_context(context), visibility
        )
        async with self._record_lock(record.context, collection, record_id):
            return await self._store(record)

    async def read(
        self,
        collection: str,
        record_id: str,
        context: Context = Context.MISSIONS,
        storage_id: str = "",
    ) -> StorageRecord | None:
        """Get a record by key under the given scope.

        Args:
            collection: The unique name to retrieve data for
            record_id: The unique ID of the record
            context: Which context to read from (default: ``Context.MISSIONS``).
            storage_id: Address a specific stored revision; empty lets the service pick.

        Returns:
            The matching record if it exists, otherwise None.

        Raises:
            ValueError: If the context is UNSPECIFIED or ORGANIZATIONS.
        """
        ctx = self._resolve_context(context)
        async with self._record_lock(ctx, collection, record_id):
            return await self._read(collection, record_id, ctx, storage_id)

    async def update(
        self,
        collection: str,
        record_id: str,
        data: dict[str, Any],
        context: Context = Context.MISSIONS,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord | None:
        """Validate & overwrite an existing record under the given scope.

        Args:
            collection: The unique name for the record type
            record_id: The unique ID of the record
            data: The new data to store
            context: Which context the record lives under (default: ``Context.MISSIONS``).
            visibility: New read-access scope; UNSPECIFIED leaves it unchanged.

        Returns:
            StorageRecord: The modified record, or None when no record holds the key.

        Raises:
            ValueError: If validation fails, or the context is UNSPECIFIED or ORGANIZATIONS.
            StorageServiceError: If the payload is empty or the call fails.
        """
        validated_data = self._validate_data(collection, data)
        ctx = self._resolve_context(context)
        async with self._record_lock(ctx, collection, record_id):
            return await self._update(collection, record_id, validated_data, ctx, visibility)

    async def remove(self, collection: str, record_id: str, context: Context = Context.MISSIONS) -> bool:
        """Delete a record from the storage under the given scope.

        Args:
            collection: The unique name for the record type
            record_id: The unique ID of the record
            context: Which context the record lives under (default: ``Context.MISSIONS``).

        Returns:
            True if the deletion was successful, False otherwise

        Raises:
            ValueError: If the context is UNSPECIFIED or ORGANIZATIONS.
        """
        ctx = self._resolve_context(context)
        async with self._record_lock(ctx, collection, record_id):
            result = await self._remove(collection, record_id, ctx)
        if result:
            self._drop_record_lock((ctx, collection, record_id))
        return result

    async def list_page(
        self,
        collection: str,
        context: Context = Context.MISSIONS,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> tuple[list[StorageRecord], int | None]:
        """Get one page of a collection under the given scope, and where the next page starts.

        The end of a listing is decided from the page the service cut, never from the records
        read: a record this client cannot read (another module's payload, an unknown enum) is
        left out of its page, so a short or even empty page may have a next one. Read until the
        next offset is None::

            offset = 0
            while offset is not None:
                records, offset = await storage.list_page("notes", limit=100, offset=offset)

        Args:
            collection: The unique name for the record type
            context: Which context to list (default: MISSIONS). USERS lists, across owners, the
                records the caller may read; UNSPECIFIED and ORGANIZATIONS raise ``ValueError``.
            visibilities: Optional read-access scopes to filter by (None = no filter). ``UNSPECIFIED``
                constrains nothing — every stored record carries a concrete scope — so it is dropped.
            record_id: Restrict to this record id; empty means no filter.
            limit: Max records to return, capped at 100 with a warning; 0 means the service default of 20.
            offset: Records to skip before returning results.

        Returns:
            The records read from the page, and the offset of the next page (None when this page is the last).
        """
        ctx = self._resolve_context(context)
        if visibilities and Visibility.UNSPECIFIED in visibilities:
            # The storage service refuses UNSPECIFIED in a visibility filter (INVALID_ARGUMENT).
            logger.info(
                "UNSPECIFIED dropped from the visibility filter: collection=%s filter=%s",
                collection,
                visibilities,
            )
            visibilities = [v for v in visibilities if v is not Visibility.UNSPECIFIED]
        if limit > 100:  # ruff: ignore[magic-value-comparison]
            # TODO(validate): STORAGE-LIST-CAP a limit above 100 lists 100 records on every backend, with a warning
            logger.warning(
                "[VALIDATE STORAGE-LIST-CAP] ListRecords limit %d on %s capped to 100 (proto maximum)",
                limit,
                collection,
            )
            limit = 100
        return await self._list_page(collection, ctx, visibilities, record_id, limit, offset)

    async def list(
        self,
        collection: str,
        context: Context = Context.MISSIONS,
        visibilities: list[Visibility] | None = None,
        record_id: str = "",
        limit: int = 0,
        offset: int = 0,
    ) -> list[StorageRecord]:
        """Get one page of a collection under the given scope.

        Use ``list_page`` to read a whole collection: the count of records a page returns says
        nothing about the end of the listing.

        Args:
            collection: The unique name for the record type
            context: Which context to list (default: MISSIONS). USERS lists, across owners, the
                records the caller may read; UNSPECIFIED and ORGANIZATIONS raise ``ValueError``.
            visibilities: Optional read-access scopes to filter by (None = no filter). ``UNSPECIFIED``
                constrains nothing — every stored record carries a concrete scope — so it is dropped.
            record_id: Restrict to this record id; empty means no filter.
            limit: Max records to return, capped at 100 with a warning; 0 means the service default of 20.
            offset: Records to skip before returning results.

        Returns:
            A list of storage records under the resolved context.
        """
        return (await self.list_page(collection, context, visibilities, record_id, limit, offset))[0]

    async def remove_collection(self, collection: str, context: Context = Context.MISSIONS) -> bool:
        """Wipe a collection clean under the given scope.

        Use ``remove`` to delete a single record.

        Args:
            collection: The unique name for the record type
            context: Which context the records live under (default: ``Context.MISSIONS``).

        Returns:
            True if the deletion was successful, False otherwise

        Raises:
            ValueError: If the context is UNSPECIFIED or ORGANIZATIONS.
        """
        ctx = self._resolve_context(context)
        result = await self._remove_collection(collection, ctx)
        if result:
            for key in [k for k in self._record_locks if k[0] == ctx and k[1] == collection]:
                self._drop_record_lock(key)
        return result

    async def upsert(
        self,
        collection: str,
        record_id: str,
        data: dict[str, Any],
        data_type: DataType = DataType.OUTPUT,
        context: Context = Context.MISSIONS,
        visibility: Visibility = Visibility.UNSPECIFIED,
    ) -> StorageRecord:
        """Insert or update a record atomically under the given scope.

        The update is tried first; when it finds no record, a new one is created.
        A per-record lock of this strategy instance serialises the two steps; another instance
        (another task) writing the same key is not held by it.

        Args:
            collection: The unique name for the record type
            record_id: The unique ID for the record
            data: The data to store
            data_type: The type of data being stored (default: OUTPUT)
            context: Which context to upsert under (default: ``Context.MISSIONS``).
            visibility: Read-access scope for the record (UNSPECIFIED = server default).

        Returns:
            The created or updated storage record

        Raises:
            ValueError: If the data type is invalid, validation fails, or the context is UNSPECIFIED or ORGANIZATIONS.
            StorageServiceError: If the payload is empty, or the write fails (on the service, the
                create after a missed update counts against the quota).
        """
        if not isinstance(data_type, DataType):
            # TODO(validate): DATA-TYPE-REFUSED a data_type that is not a DataType raises ValueError, not AttributeError
            logger.warning("[VALIDATE DATA-TYPE-REFUSED] %s:%s refused: data type %r", collection, record_id, data_type)
            msg = f"Invalid data type '{data_type}'. Must be one of {list(DataType.__members__.keys())}"
            raise ValueError(msg)  # ruff: ignore[type-check-without-type-error]
        validated_data = self._validate_data(collection, data)
        ctx = self._resolve_context(context)
        async with self._record_lock(ctx, collection, record_id):
            updated = await self._update(collection, record_id, validated_data, ctx, visibility)
            if updated is not None:
                return updated
            logger.info("no record to update, creating %s:%s", collection, record_id)
            record = self._create_storage_record(collection, record_id, validated_data, data_type, ctx, visibility)
            return await self._store(record)
