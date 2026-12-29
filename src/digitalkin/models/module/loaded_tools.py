"""Mission-scoped persistence for tools the agent loaded at runtime.

A dynamic tool load (``load_manager`` → :meth:`ModuleContext.resolve_tool`) has to
outlive the turn that made it: every user message builds a fresh module instance,
so the in-memory toolkit list and the ``dynamic`` layer of the
:class:`~digitalkin.models.module.tool_cache.ToolCache` are both gone by the next
message. This module owns the only thing that survives — the list of loaded
``setup_id``s and ``connection_id``s, written to the mission-scoped ``loaded_tools`` storage collection.

Only ids are stored, never resolved schemas: rehydration re-runs ``resolve_tool``,
which re-checks authorization and picks up any schema change, so a tool revoked or
altered between two turns is handled correctly instead of being replayed from a
stale snapshot.

Modules that want runtime tool loading must register the collection::

    services_config_params = {"storage": {"config": {**LOADED_TOOLS_STORAGE_CONFIG}}}
"""

from typing import ClassVar

from pydantic import BaseModel

from digitalkin.logger import logger
from digitalkin.services.storage.storage_strategy import StorageStrategy

_LOADED_TOOLS_COLLECTION = "loaded_tools"

# The storage service caps a list() page at 100 records; ask for the cap rather than the
# default 20 and read on until list_page reports no next page, so a heavily-loaded mission
# rehydrates completely.
_LIST_LIMIT = 100


class LoadedToolRecord(BaseModel):
    """A tool, or one of the user's connections, the agent loaded at runtime during this mission.

    Exactly one id is set. Connections share the collection so a module registers nothing new for them.
    """

    setup_id: str = ""
    connection_id: str = ""


LOADED_TOOLS_STORAGE_CONFIG: dict[str, type[BaseModel]] = {_LOADED_TOOLS_COLLECTION: LoadedToolRecord}
"""Storage config fragment for the ``loaded_tools`` collection."""


class LoadedToolStore:
    """Storage wrapper for the mission-scoped ``loaded_tools`` collection.

    Every method is fail-soft and returns instead of raising: a module that never
    registered the collection (see :data:`LOADED_TOOLS_STORAGE_CONFIG`) must degrade
    to the old turn-scoped behaviour, not crash the run through the HITL runner.
    Registration is checked before each call so a module that does not opt into runtime
    tool loading pays no storage round-trip per turn.
    """

    COLLECTION: ClassVar[str] = _LOADED_TOOLS_COLLECTION

    def __init__(self, storage: StorageStrategy) -> None:
        """Initialize the store.

        Args:
            storage: The module's storage strategy. Records are written under the
                default mission context, which is what scopes a load to one
                conversation.
        """
        self._storage = storage

    async def save(self, setup_id: str) -> bool:
        """Record ``setup_id`` as loaded for this mission (idempotent).

        Args:
            setup_id: The loaded tool's registry setup id.

        Returns:
            ``True`` if the id is now persisted, ``False`` if persistence is
            unavailable — the caller keeps the tool for the current turn either way.
        """
        return await self._upsert(setup_id, LoadedToolRecord(setup_id=setup_id))

    async def save_connection(self, connection_id: str) -> bool:
        """Record a loaded connection for this mission (idempotent).

        Args:
            connection_id: The loaded connection.

        Returns:
            ``True`` if the id is now persisted, ``False`` if persistence is unavailable.
        """
        return await self._upsert(connection_id, LoadedToolRecord(connection_id=connection_id))

    async def _upsert(self, record_id: str, record: LoadedToolRecord) -> bool:
        """Write one record of the collection, fail-soft.

        Args:
            record_id: The setup id or connection id, which is also the record's id.
            record: The record to write.

        Returns:
            ``True`` if written, ``False`` if the collection is not registered or storage failed.
        """
        try:
            if self.COLLECTION not in self._storage.config:
                logger.warning(
                    "Load of %s will not survive this turn: the module does not register the %s collection "
                    "(add LOADED_TOOLS_STORAGE_CONFIG to services_config_params)",
                    record_id,
                    self.COLLECTION,
                )
                return False
            await self._storage.upsert(collection=self.COLLECTION, record_id=record_id, data=record.model_dump())
        except Exception as error:
            # Not at the top: digitalkin.modules imports the models.
            from digitalkin.modules.tool_error import ToolError

            logger.warning(
                "Load of %s could not be saved, it will not survive this turn",
                record_id,
                exc_info=ToolError.redact_exception(error),
            )
            return False
        logger.debug("Load of %s saved for the next turns of the mission", record_id)
        return True

    async def list_ids(self) -> tuple[list[str], list[str]]:
        """List what is loaded so far in this mission, in one read of the collection.

        Returns:
            The persisted tool setup ids and connection ids, both empty if none exist or the
            collection is not registered.
        """
        records = await self._records()
        return (
            [record.setup_id for record in records if record.setup_id],
            [record.connection_id for record in records if record.connection_id],
        )

    async def list_setup_ids(self) -> list[str]:
        """List the tool setup ids loaded so far in this mission.

        Returns:
            The persisted setup ids, or an empty list if none exist or the
            collection is not registered.
        """
        return (await self.list_ids())[0]

    async def list_connection_ids(self) -> list[str]:
        """List the connections loaded so far in this mission.

        Returns:
            The persisted connection ids, or an empty list if none exist or the collection is not registered.
        """
        return (await self.list_ids())[1]

    async def _records(self) -> list[LoadedToolRecord]:
        """Read the mission's records, fail-soft.

        Pages are read until ``list_page`` reports no next page: a page of records this client
        cannot read comes back short, or empty, and still has a next one.

        Returns:
            The records, or an empty list if the collection is not registered or storage failed.
        """
        try:  # Any failure, the config check included, skips this turn only
            # Checked first so a module that never opted into runtime tool loading pays no
            # storage round-trip on every turn.
            if self.COLLECTION not in self._storage.config:
                return []
            records, offset = await self._storage.list_page(collection=self.COLLECTION, limit=_LIST_LIMIT)
            while offset is not None:
                page, offset = await self._storage.list_page(
                    collection=self.COLLECTION, limit=_LIST_LIMIT, offset=offset
                )
                records += page
        except Exception as error:
            # The ids stay in storage; only this turn runs without them.
            # Not at the top: digitalkin.modules imports the models.
            from digitalkin.modules.tool_error import ToolError

            logger.warning(
                "Tools and connections loaded earlier in the mission could not be listed, this turn runs without them",
                exc_info=ToolError.redact_exception(error),
            )
            return []
        # ``StorageRecord.data`` holds the instance the strategy validated against the
        # registered model, so this is a narrowing, not a parse. Anything else in the
        # collection is someone else's record and is skipped rather than guessed at.
        return [record.data for record in records if isinstance(record.data, LoadedToolRecord)]

    async def forget(self, record_id: str) -> None:
        """Drop a persisted id — a setup that no longer resolves, or an unloaded connection.

        Args:
            record_id: The setup id or connection id to remove from the mission's loaded set.
        """
        try:
            if self.COLLECTION not in self._storage.config:
                return
            await self._storage.remove(collection=self.COLLECTION, record_id=record_id)
        except Exception as error:
            # Not at the top: digitalkin.modules imports the models.
            from digitalkin.modules.tool_error import ToolError

            logger.warning(
                "Load of %s could not be removed from the mission, it comes back at the next turn",
                record_id,
                exc_info=ToolError.redact_exception(error),
            )
