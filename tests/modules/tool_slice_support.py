"""Boundaries shared by the tool reference, tool cache, loaded tools and setup model tests.

Only the true outside is faked here: the registry service, the remote module answering its schemas, and the
storage backend's refusals. Everything decided by the SDK (trigger filtering, cache layers, persistence) runs for real.
"""

import asyncio
import json
import logging
from collections.abc import AsyncGenerator, Generator, Iterator
from contextlib import contextmanager
from typing import Any, Literal

from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel, Field

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.utils.utility_schema_extender import UtilitySchemaExtender
from digitalkin.logger import logger
from digitalkin.models.module.base_types import DataModel, DataTrigger
from digitalkin.models.module.loaded_tools import LOADED_TOOLS_STORAGE_CONFIG
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.tool_cache import ToolCache
from digitalkin.models.services.registry import (
    ModuleInfo,
    RegistryModuleStatus,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistryVisibility,
    SetupInfo,
)
from digitalkin.services.communication.communication_strategy import CommunicationStrategy
from digitalkin.services.registry import RegistryStrategy
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError
from digitalkin.services.storage.default_storage import DefaultStorage
from digitalkin.services.storage.storage_strategy import StorageRecord
from digitalkin.utils.schema_splitter import SchemaSplitter


class SearchFilters(BaseModel):
    """Narrow a search."""

    lang: str = "en"
    limit: int = Field(default=5, ge=1)


class SearchTrigger(DataTrigger):
    """Search the documents."""

    display_name = "Search documents"
    protocol: Literal["search"] = "search"
    q: str = Field(description="Query text")
    filters: SearchFilters | None = None


class EditTrigger(DataTrigger):
    protocol: Literal["edit"] = "edit"
    payload: str
    dry_run: bool = False


class ListFilesTrigger(DataTrigger):
    """List the files."""

    protocol: Literal["list_files"] = "list_files"


class SearchEditInput(DataModel[SearchTrigger | EditTrigger]):
    """Input of a module exposing ``search`` and ``edit``."""


class ThreeTriggerInput(DataModel[SearchTrigger | EditTrigger | ListFilesTrigger]):
    """Input of a module exposing ``search``, ``edit`` and ``list_files``."""


class Schemas:
    """Input schemas as a remote module answers them."""

    @staticmethod
    def published(input_model: type[DataModel]) -> dict[str, Any]:
        """``GetModuleInput(llm_format=True)`` payload of a module declaring ``input_model``, utilities included."""
        extended = UtilitySchemaExtender.create_extended_input_model(input_model)
        json_schema, _ = SchemaSplitter.split(extended.model_json_schema())
        return {"json_schema": json_schema}

    @staticmethod
    def through_struct(payload: dict[str, Any]) -> dict[str, Any]:
        """The payload after the protobuf Struct hop ``GrpcCommunication.get_module_schemas`` reads it from."""
        return json_format.MessageToDict(json_format.Parse(json.dumps(payload), struct_pb2.Struct()))

    @staticmethod
    def handwritten(*protocols: str) -> dict[str, Any]:
        """Minimal peer schema: one ``$defs`` entry per protocol, in the given order, one ``arg`` parameter each."""
        return {
            "json_schema": {
                "$defs": {
                    f"{name.title().replace('_', '')}Input": {
                        "properties": {"protocol": {"const": name}, "arg": {"type": "string"}},
                        "required": ["protocol", "arg"],
                        "description": f"Run {name}",
                    }
                    for name in protocols
                }
            }
        }


class InMemoryRegistry(RegistryStrategy):
    """Registry service boundary: setups and modules by id, with the backend's refusals."""

    def __init__(self) -> None:
        super().__init__("missions:m1", "setups:agent", "setup_versions:v1")
        self.setups: dict[str, SetupInfo] = {}
        self.modules: dict[str, ModuleInfo] = {}
        self.denied: set[str] = set()
        self.failing: dict[str, Exception] = {}
        self.failing_modules: dict[str, Exception] = {}
        # GrpcRegistry and DefaultRegistry both raise for a module they do not hold; only a third-party
        # strategy answers None.
        self.missing_module_answers_none = False
        self.calls: list[tuple[str, str]] = []

    def add_tool(
        self,
        setup_id: str,
        module_id: str,
        name: str,
        *,
        port: int = 50051,
        version: str = "1.0.0",
        tags: list[str] | None = None,
    ) -> ModuleInfo:
        """Register a setup and the module behind it."""
        self.setups[setup_id] = SetupInfo(setup_id=setup_id, name=name, module_id=module_id)
        info = ModuleInfo(
            module_id=module_id,
            module_type=RegistryModuleType.TOOL_MODULE,
            address=f"{module_id.rsplit(':', 1)[-1]}.internal",
            port=port,
            version=version,
            module_name=f"{name} module",
            documentation=f"{name} documentation",
            status=RegistryModuleStatus.ACTIVE,
            tags=tags or [],
        )
        self.modules[module_id] = info
        return info

    def called(self, method: str) -> list[str]:
        """Ids passed to ``method``, in call order."""
        return [arg for name, arg in self.calls if name == method]

    async def get_setup(self, setup_id: str) -> SetupInfo | None:
        self.calls.append(("get_setup", setup_id))
        if setup_id in self.denied:
            raise PermissionDeniedError(setup_id)
        if setup_id in self.failing:
            raise self.failing[setup_id]
        return self.setups.get(setup_id)

    async def discover_by_id(self, module_id: str) -> ModuleInfo | None:  # type: ignore[override]
        self.calls.append(("discover_by_id", module_id))
        if module_id in self.failing_modules:
            raise self.failing_modules[module_id]
        if module_id not in self.modules and not self.missing_module_answers_none:
            raise RegistryModuleNotFoundError(module_id)
        return self.modules.get(module_id)

    async def search(
        self, name: str | None = None, module_type: str | None = None, limit: int = 20, offset: int = 0
    ) -> list[ModuleInfo]:
        return []

    async def search_setups(  # type: ignore[override]
        self,
        query: str | None = None,
        setup_ids: list[str] | None = None,
        module_ids: list[str] | None = None,
        module_types: list[RegistryModuleType] | None = None,
        statuses: list[RegistrySetupStatus] | None = None,
        visibilities: list[RegistryVisibility] | None = None,
        limit: int = 20,
        offset: int = 0,
    ) -> list[SetupInfo]:
        return []

    async def register(
        self,
        module_id: str,
        address: str,
        port: int,
        version: str,
        module_type: RegistryModuleType = RegistryModuleType.UNSPECIFIED,
    ) -> ModuleInfo | None:
        return None

    async def heartbeat(self, module_id: str) -> RegistryModuleStatus:
        return RegistryModuleStatus.ACTIVE

    async def deregister(self, module_id: str) -> bool:
        return True


class SchemaCommunication(CommunicationStrategy):
    """Remote module boundary: answers ``get_module_schemas`` per module id."""

    def __init__(self, inputs: dict[str, dict[str, Any]], *, cost: dict[str, Any] | None = None) -> None:
        super().__init__("missions:m1", "setups:agent", "setup_versions:v1")
        self.inputs = inputs
        self.cost = cost if cost is not None else {}
        self.failing: dict[str, Exception] = {}
        self.hanging: set[str] = set()
        self.calls: list[tuple[str, int, str, bool]] = []

    async def close(self) -> None:
        return None

    async def get_module_schemas(
        self, module_address: str, module_port: int, *, module_id: str, llm_format: bool = False
    ) -> dict[str, dict]:
        self.calls.append((module_address, module_port, module_id, llm_format))
        if module_id in self.hanging:
            await asyncio.Event().wait()
        if module_id in self.failing:
            raise self.failing[module_id]
        return {"input": self.inputs[module_id], "output": {}, "setup": {}, "secret": {}, "cost": self.cost}

    def call_module(self, *args: Any, **kwargs: Any) -> AsyncGenerator[struct_pb2.Struct, None]:
        raise NotImplementedError


class CappedStorage(DefaultStorage):
    """``DefaultStorage`` held to the storage service's rules it skips: a page never exceeds 100 records.

    Also lets a test inject what only another writer or an outage produces: a record of another model in the
    collection, and a failing call.
    """

    def __init__(self, mission_id: str, *, registered: bool = True) -> None:
        super().__init__(
            mission_id=mission_id,
            setup_id="setups:agent",
            setup_version_id="setup_versions:v1",
            config=dict(LOADED_TOOLS_STORAGE_CONFIG) if registered else {},
        )
        self.foreign: list[StorageRecord] = []
        self.down: set[str] = set()
        self.backend_calls: list[str] = []

    def _check(self, operation: str) -> None:
        self.backend_calls.append(operation)
        if operation in self.down:
            msg = f"storage down: {operation}"
            raise ConnectionError(msg)

    async def _store(self, record: StorageRecord) -> StorageRecord:
        self._check("store")
        return await super()._store(record)

    async def _update(self, *args: Any, **kwargs: Any) -> StorageRecord | None:
        self._check("update")
        return await super()._update(*args, **kwargs)

    async def _remove(self, collection: str, record_id: str, context: str) -> bool:
        self._check("remove")
        return await super()._remove(collection, record_id, context)

    async def _list(self, *args: Any, **kwargs: Any) -> list[StorageRecord]:
        self._check("list")
        limit = kwargs.get("limit", args[4] if len(args) > 4 else 0)
        offset = kwargs.get("offset", args[5] if len(args) > 5 else 0)
        everything = [*self.foreign, *await super()._list(args[0], args[1], limit=10**9)]
        return everything[offset : offset + min(limit or 20, 100)]

    def stored_ids(self) -> list[str]:
        """Record ids currently held, whatever the collection, in insertion order."""
        return [record.record_id for record in self.storage.values()]


class Contexts:
    """Real ``ModuleContext`` objects wired to the boundaries above."""

    @staticmethod
    def build(
        registry: RegistryStrategy,
        communication: CommunicationStrategy,
        storage: Any,
        *,
        tool_cache: ToolCache | None = None,
        mission_id: str = "missions:m1",
    ) -> ModuleContext:
        return ModuleContext(
            communication=communication,
            cost=None,  # type: ignore[arg-type]
            filesystem=None,  # type: ignore[arg-type]
            graph=None,  # type: ignore[arg-type]
            identity=None,  # type: ignore[arg-type]
            knowledge=None,  # type: ignore[arg-type]
            registry=registry,
            secret=None,  # type: ignore[arg-type]
            storage=storage,
            user_profile=None,  # type: ignore[arg-type]
            session={
                "job_id": "jobs:j1",
                "mission_id": mission_id,
                "setup_id": "setups:agent",
                "setup_version_id": "setup_versions:v1",
            },
            tool_cache=tool_cache,
        )


class _Collector(logging.Handler):
    def __init__(self) -> None:
        super().__init__(level=logging.DEBUG)
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class LogTap:
    """What the SDK logger really emitted, rendered."""

    def __init__(self, collector: _Collector) -> None:
        self._collector = collector

    def at(self, level: int, containing: str = "") -> list[str]:
        """Rendered messages of exactly ``level`` holding ``containing``, in emission order."""
        return [
            record.getMessage()
            for record in self._collector.records
            if record.levelno == level and containing in record.getMessage()
        ]

    def problems(self, containing: str = "") -> list[str]:
        """Rendered messages at WARNING and above holding ``containing``, in emission order."""
        return [
            record.getMessage()
            for record in self._collector.records
            if record.levelno >= logging.WARNING and containing in record.getMessage()
        ]

    @staticmethod
    @contextmanager
    def capture(level: int = logging.DEBUG) -> Generator["LogTap", None, None]:
        """Tap the SDK logger at ``level`` for the duration of the block.

        Yields:
            The tap holding every record emitted inside the block.
        """
        collector = _Collector()
        previous = logger.level
        logger.addHandler(collector)
        logger.setLevel(level)
        try:
            yield LogTap(collector)
        finally:
            logger.setLevel(previous)
            logger.removeHandler(collector)
