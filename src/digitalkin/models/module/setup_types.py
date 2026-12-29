"""Setup model types with dynamic schema resolution and tool reference support."""

import asyncio
import copy
import logging
import traceback
import types
import typing
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, ClassVar, Generic, TypeVar, cast, get_args, get_origin

import httpx
from pydantic import BaseModel, Field, create_model
from pydantic.json_schema import SkipJsonSchema

from digitalkin.logger import logger
from digitalkin.models.module.tool_cache import ToolCache, ToolModuleInfo
from digitalkin.models.module.tool_reference import ToolReference
from digitalkin.utils.dynamic_schema import DynamicField, DynamicSchemaResolver

if TYPE_CHECKING:
    from collections.abc import Awaitable

    from pydantic.fields import FieldInfo

    from digitalkin.services.communication import CommunicationStrategy
    from digitalkin.services.registry import RegistryStrategy

SetupModelT = TypeVar("SetupModelT", bound="SetupModel")


class SetupModel(BaseModel, Generic[SetupModelT]):
    """Base setup model with dynamic schema and tool cache support."""

    _clean_model_cache: ClassVar[dict[tuple[type, bool, bool], type]] = {}
    _CLEAN_MODEL_CACHE_MAX: ClassVar[int] = 64
    unresolved_told: ClassVar[ContextVar[set[tuple[Any, ...]] | None]] = ContextVar("unresolved_told", default=None)
    """What was said of the unresolved values while several schemas of one model are built together."""
    resolved_tools: dict[str, ToolModuleInfo] = Field(
        default_factory=dict,
        json_schema_extra={"ui:widget": "hidden"},
        exclude=True,
    )

    @classmethod
    async def get_clean_model(
        cls,
        *,
        config_fields: bool,
        hidden_fields: bool,
        force: bool = False,
    ) -> "type[SetupModelT]":
        """Build filtered model based on json_schema_extra metadata.

        Args:
            config_fields: Include fields with json_schema_extra["config"] = True.
            hidden_fields: Include fields with json_schema_extra["ui:widget"] = "hidden".
            force: Refresh dynamic schema fields by calling providers, without a time bound; skips the cache
                and does not fill it. Without it the model is cached, at most 64 entries, the oldest evicted.

        Returns:
            Subclass of the setup class; a filtered field stays declared, optional, out of the JSON schema and
            out of ``model_dump``.
        """
        cache_key = (cls, config_fields, hidden_fields)
        if not force and cache_key in cls._clean_model_cache:
            return cast("type[SetupModelT]", cls._clean_model_cache[cache_key])

        clean_fields: dict[str, Any] = {}
        refreshed_models: dict[type, type] = {}

        for name, field_info in cls.model_fields.items():
            extra = field_info.json_schema_extra or {}
            is_config = bool(extra.get("config", False)) if isinstance(extra, dict) else False
            is_hidden = (extra.get("ui:widget") == "hidden") if isinstance(extra, dict) else False

            if (is_config and not config_fields) or (is_hidden and not hidden_fields):
                clean_fields[name] = cls._hidden_field(field_info)
                continue

            current_field_info = field_info
            current_annotation = field_info.annotation

            if force:
                if DynamicSchemaResolver.has_dynamic(field_info):
                    current_field_info = await cls._refresh_field_schema(name, field_info)

                refreshed_annotation = await cls._refresh_annotation(current_annotation, refreshed_models)
                if refreshed_annotation is not None:
                    current_annotation = refreshed_annotation
                    current_field_info = copy.deepcopy(current_field_info)
                    current_field_info.annotation = current_annotation

            clean_fields[name] = (current_annotation, current_field_info)

        m = create_model(cls.__name__, __base__=cls, **clean_fields)

        if not force:
            if len(cls._clean_model_cache) >= cls._CLEAN_MODEL_CACHE_MAX:
                del cls._clean_model_cache[next(iter(cls._clean_model_cache))]
            cls._clean_model_cache[cache_key] = m

        return cast("type[SetupModelT]", m)

    @classmethod
    def clear_clean_model_cache(cls) -> None:
        """Clear the filtered model cache. Called by cache invalidation."""
        cls._clean_model_cache.clear()

    @staticmethod
    def _hidden_field(field_info: "FieldInfo") -> tuple[Any, Any]:
        """Keep a filtered-out field, optional, out of the JSON schema and out of ``model_dump``.

        The field stays declared, aliases included, so a stored payload carrying it still validates under
        ``extra="forbid"``, and computed fields, ``model_post_init`` and validators reading it still find it.

        Args:
            field_info: The setup class's field.

        Returns:
            The ``(annotation, FieldInfo)`` pair for ``create_model``.
        """
        # A copy keeps the alias, validation_alias and serialization_alias: a payload stored under the alias is read.
        hidden = copy.copy(field_info)
        hidden.exclude = True
        if field_info.is_required():
            hidden.default = None
        return cast("Any", SkipJsonSchema)[cast("Any", typing.Optional)[field_info.annotation]], hidden

    @classmethod
    async def _refresh_annotation(cls, annotation: Any, done: "dict[type, type]") -> Any:
        """Refresh the dynamic fields of every model an annotation holds, at any depth.

        Optional, unions, containers and nested containers are rebuilt around the refreshed models; every other
        branch is kept as declared.

        Args:
            annotation: Type annotation to refresh.
            done: Per-refresh memo of model to refreshed model: a model met twice is refreshed once, and a model
                met while it is being refreshed (a self-referencing one) is left as declared.

        Returns:
            The refreshed annotation, or None if nothing changed.
        """
        if isinstance(annotation, type) and issubclass(annotation, BaseModel):
            if annotation not in done:
                done[annotation] = annotation
                done[annotation] = await cls._refresh_nested_model(annotation, done)
            return None if done[annotation] is annotation else done[annotation]

        origin = get_origin(annotation)
        if origin is None:
            return None
        args = get_args(annotation)
        refreshed = [await cls._refresh_annotation(arg, done) for arg in args]
        if all(arg is None for arg in refreshed):
            return None
        new_args = tuple(new if new is not None else old for new, old in zip(refreshed, args, strict=True))
        if origin is typing.Union or origin is types.UnionType:
            rebuilt = new_args[0]
            for arg in new_args[1:]:
                rebuilt |= arg
        else:
            rebuilt = origin[new_args]
        return rebuilt

    @classmethod
    async def _refresh_nested_model(cls, model_cls: "type[BaseModel]", done: "dict[type, type]") -> "type[BaseModel]":
        """Refresh dynamic fields in a nested BaseModel.

        Args:
            model_cls: Nested model class to refresh.
            done: Per-refresh memo shared with :meth:`_refresh_annotation`.

        Returns:
            Subclass of the model with refreshed fields, or original if no changes.
        """
        has_changes = False
        clean_fields: dict[str, Any] = {}

        for name, field_info in model_cls.model_fields.items():
            current_field_info = field_info
            current_annotation = field_info.annotation

            if DynamicSchemaResolver.has_dynamic(field_info):
                current_field_info = await cls._refresh_field_schema(name, field_info)
                has_changes = True

            refreshed_annotation = await cls._refresh_annotation(current_annotation, done)
            if refreshed_annotation is not None:
                current_annotation = refreshed_annotation
                current_field_info = copy.deepcopy(current_field_info)
                current_field_info.annotation = current_annotation
                has_changes = True

            clean_fields[name] = (current_annotation, current_field_info)

        if not has_changes:
            return model_cls

        return create_model(model_cls.__name__, __base__=model_cls, __doc__=model_cls.__doc__, **clean_fields)

    @classmethod
    async def _refresh_field_schema(cls, field_name: str, field_info: "FieldInfo") -> "FieldInfo":
        """Refresh field's json_schema_extra with values from dynamic providers.

        Args:
            field_name: Name of field being refreshed.
            field_info: Original FieldInfo with dynamic providers.

        Returns:
            New FieldInfo with resolved values, or original if all fetchers fail.
        """
        fetchers = DynamicSchemaResolver.get_fetchers(field_info)

        if not fetchers:
            return field_info

        result = await DynamicSchemaResolver.resolve_safe(fetchers)

        if result.errors:
            cls._log_unresolved(field_name, field_info, {k: result.errors[k] for k in fetchers if k in result.errors})

        if not result.values:
            return field_info

        extra = field_info.json_schema_extra or {}
        new_extra = {**extra, **result.values} if isinstance(extra, dict) else result.values

        new_field_info = copy.deepcopy(field_info)
        new_field_info.json_schema_extra = new_extra
        new_field_info.metadata = [m for m in new_field_info.metadata if not isinstance(m, DynamicField)]

        return new_field_info

    @classmethod
    def _log_unresolved(cls, field_name: str, field_info: "FieldInfo", errors: dict[str, Exception]) -> None:
        """Log in one line the values of a field that could not be resolved, with the cause they share.

        A refused or unreachable service needs no traceback; any other error comes with its own, told once.

        Args:
            field_name: Name of the field.
            field_info: Its declaration, the same object in every schema of the model.
            errors: What each fetcher raised, by the key of its value.
        """
        # Not at the top: digitalkin.modules imports the models.
        from digitalkin.debug_value import DebugValue
        from digitalkin.modules.tool_error import ToolError

        causes: dict[str, None] = {}
        crashes: dict[tuple[Any, ...], Exception] = {}
        refusals: dict[tuple[Any, ...], Exception] = {}
        for error in errors.values():
            cause = type(error).__name__
            if isinstance(error, httpx.HTTPStatusError):
                cause = f"{cause} {error.response.status_code}"
            causes[cause] = None
            # One error met by several fetchers: the same texts, raised at the same places, down to its first cause.
            links: list[BaseException] = []
            same: list[Any] = [cause]
            link: BaseException | None = error
            while link is not None and all(link is not each for each in links):
                links.append(link)
                at = [(frame.f_code.co_filename, line) for frame, line in traceback.walk_tb(link.__traceback__)][-1:]
                same += [type(link).__name__, DebugValue.visible(link), *at]
                link = link.__context__ if link.__cause__ is None else link.__cause__
            expected = isinstance(error, httpx.HTTPError | ConnectionError | TimeoutError)
            (refusals if expected else crashes).setdefault(tuple(same), error)
        said = (id(field_info), *errors, *causes, *crashes)
        told = cls.unresolved_told.get()
        repeated = told is not None and said in told
        if told is not None:
            told.add(said)
        copies = [] if repeated else [ToolError.bare_exception(crash) for crash in crashes.values()]
        logger.log(
            logging.DEBUG if repeated else logging.WARNING,
            "Dynamic values of setup field %s could not be resolved: %s (%s)",
            field_name,
            ", ".join(errors),
            ", ".join(causes),
            exc_info=ExceptionGroup("each error", copies) if len(copies) > 1 else next(iter(copies), None),
        )
        for error in () if repeated else refusals.values():
            DebugValue.tell_failure(error)

    async def build_tool_cache(
        self,
        registry: "RegistryStrategy | None" = None,
        communication: "CommunicationStrategy | None" = None,
    ) -> ToolCache:
        """Build tool cache, resolving tools via registry.

        ``resolved_tools`` is a within-build dedup cache, not a cross-request
        store: when a registry is available it is cleared first so a stale or
        empty entry can never be served — every build re-resolves. Without a
        registry the existing entries are kept (degraded/embedded path).

        Args:
            registry: Registry service for resolving uncached tools.
            communication: Communication service for module schemas.

        Returns:
            ToolCache with resolved tool entries.
        """
        if registry and communication:
            self.resolved_tools.clear()
        cache = ToolCache()
        # One resolution per (setup_id, triggers) for the whole build, shared by references with that selection.
        resolving: dict[tuple[str, frozenset[tuple[str, bool]]], asyncio.Task[list[ToolModuleInfo]]] = {}
        try:
            await self._collect_tools_recursive(self, cache, registry, communication, resolving)
        finally:
            for task in resolving.values():
                task.cancel()
        logger.debug(
            "Tool cache built with %d tools, functions of each: %s",
            len(cache.entries),
            {sid: len(info.tools) for sid, info in cache.entries.items()},
        )
        return cache

    async def _collect_tools_recursive(
        self,
        model_instance: BaseModel,
        cache: ToolCache,
        registry: "RegistryStrategy | None",
        communication: "CommunicationStrategy | None",
        resolving: "dict[tuple[str, frozenset[tuple[str, bool]]], asyncio.Task[list[ToolModuleInfo]]]",
    ) -> None:
        """Recursively walk model fields to find and resolve ToolReferences.

        Args:
            model_instance: Model instance to walk.
            cache: ToolCache to populate.
            registry: Optional registry for resolving uncached tools.
            communication: Optional communication for module schemas.
            resolving: Per-build resolutions by (setup_id, triggers), shared by every reference with that selection.
        """
        # Gather across ToolReferences so multiple refs don't serialise their RPCs.
        tool_ref_tasks: list[Awaitable[None]] = []
        nested_models: list[BaseModel] = []
        # Containers append their items to the list being walked, so any container depth is reached.
        fields: list[tuple[str, Any]] = list(model_instance.__dict__.items())
        for field_name, field_value in fields:
            if isinstance(field_value, ToolReference):
                tool_ref_tasks.append(
                    self._collect_from_tool_ref(field_name, field_value, cache, registry, communication, resolving)
                )
            elif isinstance(field_value, BaseModel):
                nested_models.append(field_value)
            elif isinstance(field_value, (list, tuple, set, frozenset, dict)):
                fields.extend(
                    (field_name, item)
                    for item in (field_value.values() if isinstance(field_value, dict) else field_value)
                )
        if tool_ref_tasks:
            await asyncio.gather(*tool_ref_tasks)
        if nested_models:
            await asyncio.gather(
                *(self._collect_tools_recursive(m, cache, registry, communication, resolving) for m in nested_models),
            )

    async def _collect_from_tool_ref(  # ruff: ignore[complex-structure, too-many-branches]
        self,
        field_name: str,
        tool_ref: ToolReference,
        cache: ToolCache,
        registry: "RegistryStrategy | None",
        communication: "CommunicationStrategy | None",
        resolving: "dict[tuple[str, frozenset[tuple[str, bool]]], asyncio.Task[list[ToolModuleInfo]]]",
    ) -> None:
        """Resolve and cache tools from a single ToolReference.

        A selection (setup_id and triggers) another reference already started resolving is awaited, not resolved
        again; its failure is shared by every reference with that selection. A different selection of the same
        setup_id resolves on its own, since a selection turning no trigger on drops the module.

        Args:
            field_name: Field name for logging.
            tool_ref: ToolReference to process.
            cache: ToolCache to populate.
            registry: Optional registry for resolution.
            communication: Optional communication for schemas.
            resolving: Per-build resolutions by (setup_id, triggers), shared by every reference with that selection.
        """
        if not tool_ref.selected_tools:
            return

        if registry and communication:
            shared: list[asyncio.Task[list[ToolModuleInfo]]] = []
            for entry in tool_ref.selected_tools:
                if not entry.setup_id.strip() or entry.setup_id in self.resolved_tools:
                    continue
                key = (entry.setup_id, frozenset(entry.triggers.items()))
                if key not in resolving:
                    resolving[key] = asyncio.ensure_future(
                        ToolReference(selected_tools=[entry]).resolve(registry, communication, trim=False)
                    )
                shared.append(resolving[key])
            try:
                for infos in await asyncio.gather(*shared):
                    for info in infos:
                        if info.setup_id not in self.resolved_tools:
                            self.resolved_tools[info.setup_id] = info
            except Exception as error:
                # Not at the top: digitalkin.modules imports the models.
                from digitalkin.modules.tool_error import ToolError

                logger.error(
                    "Tools %s of setup field %s could not be resolved",
                    [entry.setup_id for entry in tool_ref.selected_tools],
                    field_name,
                    exc_info=ToolError.redact_exception(error),
                )

        missing: list[str] = []
        for entry in tool_ref.selected_tools:
            tool_info = self.resolved_tools.get(entry.setup_id) if entry.setup_id else None
            if tool_info is None:
                if entry.setup_id:
                    missing.append(entry.setup_id)
                continue
            cache.add(tool_info)

        # With both services, the resolution itself logged why each one is missing.
        if missing and not (registry and communication):
            logger.warning(
                "Tools %s of setup field %s not resolved: no registry or communication service", missing, field_name
            )
