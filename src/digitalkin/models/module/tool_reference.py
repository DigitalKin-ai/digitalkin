"""Tool reference types for module configuration."""

import asyncio
from collections.abc import Collection
from typing import Annotated

from pydantic import AfterValidator, BaseModel, Field, PlainSerializer, model_validator
from pydantic.annotated_handlers import GetJsonSchemaHandler
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema

from digitalkin.logger import logger
from digitalkin.models.module.tool_cache import ToolModuleInfo
from digitalkin.models.module.utility import UtilityProtocol
from digitalkin.models.settings.module import get_module_settings
from digitalkin.services.communication.communication_strategy import CommunicationStrategy
from digitalkin.services.registry import RegistryStrategy
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError


class ToolSelection(BaseModel):
    """Single tool selection with trigger filtering."""

    setup_id: str = Field(description="Setup ID of the selected tool.")
    triggers: dict[str, bool] = Field(
        max_length=100, description="Trigger protocols with enabled state; empty for the whole tool."
    )

    def enabled(self, available: Collection[str]) -> set[str]:
        """Name the triggers of the module this selection turns on.

        A selection recording no trigger (``{}``: the front saves it for a tool offering no trigger
        choice, and when it rewrites a selection stored as a bare setup id) turns them all on. A trigger set to true
        is on. A trigger absent from the selection is on too when the selection names a trigger the
        module no longer exposes (SDK utility protocols aside) next to one it still does: it was saved
        before the module renamed or added triggers, which are on by default. Otherwise an absent
        trigger stays off, so a selection limited on purpose keeps its scope (all false: nothing on),
        and a selection sharing no name with the module (a module answering with the wrong surface)
        stays closed.

        Args:
            available: The triggers the module exposes.

        Returns:
            The available triggers that are on.
        """
        if not self.triggers:
            return set(available)
        on = {name for name, enabled in self.triggers.items() if enabled and name in available}
        if self.predates(available):
            on |= {name for name in available if name not in self.triggers}
        return on

    def predates(self, available: Collection[str]) -> bool:
        """Tell whether the selection was saved before the module renamed or added triggers.

        Args:
            available: The triggers the module exposes.

        Returns:
            True when the selection names a trigger the module no longer exposes (SDK utility
            protocols aside) next to one it still does.
        """
        names = set(self.triggers) - UtilityProtocol.protocols()
        return bool(names - set(available)) and bool(names & set(available))


class ToolReference(BaseModel):
    """Tool selection containing setup IDs and trigger filters."""

    selected_tools: list[ToolSelection] = Field(
        default_factory=list, description="Selected tools with trigger filters."
    )

    @model_validator(mode="before")
    @classmethod
    def _drop_blank_selections(cls, data: object) -> object:
        """Drop (and log) tool selections with an empty setup_id from raw list input.

        react-jsonschema-form sends selections as a list; a placeholder row with no
        ``setupId`` would otherwise become ``setup_id=""`` and hit ``get_setup("")``.
        A bare setup id (the value stored before selections carried triggers, which the
        front still reads) is the whole tool, as ``triggers: {}``.

        Args:
            data: Raw validation input — a list of selection dicts from the frontend, or a dict.

        Returns:
            ``{"selected_tools": [...]}`` with blanks removed for list input; data unchanged otherwise.
        """
        if not isinstance(data, list):
            return data
        kept: list[object] = []
        for e in data:
            if isinstance(e, dict):
                sid = e.get("setup_id") or e.get("setupId") or ""
                if isinstance(sid, str):
                    sid = sid.strip()
                if sid:
                    # No default: ``{}`` turns the whole tool on, a row without triggers is refused.
                    kept.append({"setup_id": sid, "triggers": e.get("triggers")})
                    continue
            elif isinstance(e, ToolSelection):
                if e.setup_id.strip():
                    kept.append(e)
                    continue
            elif isinstance(e, str):
                if sid := e.strip():
                    logger.debug("Tool %s is stored as a bare setup id, the whole tool is selected", sid)
                    kept.append({"setup_id": sid, "triggers": {}})
                    continue
            else:
                kept.append(e)
                continue
            logger.debug("Tool selection without a setup id dropped (%s, %d characters)", type(e).__name__, len(str(e)))
        return {"selected_tools": kept}

    async def resolve(
        self,
        registry: RegistryStrategy,
        communication: CommunicationStrategy,
        *,
        trim: bool = True,
    ) -> list[ToolModuleInfo]:
        """Resolve selected tools using the registry.

        Each tool resolution is bounded by ``DIGITALKIN_MODULE_TOOL_RESOLVE_TIMEOUT``
        (default 10s). Inputs that fail to resolve are logged with the ``setup_id``
        and the reason, as WARNING or, on an unexpected error, ERROR; the returned list contains only
        successful ``ToolModuleInfo``s. The caller can correlate against
        ``self.selected_tools`` by ``setup_id``.

        Args:
            registry: Registry service for module discovery.
            communication: Communication service for module schemas.
            trim: When True, each result is trimmed (on a copy) to the entry's enabled
                triggers. When False, the full module catalog is returned — used to
                populate the shared per-``setup_id`` cache so agents sharing a
                ``setup_id`` with disjoint triggers keep the full catalog; per-agent
                filtering then happens at the consumer.

        Returns:
            List of resolved ``ToolModuleInfo``. Failed resolutions are logged and omitted.
        """
        timeout = get_module_settings().tool_resolve_timeout

        async def _bounded(entry: ToolSelection) -> ToolModuleInfo | None:
            try:
                tool_info = await asyncio.wait_for(
                    ToolReference._resolve_single(entry, registry, communication),
                    timeout=timeout,
                )
            except TimeoutError:
                logger.warning(
                    "Tool %s not resolved: no answer within %g s",
                    entry.setup_id,
                    timeout,
                )
                return None
            except Exception as error:
                # Not at the top: digitalkin.modules imports the models.
                from digitalkin.modules.tool_error import ToolError

                logger.error(
                    "Tool %s not resolved: unexpected error", entry.setup_id, exc_info=ToolError.redact_exception(error)
                )
                return None
            if tool_info is None or not trim:
                return tool_info
            enabled = entry.enabled([t.name for t in tool_info.tools])
            return tool_info.model_copy(
                update={"tools": [t for t in tool_info.tools if t.name in enabled]},
            )

        results = await asyncio.gather(*(_bounded(e) for e in self.selected_tools if e.setup_id.strip()))
        return [r for r in results if r is not None]

    @staticmethod
    async def _resolve_single(
        entry: "ToolSelection",
        registry: RegistryStrategy,
        communication: CommunicationStrategy,
    ) -> ToolModuleInfo | None:
        """Resolve a single tool selection.

        Every failure path logs its cause once with the setup id, so callers don't need to
        re-derive it: setup not found, module not in the registry, schemas not read, or no
        usable function. In the last case the selection is dropped: a module whose advertised
        triggers share nothing with the setup's enabled triggers must never reach the tool cache.
        A successful resolution logs its triggers at DEBUG.

        Args:
            entry: Tool selection to resolve.
            registry: Registry service for module discovery.
            communication: Communication service for module schemas.

        Returns:
            ToolModuleInfo on success; ``None`` on registry miss or when the
            selection turns none of the module's advertised triggers on.
        """
        setup = await registry.get_setup(entry.setup_id)
        if not setup or not setup.module_id:
            logger.warning("Tool %s not resolved: its setup does not exist or names no module", entry.setup_id)
            return None
        try:
            info = await registry.discover_by_id(setup.module_id)
        except RegistryModuleNotFoundError:
            info = None
        if not info:
            logger.warning(
                "Tool %s not resolved: the registry does not know its module %s",
                entry.setup_id,
                setup.module_id,
            )
            return None

        try:
            tool_info = await ToolModuleInfo.from_module_info(
                info,
                entry.setup_id,
                setup.name,
                communication,
            )
        except Exception as error:
            # Not at the top: digitalkin.modules imports the models.
            from digitalkin.modules.tool_error import ToolError

            logger.error(
                "Tool %s not resolved: the schemas of its module %s could not be read",
                entry.setup_id,
                setup.module_id,
                exc_info=ToolError.redact_exception(error),
            )
            return None

        available = {t.name for t in tool_info.tools}
        # A kin's selection may enable the SDK's own healthcheck_* protocols: never a model function, never unknown.
        utility = UtilityProtocol.protocols()
        enabled_triggers = {name for name, enabled in entry.triggers.items() if enabled and name not in utility}
        on = entry.enabled(available)
        if not on:
            if not available:
                reason = "its module exposes no trigger"
            elif enabled_triggers and not (enabled_triggers & available):
                reason = "its module exposes none of the triggers the selection turns on"
            else:
                reason = "the selection turns no trigger on"
            logger.warning(
                "Tool %s dropped: %s (module %s, turned on %s, exposed %s)",
                entry.setup_id,
                reason,
                setup.module_id,
                sorted(enabled_triggers),
                sorted(available),
            )
            return None

        if unknown := enabled_triggers - available:
            logger.warning(
                "Tool %s turns on triggers its module does not expose: %s (exposed: %s)",
                entry.setup_id,
                sorted(unknown),
                sorted(available),
            )
        if entry.triggers and entry.predates(available) and (added := sorted(available - set(entry.triggers))):
            logger.warning(
                "Selection of tool %s is older than its module's triggers, %s turned on by default: update the "
                "selection to choose otherwise",
                entry.setup_id,
                added,
            )
        logger.debug(
            "Tool %s resolved to module %s: triggers on %s, exposed %s",
            entry.setup_id,
            setup.module_id,
            sorted(on),
            sorted(available),
        )
        return tool_info


class _ToolReferenceInputSchema:
    """Custom JSON schema generator with configurable maxItems and ui:options."""

    def __init__(
        self,
        setup_ids: list[str] | None,
        module_ids: list[str] | None,
        tag_ids: list[str] | None,
        categories: list[str] | None,
        max_tools: int = 0,
        min_tools: int = 0,
    ) -> None:
        self.setup_ids = setup_ids or []
        self.module_ids = module_ids
        self.tag_ids = tag_ids or []
        self.max_tools = max_tools
        self.min_tools = min_tools
        self.categories = categories or []

    def __get_pydantic_json_schema__(
        self,
        _schema: CoreSchema,
        _handler: GetJsonSchemaHandler,
    ) -> JsonSchemaValue:
        """Generate JSON schema as array for UI, hiding ToolReference complexity.

        Returns:
            JSON schema as array with ui:widget toolSelect.
        """
        json_schema: dict[str, object] = {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "setupId": {"type": "string"},
                    "triggers": {
                        "type": "object",
                        "additionalProperties": {"type": "boolean"},
                        "maxProperties": 100,
                    },
                },
                "required": ["setupId", "triggers"],
            },
        }
        if self.max_tools > 0:
            json_schema["maxItems"] = self.max_tools
        if self.min_tools > 0:
            json_schema["minItems"] = self.min_tools
        json_schema["ui:widget"] = "toolSelect"
        json_schema["ui:options"] = {
            "setupIds": self.setup_ids or [],
            "tagIds": self.tag_ids or [],
            "categories": self.categories or [],
            "moduleIds": self.module_ids or [],
            "showModules": self.module_ids is not None,
        }
        return json_schema


def tool_reference_input(
    setup_ids: list[str] | None = None,
    module_ids: list[str] | None = None,
    tag_ids: list[str] | None = None,
    categories: list[str] | None = None,
    max_tools: int = 0,
    min_tools: int = 0,
) -> type[ToolReference]:
    """Create ToolReferenceInput type with schema options and validation.

    Args:
        setup_ids: Setup IDs for the user to choose from.
        module_ids: Module IDs for the user to choose from.
        tag_ids: Tag IDs for the user to choose from.
        categories: Categories for the user to choose from.
        max_tools: Maximum tools allowed. 0 for unlimited.
        min_tools: Minimum tools required. 0 for no minimum; above 0 the field has no default.

    Returns:
        Annotated type for use in Pydantic models; it refuses a selection outside ``min_tools``-``max_tools`` with a
        ValidationError.
    """

    def validate_tools_count(v: ToolReference) -> ToolReference:
        """Validate selected_tools count against min/max constraints.

        Returns:
            The validated ToolReference.

        Raises:
            ValueError: If count is below min_tools or above max_tools.
        """
        count = len(v.selected_tools)
        if min_tools > 0 and count < min_tools:
            msg = f"At least {min_tools} tools required, got {count}"
            raise ValueError(msg)
        if max_tools > 0 and count > max_tools:
            msg = f"At most {max_tools} tools allowed, got {count}"
            raise ValueError(msg)
        return v

    def serialize_to_list(v: ToolReference) -> list[dict[str, object]]:
        """Serialize ToolReference as list of dicts for frontend compatibility.

        Returns:
            List of ``{"setupId", "triggers"}`` selection dicts.
        """
        return [{"setupId": t.setup_id, "triggers": t.triggers} for t in v.selected_tools]

    schema = _ToolReferenceInputSchema(
        setup_ids=setup_ids or [],
        module_ids=module_ids,
        tag_ids=tag_ids or [],
        categories=categories or [],
        max_tools=max_tools,
        min_tools=min_tools,
    )

    # When min_tools > 0, omit the default so the field is required — an empty
    # ToolReference can never satisfy the constraint, and Pydantic v2 ignores
    # validate_default inside Annotated/Field, so the only reliable way to
    # prevent silent acceptance of the default is to not have one.
    field = Field() if min_tools > 0 else Field(default_factory=ToolReference)

    return Annotated[  # type: ignore[return-value]  # Returns Annotated type, not ToolReference directly
        ToolReference,
        AfterValidator(validate_tools_count),
        PlainSerializer(serialize_to_list, return_type=list[dict[str, object]]),
        schema,
        field,
    ]
