"""Shared foundation for the Registry Toolkit managers (Tools / Services / Kins).

All three managers operate on **setups** of a given ``module_type`` (Tool =
TOOL_MODULE, Service = SERVICE, Kin = ARCHETYPE). They share the same CRUD actions
and the same guard/invalidate/normalise plumbing, so this module holds:

- :class:`RegistryActionCtx` — what an action needs to run (setup + registry services
  and the manager's object type);
- :class:`RegistryAction` — the abstract, discriminated action base;
- :class:`RegistryObjectToolKit` — the base toolkit carrying the shared plumbing.

Each manager is then a thin subclass declaring its ``module_type`` and a single
``manage_*`` dispatcher over its own action union.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import re
import time
import weakref
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Literal, TypeVar

from agno.tools.function import Function
from google.protobuf.message import Message as ProtoMessage
from pydantic import (
    BaseModel,
    PrivateAttr,
    TypeAdapter,
    ValidationError,
    computed_field,
    create_model,
    field_validator,
)

from digitalkin.community.agno.toolkits.base import DkToolkit
from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.logger import logger
from digitalkin.models.services.registry import RegistryModuleType
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.registry.exceptions import RegistryModuleNotFoundError, RegistryServiceError
from digitalkin.services.setup.exceptions import SetupNotFoundError, SetupServiceError
from digitalkin.utils.json_structure import JsonStructure
from digitalkin.utils.proto_utils import ProtoUtils
from digitalkin.utils.setup_content_validator import SetupContentValidator

if TYPE_CHECKING:
    from collections.abc import Awaitable

    from agno.models.base import Model

    from digitalkin.models.module import ModuleContext
    from digitalkin.services.registry.registry_strategy import RegistryStrategy
    from digitalkin.services.setup.setup_strategy import SetupData, SetupStrategy, SetupVersionData, SetupWrite


class BaseActionCtx:
    """Base for the per-manager action contexts passed to :meth:`BaseAction.execute`.

    A marker base carrying no shared state — each manager family defines its own context
    (services + object type for the CRUD managers, live tool list + notifier for the loader).
    """

    __slots__ = ()


CtxT = TypeVar("CtxT", bound=BaseActionCtx)


class BaseAction(BaseModel, ABC, Generic[CtxT]):
    """Base for every manager's discriminated actions.

    Each concrete action declares an ``action`` ``Literal`` discriminator, carries its
    parameters as fields, and implements :meth:`execute`, which runs it against its manager's
    context ``CtxT`` and returns the raw result. Abstract, so it is never a valid discriminator
    target and is never instantiated. ``display_name`` is the action's user-facing label; it is
    a class variable, so it never enters the schema sent to the LLM.
    """

    display_name: ClassVar[str | None] = None

    @abstractmethod
    async def execute(self, ctx: CtxT) -> Any:
        """Run this action against its manager's context and return the raw result.

        Args:
            ctx: The manager-specific action context.

        Returns:
            The raw result the manager's dispatcher normalises and wraps in the envelope.
        """


class DraftTarget(BaseModel):
    """Which version of a setup an action read or wrote, reported in the envelope's ``target``.

    Attributes:
        target: ``draft`` when the action worked on this mission's draft, ``published`` otherwise.
        draft_id: The draft's version id, when ``target`` is ``draft``.
        draft_expires_at: When this mission's draft expires (another mission may then replace it), or when
            another mission's draft, which blocks writes, expires. UTC.
        held_by_other_mission: Another mission holds the setup's draft; the action saw the published version.
    """

    target: Literal["draft", "published"]
    draft_id: str | None = None
    draft_expires_at: dt.datetime | None = None
    held_by_other_mission: bool = False

    @computed_field  # type: ignore[prop-decorator]
    @property
    def draft_expires_in_minutes(self) -> int | None:
        """Whole minutes left before ``draft_expires_at``, 0 once past; ``None`` without an expiry.

        A model reads a UTC timestamp as local time: the minutes left need no clock.
        """
        if self.draft_expires_at is None:
            return None
        expires = self.draft_expires_at.replace(tzinfo=self.draft_expires_at.tzinfo or dt.UTC)
        return max(0, int((expires - dt.datetime.now(dt.UTC)).total_seconds() // 60))


@dataclass(frozen=True, slots=True)
class RegistryActionCtx(BaseActionCtx):
    """What a registry action needs to run.

    Attributes:
        setup: The setup service strategy (CRUD writes + create).
        registry: The registry service strategy (search + service load).
        module_type: The manager's object type, used to filter searches and tag creates.
        context: Module context; enables pre-write ``content`` validation against the module's
            config schema. ``None`` outside a running job — validation is then skipped.
        writer: The model that writes ``generate`` sections; ``None`` until the toolkit is bound to a host.
        locks: One lock per setup id, shared by every manager of the process; an entry lives as
            long as a write holds or awaits it.
        kinds: The type of each module resolved in this process, with when it was read: a module
            never changes type, so the entry only ages out (10 min) to drop a removed module.
    """

    locks: ClassVar[weakref.WeakValueDictionary[str, asyncio.Lock]] = weakref.WeakValueDictionary()
    kinds: ClassVar[dict[str, tuple[RegistryModuleType, float]]] = {}

    setup: SetupStrategy
    registry: RegistryStrategy
    module_type: RegistryModuleType
    context: ModuleContext | None = None
    writer: Model | None = None

    @classmethod
    def lock(cls, setup_id: str) -> asyncio.Lock:
        """Return the lock that serializes the read-modify-writes of one setup in this process.

        Args:
            setup_id: The setup a write is about to read and rewrite.

        Returns:
            The setup's lock, created on first use.
        """
        lock = cls.locks.get(setup_id)
        if lock is None:
            lock = cls.locks[setup_id] = asyncio.Lock()
        elif lock.locked():
            # TODO(validate): SERVICE-WRITE-LOCK two parallel edits of one service both land
            logger.info("[VALIDATE SERVICE-WRITE-LOCK] Write on %s waits for another", setup_id)
        return lock

    def mission_id(self) -> str:
        """Return the mission this module runs for.

        Returns:
            The mission id, empty without a module context.
        """
        return "" if self.context is None else self.context.session.current_ids()["mission_id"]

    def owns_draft(self, setup: SetupData) -> bool:
        """Tell whether the setup's draft is held by this mission.

        SurrealDB escapes a record id holding anything outside ``[A-Za-z0-9_]`` (``missions:⟨8f2e-4a1b⟩``),
        and the same id may reach the module unescaped: both sides are compared with the brackets
        removed, except around a number, where they mark a string key apart from an integer one.

        Args:
            setup: The setup as ``get_setup`` returned it.

        Returns:
            True when a draft is open and its mission is this one.
        """
        mission = self.mission_id()
        if not setup.draft_mission_id or not mission:
            return False
        ids = [
            re.sub(
                r"⟨([^⟩]*)⟩",
                lambda part: part.group(0) if re.fullmatch(r"-?\d+(\.\d+)?", part.group(1)) else part.group(1),
                value,
            )
            for value in (setup.draft_mission_id, mission)
        ]
        return ids[0] == ids[1]

    def published_target(self, setup: SetupData) -> DraftTarget:
        """Describe the published version as an action's target, without reading any draft.

        Args:
            setup: The setup as ``get_setup`` returned it, carrying its draft fields.

        Returns:
            The target, flagged as held with its expiry while another mission's draft locks the setup.
        """
        if not setup.draft_setup_version_id or self.owns_draft(setup):
            return DraftTarget(target="published")
        expires = setup.draft_expires_at
        # An expired draft no longer locks the setup against another mission (its next write replaces it).
        held = expires is None or expires.replace(tzinfo=expires.tzinfo or dt.UTC) > dt.datetime.now(dt.UTC)
        return DraftTarget(target="published", draft_expires_at=expires if held else None, held_by_other_mission=held)

    async def read_draft(self, setup_id: str, draft_id: str) -> SetupVersionData:
        """Read a draft by the id the setup named, which may have closed since.

        Args:
            setup_id: The setup holding the draft.
            draft_id: The draft's version id.

        Returns:
            The version: still a draft, or the published version it became (a draft keeps its id).

        Raises:
            SetupNotFoundError: The draft was discarded, or replaced after it expired.
        """
        try:
            return await self.setup.get_setup_version({"setup_version_id": draft_id})
        except SetupNotFoundError as error:
            msg = (
                f"the draft of {setup_id} no longer exists (discarded, or replaced after it expired): "
                "read the service again with 'get'"
            )
            raise SetupNotFoundError(msg) from error

    async def base(self, setup: SetupData, *, published: bool = False) -> tuple[SetupVersionData, DraftTarget]:
        """Resolve the version an action reads and edits: this mission's draft, else the published one.

        Args:
            setup: The setup as ``get_setup`` returned it, carrying its draft fields.
            published: Read the published version even when this mission's draft is open.

        Returns:
            The base version and the target to report in the envelope. Another mission's draft is
            never read: the published version is returned, flagged as held with its expiry while the
            draft still locks the setup. This mission's own draft is read whatever its expiry.
        """
        if not setup.draft_setup_version_id:
            return setup.current_setup_version, DraftTarget(target="published")
        ids = None if self.context is None else self.context.session.current_ids()
        owned = self.owns_draft(setup)
        if owned and not published:
            version = await self.read_draft(setup.id, setup.draft_setup_version_id)
            target = DraftTarget(target="draft", draft_id=version.id, draft_expires_at=setup.draft_expires_at)
        else:
            if owned:
                # TODO(validate): DRAFT-READ-PUBLISHED get/load published=true read the published version, draft open
                logger.info("[VALIDATE DRAFT-READ-PUBLISHED] %s: published version read, own draft open", setup.id)
            version = setup.current_setup_version
            target = self.published_target(setup)
        # TODO(validate): DRAFT-BASE the base of an action is this mission's draft, never another mission's
        logger.info(
            "[VALIDATE DRAFT-BASE] %s reads %s (draft %s, held_by_other_mission %s)",
            setup.id,
            target.target,
            target.draft_id,
            target.held_by_other_mission,
            extra=ids,
        )
        return version, target

    async def write(
        self,
        setup_id: str,
        target: DraftTarget,
        *,
        name: str,
        content: dict[str, Any],
        documentation: str,
        structure: dict[str, str] | None,
        set_as_current: bool,
    ) -> SetupWrite:
        """Write an edited version where :meth:`base` read it: into the mission's draft, else as a new version.

        Args:
            setup_id: The setup being written.
            target: What ``base`` answered; a draft's expiry is updated to the one the write set.
            name: The setup's name.
            content: The whole configuration.
            documentation: The version's documentation.
            structure: The version's key map.
            set_as_current: Activate the new version; ignored for a draft, which is never current.

        Returns:
            Where the write landed.
        """
        draft = target.target == "draft"
        # TODO(validate): DRAFT-WRITE with a draft open every write lands in it (draft, never current, its id)
        logger.info("[VALIDATE DRAFT-WRITE] %s: write targets %s", setup_id, target.target)
        write = await self.setup.write_revision({
            "setup_id": setup_id,
            "name": name,
            "content": content,
            "set_as_current": set_as_current and not draft,
            "documentation": documentation,
            "structure": structure,
            "draft": draft,
            "setup_version_id": target.draft_id,
            "mission_id": self.mission_id() if draft else "",
        })
        if draft:
            target.draft_expires_at = write.draft_expires_at or target.draft_expires_at
        return write

    async def validate_content(self, module_id: str, content: dict[str, Any], stored: dict[str, Any]) -> None:
        """Validate ``content`` against the module's config schema before a write (best-effort).

        No-op when no context is wired, for a service, or when the schema can't be fetched (the
        module's own ``ConfigSetupModule`` stays the authoritative backstop). When the schema IS available and
        the content doesn't match, raises so the dispatcher returns a correctable fail envelope.

        A top-level key the schema leaves out but the stored version holds with the same value passes:
        the schema hides a module's internal fields (``ui:widget: hidden``) its config setup writes, such
        as ``processed_knowledge_files``, so they can be kept as they are, not changed.

        Args:
            module_id: The backing module whose config schema to validate against.
            content: The setup ``content`` about to be written.
            stored: The content of the setup's current version.

        Raises:
            ValueError: The content is missing a required field or has a wrong-typed one.
        """
        # A service's content is free-form JSON kept by the setup service: its backing module runs
        # no server, so asking it for a schema dials a registry address nothing listens on.
        if self.context is None or self.module_type == RegistryModuleType.SERVICE:
            return
        try:
            schema = await self.context.get_module_config_schema(module_id)
        except Exception as error:
            logger.warning("content validation skipped (schema fetch failed for %s): %s", module_id, error)
            return
        declared = schema.get("properties") or {}
        kept = {key for key, value in content.items() if key not in declared and key in stored and stored[key] == value}
        if kept:
            # TODO(validate): SETUP-HIDDEN-FIELD-KEPT an rdf-kg/storage setup updated with its own content is accepted
            logger.info("[VALIDATE SETUP-HIDDEN-FIELD-KEPT] %s keeps hidden keys %s as stored", module_id, sorted(kept))
        SetupContentValidator.validate({key: value for key, value in content.items() if key not in kept}, schema)

    async def ensure_kind(self, setup_id: str, *, orphan_ok: bool = False, key: str | None = None) -> SetupData:
        """Read a setup by id and assert its backing module is this manager's type.

        The three managers share one ``SetupService`` backend, so an id resolves whatever
        its kind — a raw ``get``/``update``/``delete`` would let ``kins_manager`` read a
        tool or ``tools_manager`` delete a service. The read is the one the action needs (``key``
        narrows it to one part, carrying the setup's ``module_id`` all the same) and refuses a
        deleted id; the module's type comes from :attr:`kinds` or the registry. A keyed read the
        setup service refuses is followed by the whole read, kind-checked: a foreign setup gets
        the same refusal whatever keys it holds, and the key is resolved here, a dotted list index
        (``items.0.title``) read the grammar's way (``items[0].title``).

        Args:
            setup_id: The setup id the action targets.
            orphan_ok: Accept a setup whose backing module the registry cannot resolve at all.
                Only ``delete`` sets this — see below.
            key: Read only this structure key of the configuration.

        Returns:
            The resolved setup, its content narrowed to ``{key: part}`` when ``key`` is given.

        Raises:
            ValueError: The setup's backing module is not of this manager's type.
            RegistryModuleNotFoundError: The backing module cannot be resolved and ``orphan_ok``
                is not set.
            SetupNotFoundError: ``key`` names nothing in the configuration, whichever read found that out.
            SetupServiceError: The setup does not exist.
        """
        try:
            setup = await self.setup.get_setup({"setup_id": setup_id, "structure_key": key or ""})
        except SetupServiceError as error:
            if not key:
                raise
            # TODO(validate): KEYED-READ-KIND-FIRST a keyed load of a foreign setup answers the kind refusal, any key
            logger.info(
                "[VALIDATE KEYED-READ-KIND-FIRST] keyed read of %s refused (%s): kind checked on the whole setup",
                setup_id,
                error,
            )
            setup = await self.ensure_kind(setup_id, orphan_ok=orphan_ok)
            version = setup.current_setup_version
            path = JsonStructure.canonical(version.content, key)
            found = JsonStructure.resolve(version.content, [path])
            if not found:
                # The model reads one "not found" whatever answered: never the setup service's raw gRPC refusal.
                # TODO(validate): KEYED-READ-NOT-FOUND a load of a missing key answers "no path", never the gRPC text
                logger.info("[VALIDATE KEYED-READ-NOT-FOUND] keyed read of %s: %s not found", setup_id, key)
                msg = f"setup_id = {setup_id}: no path {key} in the configuration"
                raise SetupNotFoundError(msg) from error
            # TODO(validate): KEYED-READ-LOCAL a keyed read the setup service refuses is resolved on the whole setup
            logger.info("[VALIDATE KEYED-READ-LOCAL] keyed read of %s: %s resolved locally as %s", setup_id, key, path)
            return setup.model_copy(
                update={"current_setup_version": version.model_copy(update={"content": {key: found[path]}})}
            )
        now = time.monotonic()
        cached = self.kinds.get(setup.module_id)
        if cached is not None and now - cached[1] < 600:  # ruff: ignore[magic-value-comparison] - one use: a removed module ages out
            module_type = cached[0]
        else:
            try:
                module_type = (await self.registry.discover_by_id(setup.module_id)).module_type
            except RegistryModuleNotFoundError:
                # A setup can outlive its module (a create that resolved to a module the registry never
                # had, a module since removed). Its kind is then unknowable, so every manager refuses it
                # — including delete, which leaves a permanently unremovable record. An orphan belongs to
                # no type, so there is nothing to confuse it with: let delete through, and only delete.
                # Caught by class, not by message: a transient registry outage raises the plain
                # RegistryServiceError and still fails closed, so a reachable setup of another type is
                # never destroyed because the registry blinked.
                if not orphan_ok:
                    raise
                logger.warning("%s: %s has no resolvable module; allowing delete", type(self).__name__, setup_id)
                return setup
            if len(self.kinds) >= 512:  # ruff: ignore[magic-value-comparison] - one use: bound the process cache
                del self.kinds[next(iter(self.kinds))]
            self.kinds[setup.module_id] = (module_type, now)
        if module_type != self.module_type:
            msg = f"{setup_id} is not a {self.module_type.value} setup (kind mismatch); refused"
            raise ValueError(msg)
        return setup


class RegistryAction(BaseAction[RegistryActionCtx], ABC):
    """Base for the discriminated registry actions shared across the three CRUD managers.

    Inherits the abstract :meth:`~BaseAction.execute` and binds it to
    :class:`RegistryActionCtx` (setup + registry services and the manager's object type).
    ``writes`` marks state-mutating operations so the dispatcher invalidates the
    servicer's setup cache after a successful call. Still abstract, so it is never a valid
    discriminator target and is never instantiated.
    """

    writes: ClassVar[bool] = False
    _target: DraftTarget | None = PrivateAttr(default=None)

    @property
    def target(self) -> DraftTarget | None:
        """The version this action worked on, set by actions that resolve a draft; ``None`` otherwise."""
        return self._target

    @field_validator("name", "documentation", check_fields=False)
    @classmethod
    def _text_has_no_control_chars(cls, value: str | None) -> str | None:
        """Reject control characters in user-facing free text so it fails loudly, not silently.

        ``name`` and ``documentation`` bypass the content validator, so without this a NUL byte
        or ANSI escape would reach persistence and be stripped there, altering the value without
        telling the caller. Applies to any action declaring either (update, service create).
        ``None`` is the "leave unchanged" marker on update and has nothing to check.

        Returns:
            The value unchanged when clean.

        Raises:
            ValueError: The value carries a control character.
        """
        return value if value is None else SetupContentValidator.reject_control_chars(value)

    @field_validator("content", check_fields=False)
    @classmethod
    def _content_keys_are_safe(cls, value: dict[str, Any]) -> dict[str, Any]:
        """Reject ``content`` keys carrying characters persistence would silently drop.

        The content validator checks values against the module's config schema, but object KEYS
        bypass it and reach storage verbatim, where a non-BMP (emoji) or control character is
        stripped — altering the written configuration with ``success:true`` and no diagnostic.
        Runs on any action declaring ``content`` (service create, update), including create which
        otherwise skips schema validation.

        Returns:
            The content unchanged when every key is safe.

        Raises:
            ValueError: A key (at any depth) carries a control or non-BMP character.
        """
        return SetupContentValidator.reject_unsafe_keys(value)


class RegistryObjectToolKit(DkToolkit):
    """Base toolkit for one Registry object type (Tool / Service / Kin).

    Subclasses set :attr:`module_type` and pass their action union + a single ``manage_*``
    entrypoint. This base owns the action context, the fail-safe guard, the best-effort cache
    invalidation and the JSON normalisation.

    The one tool is registered with ``skip_entrypoint_processing`` and an explicit schema, so
    Agno does **not** wrap it in ``validate_call``. A malformed LLM argument therefore reaches
    :meth:`_run` (which validates it into the union and returns a clean fail envelope the model
    self-corrects from) instead of raising a ``ValidationError`` Agno logs as an error traceback —
    a bad tool call is the model's mistake, not an SDK error.
    """

    module_type: ClassVar[RegistryModuleType]

    def __init__(
        self,
        setup: SetupStrategy,
        registry: RegistryStrategy,
        context: ModuleContext | None = None,
        *,
        name: str,
        actions: Any,
        description: str,
        entrypoint: Any,
        display_name: str,
    ) -> None:
        """Initialize the toolkit with the module's setup and registry services.

        Args:
            setup: The setup service strategy (shared with the servicer's base flow).
            registry: The registry service strategy.
            context: Module context; enables AG-UI notifications via the base toolkit.
            name: The agno tool name exposed to the model.
            actions: The discriminated action union this manager dispatches.
            description: The LLM-facing tool description.
            entrypoint: The bound ``manage_*`` method Agno calls (delegates to :meth:`_run`).
            display_name: The manager's user-facing label.
        """
        self._name = name
        self._actions = actions
        self._ctx_data = RegistryActionCtx(
            setup=setup, registry=registry, module_type=self.module_type, context=context
        )
        self._adapter = TypeAdapter(actions)
        # A wrapper model yields the exact ``{properties: {action: <union>}, $defs, required}`` schema
        # Agno would build for ``action: <union>`` — but paired with skip_entrypoint_processing it is
        # the *only* validation, done by us in _run rather than Agno's validate_call.
        args_schema = create_model(f"{name}_args", action=(actions, ...)).model_json_schema()
        tool = Function(
            name=name,
            description=description,
            parameters=args_schema,
            entrypoint=entrypoint,
            skip_entrypoint_processing=True,
        )
        super().__init__(name=name, tools=[tool], context=context, display_name=display_name)

    def display_labels(self, function_name: str, tool_args: dict[str, Any] | str | None) -> tuple[str, str | None]:  # ruff: ignore[unused-method-argument]
        """Label the manager and the action this call selects.

        Args:
            function_name: Technical name of the called function (the manager's single tool).
            tool_args: Call arguments carrying the ``action`` discriminator.

        Returns:
            ``(manager label, action label)``.
        """
        return self.display_name, self.action_label(tool_args, self._actions)

    async def _run(self, action: Any = None, **fields: Any) -> str:
        """Validate a raw discriminated action then dispatch it.

        The single entrypoint shared by every manager. Agno passes the model's raw ``action``
        payload (a dict); tests pass an already-built action instance — both go through
        :meth:`TypeAdapter.validate_python`. A validation failure (an out-of-range ``limit``, an
        empty ``content``, a missing field) becomes a clean fail envelope naming the offending
        field, never a raised ``ValidationError``.

        Args:
            action: The raw action payload, a JSON string of it, a built action instance, or the
                bare discriminator when the model flattened the call.
            fields: Sibling keyword arguments — the flattened action's own fields. ``Function``
                is registered with ``skip_entrypoint_processing``, so agno splats the model's
                arguments straight onto the entrypoint; without absorbing them here a flattened
                call dies as a ``TypeError`` inside agno instead of reaching validation.

        Returns:
            The dispatch envelope, or a fail envelope naming the invalid field(s).
        """
        payload = self._nest_action(action, fields)
        try:
            # Some models serialise the nested ``action`` object as a JSON string instead of an
            # object (the discriminated-union schema triggers it) — parse that with validate_json;
            # a dict (agno's parsed args) or an already-built instance (tests) go through
            # validate_python.
            parsed = (
                self._adapter.validate_json(payload)
                if isinstance(payload, str)
                else self._adapter.validate_python(payload)
            )
        except ValidationError as error:
            errors = error.errors()
            if all(item["type"] == "value_error" for item in errors):
                reason = "; ".join(
                    f"{'.'.join(str(p) for p in item['loc'][1:])}: {item['msg'].removeprefix('Value error, ')}"
                    if len(item["loc"]) > 1
                    else item["msg"].removeprefix("Value error, ")
                    for item in errors
                )
                # TODO(validate): REFUSAL-CLEAN-REASON a refused action answers "refused: <reason>"
                logger.info("[VALIDATE REFUSAL-CLEAN-REASON] %s refused: %s", self._name, reason)
                return self._fail(f"refused: {reason}", tool=self._name)
            detail = "; ".join(f"{'.'.join(str(p) for p in item['loc'])}: {item['msg']}" for item in errors)
            return self._fail(f"invalid action: {detail}", tool=self._name)
        return await self._dispatch(parsed)

    async def _guard(self, op: str, coro: Awaitable[Any]) -> tuple[bool, Any]:
        """Await a setup/registry call, converting failures into a fail envelope.

        Args:
            op: Action name, used in the error message and metadata.
            coro: The service coroutine to await.

        Returns:
            ``(True, result)`` on success; ``(False, fail_envelope)`` on any
            error — never raises into the agent loop.
        """
        try:
            return True, await coro
        except PermissionDeniedError as error:
            # The interceptor writes "[<rpc>] <the service's reason>": the reason is what the model can act on.
            # The server's text reaches the model: masked as any failure text, though Horizon's are fixed today.
            reason = ToolError.redact(str(error).partition("] ")[2] or str(error))
            # TODO(validate): GUARD-DENIAL-REASON a refused change of visibility tells the model why
            logger.info("[VALIDATE GUARD-DENIAL-REASON] %s: %s denied: %s", type(self).__name__, op, reason)
            return False, self._fail(f"permission denied: {op}: {reason}", tool=op)
        except (SetupServiceError, RegistryServiceError, ServerError, ValueError) as error:
            logger.warning("%s: %s failed: %s", type(self).__name__, op, error)
            text = str(error)
            if isinstance(error, ServerError):
                # The setup service names the draft that blocks a write, whichever mission holds it.
                text, hidden = re.subn(r"setup_versions:(?:⟨[^⟩]*⟩|[\w-]+)", "<hidden>", text)
                if hidden:
                    # TODO(validate): DRAFT-REFUSAL-HIDES-ID a write another mission's draft refuses never names it
                    logger.info("[VALIDATE DRAFT-REFUSAL-HIDES-ID] %s refused, version id hidden", op)
            return False, self._fail(text, tool=op)
        except Exception as error:
            # Backend contract surprises (KeyError, TypeError, ...) must not
            # raise into the agent loop either.
            logger.exception("%s: %s failed unexpectedly", type(self).__name__, op)
            return False, self._fail(f"{op} failed: {type(error).__name__}: {error}", tool=op)

    async def _invalidate(self) -> None:
        """Invalidate the servicer's setup cache after a successful write (best-effort).

        No-op when the callback is not installed (e.g. outside the M4 flow).
        """
        if self._ctx is None:
            return
        invalidate = vars(self._ctx.callbacks).get("invalidate_setup")
        if invalidate is None:
            return
        try:
            invalidate()
        except Exception:
            logger.exception("%s: setup-cache invalidation failed", type(self).__name__)

    @staticmethod
    def _jsonable(value: Any) -> Any:
        """Normalise a backend return value to a JSON-serializable form.

        Also echoes ``visibility`` back in the caller's vocabulary — the input enum is
        ``public``/``private``/``internal`` but the backend returns the proto name
        ``VISIBILITY_INTERNAL``, so a naive round-trip fails. Strip the prefix and
        lower-case it so the field read back matches the field written. Confined to the
        model branch on purpose: every action carrying a real setup visibility returns a
        ``SetupData``, while the actions returning a plain dict return a *configuration*
        (``load``) or its key map (``structure``), where a key called ``visibility`` is the
        service's own data and rewriting it would corrupt what the caller asked for.

        Args:
            value: A Pydantic model, proto message, or plain scalar/collection.

        Returns:
            A dict for models/protos, otherwise the value unchanged.
        """
        if isinstance(value, BaseModel):
            data = value.model_dump(mode="json")
            # A setup's draft fields name whichever mission holds the draft: only ``target`` reaches the model.
            for field in ("draft_setup_version_id", "draft_mission_id", "draft_expires_at"):
                data.pop(field, None)
            visibility = data.get("visibility")
            if isinstance(visibility, str) and visibility.startswith("VISIBILITY_"):
                data["visibility"] = visibility.removeprefix("VISIBILITY_").lower()
            # A None map means the version carries none, as on every tools and kins read.
            # Rendering it would put the feature on their surface.
            version = data.get("current_setup_version")
            if isinstance(version, dict) and "structure" in version and version["structure"] is None:
                logger.info("uncarried structure omitted: setup_id=%s", data.get("id"))
                del version["structure"]
            return data
        if isinstance(value, ProtoMessage):
            return ProtoUtils.proto_to_dict(value)
        return value

    async def _dispatch(self, action: Any) -> str:
        """Run one discriminated action end-to-end behind a fail-safe guard.

        Shared by every manager: it awaits the action's service call through
        :meth:`_guard`, invalidates the setup cache after a successful write, and
        wraps the result in the canonical envelope. The whole body is guarded, so any
        error — a backend failure, a bad payload the agent sent, or an unexpected
        surprise — becomes a clean fail envelope instead of a raw traceback in the
        logs; it never raises into the agent loop.

        Args:
            action: The concrete :class:`RegistryAction` the agent selected.

        Returns:
            The canonical success envelope, or a fail envelope on any error.
        """
        try:
            ok, result = await self._guard(action.action, action.execute(self._ctx_data))
            if not ok:
                return result
            if action.writes:
                await self._invalidate()
            return self._ok(
                self._jsonable(result),
                tool=action.action,
                **(
                    {}
                    if action.target is None
                    else {"target": action.target.model_dump(mode="json", exclude_none=True)}
                ),
            )
        except Exception as error:
            logger.exception("%s: action dispatch failed unexpectedly", type(self).__name__)
            return self._fail(f"action failed: {type(error).__name__}: {error}", tool="dispatch")
