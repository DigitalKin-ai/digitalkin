"""This module contains the abstract base class for setup strategies."""

import datetime as dt
from abc import ABC, abstractmethod
from typing import Any

from pydantic import (
    AliasChoices,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    ValidationInfo,
    ValidatorFunctionWrapHandler,
    field_validator,
    model_validator,
)

from digitalkin.logger import logger
from digitalkin.models.services.registry import RegistrySetupStatus
from digitalkin.models.services.storage import Visibility


class SetupVersionData(BaseModel):
    """Pydantic model for SetupVersion data validation.

    ``structure`` maps a leaf key path in ``content`` to a description of what is there,
    written by the agent that created or updated the setup and used to fetch one key of a
    large configuration (see :class:`~digitalkin.utils.json_structure.JsonStructure`). It
    belongs to the services surface; other setup kinds leave it empty. ``None`` means the
    version was cut without one, as opposed to ``{}``, a carried empty map.

    ``documentation`` is free text indexed by the registry search, cut with the version
    that carries it.

    ``creation_date`` also validates from the wire name ``created_at``.

    A draft is an unversioned working copy a mission edits in place: ``draft`` is True and
    ``version`` is empty until it is published as one numbered version.

    A validation error never repeats its input: the content may hold a secret, and the error is logged.
    """

    model_config = ConfigDict(hide_input_in_errors=True)

    id: str
    setup_id: str
    version: str = ""
    draft: bool = False
    documentation: str = ""
    content: dict[str, Any]
    structure: dict[str, str] | None = None
    creation_date: dt.datetime = Field(validation_alias=AliasChoices("creation_date", "created_at"))

    @field_validator("content")
    @classmethod
    def _whole_numbers_are_int(cls, content: dict[str, Any]) -> dict[str, Any]:
        """Read a whole number of the content back as int, in place.

        The wire carries the content as a protobuf Struct, which holds every number as a double: a
        stored ``1`` arrives as ``1.0``. A whole number below 2**53 in magnitude, which no other integer
        is stored as, is turned back into an int; any other number (±2**53 too, which ±(2**53 + 1) is
        stored as) stays a float.

        Returns:
            The content, its whole numbers as int.
        """
        stack: list[dict[str, Any] | list[Any]] = [content]
        while stack:
            node = stack.pop()
            for key, value in node.items() if isinstance(node, dict) else enumerate(node):
                if isinstance(value, float) and value.is_integer() and abs(value) < 2**53:
                    node[key] = int(value)  # type: ignore[index]
                elif isinstance(value, dict | list):
                    stack.append(value)
        # TODO(validate): SETUP-INT-ROUNDTRIP whole numbers of a setup's content read back as int, not float
        logger.debug("[VALIDATE SETUP-INT-ROUNDTRIP] setup content read with whole numbers as int")
        return content

    @model_validator(mode="after")
    def _published_has_a_label(self) -> "SetupVersionData":
        """Refuse a published version without a label: only a draft has none.

        Returns:
            The version unchanged.

        Raises:
            ValueError: ``draft`` is False and ``version`` is empty.
        """
        if not self.draft and not self.version:
            # TODO(validate): SETUP-VERSION-LABEL-REQUIRED no published version is ever read without its label
            logger.warning(
                "[VALIDATE SETUP-VERSION-LABEL-REQUIRED] version %s of %s refused: published without a label",
                self.id,
                self.setup_id,
            )
            msg = "a published version carries a label; only a draft has none"
            raise ValueError(msg)
        return self


class SetupVersionPage(BaseModel):
    """A page of a setup's versions, most recent first."""

    setup_versions: list[SetupVersionData]
    total_count: int
    current_setup_version_id: str = ""


class SetupData(BaseModel):
    """Pydantic model for Setup data validation.

    ``status``/``visibility`` are coerced to their SDK enums by name: a proto enum name
    (``READY``, ``PRIVATE``) or any-case string maps to the matching member, and an
    empty or unmirrored value becomes ``UNSPECIFIED``.

    The setup's documentation lives on the version that carries it — read it at
    ``current_setup_version.documentation``.

    ``organisation_id`` also validates from the wire name ``organization_id``.

    The ``draft_*`` fields name the setup's open draft (its version id, the mission holding it and
    when it expires); they are ``None`` when there is none. An expired draft that no other write
    replaced stays reported, its ``draft_expires_at`` in the past: its mission can still publish it.

    A validation error never repeats its input: the content of its version may hold a secret.
    """

    model_config = ConfigDict(hide_input_in_errors=True)

    id: str
    name: str
    organisation_id: str = Field(validation_alias=AliasChoices("organisation_id", "organization_id"))
    owner_id: str
    module_id: str
    current_setup_version: SetupVersionData
    status: RegistrySetupStatus = RegistrySetupStatus.UNSPECIFIED
    visibility: Visibility = Visibility.UNSPECIFIED
    draft_setup_version_id: str | None = None
    draft_mission_id: str | None = None
    draft_expires_at: dt.datetime | None = None

    @field_validator("visibility", mode="wrap")
    @classmethod
    def _unmirrored_visibility_is_unspecified(
        cls, value: object, handler: ValidatorFunctionWrapHandler, info: ValidationInfo
    ) -> Visibility:
        """Read a visibility this SDK does not mirror (a newer backend's name or number) as UNSPECIFIED.

        Returns:
            The matching member, or ``UNSPECIFIED`` instead of failing the whole read.
        """
        try:
            return handler(value)
        except ValidationError:
            # TODO(validate): SETUP-VISIBILITY-UNMIRRORED a setup with an unmirrored visibility loads as UNSPECIFIED
            logger.warning(
                "[VALIDATE SETUP-VISIBILITY-UNMIRRORED] unmirrored visibility %r read as UNSPECIFIED",
                value,
                extra={"setup_id": info.data.get("id")},
            )
            return Visibility.UNSPECIFIED


class SetupWrite(BaseModel):
    """What a revision write answers: where it landed, never its content.

    ``version`` is the label of a published version; it is empty for a draft, or when the
    response does not show it. ``draft_expires_at`` is the expiry a draft write set, ``None`` for
    any other write.
    """

    setup_id: str
    setup_version_id: str
    version: str
    draft: bool
    draft_expires_at: dt.datetime | None = None


class SetupPage(BaseModel):
    """A page of setups matching a listing's filters."""

    setups: list[SetupData]
    total_count: int


class SetupStrategy(ABC):
    """Abstract base class for setup strategies.

    Mirrors the SetupService protocol (setup-level CRUD, listing, visibility change) and
    the SetupVersionService protocol (version CRUD, listing, activation).
    """

    def __init__(self) -> None:
        """Initialize the setup strategy."""

    def __post_init__(self, *args: Any, **kwargs: Any) -> None:
        """Lifecycle hook for post-initialization. Subclasses override with specific params."""

    @staticmethod
    def page_limit(limit: Any) -> int:
        """Resolve a requested page size the AIP-158 way, before any call.

        Args:
            limit: The requested size; None or 0 asks for the default.

        Returns:
            20 for None or 0, the size itself up to 100, 100 above it.

        Raises:
            ValueError: The size is negative.
        """
        size = int(limit or 20)
        if size < 0:
            # TODO(validate): SETUP-PAGE-LIMIT no caller lists with a negative limit, both backends refuse it
            logger.info("[VALIDATE SETUP-PAGE-LIMIT] negative limit %d refused", size)
            msg = f"limit is {size}; a page holds 1 to 100 items, 0 asks for the default 20"
            raise ValueError(msg)
        if size > 100:  # The backend's maximum page # ruff: ignore[magic-value-comparison]
            logger.info("[VALIDATE SETUP-PAGE-LIMIT] limit %d lowered to the maximum page of 100", size)
            return 100
        return size

    @abstractmethod
    async def get_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Retrieve a setup by its unique identifier.

        Args:
            setup_dict: Dictionary with 'setup_id', optional 'version', and optional
                'structure_key'. One key path projects the version content down to that
                path, and a path the content does not have is refused as not found;
                omitting it or passing an empty string returns the whole document.

        Returns:
            The setup with its current version populated.
        """

    async def create_service_setup(
        self,
        name: str,
        content: dict[str, Any],
        documentation: str = "",
        structure: dict[str, str] | None = None,
    ) -> SetupData:
        """Create a service setup — a shareable configuration document.

        Only a name and the content JSON are needed; everything else (owner,
        organisation, backing module, kind) is derived server-side.

        Args:
            name: Human-readable service name.
            content: The service configuration JSON.
            documentation: Free text describing the service, indexed by the registry search.
            structure: The ``{key path: description}`` map the agent wrote for ``content``.

        Returns:
            The created setup with its initial version.
        """
        return await self.create_setup({
            "name": name,
            "content": content,
            "documentation": documentation,
            "structure": structure,
        })

    @abstractmethod
    async def list_setups(self, setup_dict: dict[str, Any]) -> SetupPage:
        """List setups, optionally filtered.

        Args:
            setup_dict: Dictionary with optional 'organization_id', 'owner_id' and
                'module_id' filters, optional 'statuses' (``RegistrySetupStatus`` members or
                their names; UNSPECIFIED is refused) and optional 'limit' / 'offset' (see
                :meth:`page_limit`).

        Returns:
            The requested page and the total count of matching setups.
        """

    @abstractmethod
    async def create_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Create a new setup; owner/organisation/module derive from the request context.

        Args:
            setup_dict: Dictionary with 'name', 'content', optional 'documentation' and
                optional 'structure' — the ``{key path: description}`` map the agent
                wrote, stored as written with only each description's length bounded.

        Returns:
            The created setup with its initial version.
        """

    @abstractmethod
    async def update_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Update a setup's name and current version content.

        Args:
            setup_dict: Dictionary with 'setup_id', 'name', 'content' and optional
                'documentation' (cut onto the new version, like 'content') and optional
                'structure'. The map belongs to the content it describes, so a revision
                carries only the map its own call supplied; omitting it leaves the new
                revision without one.

        Returns:
            The updated setup with its current version.
        """

    @abstractmethod
    async def write_revision(self, setup_dict: dict[str, Any]) -> SetupWrite:
        """Write a revision of a setup: a draft, or a published version, without returning its content.

        Args:
            setup_dict: Dictionary with 'setup_id', 'name', 'content', optional 'documentation' and
                'structure' (as ``update_setup``), 'set_as_current' (bool), 'draft' (bool: write the
                setup's draft instead of a version), 'setup_version_id' (the draft being written or
                published, absent to open one) and 'mission_id' (the mission holding the draft). A draft
                write never renames the setup: 'name' is applied when a non-draft write lands.

        Returns:
            Where the write landed: the setup, the version id, its label and whether it is a draft.
        """

    @abstractmethod
    async def delete_setup(self, setup_dict: dict[str, Any]) -> bool:
        """Delete a setup by its unique identifier: the backend archives it, and an archived setup reads as not found.

        Args:
            setup_dict: Dictionary with the 'setup_id'.

        Returns:
            bool: True once archived, again for an archived setup; False when the setup could not be
                deleted (e.g. not found).
        """

    @abstractmethod
    async def change_visibility(self, setup_dict: dict[str, Any]) -> SetupData:
        """Change a setup's visibility scope.

        Args:
            setup_dict: Dictionary with 'setup_id' and 'visibility'
                (``public`` | ``private`` | ``internal``).

        Returns:
            The setup with its updated visibility.
        """

    @abstractmethod
    async def create_setup_version(self, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Cut a new version of a setup.

        Args:
            setup_dict: Dictionary with 'setup_id', 'version' (the label), 'content',
                optional 'structure', optional 'documentation' and optional
                'set_as_current' (defaults to False: the version is staged).

        Returns:
            The created version.
        """

    @abstractmethod
    async def get_setup_version(self, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Retrieve a setup version by its unique identifier.

        Args:
            setup_dict: Dictionary with the 'setup_version_id'.

        Returns:
            The requested version.
        """

    @abstractmethod
    async def update_setup_version(self, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Edit a setup version in place; only the supplied fields change.

        Args:
            setup_dict: Dictionary with 'setup_version_id' and at least one of 'version',
                'content', 'documentation' (``""`` clears it) or 'structure'. A missing or
                ``None`` field is left unchanged.

        Returns:
            The updated version.
        """

    @abstractmethod
    async def delete_setup_version(self, setup_dict: dict[str, Any]) -> bool:
        """Delete a setup version by its unique identifier.

        Args:
            setup_dict: Dictionary with the 'setup_version_id' and optional 'raise_refusal' (bool): raise
                the setup service's refusal instead of answering False.

        Returns:
            bool: True once deleted, False when the version could not be deleted.

        Raises:
            SetupServiceError: With 'raise_refusal', the version could not be deleted; the message is
                the setup service's reason (``SetupNotFoundError`` for a missing version).
        """

    @abstractmethod
    async def list_setup_versions(self, setup_dict: dict[str, Any]) -> SetupVersionPage:
        """List a setup's versions, most recent first.

        Args:
            setup_dict: Dictionary with 'setup_id' and optional 'limit' / 'offset' (see
                :meth:`page_limit`).

        Returns:
            The requested page, its total count and the currently active version id.
        """

    @abstractmethod
    async def set_current_setup_version(self, setup_dict: dict[str, Any]) -> SetupData:
        """Activate an existing version of a setup, making it the current one.

        Args:
            setup_dict: Dictionary with 'setup_id' and 'setup_version_id'.

        Returns:
            The setup with its newly activated version.
        """
