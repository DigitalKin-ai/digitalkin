"""In-memory setup strategy mirroring the SetupService protocol."""

import datetime as dt
import secrets
import string
import time
from typing import Any

from google.protobuf import json_format, struct_pb2
from pydantic import ValidationError
from typing_extensions import deprecated

from digitalkin.logger import logger
from digitalkin.models.services.registry import RegistrySetupStatus
from digitalkin.models.services.storage import Visibility
from digitalkin.services.setup.exceptions import SetupNotFoundError, SetupServiceError
from digitalkin.services.setup.setup_strategy import (
    SetupData,
    SetupPage,
    SetupStrategy,
    SetupVersionData,
    SetupVersionPage,
    SetupWrite,
)
from digitalkin.utils.json_structure import JsonStructure
from digitalkin.utils.proto_utils import ProtoUtils
from digitalkin.utils.setup_content_validator import SetupContentValidator


@deprecated(
    "DefaultSetup is deprecated: the local strategies are no longer kept equal to the services; "
    "use the remote strategy (GrpcSetup)"
)
class DefaultSetup(SetupStrategy):
    """Deprecated: no longer kept equal to the setup service; use GrpcSetup.

    In-memory implementation of the setup strategy.

    A write is held to the rules the backend enforces (a name of 1 to 255 characters, a version
    label of at most 128, an object content a protobuf Struct can carry, a page offset of 0 or
    more), is built whole before it changes anything, and stores its content as the Struct carries
    it. Every answer is a copy: changing it, or the dict a write was given, leaves the store as is.
    """

    setups: dict[str, SetupData]
    # Every version ever cut, oldest first, keyed by setup id — the local stand-in for
    # the service's version table that ListSetupVersions pages over.
    versions: dict[str, list[SetupVersionData]]
    # The open draft of a setup, if any: (the draft, the mission holding it, last write as epoch
    # seconds). It lives beside ``versions``, never in it, so no listing or activation sees it.
    drafts: dict[str, tuple[SetupVersionData, str, float]]

    def __init__(self) -> None:
        """Initialize the default setup strategy."""
        super().__init__()
        self.setups = {}
        self.versions = {}
        self.drafts = {}

    @staticmethod
    def _new_id() -> str:
        """Generate a random identifier.

        Returns:
            A 16-char alphanumeric id.
        """
        return "".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(16))

    @staticmethod
    def _reject_over(field: str, text: str, cap: int) -> None:
        """Refuse a text longer than the protocol carries, as the backend does.

        Args:
            field: The field name, for the message.
            text: The text about to be written.
            cap: The protocol's ``max_len`` on that field.

        Raises:
            ValueError: The text is over ``cap`` characters.
        """
        if len(text) > cap:
            # TODO(validate): SETUP-LOCAL-PROTOCOL-RULES local mode refuses what the backend refuses
            logger.info("[VALIDATE SETUP-LOCAL-PROTOCOL-RULES] %s of %d characters refused", field, len(text))
            msg = f"{field} is {len(text)} characters; the protocol caps it at {cap}"
            raise ValueError(msg)

    @staticmethod
    def _carried(content: Any) -> Any:
        """Return ``content`` as the backend stores and serves it: through a protobuf Struct.

        Every number comes back a double (``SetupVersionData`` reads a whole one below 2**53 back
        as an int), a tuple a list, and the dict is the store's own. A non-object is returned as is,
        for the caller's own check to refuse.

        Args:
            content: The content a write supplied.

        Returns:
            The content as the wire carries it.

        Raises:
            ValueError: The object holds what a Struct cannot carry (a set, a non-string key, NaN).
        """
        if not isinstance(content, dict):
            return content
        carried = struct_pb2.Struct()
        try:
            carried.update(content)
            stored = ProtoUtils.proto_to_dict(carried)
        except (TypeError, ValueError, json_format.Error) as error:
            logger.info("[VALIDATE SETUP-LOCAL-PROTOCOL-RULES] content no Struct carries refused: %s", error)
            msg = f"content is not JSON a Struct can carry: {error}"
            raise ValueError(msg) from error
        # TODO(validate): SETUP-LOCAL-AS-CARRIED local content reads back as the wire serves it (2**53+1, tuples)
        logger.debug("[VALIDATE SETUP-LOCAL-AS-CARRIED] content stored as a Struct carries it")
        return stored

    def _cut(self, setup_id: str, label: str, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Build a new version from a write's revision, as the backend stores it.

        Args:
            setup_id: The setup the version belongs to.
            label: The version label; empty cuts a draft.
            setup_dict: The write's payload: 'content', optional 'documentation' and 'structure'.

        Returns:
            The version, its map ``None`` when the write supplied none.
        """
        structure = setup_dict.get("structure")
        # TODO(validate): SETUP-NO-MAP-NONE a version written without a map reads back structure None, not {}
        logger.debug(
            "[VALIDATE SETUP-NO-MAP-NONE] version %s cut %s a map", label, "without" if structure is None else "with"
        )
        return SetupVersionData(
            id=self._new_id(),
            setup_id=setup_id,
            version=label,
            draft=not label,
            # A revision carries only what its call supplied; an old text or map is not inherited.
            documentation=setup_dict.get("documentation") or "",
            content=self._carried(setup_dict.get("content")),
            structure=None if structure is None else JsonStructure.clip(structure),
            creation_date=dt.datetime.now(dt.UTC),
        )

    def _get_or_raise(self, setup_id: str, *, archived: bool = False) -> SetupData:
        """Fetch a stored setup or raise.

        Args:
            setup_id: The setup identifier.
            archived: Also answer an ARCHIVED setup, whose row the backend still renames and rescopes.

        Returns:
            The stored setup.

        Raises:
            SetupNotFoundError: setup_id does not exist, or is ARCHIVED and ``archived`` is not set.
        """
        setup = self.setups.get(setup_id)
        if setup is None or (not archived and setup.status == RegistrySetupStatus.ARCHIVED):
            msg = f"setup_id = {setup_id}: DOESN'T EXIST"
            logger.error(msg)
            raise SetupNotFoundError(msg)
        return setup

    def _find_version_or_raise(self, setup_version_id: str) -> tuple[SetupData, SetupVersionData]:
        """Fetch a stored version, with the setup it belongs to, or raise.

        Args:
            setup_version_id: The setup version identifier.

        Returns:
            The owning setup and the stored version.

        Raises:
            SetupNotFoundError: setup_version_id does not exist, or its setup is ARCHIVED.
        """
        found = next(
            (
                (self.setups[setup_id], version)
                for setup_id, history in self.versions.items()
                if self.setups[setup_id].status != RegistrySetupStatus.ARCHIVED
                for version in history
                if version.id == setup_version_id
            ),
            None,
        )
        if found is None:
            found = next(
                (
                    (self.setups[setup_id], held[0])
                    for setup_id, held in self.drafts.items()
                    if held[0].id == setup_version_id and self.setups[setup_id].status != RegistrySetupStatus.ARCHIVED
                ),
                None,
            )
        if found is None:
            msg = f"setup_version_id = {setup_version_id}: DOESN'T EXIST"
            raise SetupNotFoundError(msg)
        return found

    @staticmethod
    def _in_progress(held: tuple[SetupVersionData, str, float]) -> SetupServiceError:
        """Build the refusal a live draft gives every write that does not hold it.

        Args:
            held: The setup's open draft: (the draft, its mission, last write as epoch seconds).

        Returns:
            The error to raise, worded as the backend words it.
        """
        # TODO(validate): SETUP-LOCAL-DRAFT local drafts follow the backend's rules: one per setup, per mission, 1 h
        logger.info("[VALIDATE SETUP-LOCAL-DRAFT] write refused by live draft %s", held[0].id)
        msg = (
            f"another version of this setup is already being edited (draft {held[0].id}, expires "
            f"{dt.datetime.fromtimestamp(held[2] + 3600, dt.UTC).isoformat()}); no other "
            "version can be written until it is published, deleted or expired. Do not retry: ask "
            "the user whether to delete this draft"
        )
        return SetupServiceError(msg)

    def _reject_live_draft(self, setup_id: str) -> None:
        """Refuse a write that carries no draft id while the setup has a live draft; drop an expired one.

        Args:
            setup_id: The setup being written.

        Raises:
            SetupServiceError: The setup has a live draft.
        """
        held = self.drafts.get(setup_id)
        if held is None:
            return
        if time.time() - held[2] >= 3600:  # ruff: ignore[magic-value-comparison]
            del self.drafts[setup_id]
            # TODO(validate): SETUP-LOCAL-DRAFT local drafts follow the backend's rules: one per setup, per mission, 1 h
            logger.info("[VALIDATE SETUP-LOCAL-DRAFT] expired draft %s dropped", held[0].id)
            return
        raise self._in_progress(held)

    async def get_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Retrieve a setup by its unique identifier.

        Args:
            setup_dict: Dictionary with 'setup_id', optional 'version' and optional
                'structure_key'.

        Returns:
            A copy of the setup serving its current version or, with a 'version', the version
            carrying that label; with a 'structure_key', its content projected to that path.

        Raises:
            SetupNotFoundError: setup_id does not exist or is archived, no version carries the label, or
                structure_key names a path the content does not have — the backend answers
                NOT_FOUND there rather than the whole document.
        """
        setup = self._get_or_raise(setup_dict.get("setup_id", ""))
        label = setup_dict.get("version")
        version = (
            next((v for v in self.versions.get(setup.id, ()) if v.version == label), None)
            if label
            else setup.current_setup_version
        )
        if version is None:
            # TODO(validate): SETUP-LOCAL-VERSION-PIN a local read with a version label serves that version or refuses
            logger.info(
                "[VALIDATE SETUP-LOCAL-VERSION-PIN] unknown version refused: setup_id=%s version=%s", setup.id, label
            )
            msg = f"setup_id = {setup.id}: no version {label}"
            raise SetupNotFoundError(msg)
        key = setup_dict.get("structure_key")
        if key:
            content = JsonStructure.resolve(version.content, [key])
            if not content:
                logger.info("unresolved structure_key refused: setup_id=%s key=%s", setup.id, key)
                msg = f"setup_id = {setup.id}: no path {key} in the configuration"
                raise SetupNotFoundError(msg)
            version = version.model_copy(update={"content": content})
        # TODO(validate): SETUP-LOCAL-COPIES a local answer is a copy: changing it leaves the store as is
        logger.debug("[VALIDATE SETUP-LOCAL-COPIES] setup %s served as a copy", setup.id)
        held = self.drafts.get(setup.id)
        draft = (
            {
                "draft_setup_version_id": held[0].id,
                "draft_mission_id": held[1],
                "draft_expires_at": dt.datetime.fromtimestamp(held[2] + 3600, dt.UTC),
            }
            if held is not None
            else {}
        )
        return setup.model_copy(update={"current_setup_version": version.model_copy(deep=True), **draft})

    async def list_setups(self, setup_dict: dict[str, Any]) -> SetupPage:
        """List setups, optionally filtered.

        Args:
            setup_dict: Dictionary with optional 'organization_id', 'owner_id' and
                'module_id' filters, optional 'statuses' (``RegistrySetupStatus`` members or
                their names; without them, every status but ARCHIVED) and optional 'limit'
                (0 asks for 20, above 100 gives 100) / 'offset'.

        Returns:
            The requested page, in creation order, and the total count of matching setups.

        Raises:
            ValueError: If a status is UNSPECIFIED or unknown, or the limit or the offset is negative.
        """
        statuses = {RegistrySetupStatus(status) for status in setup_dict.get("statuses") or ()}
        if RegistrySetupStatus.UNSPECIFIED in statuses:
            msg = f"invalid statuses {setup_dict['statuses']!r}; each must name a defined setup status"
            raise ValueError(msg)
        limit = self.page_limit(setup_dict.get("limit"))
        offset = int(setup_dict.get("offset") or 0)
        if offset < 0:
            logger.info("[VALIDATE SETUP-LOCAL-PROTOCOL-RULES] negative offset %d refused", offset)
            msg = f"offset is {offset}; the protocol starts a page at 0 or more"
            raise ValueError(msg)
        organization_id = setup_dict.get("organization_id")
        owner_id = setup_dict.get("owner_id")
        module_id = setup_dict.get("module_id")
        matching = [
            setup
            for setup in self.setups.values()
            if (not organization_id or setup.organisation_id == organization_id)
            and (not owner_id or setup.owner_id == owner_id)
            and (not module_id or setup.module_id == module_id)
            and (setup.status in statuses if statuses else setup.status != RegistrySetupStatus.ARCHIVED)
        ]
        return SetupPage(
            setups=[setup.model_copy(deep=True) for setup in matching[offset : offset + limit]],
            total_count=len(matching),
        )

    async def create_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Create a new setup; identifiers are generated locally.

        Args:
            setup_dict: Dictionary with 'name', 'content', optional 'documentation' and
                optional 'structure' — the ``{key path: description}`` map the agent
                wrote for ``content``, stored as written with only each description's
                length bounded.

        Returns:
            The created setup with its initial version.

        Raises:
            ValueError: If name (1 to 255 characters) or content (an object a Struct carries) is
                invalid, an output_format_spec reaches 4096 characters, or documentation is over 300.
        """
        SetupContentValidator.reject_oversized_output_format_spec(setup_dict.get("content") or {})
        SetupContentValidator.reject_oversized_documentation(setup_dict.get("documentation") or "")
        setup_id = self._new_id()
        try:
            setup = SetupData(
                id=setup_id,
                name=setup_dict.get("name", ""),
                organisation_id="local",
                owner_id="local",
                module_id="local",
                status=RegistrySetupStatus.READY,
                visibility=Visibility.PRIVATE,
                current_setup_version=self._cut(setup_id, "1.0.0", setup_dict),
            )
        except ValidationError as e:
            msg = f"Validation failed for SetupData: {e}"
            logger.exception("Validation failed for model SetupData")
            raise ValueError(msg) from e
        if not setup.name:
            msg = "name is required"
            raise ValueError(msg)
        self._reject_over("name", setup.name, 255)
        self.setups[setup_id] = setup
        self.versions[setup_id] = [setup.current_setup_version]
        logger.debug("CREATE SETUP DATA %s:%s successful", setup_id, setup)
        return setup.model_copy(deep=True)

    async def update_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Update a setup's name and current version content.

        Args:
            setup_dict: Dictionary with 'setup_id', 'name', 'content', optional
                'set_as_current' (defaults to True), optional 'documentation' and optional
                'structure'. The map belongs to the content it describes, so a revision
                carries only the map its own call supplied; omitting it leaves the new
                revision without one. Omitting the documentation leaves the new
                revision without it, matching the wire.

        Returns:
            The updated setup with its current version.

        Raises:
            SetupServiceError: setup_id does not exist, or a live draft is being edited.
            ValueError: If the update payload is invalid, the name is over 255 characters, an
                output_format_spec reaches 4096 characters, or documentation is over 300.
        """
        setup = self._get_or_raise(setup_dict.get("setup_id", ""), archived=True)
        name = setup_dict.get("name", "")
        content = setup_dict.get("content")
        if not name or not isinstance(content, dict):
            msg = "setup_id, name and content (object) are required"
            raise ValueError(msg)
        self._reject_over("name", name, 255)
        SetupContentValidator.reject_oversized_output_format_spec(content)
        SetupContentValidator.reject_oversized_documentation(setup_dict.get("documentation") or "")
        self._reject_live_draft(setup.id)
        # A new revision rather than an in-place edit, matching UpdateSetup on the wire. It is
        # built before the rename, so a refused revision leaves the setup as it was.
        history = self.versions.setdefault(setup.id, [setup.current_setup_version])
        version = self._cut(setup.id, f"1.0.{len(history)}", setup_dict)
        # TODO(validate): SETUP-LOCAL-ATOMIC-WRITE a refused local update or edit leaves the setup as it was
        logger.debug(
            "[VALIDATE SETUP-LOCAL-ATOMIC-WRITE] setup %s renamed once its version %s is built", setup.id, version.id
        )
        setup.name = name
        history.append(version)
        if setup_dict.get("set_as_current", True):
            setup.current_setup_version = version
        return setup.model_copy(deep=True)

    async def write_revision(self, setup_dict: dict[str, Any]) -> SetupWrite:
        """Write a draft or a published version of a setup, the way the backend's UpdateSetup does.

        A setup has at most one draft, held by the mission that opened it and expiring an hour
        after its last write. Without a 'setup_version_id': a draft write opens the draft, or
        resumes the one its own mission holds; any other write, or a draft write by another
        mission, is refused while a live draft exists; an expired draft stays usable by its holder
        until published or discarded, and is replaced by another mission's write. With one:
        it must name the draft, which a draft write edits in place and any other write
        publishes (next label, current when 'set_as_current'). Only a non-draft write renames the setup.

        Args:
            setup_dict: Dictionary with 'setup_id', 'name', 'content', optional 'documentation',
                'structure', 'set_as_current' (defaults to True), 'draft' (defaults to False),
                'setup_version_id' and 'mission_id'.

        Returns:
            Where the write landed; the label is empty for a draft. Never the content.

        Raises:
            SetupNotFoundError: setup_id does not exist, or 'setup_version_id' is not the open draft.
            SetupServiceError: Another mission's live draft, or any live draft for a non-draft write
                without 'setup_version_id', blocks the write.
            ValueError: If the payload is invalid, the name is over 255 characters,
                documentation is over 300 characters, or a draft write has no 'mission_id'.
        """
        setup = self._get_or_raise(setup_dict.get("setup_id", ""), archived=True)
        name = setup_dict.get("name", "")
        content = setup_dict.get("content")
        if not name or not isinstance(content, dict):
            msg = "setup_id, name and content (object) are required"
            raise ValueError(msg)
        self._reject_over("name", name, 255)
        SetupContentValidator.reject_oversized_output_format_spec(content)
        SetupContentValidator.reject_oversized_documentation(setup_dict.get("documentation") or "")
        draft = bool(setup_dict.get("draft"))
        mission_id = setup_dict.get("mission_id") or ""
        asked_id = setup_dict.get("setup_version_id") or None
        if (draft or asked_id is not None) and not mission_id:
            msg = "mission_id is required to write a draft"
            raise ValueError(msg)
        held = self.drafts.get(setup.id)
        # Expiry only lifts the lock for the other missions: the holder keeps its draft until it is published,
        # discarded or replaced, and the first other write replaces it.
        if (
            held is not None
            and time.time() - held[2] >= 3600  # ruff: ignore[magic-value-comparison]
            and held[1] != mission_id
        ):
            # TODO(validate): SETUP-LOCAL-DRAFT local drafts follow the backend's rules: one per setup, per mission, 1 h
            logger.info("[VALIDATE SETUP-LOCAL-DRAFT] expired draft %s replaced", held[0].id)
            del self.drafts[setup.id]
            held = None
        if asked_id is not None and (held is None or held[0].id != asked_id):
            msg = (
                f"setup_version_id = {asked_id}: this draft no longer exists (published, deleted or replaced "
                "after it expired); write again without setup_version_id"
            )
            raise SetupNotFoundError(msg)
        if asked_id is None and held is not None and (not draft or held[1] != mission_id):
            raise self._in_progress(held)
        # The draft being written in place: the one asked for, or the one this mission resumes.
        slot_id = asked_id or (held[0].id if held is not None else None)
        history = self.versions.setdefault(setup.id, [setup.current_setup_version])
        # Built whole before anything changes, so a refused revision leaves the setup as it was.
        version = self._cut(setup.id, "" if draft else f"1.0.{len(history)}", setup_dict)
        if slot_id:
            version = version.model_copy(update={"id": slot_id})
        if draft:
            owner = held[1] if held is not None and slot_id is not None else mission_id
            written_at = time.time()
            self.drafts[setup.id] = (version, owner, written_at)
            # TODO(validate): SETUP-LOCAL-DRAFT local drafts follow the backend's rules: one per setup, per mission, 1 h
            logger.info(
                "[VALIDATE SETUP-LOCAL-DRAFT] draft %s %s", version.id, "written in place" if slot_id else "opened"
            )
            return SetupWrite(
                setup_id=setup.id,
                setup_version_id=version.id,
                version="",
                draft=True,
                draft_expires_at=dt.datetime.fromtimestamp(written_at + 3600, dt.UTC),
            )
        # A draft write never renames: the name lands with the version that publishes it.
        setup.name = name
        self.drafts.pop(setup.id, None)
        history.append(version)
        if setup_dict.get("set_as_current", True):
            setup.current_setup_version = version
        if slot_id:
            # TODO(validate): SETUP-LOCAL-DRAFT local drafts follow the backend's rules: one per setup, per mission, 1 h
            logger.info("[VALIDATE SETUP-LOCAL-DRAFT] draft %s published as %s", version.id, version.version)
        return SetupWrite(setup_id=setup.id, setup_version_id=version.id, version=version.version, draft=False)

    async def delete_setup(self, setup_dict: dict[str, Any]) -> bool:
        """Archive a setup, as the backend's soft delete does.

        The setup and its versions are then not found, and drop out of ``list_setups`` unless its
        ARCHIVED status is asked for; ``update_setup`` and ``change_visibility`` still reach it.

        Args:
            setup_dict: Dictionary with the 'setup_id'.

        Returns:
            bool: True once archived, again for an archived setup; False when the setup does not exist.
        """
        setup = self.setups.get(setup_dict.get("setup_id", ""))
        if setup is None:
            logger.debug("DELETE setup_id = %s: DOESN'T EXIST", setup_dict.get("setup_id", ""))
            return False
        setup.status = RegistrySetupStatus.ARCHIVED
        # TODO(validate): SETUP-LOCAL-DELETE-ARCHIVES a local delete archives the setup; deleting it again is True
        logger.info("[VALIDATE SETUP-LOCAL-DELETE-ARCHIVES] setup %s archived", setup.id)
        return True

    async def change_visibility(self, setup_dict: dict[str, Any]) -> SetupData:
        """Change a setup's visibility scope.

        Args:
            setup_dict: Dictionary with 'setup_id' and 'visibility'
                (``public`` | ``private`` | ``internal``).

        Returns:
            The setup with its updated visibility.

        Raises:
            SetupServiceError: setup_id does not exist.
            ValueError: If visibility is not a valid scope.
        """
        setup = self._get_or_raise(setup_dict.get("setup_id", ""), archived=True)
        scope = str(setup_dict.get("visibility", "")).lower()
        if scope not in {"public", "private", "internal"}:
            msg = f"invalid visibility '{setup_dict.get('visibility')}'; use 'public', 'private' or 'internal'"
            raise ValueError(msg)
        setup.visibility = Visibility(scope)
        return setup.model_copy(deep=True)

    async def create_setup_version(self, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Cut a new version of a setup.

        Args:
            setup_dict: Dictionary with 'setup_id', 'version' (the label), 'content',
                optional 'structure', optional 'documentation' and optional
                'set_as_current' (defaults to False: the version is staged).

        Returns:
            The created version.

        Raises:
            ValueError: If setup_id, version or content is missing, the version label is over 128
                characters, an output_format_spec reaches 4096 characters, or documentation is over 300.
            SetupServiceError: setup_id does not exist, or a live draft is being edited.
        """
        content = setup_dict.get("content")
        if not setup_dict.get("setup_id") or not setup_dict.get("version") or not isinstance(content, dict):
            msg = "setup_id, version and content (object) are required"
            raise ValueError(msg)
        self._reject_over("version", setup_dict["version"], 128)
        SetupContentValidator.reject_oversized_output_format_spec(content)
        SetupContentValidator.reject_oversized_documentation(setup_dict.get("documentation") or "")
        setup = self._get_or_raise(setup_dict["setup_id"])
        self._reject_live_draft(setup.id)
        version = self._cut(setup.id, setup_dict["version"], setup_dict)
        self.versions.setdefault(setup.id, [setup.current_setup_version]).append(version)
        if setup_dict.get("set_as_current"):
            setup.current_setup_version = version
        return version.model_copy(deep=True)

    async def get_setup_version(self, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Retrieve a setup version by its unique identifier.

        Args:
            setup_dict: Dictionary with the 'setup_version_id'.

        Returns:
            The requested version.

        Raises:
            SetupServiceError: setup_version_id does not exist.
        """
        return self._find_version_or_raise(setup_dict.get("setup_version_id", ""))[1].model_copy(deep=True)

    async def update_setup_version(self, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Edit a setup version in place; only the supplied fields change.

        Args:
            setup_dict: Dictionary with 'setup_version_id' and at least one of 'version',
                'content', 'documentation' (``""`` clears it) or 'structure'. A missing or
                ``None`` field is left unchanged.

        Returns:
            The updated version; the setup it is current on sees the edit too.

        Raises:
            ValueError: If no field is supplied, content is not an object, the version label is
                over 128 characters, an output_format_spec reaches 4096 characters, or documentation is
                over 300.
            SetupServiceError: setup_version_id does not exist.
        """
        label = setup_dict.get("version") or None
        content = setup_dict.get("content")
        documentation = setup_dict.get("documentation")
        structure = setup_dict.get("structure")
        if label is None and content is None and documentation is None and structure is None:
            msg = "at least one of version, content, documentation or structure is required"
            raise ValueError(msg)
        if content is not None and not isinstance(content, dict):
            msg = "content must be an object"
            raise ValueError(msg)
        if label is not None:
            self._reject_over("version", label, 128)
        SetupContentValidator.reject_oversized_output_format_spec(content or {})
        SetupContentValidator.reject_oversized_documentation(documentation or "")
        setup, version = self._find_version_or_raise(setup_dict.get("setup_version_id", ""))
        if version.draft:
            msg = f"setup_version_id = {version.id}: a draft is written through write_revision"
            raise SetupServiceError(msg)
        changes = {
            "version": label,
            "content": self._carried(content),
            "documentation": documentation,
            "structure": None if structure is None else JsonStructure.clip(structure),
        }
        # The edited version is built and validated whole before it replaces the stored one, so a
        # refused field applies none of the others.
        edited = SetupVersionData.model_validate({
            **version.model_dump(),
            **{field: value for field, value in changes.items() if value is not None},
        })
        logger.debug("[VALIDATE SETUP-LOCAL-ATOMIC-WRITE] version %s replaced once its edit is built", edited.id)
        history = self.versions[setup.id]
        history[history.index(version)] = edited
        if setup.current_setup_version.id == edited.id:
            setup.current_setup_version = edited
        return edited.model_copy(deep=True)

    async def delete_setup_version(self, setup_dict: dict[str, Any]) -> bool:
        """Delete a setup version by its unique identifier.

        Args:
            setup_dict: Dictionary with the 'setup_version_id' and optional 'raise_refusal' (bool).

        Returns:
            bool: True once a draft is deleted (its setup then has none); False when the version does
                not exist or is published, which the backend refuses to delete.

        Raises:
            SetupNotFoundError: With 'raise_refusal', the version does not exist.
            SetupServiceError: With 'raise_refusal', the version is published.
        """
        setup_version_id = setup_dict.get("setup_version_id", "")
        try:
            setup, version = self._find_version_or_raise(setup_version_id)
        except SetupServiceError:
            logger.debug("DELETE setup_version_id = %s: DOESN'T EXIST", setup_version_id)
            if setup_dict.get("raise_refusal"):
                raise
            return False
        if not version.draft:
            logger.warning("Setup version '%s' of setup '%s' is published; deletion refused", version.id, setup.id)
            if setup_dict.get("raise_refusal"):
                msg = f"setup version '{version.id}' is published; deletion refused"
                raise SetupServiceError(msg)
            return False
        del self.drafts[setup.id]
        # TODO(validate): SETUP-LOCAL-DRAFT local drafts follow the backend's rules: one per setup, per mission, 1 h
        logger.info("[VALIDATE SETUP-LOCAL-DRAFT] draft %s discarded", version.id)
        return True

    async def list_setup_versions(self, setup_dict: dict[str, Any]) -> SetupVersionPage:
        """List a setup's versions, most recent first.

        Args:
            setup_dict: Dictionary with 'setup_id' and optional 'limit' (0 asks for 20, above 100
                gives 100) / 'offset'.

        Returns:
            The requested page, its total count and the currently active version id.

        Raises:
            ValueError: If the limit or the offset is negative.
            SetupServiceError: setup_id does not exist.
        """
        limit = self.page_limit(setup_dict.get("limit"))
        offset = int(setup_dict.get("offset") or 0)
        if offset < 0:
            logger.info("[VALIDATE SETUP-LOCAL-PROTOCOL-RULES] negative offset %d refused", offset)
            msg = f"offset is {offset}; the protocol starts a page at 0 or more"
            raise ValueError(msg)
        setup = self._get_or_raise(setup_dict.get("setup_id", ""))
        history = list(reversed(self.versions.get(setup.id, [setup.current_setup_version])))
        return SetupVersionPage(
            setup_versions=[version.model_copy(deep=True) for version in history[offset : offset + limit]],
            total_count=len(history),
            current_setup_version_id=setup.current_setup_version.id,
        )

    async def set_current_setup_version(self, setup_dict: dict[str, Any]) -> SetupData:
        """Activate an existing version of a setup, making it the current one.

        Args:
            setup_dict: Dictionary with 'setup_id' and 'setup_version_id'.

        Returns:
            The setup with its newly activated version.

        Raises:
            SetupNotFoundError: setup_id does not exist, or the version does not belong to it.
            SetupServiceError: The version is the setup's draft; only publishing it makes it current.
        """
        setup = self._get_or_raise(setup_dict.get("setup_id", ""))
        setup_version_id = setup_dict.get("setup_version_id", "")
        held = self.drafts.get(setup.id)
        if held is not None and held[0].id == setup_version_id:
            msg = f"setup version '{setup_version_id}' is a draft; only publishing it makes it current"
            raise SetupServiceError(msg)
        history = self.versions.get(setup.id, [setup.current_setup_version])
        version = next((v for v in history if v.id == setup_version_id), None)
        if version is None:
            msg = f"setup version '{setup_version_id}' not found on setup '{setup.id}'"
            raise SetupNotFoundError(msg)
        setup.current_setup_version = version
        return setup.model_copy(deep=True)
