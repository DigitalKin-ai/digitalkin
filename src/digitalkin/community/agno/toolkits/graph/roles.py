"""Role policy of the graph toolkit: it narrows what the service allows, it never grants."""

from __future__ import annotations

from fnmatch import fnmatchcase
from typing import ClassVar, Literal

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from pydantic import BaseModel, ConfigDict, field_validator

from digitalkin.services.graph.errors import GraphPermissionError


class RoleRights(BaseModel):
    """Graphs one role may read and write, as ``"<scope>:<graph>"`` globs (``*`` matches anything)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    read: tuple[str, ...]
    write: tuple[str, ...]

    @field_validator("read", "write")
    @classmethod
    def _patterns(cls, patterns: tuple[str, ...]) -> tuple[str, ...]:
        """Refuse a pattern that is neither ``*`` nor ``<scope>:<glob>`` with a known scope.

        Args:
            patterns: The patterns of one right.

        Returns:
            The patterns.

        Raises:
            ValueError: A pattern is malformed.
        """
        for pattern in patterns:
            scope, colon, graph = pattern.partition(":")
            if pattern != "*" and not (colon and graph and scope in {"*", "mission", "user", "setup", "organization"}):
                msg = f"role pattern {pattern!r} must be '*' or '<scope>:<graph>' (mission, user, setup, organization)"
                raise ValueError(msg)
        return patterns


class RolePolicy(BaseModel):
    """Per-role rights of the toolkit, off by default.

    The role is the caller's organization role as the platform reports it (never a tool input); a missing,
    unknown or unresolvable role counts as ``member``. The graph service stays the authority: this policy can only
    refuse a call before it is sent.

    Attributes:
        enabled: Apply the policy; ``False`` leaves every call to the service.
        admin: Rights of an organization admin.
        member: Rights of a member (defaults: read everything, write everything but organization graphs).
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    WRITES: ClassVar[tuple[str, ...]] = ("edit", "import", "schema", "define_rules", "drop")

    enabled: bool = False
    admin: RoleRights = RoleRights(read=("*",), write=("*",))
    member: RoleRights = RoleRights(read=("*",), write=("mission:*", "user:*", "setup:*"))

    def check_access(
        self,
        action: Literal["read", "write"],
        scope: str,
        graph_id: str | None,
        role: Literal["admin", "member"],
    ) -> None:
        """Refuse a call the role may not make; do nothing when the policy is off.

        Args:
            action: ``read`` (describe, search, inspect, validate, export) or ``write`` (edit, import, schema,
                define_rules, drop: the policy has no per-action right, a drop needs ``write``).
            scope: The tool scope as the agent named it.
            graph_id: The graph, or ``None`` for the map of a scope.
            role: The caller's role.

        Raises:
            GraphPermissionError: ``ROLE_DENIED``, no pattern of the role covers the graph.
        """
        if not self.enabled:
            return
        rights = self.admin if role == "admin" else self.member
        target = f"{scope}:{graph_id or ''}"
        if not any(fnmatchcase(target, p) for p in (rights.write if action == "write" else rights.read)):
            msg = f"{role} may not {action} {scope}:{graph_id or '*'}"
            raise GraphPermissionError(graph_enums_pb2.ROLE_DENIED, msg)
