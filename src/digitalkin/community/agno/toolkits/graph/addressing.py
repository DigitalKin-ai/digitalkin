"""How the agent's scope and graph name become a graph of the service, and back."""

from __future__ import annotations

import hashlib
import unicodedata
from typing import TYPE_CHECKING

from digitalkin.community.agno.toolkits.graph.text import InvalidInputError, InvalidReason
from digitalkin.services.graph.client import GraphRef, Scope

if TYPE_CHECKING:
    from digitalkin.models.module import ModuleContext


class Addressing:
    """Graph naming of the toolkit.

    The service has no mission scope: ``mission`` is the personal graph (``USERS``). With ``per_mission_graphs`` the
    graph id of the ``mission`` scope is prefixed with a short stable key of the mission, so missions of one user do
    not collide; without it ``mission`` and ``user`` address the very same graphs (``mission`` is an alias).
    """

    def __init__(
        self, context: ModuleContext | None, *, per_mission_graphs: bool = False, mission_key: str | None = None
    ) -> None:
        """Fix the naming.

        Args:
            context: Module context (mission id, setup version id).
            per_mission_graphs: Prefix ``mission``-scope graph ids with a short stable mission key.
            mission_key: The key to use instead of the hash of ``context.session.mission_id``.

        Raises:
            ValueError: ``per_mission_graphs`` without a mission key or a context.
        """
        self.ctx = context
        self.prefix = ""
        if per_mission_graphs:
            if mission_key is None and context is None:
                msg = "per_mission_graphs needs a mission_key or a context"
                raise ValueError(msg)
            key = mission_key or hashlib.blake2s(context.session.mission_id.encode(), digest_size=4).hexdigest()  # type: ignore[union-attr]
            self.prefix = f"m{key}-"

    def ids(self) -> dict[str, str] | None:
        """Session ids to attach to log lines.

        Returns:
            ``job_id``, ``mission_id``, ``setup_id`` and ``setup_version_id``, or ``None`` without a context.
        """
        return self.ctx.session.current_ids() if self.ctx is not None else None

    @staticmethod
    def scope(scope: str) -> Scope:
        """Service scope of a tool scope.

        Args:
            scope: ``mission``, ``user``, ``setup`` or ``organization``.

        Returns:
            The service scope (``mission`` and ``user`` are both the personal graph).
        """
        if scope == "setup":
            return Scope.SETUP_VERSIONS
        return Scope.ORGANIZATIONS if scope == "organization" else Scope.USERS

    def effective(self, scope: str) -> str:
        """Scope the call really addresses.

        Args:
            scope: Tool scope.

        Returns:
            ``user`` for a ``mission`` scope that is an alias of it (no per-mission naming), else the scope itself.
        """
        return "user" if scope == "mission" and not self.prefix else scope

    def stored(self, scope: str, graph_id: str) -> str:
        """Graph id as stored by the service.

        Args:
            scope: Tool scope.
            graph_id: Name chosen by the agent.

        Returns:
            The id, with the mission key for the ``mission`` scope when per-mission naming is on.
        """
        return (self.prefix + graph_id) if scope == "mission" else graph_id

    def setup_version(self, scope: str) -> str | None:
        """Setup version a ``setup``-scope call addresses.

        Args:
            scope: Tool scope.

        Returns:
            The setup version id, or ``None`` outside the ``setup`` scope.
        """
        return self.ctx.session.setup_version_id if scope == "setup" and self.ctx is not None else None

    def ref(self, scope: str, graph_id: str) -> GraphRef:
        """Address a graph.

        Args:
            scope: Tool scope.
            graph_id: Name chosen by the agent.

        Returns:
            The address.

        Raises:
            InvalidInputError: The name is empty, holds ``/`` or a control character, or ``setup`` has no context.
        """
        if not graph_id or "/" in graph_id or any(unicodedata.category(c) == "Cc" for c in graph_id):
            raise InvalidInputError(
                InvalidReason.GRAPH_ID_INVALID,
                "graph_id",
                "graph_id must be non-empty with no '/' and no control character",
                ["use letters, digits, '_' or '-'"],
            )
        if scope == "setup" and self.ctx is None:
            raise InvalidInputError(
                InvalidReason.SETUP_SCOPE_UNAVAILABLE, "scope", "the setup scope needs a module context"
            )
        return GraphRef(
            scope=self.scope(scope), graph_id=self.stored(scope, graph_id), setup_version_id=self.setup_version(scope)
        )

    def shown(self, graph_id: str) -> str:
        """Name the agent knows a graph by.

        Args:
            graph_id: Stored graph id.

        Returns:
            The id without the mission key.
        """
        return graph_id.removeprefix(self.prefix)
