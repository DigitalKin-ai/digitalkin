"""Replay of committed writes: one outcome per ``(organization, user, RPC, idempotency key)``."""

import hashlib
from typing import Any

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.embedded.base import EmbeddedBase
from digitalkin.services.graph.errors import GraphServiceError


class IdempotencyMixin(EmbeddedBase):  # RPCs are added by the mixins
    """Stores the result of a commit and replays it for the same key and request."""

    @staticmethod
    def _digest(request: Any, extra: bytes = b"") -> str:
        """Hash a prepared request without its idempotency key.

        Args:
            request: A request the strategy owns (``prepare`` returned a copy), restored before returning.
            extra: Content hashed with the request (import chunks).

        Returns:
            The hex sha256.
        """
        if "idempotency_key" not in request.DESCRIPTOR.fields_by_name:
            return hashlib.sha256(request.SerializeToString(deterministic=True) + extra).hexdigest()
        key = request.idempotency_key
        request.idempotency_key = ""
        try:
            return hashlib.sha256(request.SerializeToString(deterministic=True) + extra).hexdigest()
        finally:
            request.idempotency_key = key

    def _replay(self, rpc: str, request: Any, extra: bytes = b"") -> Any | None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Return the stored outcome of an earlier commit with the same key.

        The caller has checked its access to the graph first: a caller that lost access never sees a result.

        Args:
            rpc: The RPC name.
            request: The prepared request (its key is filled).
            extra: Content hashed with the request (import chunks).

        Returns:
            A copy of the stored result flagged as a replay, or ``None``.

        Raises:
            GraphServiceError: ``IDEMPOTENCY_KEY_REUSED`` when the key was used for another request.
        """
        # raised through the GraphServiceError factory
        stored = self.db.idempotency.get((self.organization_id, self.user_id, rpc, request.idempotency_key))
        if stored is None:
            return None
        digest, result = stored
        # TODO(validate): GRAPH-IDEMPOTENCY-ORG key scoped by organization; replay served after the access check
        logger.info("[VALIDATE GRAPH-IDEMPOTENCY-ORG] %s replay served under its organization", rpc)
        if digest != IdempotencyMixin._digest(request, extra):
            raise GraphServiceError.of(
                graph_enums_pb2.IDEMPOTENCY_KEY_REUSED, "this idempotency key was used with a different request"
            )
        out = type(result)()
        out.CopyFrom(result)
        if "idempotent_replay" in out.DESCRIPTOR.fields_by_name:
            out.idempotent_replay = True
        return out

    def _remember(self, rpc: str, request: Any, result: Any, extra: bytes = b"") -> None:
        """Record the outcome of a commit under its key (only a commit records it).

        Args:
            rpc: The RPC name.
            request: The prepared request.
            result: The outcome.
            extra: Content hashed with the request (import chunks).
        """
        stored = type(result)()
        stored.CopyFrom(result)
        store = self.db.idempotency
        store[self.organization_id, self.user_id, rpc, request.idempotency_key] = (
            IdempotencyMixin._digest(request, extra),
            stored,
        )
        while len(store) > self.db.IDEMPOTENCY_ENTRIES:
            del store[next(iter(store))]
