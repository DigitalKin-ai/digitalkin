"""Versions of a graph: head content, past states, diff, snapshot, history."""

import asyncio
import itertools
import uuid
from collections.abc import AsyncIterator, Iterator

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.embedded.acl import AclMixin
from digitalkin.services.graph.embedded.db import GraphRecord
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.errors import GraphInvalidRequestError, GraphServiceError, GraphUnsupportedError


class JournalMixin(AclMixin):  # RPCs are added by the mixins
    """The journal behind ``ListVersions``, ``DiffVersions``, ``Snapshot`` and every read at a past version.

    A past version is the head minus what was added since plus what was removed since, so its cost follows the
    distance to the head, not the age of the graph, and only the deltas are ever held as Python sets: the graph itself
    is walked in the store. The delta of a version that left the retention window is dropped.
    """

    def _content(self, rec: GraphRecord) -> Iterator[ox.Triple]:
        """Walk the head triples of a graph in the store.

        Args:
            rec: The graph.

        Returns:
            The triples, read lazily (the store must not change while they are consumed).
        """
        return (q.triple for q in self.db.store.quads_for_pattern(None, None, None, ox.NamedNode(rec.iri)))

    def _stamp(self, rec: GraphRecord, info: graph_messages_pb2.VersionInfo, ceiling: int) -> None:
        """Set the content hash of the head version, once, when the graph is small enough to hash.

        The proto says ``content_sha256`` is set "when computed": a write does not pay for it above a few triples, a
        caller that asks (``ListVersions``, ``Snapshot``) does, and the answer stays on the version.

        Args:
            rec: The graph, its store holding the head content.
            info: The ``VersionInfo`` of the head version.
            ceiling: Hash only graphs of at most this many triples.
        """
        if not info.HasField("content_sha256") and rec.triple_count <= ceiling:
            # TODO(validate): GRAPH-CONTENT-SHA-LAZY content_sha256 only on small writes, ListVersions, Snapshot
            logger.info(
                "[VALIDATE GRAPH-CONTENT-SHA-LAZY] content_sha256 computed for %d triples (ceiling %d)",
                rec.triple_count,
                ceiling,
            )
            info.content_sha256 = GraphCanonicalizer.digest(self._content(rec))  # type: ignore[misc]  # protobuf stub: __slots__

    def _window(self, rec: GraphRecord) -> tuple[int, int]:
        """The restorable versions of a graph.

        Args:
            rec: The graph.

        Returns:
            ``(floor, last)``: version 0 is always available, then ``floor`` to ``last``.
        """
        last = rec.version - 1 if rec.status == graph_enums_pb2.PURGING else rec.version
        return max(1, last - self.limits.versions_retained + 1), last

    def _check_version(self, rec: GraphRecord, version: int) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check a version can be rebuilt.

        Args:
            rec: The graph.
            version: The version (0 = empty).

        Raises:
            GraphServiceError: ``VERSION_CONFLICT`` past the head, ``VERSION_NOT_RESTORABLE`` past retention.
        """
        floor, last = self._window(rec)
        if version > last:
            # TODO(validate): GRAPH-VERSION-AHEAD-CONFLICT a version the graph has not reached is a VERSION_CONFLICT
            logger.info("[VALIDATE GRAPH-VERSION-AHEAD-CONFLICT] version %d asked, head is %d", version, rec.version)
            raise GraphServiceError.of(
                graph_enums_pb2.VERSION_CONFLICT,
                f"the graph has no version {version} yet",
                expected_version=version,
                actual_version=rec.version,
            )
        if version < 0 or (0 < version < floor):
            raise GraphServiceError.of(
                graph_enums_pb2.VERSION_NOT_RESTORABLE,
                f"version {version} is not available (restorable: {floor}..{last})",
            )

    def _overdue(self, rec: GraphRecord, started: float) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Stop a rebuild that has run past its deadline.

        Args:
            rec: The graph being rebuilt.
            started: ``db.clock`` time the rebuild began.

        Raises:
            GraphServiceError: ``AT_VERSION_TOO_LARGE`` after ``at_version_rebuild_ms``.
        """
        limit = EmbeddedLimits.at_version_rebuild_ms / 1000
        if self.db.clock() - started > limit:
            # TODO(validate): GRAPH-AT-VERSION-DEADLINE rebuilding a past version past 10 s is AT_VERSION_TOO_LARGE
            logger.info("[VALIDATE GRAPH-AT-VERSION-DEADLINE] rebuild of %s stopped after %.1f s", rec.uid, limit)
            raise GraphServiceError.of(
                graph_enums_pb2.AT_VERSION_TOO_LARGE, "rebuilding that version exceeds the time cap"
            )

    def _check_rebuild_cap(self, rec: GraphRecord, version: int) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Refuse a version whose rebuild would hold more than ``max_at_version_triples``.

        The head is streamed in before the deltas are applied, so it counts as much as the version itself.

        Args:
            rec: The graph.
            version: A retained version older than the head.

        Raises:
            GraphServiceError: ``AT_VERSION_TOO_LARGE``.
        """
        if max(rec.triple_count, rec.journal[version - 1].info.triple_count_after) > self.limits.max_at_version_triples:
            raise GraphServiceError.of(
                graph_enums_pb2.AT_VERSION_TOO_LARGE, "rebuilding that version exceeds the triple cap"
            )

    def _net(
        self, rec: GraphRecord, start: int, end: int, started: float | None = None
    ) -> tuple[set[ox.Triple], set[ox.Triple]]:
        """The net change between two retained versions, composed from the journal.

        Args:
            rec: The graph.
            start: The older version (a retained one: its successors' deltas are kept).
            end: The newer version.
            started: ``db.clock`` time the rebuild began, checked against its deadline before each journal entry
                (now when omitted).

        Returns:
            ``(added, removed)`` going from ``start`` to ``end``.
        """
        started = self.db.clock() if started is None else started
        added: set[ox.Triple] = set()
        removed: set[ox.Triple] = set()
        for entry in rec.journal[start:end]:
            self._overdue(rec, started)
            for t in entry.removed:
                if t in added:
                    added.discard(t)
                else:
                    removed.add(t)
            for t in entry.added:
                if t in removed:
                    removed.discard(t)
                else:
                    added.add(t)
        return added, removed

    def _since(self, rec: GraphRecord, version: int) -> tuple[set[ox.Triple], set[ox.Triple]]:
        """The net change between a past version and the head, once the version can be rebuilt.

        Args:
            rec: The graph.
            version: A retained version older than the head.

        Returns:
            ``(added, removed)`` going from ``version`` to the head.
        """
        self._check_version(rec, version)
        self._check_rebuild_cap(rec, version)
        return self._net(rec, version, rec.version)

    def _state(self, rec: GraphRecord, version: int) -> Iterator[ox.Triple]:
        """Walk the triples of a version without copying the graph.

        Args:
            rec: The graph.
            version: The version to read (0 = empty).

        Returns:
            The triples: the head ones that were not added since, then the ones removed since.
        """
        self._check_version(rec, version)
        if version == 0:
            return iter(())
        if version == rec.version:
            return self._content(rec)
        added, removed = self._since(rec, version)
        return itertools.chain((t for t in self._content(rec) if t not in added), removed)

    async def snapshot(self, request: graph_dto_pb2.SnapshotRequest) -> graph_dto_pb2.SnapshotResult:
        """Mark the head as a restorable snapshot (no new version).

        Args:
            request: The request.

        Returns:
            The snapshot.
        """
        return await self._offload(self._snapshot, self.prepare(request))

    def _snapshot(self, request: graph_dto_pb2.SnapshotRequest) -> graph_dto_pb2.SnapshotResult:
        # raised through the GraphServiceError factory
        """Mark the head as a restorable snapshot (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The snapshot.

        Raises:
            GraphUnsupportedError: ``export_to_filesystem`` (no Filesystem locally).
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.EDIT)
        replay = self._replay("Snapshot", request)
        if replay is not None:
            return replay
        if request.export_to_filesystem:
            msg = "DefaultGraph has no Filesystem"
            # TODO(validate): GRAPH-UNSUPPORTED-TYPED an unsupported local feature raises GraphUnsupportedError
            logger.info("[VALIDATE GRAPH-UNSUPPORTED-TYPED] %s", msg)
            raise GraphUnsupportedError(msg)
        info = rec.journal[-1].info
        self._stamp(rec, info, 250_000)
        info.snapshot = True  # type: ignore[misc]  # protobuf stub: __slots__
        if request.HasField("label"):
            info.label = request.label  # type: ignore[misc]  # protobuf stub: __slots__
        result = graph_dto_pb2.SnapshotResult(version=info, snapshot_id=f"snapshot:{uuid.uuid4().hex}")
        self._remember("Snapshot", request, result)
        return result

    async def list_versions(self, request: graph_dto_pb2.ListVersionsRequest) -> graph_dto_pb2.VersionPage:
        """Return the journal, newest first.

        Args:
            request: The request.

        Returns:
            One page of versions with the oldest restorable version.
        """
        return await self._offload(self._list_versions, self.prepare(request))

    def _list_versions(self, request: graph_dto_pb2.ListVersionsRequest) -> graph_dto_pb2.VersionPage:
        """Return the journal (worker thread).

        Args:
            request: The prepared request.

        Returns:
            One page of versions with the oldest restorable version.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.VIEW)
        self._stamp(rec, rec.journal[-1].info, 250_000)
        infos = [e.info for e in reversed(rec.journal) if e.info.snapshot or not request.snapshots_only]
        page, info = self._page(infos, request.pagination, 50)
        out = []
        for item in page:
            copy = graph_messages_pb2.VersionInfo()
            copy.CopyFrom(item)
            if not request.include_receipts:
                copy.ClearField("receipt")
            out.append(copy)
        return graph_dto_pb2.VersionPage(
            versions=out,
            pagination=info,
            oldest_restorable_version=max(1, rec.version - self.limits.versions_retained + 1),
        )

    def diff_versions(
        self, request: graph_dto_pb2.DiffVersionsRequest
    ) -> AsyncIterator[graph_dto_pb2.DiffVersionsResponse]:
        """Stream the net triples added and removed between two versions.

        Args:
            request: The request.

        Returns:
            An async iterator of frames: header, pages of at most 1000 triples, trailer.
        """
        return self._diff_frames(self.prepare(request))

    async def _diff_frames(
        self, request: graph_dto_pb2.DiffVersionsRequest
    ) -> AsyncIterator[graph_dto_pb2.DiffVersionsResponse]:
        """Compute the diff in a worker thread, then yield its frames.

        Args:
            request: The prepared request.

        Yields:
            Header, pages of at most 1000 triples, trailer.
        """
        for frame in await self._offload(self._diff, request):
            yield frame
            await asyncio.sleep(0)

    def _diff(self, request: graph_dto_pb2.DiffVersionsRequest) -> list[graph_dto_pb2.DiffVersionsResponse]:
        """Build every frame of a diff (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The frames.

        Raises:
            GraphInvalidRequestError: ``from_version`` is absent or after ``to_version``.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.VIEW)
        if not request.HasField("from_version"):
            msg = "from_version is required"
            raise GraphInvalidRequestError(msg)
        to_version = request.to_version or rec.version
        if request.from_version > to_version:
            msg = "from_version is after to_version"
            raise GraphInvalidRequestError(msg)
        self._check_version(rec, request.from_version)
        self._check_version(rec, to_version)
        if request.from_version == 0:
            added, removed = sorted(self._state(rec, to_version), key=str), []
        else:
            net_added, net_removed = self._net(rec, request.from_version, to_version)
            added, removed = sorted(net_added, key=str), sorted(net_removed, key=str)
        frames = [
            graph_dto_pb2.DiffVersionsResponse(
                header=graph_dto_pb2.DiffHeader(
                    graph=self._info(rec), from_version=request.from_version, to_version=to_version
                )
            )
        ]
        for start in range(0, max(len(added), len(removed)), 1000):
            page = graph_dto_pb2.DiffPage(
                added=[GraphTerms.triple_from_ox(t) for t in added[start : start + 1000]],
                removed=[GraphTerms.triple_from_ox(t) for t in removed[start : start + 1000]],
            )
            frames.append(graph_dto_pb2.DiffVersionsResponse(page=page))
        trailer = graph_dto_pb2.DiffTrailer(
            added_count=len(added), removed_count=len(removed), versions_merged=to_version - request.from_version
        )
        frames.append(graph_dto_pb2.DiffVersionsResponse(trailer=trailer))
        return frames
