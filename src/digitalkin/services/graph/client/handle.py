"""One graph of the knowledge-graph client: its writes, reads, versions, ACL and rules."""

from collections.abc import AsyncIterable, AsyncIterator, Iterable, Sequence

from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2
from pydantic import BaseModel, ConfigDict

from digitalkin.logger import logger
from digitalkin.services.graph.client import models as m
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.enums import (
    ImportMode,
    RdfFormat,
    SchemaMode,
    Visibility,
)
from digitalkin.services.graph.client.paging import Pager
from digitalkin.services.graph.client.patch import Patch, Provenance
from digitalkin.services.graph.client.streams import DiffStream, ExportStream
from digitalkin.services.graph.client.terms import WireInt
from digitalkin.services.graph.errors import GraphNotFoundError
from digitalkin.services.graph.graph_strategy import GraphStrategy


class Versions:
    """Version history of a graph: list, diff, restore, snapshot."""

    def __init__(self, handle: "GraphHandle") -> None:
        """Bind to a graph.

        Args:
            handle: The graph.
        """
        self._h = handle

    async def list(
        self, *, snapshots_only: bool = False, receipts: bool = False, page_size: int = 50
    ) -> AsyncIterator[m.VersionInfo]:
        """Iterate the version history, newest first, across pages.

        Args:
            snapshots_only: Keep snapshots only.
            receipts: Include the gate receipt of each version.
            page_size: Versions asked per request, at most 100 (lowered to 10 with ``receipts``, the proto ceiling).

        Yields:
            The versions.
        """
        if receipts and page_size > 10:  # ruff: ignore[magic-value-comparison]  # proto ceiling with include_receipts
            # TODO(validate): GRAPH-RECEIPTS-PAGE versions.list(receipts=True) asks 10 versions a page, not refused
            logger.info("[VALIDATE GRAPH-RECEIPTS-PAGE] page_size %d lowered to 10 with receipts", page_size)
            page_size = 10

        async def fetch(offset: int, limit: int) -> tuple[list[m.VersionInfo], int]:
            page = await self._h.port.list_versions(
                graph_dto_pb2.ListVersionsRequest(
                    ref=GraphCodec.ref_to_proto(self._h.ref),
                    pagination=GraphCodec.pagination(offset, limit),
                    snapshots_only=snapshots_only,
                    include_receipts=receipts,
                )
            )
            return [GraphCodec.version_from_proto(v) for v in page.versions], page.pagination.total_count

        async for version in Pager.iterate(fetch, page_size=page_size):
            yield version

    async def oldest_restorable(self) -> int:
        """Return the oldest version that ``restore`` still accepts.

        Returns:
            The version number.
        """
        page = await self._h.port.list_versions(
            graph_dto_pb2.ListVersionsRequest(
                ref=GraphCodec.ref_to_proto(self._h.ref), pagination=GraphCodec.pagination(0, 1)
            )
        )
        return page.oldest_restorable_version

    def diff(self, *, to_version: int, from_version: int = 0) -> DiffStream:
        """Stream the net difference between two versions.

        Use it as ``async with versions.diff(to_version=3) as changes: async for change in changes``.

        Args:
            to_version: The newer version.
            from_version: The older version (0: the empty graph before creation).

        Returns:
            The stream of changes.
        """
        request = graph_dto_pb2.DiffVersionsRequest(
            ref=GraphCodec.ref_to_proto(self._h.ref),
            from_version=WireInt.check(from_version, version=True),
            to_version=WireInt.check(to_version, version=True),
        )
        return DiffStream(lambda: self._h.port.diff_versions(request))

    async def restore(
        self,
        target_version: int,
        *,
        expected_version: int,
        dry_run: bool = False,
        idempotency_key: str | None = None,
        provenance: Provenance | None = None,
    ) -> m.WriteResult:
        """Mint head + 1 equal to a past version.

        Args:
            target_version: The version to restore.
            expected_version: The head the caller saw (compare-and-set).
            dry_run: Check only, write nothing.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.
            provenance: Stored with the version.

        Returns:
            The write result.
        """
        result = await self._h.port.restore_version(
            graph_dto_pb2.RestoreVersionRequest(
                ref=GraphCodec.ref_to_proto(self._h.ref),
                target_version=WireInt.check(target_version, version=True),
                expected_version=WireInt.check(expected_version, version=True),
                idempotency_key=GraphCodec.key(idempotency_key),
                dry_run=dry_run,
                provenance=GraphCodec.provenance_to_proto(provenance),
            )
        )
        return GraphCodec.write_from_proto(result)

    async def snapshot(
        self, *, label: str | None = None, to_filesystem: bool = False, idempotency_key: str | None = None
    ) -> m.SnapshotResult:
        """Materialize the head as a restorable snapshot.

        Args:
            label: A name for the snapshot.
            to_filesystem: Also export it to the Filesystem service.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.

        Returns:
            The snapshot.
        """
        result = await self._h.port.snapshot(
            graph_dto_pb2.SnapshotRequest(
                ref=GraphCodec.ref_to_proto(self._h.ref),
                label=label,
                export_to_filesystem=to_filesystem,
                idempotency_key=GraphCodec.key(idempotency_key),
            )
        )
        return m.SnapshotResult(
            version=GraphCodec.version_from_proto(result.version),
            snapshot_id=result.snapshot_id,
            file_id=result.file_id if result.HasField("file_id") else None,
        )


class Acl:
    """Access control of a graph: read, replace, change the responsible user, history."""

    def __init__(self, handle: "GraphHandle") -> None:
        """Bind to a graph.

        Args:
            handle: The graph.
        """
        self._h = handle

    async def get(self) -> m.GraphAcl:
        """Read the ACL.

        Returns:
            The ACL.
        """
        acl = await self._h.port.get_graph_acl(
            graph_dto_pb2.GetGraphAclRequest(ref=GraphCodec.ref_to_proto(self._h.ref))
        )
        return GraphCodec.acl_from_proto(acl)

    async def set(
        self,
        entries: Sequence[m.AclEntry],
        *,
        visibility: Visibility | None = None,
        expected_acl_version: int | None = None,
        idempotency_key: str | None = None,
    ) -> m.GraphAcl:
        """Replace the active entries (revoked entries are kept).

        Args:
            entries: The new active entries.
            visibility: The new visibility (``None``: unchanged).
            expected_acl_version: The ACL version the caller saw (compare-and-set). ``None`` reads the current
                version first, which a concurrent change can outrun.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.

        Returns:
            The new ACL.
        """
        version = expected_acl_version if expected_acl_version is not None else (await self.get()).acl_version
        acl = await self._h.port.set_graph_acl(
            graph_dto_pb2.SetGraphAclRequest(
                ref=GraphCodec.ref_to_proto(self._h.ref),
                visibility=GraphCodec.visibility(visibility),
                entries=[GraphCodec.acl_entry_to_proto(e) for e in entries],
                expected_acl_version=WireInt.check(version, version=True),
                idempotency_key=GraphCodec.key(idempotency_key),
            )
        )
        return GraphCodec.acl_from_proto(acl)

    async def set_responsible(
        self, user_id: str, *, expected_acl_version: int | None = None, idempotency_key: str | None = None
    ) -> m.GraphAcl:
        """Change the single responsible user.

        Args:
            user_id: The new responsible user (``users:...``).
            expected_acl_version: The ACL version the caller saw. ``None`` reads the current version first.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.

        Returns:
            The new ACL.
        """
        version = expected_acl_version if expected_acl_version is not None else (await self.get()).acl_version
        acl = await self._h.port.set_graph_responsible(
            graph_dto_pb2.SetGraphResponsibleRequest(
                ref=GraphCodec.ref_to_proto(self._h.ref),
                responsible_user_id=user_id,
                expected_acl_version=WireInt.check(version, version=True),
                idempotency_key=GraphCodec.key(idempotency_key),
            )
        )
        return GraphCodec.acl_from_proto(acl)

    async def history(self, *, page_size: int = 50) -> AsyncIterator[m.AclHistoryEvent]:
        """Iterate every ACL change, newest first, across pages.

        Args:
            page_size: Events asked per request, at most 100.

        Yields:
            The events.
        """

        async def fetch(offset: int, limit: int) -> tuple[list[m.AclHistoryEvent], int]:
            page = await self._h.port.list_acl_history(
                graph_dto_pb2.ListAclHistoryRequest(
                    ref=GraphCodec.ref_to_proto(self._h.ref), pagination=GraphCodec.pagination(offset, limit)
                )
            )
            return [GraphCodec.history_from_proto(e) for e in page.events], page.pagination.total_count

        async for event in Pager.iterate(fetch, page_size=page_size):
            yield event


class Rules:
    """The ontology and gate set bound to a graph."""

    def __init__(self, handle: "GraphHandle") -> None:
        """Bind to a graph.

        Args:
            handle: The graph.
        """
        self._h = handle

    async def set(
        self,
        *,
        expected_version: int,
        ontology_sha256: str | None = None,
        gate_set_sha256: str | None = None,
        clear_gate_set: bool = False,
        dry_run: bool = False,
        idempotency_key: str | None = None,
        provenance: Provenance | None = None,
    ) -> m.WriteResult:
        """Bind another ontology and/or gate set (audited, mints a ``RULES`` version).

        Args:
            expected_version: The head the caller saw (compare-and-set).
            ontology_sha256: The pinned ontology to bind.
            gate_set_sha256: The registered gate set to bind.
            clear_gate_set: Unbind the custom gate set.
            dry_run: Check only, write nothing.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.
            provenance: Stored with the version.

        Returns:
            The write result.
        """
        result = await self._h.port.set_graph_rules(
            graph_dto_pb2.SetGraphRulesRequest(
                ref=GraphCodec.ref_to_proto(self._h.ref),
                ontology_sha256=ontology_sha256,
                gate_set_sha256=gate_set_sha256,
                expected_version=WireInt.check(expected_version, version=True),
                idempotency_key=GraphCodec.key(idempotency_key),
                dry_run=dry_run,
                provenance=GraphCodec.provenance_to_proto(provenance),
                clear_gate_set=clear_gate_set,
            )
        )
        return GraphCodec.write_from_proto(result)

    async def clear_gate_set(
        self,
        *,
        expected_version: int,
        dry_run: bool = False,
        idempotency_key: str | None = None,
        provenance: Provenance | None = None,
    ) -> m.WriteResult:
        """Unbind the custom gate set, keeping the ontology.

        Args:
            expected_version: The head the caller saw (compare-and-set).
            dry_run: Check only, write nothing.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.
            provenance: Stored with the version.

        Returns:
            The write result.
        """
        return await self.set(
            expected_version=expected_version,
            clear_gate_set=True,
            dry_run=dry_run,
            idempotency_key=idempotency_key,
            provenance=provenance,
        )


class GraphHandle:
    """A graph addressed by scope and id; every graph operation hangs off it.

    Obtain one from ``KnowledgeGraph.personal``, ``organization`` or ``setup``. A handle is cheap and holds no
    state of the graph: it can be created before the graph exists.

    Attributes:
        ref: The address of the graph.
        versions: Version history.
        acl: Access control.
        rules: Bound ontology and gate set.
    """

    def __init__(self, port: GraphStrategy, ref: m.GraphRef) -> None:
        """Build a handle.

        Args:
            port: The strategy that carries the calls.
            ref: The address of the graph.
        """
        self.port = port
        self.ref = ref
        self.versions = Versions(self)
        self.acl = Acl(self)
        self.rules = Rules(self)

    def __repr__(self) -> str:
        """Return the scope and id."""
        return f"GraphHandle({self.ref.scope.name}:{self.ref.graph_id})"

    def at(self, version: int) -> m.VersionedGraph:
        """Name this graph at a past version, to query it.

        Args:
            version: The version to read.

        Returns:
            The versioned graph, accepted by ``KnowledgeGraph.query(over=...)``.
        """
        return m.VersionedGraph(ref=self.ref, version=WireInt.check(version, version=True))

    def bind(self, patch: Patch, *, expected_version: int | None = None) -> "BoundPatch":
        """Pair a patch with this graph, for ``KnowledgeGraph.batch``.

        Args:
            patch: The patch.
            expected_version: The head the caller saw (compare-and-set; required for a graph in a batch).

        Returns:
            The bound patch.
        """
        return BoundPatch(handle=self, patch=patch, expected_version=WireInt.check(expected_version, version=True))

    async def create(
        self,
        *,
        mode: SchemaMode = SchemaMode.OPEN,
        ontology_sha256: str | None = None,
        gate_set_sha256: str | None = None,
        visibility: Visibility | None = None,
        idempotency_key: str | None = None,
    ) -> m.GraphInfo:
        """Create the graph, empty.

        Args:
            mode: ``OPEN`` accepts any vocabulary, ``STRICT`` enforces a pinned ontology.
            ontology_sha256: The pinned ontology (``STRICT``).
            gate_set_sha256: A registered custom gate set.
            visibility: Who can see the graph (``None``: the server default).
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.

        Returns:
            The new graph.
        """
        result = await self.port.create_graph(
            graph_dto_pb2.CreateGraphRequest(
                ref=GraphCodec.ref_to_proto(self.ref),
                visibility=GraphCodec.visibility(visibility),
                schema_mode=mode.name,
                ontology_sha256=ontology_sha256,
                idempotency_key=GraphCodec.key(idempotency_key),
                gate_set_sha256=gate_set_sha256,
            )
        )
        return GraphCodec.info_from_proto(result.graph)

    async def get(
        self, *, stats: bool = False, acl: bool = False, report: bool = False, limits: bool = False
    ) -> m.GraphDetails | None:
        """Describe the graph.

        Args:
            stats: Include the top classes and predicates.
            acl: Include the ACL.
            report: Include the last gate report.
            limits: Include the limits that apply to the caller.

        Returns:
            The details, or ``None`` when the graph does not exist or the caller cannot read it.

        Raises:
            GraphNotFoundError: The graph is being purged (``GRAPH_PURGING``).
        """
        try:
            details = await self.port.get_graph(
                graph_dto_pb2.GetGraphRequest(
                    ref=GraphCodec.ref_to_proto(self.ref),
                    include_gate_report=report,
                    include_limits=limits,
                    include_acl=acl,
                    include_stats=stats,
                )
            )
        except GraphNotFoundError as e:
            if e.reason != graph_enums_pb2.GRAPH_NOT_FOUND:
                raise
            return None
        return GraphCodec.details_from_proto(details)

    async def patch(
        self,
        patch: Patch,
        *,
        expected_version: int | None = None,
        create: SchemaMode | None = None,
        ontology_sha256: str | None = None,
        gate_set_sha256: str | None = None,
        visibility: Visibility | None = None,
        dry_run: bool = False,
        idempotency_key: str | None = None,
        call_gates: Sequence[m.GateDefinition] = (),
        provenance: Provenance | None = None,
    ) -> m.WriteResult:
        """Apply a patch atomically (compare-and-set, gates, one version).

        Args:
            patch: The patch (at most 1000 operations).
            expected_version: The head the caller saw. ``0`` requires the graph to be absent; ``None`` is
                allowed for an ``OPEN`` graph.
            create: Create the graph in this mode when it is absent.
            ontology_sha256: The pinned ontology a graph created by this write is bound to (``STRICT``).
            gate_set_sha256: The registered gate set a graph created by this write is bound to.
            visibility: Visibility of a graph created by this write.
            dry_run: Check gates, compare-and-set and quotas only, write nothing.
            idempotency_key: Reuse a key to replay an earlier call (the stored result comes back with
                ``idempotent_replay``).
            call_gates: Extra gates for this call.
            provenance: Stored with the version.

        Returns:
            The write result.
        """
        result = await self.port.apply_patch(
            graph_dto_pb2.ApplyPatchRequest(
                ref=GraphCodec.ref_to_proto(self.ref),
                expected_version=WireInt.check(expected_version, version=True),
                idempotency_key=GraphCodec.key(idempotency_key),
                patch=GraphCodec.patch_to_proto(patch),
                dry_run=dry_run,
                create_if_missing=create is not None,
                visibility=GraphCodec.visibility(visibility),
                call_gates=[GraphCodec.gate_to_proto(g) for g in call_gates],
                schema_mode=create.name if create is not None else None,
                ontology_sha256=ontology_sha256,
                gate_set_sha256=gate_set_sha256,
                provenance=GraphCodec.provenance_to_proto(provenance),
            )
        )
        return GraphCodec.write_from_proto(result)

    async def validate(
        self,
        patch: Patch | None = None,
        *,
        call_gates: Sequence[m.GateDefinition] = (),
        gate_ids: Sequence[str] = (),
    ) -> m.ValidationResult:
        """Dry-run a patch, or audit the whole graph when no patch is given.

        A failing verdict is a result (``ValidationResult.ok`` is false), not an exception.

        Args:
            patch: The patch to check (``None``: audit the whole graph).
            call_gates: Extra gates for this call.
            gate_ids: Restrict the run to these gates.

        Returns:
            The verdict.
        """
        request = graph_dto_pb2.ValidateRequest(
            ref=GraphCodec.ref_to_proto(self.ref),
            call_gates=[GraphCodec.gate_to_proto(g) for g in call_gates],
            gate_ids=list(gate_ids),
            patch=GraphCodec.patch_to_proto(patch) if patch is not None else None,
            whole_graph=True if patch is None else None,
        )
        return GraphCodec.validation_from_proto(await self.port.validate(request))

    async def load(  # ruff: ignore[too-many-arguments]
        self,
        source: bytes | AsyncIterable[bytes] | Iterable[bytes] | m.FileRef,
        *,
        format: RdfFormat,  # ruff: ignore[builtin-argument-shadowing]
        mode: ImportMode = ImportMode.MERGE,
        expected_version: int | None = None,
        create: SchemaMode | None = None,
        ontology_sha256: str | None = None,
        gate_set_sha256: str | None = None,
        visibility: Visibility | None = None,
        base_iri: str | None = None,
        sha256: str | None = None,
        dry_run: bool = False,
        idempotency_key: str | None = None,
        provenance: Provenance | None = None,
    ) -> m.WriteResult:
        """Bulk-load an RDF document.

        Args:
            source: The document bytes, an iterable (sync or async) of byte chunks, or a ``FileRef`` to a file
                of the Filesystem service.
            format: The serialization of the document.
            mode: ``MERGE`` adds to the graph, ``REPLACE`` swaps its content.
            expected_version: The head the caller saw (compare-and-set).
            create: Create the graph in this mode when it is absent.
            ontology_sha256: The pinned ontology a graph created by this load is bound to (``STRICT``).
            gate_set_sha256: The registered gate set a graph created by this load is bound to.
            visibility: Visibility of a graph created by this load.
            base_iri: Base IRI for relative IRIs of the document.
            sha256: Expected hash of the document bytes.
            dry_run: Check only, write nothing.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.
            provenance: Stored with the version.

        Returns:
            The write result.
        """
        header = graph_dto_pb2.ImportHeader(
            ref=GraphCodec.ref_to_proto(self.ref),
            mode=mode.name,
            format=format.name,
            compression=graph_enums_pb2.UNCOMPRESSED,
            expected_version=WireInt.check(expected_version, version=True),
            idempotency_key=GraphCodec.key(idempotency_key),
            create_if_missing=create is not None,
            visibility=GraphCodec.visibility(visibility),
            base_iri=base_iri,
            sha256=sha256,
            dry_run=dry_run,
            schema_mode=create.name if create is not None else None,
            ontology_sha256=ontology_sha256,
            gate_set_sha256=gate_set_sha256,
            provenance=GraphCodec.provenance_to_proto(provenance),
            file_id=source.file_id if isinstance(source, m.FileRef) else None,
            declared_bytes=len(source) if isinstance(source, bytes) else None,
        )
        chunks: AsyncIterator[bytes] | Iterable[bytes]
        if isinstance(source, m.FileRef):
            chunks = ()
        elif isinstance(source, bytes):
            chunks = (source,)
        elif isinstance(source, AsyncIterable):
            chunks = aiter(source)
        else:
            chunks = source
        return GraphCodec.write_from_proto(await self.port.import_graph(header, chunks))

    def export(
        self,
        *,
        format: RdfFormat,  # ruff: ignore[builtin-argument-shadowing]
        version: int | None = None,
        include_ontology: bool = False,
        to_filesystem: bool = False,
        file_name: str | None = None,
    ) -> ExportStream:
        """Dump the head, or a past version, as RDF bytes or into a Filesystem file.

        Use it as ``async with graph.export(format=RdfFormat.TURTLE) as chunks: async for data in chunks``. The
        stream hands out one chunk at a time: write them out or fold them, do not collect a large graph. With
        ``to_filesystem`` the server writes the file and the stream carries no chunk; ``trailer.file_id`` names it.

        Args:
            format: The serialization to produce.
            version: A past version (``None``: the head).
            include_ontology: Add the pinned ontology to the document.
            to_filesystem: Write a file of the Filesystem service instead of streaming the bytes.
            file_name: Name of that file.

        Returns:
            The stream of byte chunks, closed on exit of the ``async with`` block.
        """
        request = graph_dto_pb2.ExportRequest(
            ref=GraphCodec.ref_to_proto(self.ref),
            format=format.name,
            compression=graph_enums_pb2.UNCOMPRESSED,
            version=WireInt.check(version, version=True),
            include_ontology=include_ontology,
            destination=graph_enums_pb2.FILESYSTEM if to_filesystem else graph_enums_pb2.STREAM,
            file_name=file_name,
        )
        return ExportStream(lambda: self.port.export_graph(request))

    async def drop(self, *, expected_version: int, idempotency_key: str | None = None) -> m.DropResult:
        """Make the graph unreachable now (the purge is asynchronous).

        Args:
            expected_version: The head the caller saw (compare-and-set).
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.

        Returns:
            The drop receipt.
        """
        result = await self.port.drop_graph(
            graph_dto_pb2.DropGraphRequest(
                ref=GraphCodec.ref_to_proto(self.ref),
                expected_version=WireInt.check(expected_version, version=True),
                idempotency_key=GraphCodec.key(idempotency_key),
            )
        )
        return m.DropResult(
            ref=GraphCodec.ref_from_proto(result.ref),
            dropped_version=result.dropped_version,
            purge_pending=result.purge_pending,
        )


class BoundPatch(BaseModel):
    """A patch paired with its graph and expected head, one write of a batch.

    Attributes:
        handle: The graph.
        patch: The patch.
        expected_version: The head the caller saw.
    """

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    handle: GraphHandle
    patch: Patch
    expected_version: int | None = None
