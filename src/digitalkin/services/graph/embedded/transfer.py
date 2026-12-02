"""Bulk import (Turtle, N-Triples, N-Quads, TriG) and export (N-Triples, N-Quads, Turtle) of a graph; gzip or none."""

import asyncio
import gzip
import hashlib
import zlib
from collections.abc import AsyncIterator, Iterable
from typing import Any, cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.query import QueryMixin
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.errors import GraphInvalidRequestError, GraphServiceError, GraphUnsupportedError


class TransferMixin(QueryMixin):  # RPCs are added by the mixins
    """``ImportGraph`` and ``ExportGraph``.

    The size limit is enforced while chunks arrive (compressed bytes) and again while a gzip stream is inflated
    (decompressed bytes), so a small compressed bomb never expands past ``max_import_bytes``.
    """

    async def import_graph(
        self,
        header: graph_dto_pb2.ImportHeader,
        chunks: AsyncIterator[bytes] | Iterable[bytes],
    ) -> graph_messages_pb2.WriteResult:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Bulk-load a document (gzip or uncompressed) in MERGE or REPLACE mode.

        Args:
            header: The import header.
            chunks: The document bytes, in order.

        Returns:
            The write result. Named graphs of N-Quads / TriG are merged into the target graph.

        Raises:
            GraphUnsupportedError: ``file_id`` or zstd (no Filesystem, no zstd locally).
            GraphServiceError: ``PATCH_TOO_LARGE`` for an import over ``max_import_bytes`` or a MERGE over
                ``max_import_merge_triples``, or any refusal of the write.
        """
        # raised through the GraphServiceError factory
        header = self.prepare(header)
        if header.HasField("file_id"):
            msg = "DefaultGraph has no Filesystem: send the document as chunks"
            # TODO(validate): GRAPH-UNSUPPORTED-TYPED an unsupported local feature raises GraphUnsupportedError
            logger.info("[VALIDATE GRAPH-UNSUPPORTED-TYPED] %s", msg)
            raise GraphUnsupportedError(msg)
        if header.compression == graph_enums_pb2.ZSTD:
            msg = "zstd is not available locally"
            # TODO(validate): GRAPH-UNSUPPORTED-TYPED an unsupported local feature raises GraphUnsupportedError
            logger.info("[VALIDATE GRAPH-UNSUPPORTED-TYPED] %s", msg)
            raise GraphUnsupportedError(msg)
        limit = self.limits.max_import_bytes
        wire: list[bytes] = []
        total = 0
        stream = chunks if isinstance(chunks, AsyncIterator) else self._aiter(chunks)
        async for chunk in stream:
            total += len(chunk)
            if total > limit:
                # TODO(validate): GRAPH-IMPORT-PATCH-TOO-LARGE an import over max_import_bytes is PATCH_TOO_LARGE
                logger.info("[VALIDATE GRAPH-IMPORT-PATCH-TOO-LARGE] import refused past %d bytes", limit)
                raise GraphServiceError.of(graph_enums_pb2.PATCH_TOO_LARGE, f"An import holds at most {limit} bytes")
            wire.append(chunk)
        return await self._offload(self._import, header, wire)

    @staticmethod
    async def _aiter(chunks: Iterable[bytes]) -> AsyncIterator[bytes]:
        """Walk synchronous chunks as an async iterator.

        Args:
            chunks: The chunks.

        Yields:
            Each chunk.
        """
        for chunk in chunks:
            yield chunk

    def _import(self, header: graph_dto_pb2.ImportHeader, wire: list[bytes]) -> graph_messages_pb2.WriteResult:
        """Import a document (worker thread).

        Args:
            header: The prepared header.
            wire: The chunks as sent.

        Returns:
            The write result.
        """
        digest = hashlib.sha256()
        for chunk in wire:
            digest.update(chunk)
        extra = digest.digest()
        rec, created = self._write_target(
            header.ref,
            header.visibility,
            header.schema_mode,
            header.ontology_sha256 if header.HasField("ontology_sha256") else None,
            header.gate_set_sha256 if header.HasField("gate_set_sha256") else None,
            create_if_missing=header.create_if_missing,
        )
        if not header.dry_run:
            replay = self._replay("Import", header, extra)
            if replay is not None:
                return replay
        self._cas(rec, header.expected_version if header.HasField("expected_version") else None, created=created)
        parsed = self._import_triples(header, self._inflate(header, wire))
        name = ox.NamedNode(rec.iri)
        added = {t for t in parsed if ox.Quad(t.subject, t.predicate, t.object, name) not in self.db.store}
        replace = header.mode == graph_enums_pb2.REPLACE
        plan = self._plan(
            rec,
            added,
            {t for t in self._content(rec) if t not in parsed} if replace else set(),
            len(parsed) - len(added),
            (),
            graph_enums_pb2.STAGE_IMPORT,
            self._import_kind(created=created, replace=replace),
            header.idempotency_key,
            header.provenance,
            created=created,
            dry_run=header.dry_run,
        )
        if header.dry_run or plan.unchanged:
            self._discard(plan)
            return self._result(plan, None, dry_run=header.dry_run)
        result = self._result(plan, self._commit(plan), dry_run=False)
        self._remember("Import", header, result, extra)
        return result

    @staticmethod
    def _import_kind(*, created: bool, replace: bool) -> graph_enums_pb2.VersionKind:
        """The version kind an import mints.

        Args:
            created: Whether the import creates the graph.
            replace: Whether the import replaces the content (``REPLACE`` mode).

        Returns:
            ``CREATE``, ``IMPORT_REPLACE`` or ``IMPORT_MERGE``.
        """
        if created:
            return graph_enums_pb2.CREATE
        return graph_enums_pb2.IMPORT_REPLACE if replace else graph_enums_pb2.IMPORT_MERGE

    def _inflate(self, header: graph_dto_pb2.ImportHeader, wire: list[bytes]) -> bytes:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Join the chunks, inflating a gzip stream within ``max_import_bytes``.

        Args:
            header: The prepared header.
            wire: The chunks as sent.

        Returns:
            The document.

        Raises:
            GraphServiceError: ``PATCH_TOO_LARGE`` when the inflated document is over the limit, ``RDF_PARSE`` for a
                bad or truncated gzip stream.
        """
        if header.compression != graph_enums_pb2.GZIP:
            return b"".join(wire)
        limit = self.limits.max_import_bytes
        out = bytearray()
        decoder = zlib.decompressobj(zlib.MAX_WBITS | 16)
        fed = False
        for chunk in wire:
            pending = chunk
            while pending:
                fed = True
                out += self._inflate_some(decoder, pending, limit - len(out) + 1)
                if len(out) > limit:
                    # TODO(validate): GRAPH-IMPORT-INFLATE-CAP decompressed bytes count against max_import_bytes
                    logger.info("[VALIDATE GRAPH-IMPORT-INFLATE-CAP] gzip import refused past %d inflated bytes", limit)
                    raise GraphServiceError.of(
                        graph_enums_pb2.PATCH_TOO_LARGE, f"An import holds at most {limit} bytes"
                    )
                if not decoder.eof:
                    pending = decoder.unconsumed_tail
                    continue
                pending = decoder.unused_data
                if pending.startswith(b"\x1f\x8b"):
                    decoder = zlib.decompressobj(zlib.MAX_WBITS | 16)
                elif pending.strip(b"\x00"):
                    raise GraphServiceError.of(graph_enums_pb2.RDF_PARSE, "bad gzip stream: trailing data")
                else:
                    pending, fed = b"", False
        if fed and not decoder.eof:
            raise GraphServiceError.of(graph_enums_pb2.RDF_PARSE, "bad gzip stream: truncated")
        return bytes(out)

    @staticmethod
    def _inflate_some(decoder: Any, data: bytes, cap: int) -> bytes:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Inflate at most ``cap`` bytes.

        Args:
            decoder: A ``zlib.decompressobj``.
            data: Compressed bytes.
            cap: Output bound.

        Returns:
            The inflated bytes.

        Raises:
            GraphServiceError: ``RDF_PARSE`` for a bad stream.
        """
        try:
            return cast("bytes", decoder.decompress(data, cap))
        except zlib.error as e:
            raise GraphServiceError.of(graph_enums_pb2.RDF_PARSE, f"bad gzip stream: {e}") from e

    @staticmethod
    def _import_triples(header: graph_dto_pb2.ImportHeader, data: bytes) -> set[ox.Triple]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check and parse an import document.

        Args:
            header: The import header.
            data: The document, inflated.

        Returns:
            The parsed triples (named graphs of N-Quads / TriG merged).

        Raises:
            GraphInvalidRequestError: No import mode.
            GraphServiceError: ``RDF_PARSE`` (a format the service does not read, size / hash mismatch, bad syntax),
                ``PATCH_TOO_LARGE`` (a MERGE over ``max_import_merge_triples`` statements) or ``EMPTY_IMPORT``.
        """
        if header.format in {graph_enums_pb2.JSON_LD, graph_enums_pb2.RDF_XML}:
            name = graph_enums_pb2.RdfFormat.Name(header.format)
            # TODO(validate): GRAPH-IMPORT-FORMATS JSON-LD and RDF/XML imports are refused RDF_PARSE, as by the service
            logger.info("[VALIDATE GRAPH-IMPORT-FORMATS] %s import refused", name)
            raise GraphServiceError.of(
                graph_enums_pb2.RDF_PARSE,
                f"{name} is not read yet",
                hints=["Send the document as Turtle, N-Triples, N-Quads or TriG."],
            )
        if (header.HasField("declared_bytes") and header.declared_bytes != len(data)) or (
            header.HasField("sha256") and header.sha256 != hashlib.sha256(data).hexdigest()
        ):
            raise GraphServiceError.of(graph_enums_pb2.RDF_PARSE, "the document does not match declared_bytes / sha256")
        if header.mode not in {graph_enums_pb2.MERGE, graph_enums_pb2.REPLACE}:
            msg = "mode is required"
            raise GraphInvalidRequestError(msg)
        cap = EmbeddedLimits.max_import_merge_triples if header.mode == graph_enums_pb2.MERGE else None
        parsed: set[ox.Triple] = set()
        try:
            for count, q in enumerate(
                ox.parse(data, format=GraphTerms.rdf_format(header.format), base_iri=header.base_iri or None), 1
            ):
                if cap is not None and count > cap:
                    # TODO(validate): GRAPH-IMPORT-MERGE-CAP a MERGE import over 500 000 statements is PATCH_TOO_LARGE
                    logger.info("[VALIDATE GRAPH-IMPORT-MERGE-CAP] MERGE import refused past %d statements", cap)
                    raise GraphServiceError.of(
                        graph_enums_pb2.PATCH_TOO_LARGE,
                        f"A MERGE imports at most {cap} triples",
                        hints=["Import a larger document with mode REPLACE."],
                    )
                parsed.add(q.triple)
        except (SyntaxError, ValueError, RuntimeError, OSError) as e:
            raise GraphServiceError.of(graph_enums_pb2.RDF_PARSE, str(e)) from e
        GraphTerms.refuse_quoted(parsed)
        GraphTerms.refuse_literals(parsed)
        if not parsed:
            raise GraphServiceError.of(graph_enums_pb2.EMPTY_IMPORT, "the document holds no triple")
        return parsed

    def export_graph(self, request: graph_dto_pb2.ExportRequest) -> AsyncIterator[graph_dto_pb2.ExportResponse]:
        """Dump the head (or a past version) as chunks.

        Args:
            request: The request.

        Returns:
            An async iterator of frames: header, chunks of at most ``chunk_bytes``, trailer.
        """
        return self._export_stream(self.prepare(request))

    async def _export_stream(self, request: graph_dto_pb2.ExportRequest) -> AsyncIterator[graph_dto_pb2.ExportResponse]:
        """Serialize in a worker thread, then yield the frames.

        Args:
            request: The prepared request.

        Yields:
            Header, chunks, trailer.
        """
        head, wire, trailer = await self._offload(self._export, request)
        yield graph_dto_pb2.ExportResponse(header=head)
        size = self.limits.chunk_bytes
        for seq, start in enumerate(range(0, len(wire), size)):
            yield graph_dto_pb2.ExportResponse(
                chunk=graph_messages_pb2.DataChunk(seq=seq, data=wire[start : start + size])
            )
            await asyncio.sleep(0)
        yield graph_dto_pb2.ExportResponse(trailer=trailer)

    def _export(self, request: graph_dto_pb2.ExportRequest) -> tuple[Any, bytes, graph_dto_pb2.ExportTrailer]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Serialize a graph version (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The header, the bytes to send and the trailer.

        Raises:
            GraphUnsupportedError: Filesystem destination or zstd.
            GraphServiceError: ``QUERY_REJECTED`` for a format other than N-Triples, N-Quads or Turtle.
        """
        if request.format not in {graph_enums_pb2.N_TRIPLES, graph_enums_pb2.N_QUADS, graph_enums_pb2.TURTLE}:
            name = graph_enums_pb2.RdfFormat.Name(request.format)
            # TODO(validate): GRAPH-EXPORT-FORMATS an export writes N-Triples, N-Quads or Turtle only, as the service
            logger.info("[VALIDATE GRAPH-EXPORT-FORMATS] %s export refused", name)
            raise GraphServiceError.of(
                graph_enums_pb2.QUERY_REJECTED,
                f"{name} is not written yet",
                hints=["Ask for N_TRIPLES (streamed), N_QUADS or TURTLE."],
            )
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.VIEW if request.HasField("version") else graph_enums_pb2.VIEW_CURRENT)
        if request.destination == graph_enums_pb2.FILESYSTEM:
            msg = "DefaultGraph has no Filesystem: export to STREAM"
            # TODO(validate): GRAPH-UNSUPPORTED-TYPED an unsupported local feature raises GraphUnsupportedError
            logger.info("[VALIDATE GRAPH-UNSUPPORTED-TYPED] %s", msg)
            raise GraphUnsupportedError(msg)
        if request.compression == graph_enums_pb2.ZSTD:
            msg = "zstd is not available locally"
            # TODO(validate): GRAPH-UNSUPPORTED-TYPED an unsupported local feature raises GraphUnsupportedError
            logger.info("[VALIDATE GRAPH-UNSUPPORTED-TYPED] %s", msg)
            raise GraphUnsupportedError(msg)
        fmt = GraphTerms.rdf_format(request.format)
        version = request.version if request.HasField("version") else rec.version
        triples = sorted(self._state(rec, version), key=str)
        extra = (
            list(self.db.store.quads_for_pattern(None, None, None, ox.NamedNode(f"urn:dk:onto:{rec.ontology_sha}")))
            if request.include_ontology and rec.ontology_sha
            else []
        )
        items: list[Any]
        if fmt == ox.RdfFormat.N_QUADS:
            items = [*GraphTerms.quads(triples, ox.NamedNode(rec.iri)), *extra]
        else:
            items = [*triples, *(q.triple for q in extra)]
        doc = cast("bytes", ox.serialize(items, format=fmt)) if items else b""
        wire = gzip.compress(doc, mtime=0) if request.compression == graph_enums_pb2.GZIP else doc
        head = graph_dto_pb2.ExportHeader(
            graph=self._info(rec), format=request.format, compression=request.compression, version=version
        )
        size = self.limits.chunk_bytes
        trailer = graph_dto_pb2.ExportTrailer(
            total_chunks=-(-len(wire) // size),
            total_bytes=len(doc),
            sha256=hashlib.sha256(doc).hexdigest(),
            triple_count=len(triples),
        )
        return head, wire, trailer
