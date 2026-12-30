"""Transfer protocols of the graph toolkit: import_graph and export_graph."""

from __future__ import annotations

import bisect
import operator
from typing import TYPE_CHECKING, Any

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.community.agno.toolkits.graph.models import Exported
from digitalkin.community.agno.toolkits.graph.text import Clip, InvalidInputError, InvalidReason
from digitalkin.logger import logger
from digitalkin.services.graph.client import FileRef, RdfFormat
from digitalkin.services.graph.errors import QuotaExceededError

if TYPE_CHECKING:
    from digitalkin.community.agno.toolkits.graph.addressing import Addressing
    from digitalkin.community.agno.toolkits.graph.port import GraphPort
    from digitalkin.community.agno.toolkits.graph.settings import Call, Settings
    from digitalkin.community.agno.toolkits.graph.writing import Writer
    from digitalkin.services.graph.client import ExportStream


class Transfer:
    """Bulk load and dump of a graph."""

    def __init__(self, port: GraphPort, addressing: Addressing, settings: Settings, writer: Writer) -> None:
        """Wire the transfers.

        Args:
            port: The graph port.
            addressing: Graph naming.
            settings: Toolkit configuration.
            writer: Renders write results.
        """
        self.port = port
        self.addr = addressing
        self.settings = settings
        self.writer = writer

    async def load(
        self,
        call: Call,
        graph_id: str,
        scope: str,
        content: str | None,
        file_id: str | None,
        format: str,  # ruff: ignore[builtin-argument-shadowing]
        mode: str,
        expected_version: int | None,
        *,
        dry_run: bool,
    ) -> dict[str, Any]:
        """Bulk-load a document.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            content: Inline document.
            file_id: Filesystem document.
            format: Document format.
            mode: ``merge`` or ``replace``.
            expected_version: Compare-and-set token.
            dry_run: Check without writing.

        Returns:
            The new version and the counts.

        Raises:
            InvalidInputError: Neither or both sources, or a format the service does not read.
            QuotaExceededError: Inline content over the inline limit.
        """
        if (content is None) == (file_id is None):
            raise InvalidInputError(InvalidReason.SOURCE_REQUIRED, "content", "give exactly one of content or file_id")
        size = len(content.encode()) if content is not None else 0
        if size > self.settings.inline_bytes:
            raise QuotaExceededError(
                graph_enums_pb2.REQUEST_TOO_LARGE,
                f"inline content is {size} bytes, over {self.settings.inline_bytes}",
                hints=["load large documents with file_id"],
            )
        formats = {
            "turtle": RdfFormat.TURTLE,
            "ntriples": RdfFormat.N_TRIPLES,
            "nquads": RdfFormat.N_QUADS,
            "trig": RdfFormat.TRIG,
        }
        if format not in formats:
            # TODO(validate): GRAPH-TOOLKIT-IMPORT-FORMATS import offers only what the service reads (no jsonld, rdfxml)
            logger.info(
                "[VALIDATE GRAPH-TOOLKIT-IMPORT-FORMATS] import format %s refused", format, extra=self.addr.ids()
            )
            raise InvalidInputError(
                InvalidReason.OUT_OF_RANGE,
                "format",
                "the graph service reads turtle, ntriples, nquads or trig only",
                ["convert the document to Turtle, N-Triples, N-Quads or TriG"],
                value=format,
            )
        result = await self.port.import_document(
            self.addr.ref(scope, graph_id),
            FileRef(file_id=file_id) if file_id is not None else (content or "").encode(),
            format=formats[format],
            replace=mode == "replace",
            expected_version=expected_version,
            dry_run=dry_run,
        )
        return self.writer.written(call, result)

    async def dump(
        self,
        call: Call,
        graph_id: str,
        scope: str,
        format: str,  # ruff: ignore[builtin-argument-shadowing]
        destination: str,
        file_name: str | None,
        version: int | None,
        max_triples: int,
    ) -> dict[str, Any]:
        """Dump a graph inline (clipped) or to a Filesystem file.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            format: Inline format.
            destination: ``inline`` or ``file``.
            file_name: File name for ``file``.
            version: Past version.
            max_triples: Triples shown inline.

        Returns:
            The text, or the file id.

        Raises:
            InvalidInputError: ``OUT_OF_RANGE`` for ``max_triples`` below 1.
        """
        if max_triples < 1:
            # TODO(validate): GRAPH-TOOLKIT-EXPORT-BOUND an inline export refuses max_triples below 1
            logger.info(
                "[VALIDATE GRAPH-TOOLKIT-EXPORT-BOUND] max_triples %d refused", max_triples, extra=self.addr.ids()
            )
            raise InvalidInputError(
                InvalidReason.OUT_OF_RANGE,
                "max_triples",
                "max_triples is at least 1",
                ["omit max_triples for 200 triples, or export as a file for the whole graph"],
            )
        out = Exported()
        async with self.port.export(
            self.addr.ref(scope, graph_id), to_file=destination != "inline", version=version, file_name=file_name
        ) as chunks:
            if chunks.header is not None:
                # TODO(validate): GRAPH-TOOLKIT-EXPORT-VERSION the summary names the exported version, not the head
                logger.info(
                    "[VALIDATE GRAPH-TOOLKIT-EXPORT-VERSION] exported version %d (head %d)",
                    chunks.header.version,
                    chunks.header.graph.version,
                    extra=self.addr.ids(),
                )
                call.version = chunks.header.version
                out.triple_count = chunks.header.graph.triple_count
            if destination == "inline":
                await self.inline(out, chunks, format, max_triples)
            else:
                async for _ in chunks:
                    pass
        if chunks.trailer is not None:
            call.timing = chunks.trailer.timing
            out.triple_count = chunks.trailer.triple_count
            out.sha256 = chunks.trailer.sha256
            out.file_id = chunks.trailer.file_id
        return out.dump()

    async def inline(self, out: Exported, chunks: ExportStream, format: str, max_triples: int) -> None:  # ruff: ignore[builtin-argument-shadowing]
        """Render an export for the agent: the first ``max_triples`` triples in order, literals cut at 500 characters.

        Reads the stream a chunk at a time, keeps the ``max_triples`` smallest triples seen, and stops at
        ``inline_bytes`` bytes: a larger graph is cut (the answer says so) and never held whole.

        Args:
            out: The answer, which receives ``text``, ``truncated`` and, when cut, ``marker``.
            chunks: The N-Triples export, entered.
            format: ``turtle`` or ``ntriples``.
            max_triples: Triples shown.
        """
        keep: list[tuple[str, ox.Triple]] = []
        seen = size = 0
        tail = b""
        stopped = False
        async for data in chunks:
            stopped = size + len(data) > self.settings.inline_bytes
            piece = data[: self.settings.inline_bytes - size]
            size += len(piece)
            lines = (tail + piece).split(b"\n")
            tail = lines.pop()
            for quad in ox.parse(b"\n".join(lines), format=ox.RdfFormat.N_TRIPLES):
                seen += 1
                bisect.insort(keep, (str(quad.triple), quad.triple), key=operator.itemgetter(0))
                del keep[max_triples:]
            if stopped:
                break
        if not stopped:
            for quad in ox.parse(tail, format=ox.RdfFormat.N_TRIPLES):
                seen += 1
                bisect.insort(keep, (str(quad.triple), quad.triple), key=operator.itemgetter(0))
                del keep[max_triples:]
        clipped = [
            ox.Triple(
                t.subject,
                t.predicate,
                ox.Literal(Clip.text(t.object.value), language=t.object.language, datatype=t.object.datatype)
                if isinstance(t.object, ox.Literal) and len(t.object.value) > Clip.LIMIT
                else t.object,
            )
            for _, t in keep
        ]
        text = ox.serialize(
            clipped,
            format=ox.RdfFormat.TURTLE if format == "turtle" else ox.RdfFormat.N_TRIPLES,
            prefixes={"kg": self.settings.base},
        )
        out.text = (text or b"").decode()
        out.truncated = stopped or seen > len(keep)
        if out.truncated:
            # TODO(validate): GRAPH-TOOLKIT-BOUNDED an inline export is cut at inline_bytes / max_triples
            logger.info("[VALIDATE GRAPH-TOOLKIT-BOUNDED] inline export truncated (%d triples seen)", seen)
            more = "more" if stopped else str(seen - len(keep))
            out.marker = f"…(+{more} triples; export as a file for the whole graph)"
