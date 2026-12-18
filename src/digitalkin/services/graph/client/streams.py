"""Streams of the knowledge-graph client: query rows, version diffs and exports.

A stream is an async iterator and an async context manager. Entering it sends the request and reads the first
frame, so a refusal raises at ``async with`` and ``header`` is set inside the block. Leaving the block (end,
``break``, error or cancellation) closes the underlying call; ``aclose()`` does the same by hand.
"""

import collections
from abc import ABC, abstractmethod
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.client import models as m
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.enums import ChangeKind, QueryForm, RdfFormat, TruncationReason
from digitalkin.services.graph.client.terms import Term
from digitalkin.services.graph.errors import GraphServiceError, GraphTransportError

if TYPE_CHECKING:
    from agentic_mesh_protocol.graph.v1 import graph_dto_pb2


class FrameStream(ABC):
    """Base of the streams: owns one underlying call and closes it on exit, error or cancellation."""

    def __init__(self) -> None:
        """Build a stream that has not sent anything yet."""
        self._frames: AsyncIterator[Any] | None = None
        self._closed = False
        self._received = False

    @abstractmethod
    async def _start(self) -> None:
        """Send the request and read the leading frame (no-op once started)."""

    @abstractmethod
    async def _next(self) -> Any:
        """Return the next item, or raise ``StopAsyncIteration``."""

    async def _frame(self) -> Any:
        """Read the next frame of the current call, which ends only after its trailer or an error frame.

        Returns:
            The frame.

        Raises:
            GraphTransportError: The call ended without its trailer (``partial`` once a frame came, ``retryable``
                before).
        """
        try:
            frame = await anext(self._frames)  # type: ignore[arg-type]
        except StopAsyncIteration:
            msg = f"{type(self).__name__}: the stream ended without its trailer"
            # TODO(validate): GRAPH-STREAM-NO-TRAILER a stream cut before its trailer is a GraphTransportError
            logger.info("[VALIDATE GRAPH-STREAM-NO-TRAILER] %s (frames received before: %s)", msg, self._received)
            error = GraphTransportError("INTERNAL", msg, retryable=not self._received)
            error.partial = self._received
            raise error from None
        self._received = True
        return frame

    async def _release(self) -> None:
        """Close the current underlying call, keeping the stream usable."""
        frames, self._frames = self._frames, None
        if isinstance(frames, AsyncGenerator):
            await frames.aclose()

    async def aclose(self) -> None:
        """Close the underlying call; the stream yields nothing more."""
        self._closed = True
        await self._release()

    async def __aenter__(self) -> Self:
        """Send the request and read the first frame.

        Returns:
            The stream.
        """
        await self._guarded(self._start())
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        """Close the underlying call."""
        await self.aclose()

    def __aiter__(self) -> Self:
        """Return the stream."""
        return self

    async def __anext__(self) -> Any:
        """Return the next item.

        Returns:
            The next row, change or chunk.

        Raises:
            StopAsyncIteration: The stream is exhausted or closed.
        """
        if self._closed:
            raise StopAsyncIteration
        return await self._guarded(self._next())

    async def _guarded(self, step: Any) -> Any:
        """Await a step, closing the call when it fails or is cancelled.

        Returns:
            What the step returned.
        """
        try:
            return await step
        except BaseException:
            await self.aclose()
            raise


class QueryStream(FrameStream):
    """Rows of a SELECT, followed across pages.

    A truncated result with a continuation token (``ORDER BY`` queries) is followed page after page until the
    result ends or ``max_rows`` rows were delivered. Without ``ORDER BY`` the server cannot continue: the stream
    ends and ``truncated`` is set. Rows are handed out one page at a time: the stream never holds more than the
    page in flight. The one thing it keeps is the document of a CONSTRUCT or DESCRIBE, bounded by
    ``max_document_bytes``.

    Attributes:
        header: Form, variables and graph versions read (first page), set once the stream is entered.
        trailer: Totals over all pages, set once the stream ends.
        boolean: The answer of an ASK, set once the stream ends.
    """

    def __init__(
        self,
        open_page: Callable[[str | None, int | None], AsyncIterator[Any]],
        *,
        max_rows: int | None,
        page_size: int | None,
        follow: bool = True,
        page_token: str | None = None,
        max_document_bytes: int = 4_194_304,
    ) -> None:
        """Build the stream.

        Args:
            open_page: Sends one request, given the continuation token and the row limit of that page.
            max_rows: Total rows to deliver (``None``: until the result ends).
            page_size: Rows asked per request (``None``: the server default).
            follow: Whether to follow continuation tokens.
            page_token: Continuation token of an earlier result, to start from.
            max_document_bytes: Largest CONSTRUCT or DESCRIBE document kept in memory.
        """
        super().__init__()
        self._open_page = open_page
        self._max_rows = max_rows
        self._page_size = page_size
        self._follow = follow
        self._pending: collections.deque[dict[str, Term]] = collections.deque()
        self._delivered = 0
        self._token = page_token
        self._max_document = max_document_bytes
        self._started = False
        self._final: graph_dto_pb2.QueryTrailer | None = None
        self._chunks: list[bytes] = []
        self._document_bytes = 0
        self._bytes = 0
        self._cpu = 0.0
        self.header: m.QueryHeader | None = None
        self.trailer: m.QueryTrailer | None = None
        self.boolean: bool | None = None

    @property
    def truncated(self) -> bool:
        """Whether the result stops before its end (set once the stream ends)."""
        return self.trailer is not None and self.trailer.truncated

    @property
    def document(self) -> bytes:
        """The serialized result of a CONSTRUCT or DESCRIBE, complete once the stream ends."""
        return b"".join(self._chunks)

    async def _start(self) -> None:
        """Send the first page request and read its header."""
        if not self._started and not self._closed:
            await self._open()

    async def _open(self) -> None:
        """Send one page request and read its header frame.

        Raises:
            RuntimeError: The call does not open with a header frame.
        """
        self._started = True
        remaining = None if self._max_rows is None else self._max_rows - self._delivered
        sizes = [n for n in (self._page_size, remaining) if n is not None]
        self._frames = self._open_page(self._token, min(sizes) if sizes else None)
        frame = await self._frame()
        if frame.WhichOneof("frame") != "header":
            msg = f"a query stream opens with a header frame, got {frame.WhichOneof('frame')}"
            raise RuntimeError(msg)
        if self.header is None:
            self.header = GraphCodec.query_header_from_proto(frame.header)

    def _finish(self, *, capped: bool) -> None:
        """Set the final trailer.

        Args:
            capped: Whether the stream stopped on ``max_rows`` with rows left.
        """
        last = self._final
        self.trailer = m.QueryTrailer(
            row_count=self._delivered,
            bytes=self._bytes,
            truncated=capped or (last is not None and last.truncated),
            truncated_by=TruncationReason.MAX_ROWS
            if capped
            else GraphCodec.truncation(last.truncated_by if last else 0),
            next_page_token=last.next_page_token
            if not capped and last is not None and last.HasField("next_page_token")
            else None,
            timing=GraphCodec.timing_from_proto(last.timing) if last is not None else None,
            billed_cpu_ms=self._cpu,
        )

    async def _next(self) -> dict[str, Term]:
        """Return the next row, opening the next page when the current one is read.

        Returns:
            The row, unbound variables left out.

        Raises:
            StopAsyncIteration: The result ended or ``max_rows`` was reached.
        """
        while True:
            if self._pending:
                if self._max_rows is not None and self._delivered >= self._max_rows:
                    self._pending.clear()
                    self._finish(capped=True)
                    await self.aclose()
                    raise StopAsyncIteration
                self._delivered += 1
                return self._pending.popleft()
            if self._final is not None or self.trailer is not None:
                if self.trailer is None:
                    self._finish(capped=False)
                await self.aclose()
                raise StopAsyncIteration
            if self._frames is None:
                await self._open()
            await self._absorb(await self._frame())

    async def _absorb(self, frame: Any) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Take one frame of the current page: rows, answer, document chunk, or the page trailer.

        Args:
            frame: The query frame.

        Raises:
            GraphServiceError: ``QUERY_RESULT_TOO_LARGE`` when the document outgrows ``max_document_bytes``.
        """
        kind = frame.WhichOneof("frame")
        if kind == "solutions":
            variables = self.header.variables if self.header is not None else ()
            self._pending.extend(GraphCodec.row_from_proto(variables, s) for s in frame.solutions.rows)
        elif kind == "boolean":
            self.boolean = frame.boolean
        elif kind == "chunk":
            self._document_bytes += len(frame.chunk.data)
            if self._document_bytes > self._max_document:
                msg = f"the document outgrows {self._max_document} bytes; narrow the query or read it as rows"
                raise GraphServiceError.of(graph_enums_pb2.QUERY_RESULT_TOO_LARGE, msg)
            self._chunks.append(frame.chunk.data)
        elif kind == "trailer":
            t = frame.trailer
            self._bytes += t.bytes
            self._cpu += t.billed_cpu_ms
            await self._release()
            full = self._max_rows is not None and self._delivered + len(self._pending) >= self._max_rows
            if t.HasField("next_page_token") and self._follow and not full:
                self._token = t.next_page_token
            else:
                self._final = t


class DiffStream(FrameStream):
    """Triples added and removed between two versions, one ``Change`` at a time.

    Attributes:
        header: The graph and the two versions compared, set once the stream is entered.
        trailer: Counts, set once the stream ends.
    """

    def __init__(self, open_call: Callable[[], AsyncIterator[Any]]) -> None:
        """Build the stream.

        Args:
            open_call: Sends the request.
        """
        super().__init__()
        self._open_call = open_call
        self._pending: collections.deque[m.Change] = collections.deque()
        self.header: m.DiffHeader | None = None
        self.trailer: m.DiffTrailer | None = None

    async def _start(self) -> None:
        """Send the request and read the header.

        Raises:
            RuntimeError: The call does not open with a header frame.
        """
        if self._frames is not None or self._closed:
            return
        self._frames = self._open_call()
        frame = await self._frame()
        if frame.WhichOneof("frame") != "header":
            msg = f"a diff stream opens with a header frame, got {frame.WhichOneof('frame')}"
            raise RuntimeError(msg)
        h = frame.header
        self.header = m.DiffHeader(
            graph=GraphCodec.info_from_proto(h.graph), from_version=h.from_version, to_version=h.to_version
        )

    async def _next(self) -> m.Change:
        """Return the next change.

        Returns:
            The change.

        Raises:
            StopAsyncIteration: The diff is exhausted.
        """
        await self._start()
        while not self._pending:
            if self._frames is None:
                raise StopAsyncIteration
            frame = await self._frame()
            kind = frame.WhichOneof("frame")
            if kind == "page":
                self._pending.extend(GraphCodec.change_from_proto(t, ChangeKind.ADDED) for t in frame.page.added)
                self._pending.extend(GraphCodec.change_from_proto(t, ChangeKind.REMOVED) for t in frame.page.removed)
            elif kind == "trailer":
                t = frame.trailer
                self.trailer = m.DiffTrailer(
                    added_count=t.added_count,
                    removed_count=t.removed_count,
                    versions_merged=t.versions_merged,
                    timing=GraphCodec.timing_from_proto(t.timing) if t.HasField("timing") else None,
                )
                await self.aclose()
                if not self._pending:
                    raise StopAsyncIteration
        return self._pending.popleft()


class ExportStream(FrameStream):
    """The bytes of an exported document, chunk by chunk.

    Attributes:
        header: The graph, format and version exported, set once the stream is entered.
        trailer: Size, chunk count and sha256 of the document, set once the stream ends.
    """

    def __init__(self, open_call: Callable[[], AsyncIterator[Any]]) -> None:
        """Build the stream.

        Args:
            open_call: Sends the request.
        """
        super().__init__()
        self._open_call = open_call
        self.header: m.ExportHeader | None = None
        self.trailer: m.ExportTrailer | None = None

    async def _start(self) -> None:
        """Send the request and read the header.

        Raises:
            RuntimeError: The call does not open with a header frame.
        """
        if self._frames is not None or self._closed:
            return
        self._frames = self._open_call()
        frame = await self._frame()
        if frame.WhichOneof("frame") != "header":
            msg = f"an export stream opens with a header frame, got {frame.WhichOneof('frame')}"
            raise RuntimeError(msg)
        h = frame.header
        self.header = m.ExportHeader(
            graph=GraphCodec.info_from_proto(h.graph), format=GraphCodec.enum(RdfFormat, h.format), version=h.version
        )

    async def _next(self) -> bytes:
        """Return the next chunk.

        Returns:
            Document bytes.

        Raises:
            StopAsyncIteration: The document is complete.
        """
        await self._start()
        while self._frames is not None:
            frame = await self._frame()
            kind = frame.WhichOneof("frame")
            if kind == "chunk":
                return bytes(frame.chunk.data)
            if kind == "trailer":
                t = frame.trailer
                self.trailer = m.ExportTrailer(
                    total_chunks=t.total_chunks,
                    total_bytes=t.total_bytes,
                    sha256=t.sha256,
                    triple_count=t.triple_count,
                    file_id=t.file_id if t.HasField("file_id") else None,
                    timing=GraphCodec.timing_from_proto(t.timing) if t.HasField("timing") else None,
                )
                await self.aclose()
        raise StopAsyncIteration
