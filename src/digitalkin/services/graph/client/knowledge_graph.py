"""Entry point of the knowledge-graph client."""

from collections.abc import AsyncIterator, Mapping, Sequence
from itertools import starmap

from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2

from digitalkin.services.graph.client import models as m
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.enums import RdfFormat, Scope, Visibility
from digitalkin.services.graph.client.handle import BoundPatch, GraphHandle
from digitalkin.services.graph.client.paging import Pager
from digitalkin.services.graph.client.patch import Provenance
from digitalkin.services.graph.client.registries import Gates, NamedQueries, Ontologies
from digitalkin.services.graph.client.streams import QueryStream
from digitalkin.services.graph.client.terms import Term, TermLike, Terms
from digitalkin.services.graph.errors import GraphInvalidRequestError, GraphServiceError
from digitalkin.services.graph.graph_strategy import GraphStrategy


class KnowledgeGraph:
    """Typed client of the graph service, over any ``GraphStrategy`` (remote or local).

    Nothing of the protobuf transport appears in its signatures; ``port`` is the escape hatch to the raw strategy.
    Refusals and transport failures surface as the SDK exceptions (``GraphServiceError`` subclasses,
    ``GraphInvalidRequestError``, ``GraphUnsupportedError``, ``GraphTransportError``), unchanged.

    Attributes:
        port: The strategy that carries the calls.
        ontologies: Pin and read strict ontologies.
        gates: Register and list custom gate sets.
        queries: Register, read and run named queries.
    """

    def __init__(self, port: GraphStrategy) -> None:
        """Build the client.

        Args:
            port: The strategy that carries the calls.
        """
        self.port = port
        self.ontologies = Ontologies(port)
        self.gates = Gates(port)
        self.queries = NamedQueries(port)

    def handle(self, ref: m.GraphRef) -> GraphHandle:
        """Address a graph by a ready-made reference.

        Args:
            ref: The address of the graph.

        Returns:
            The handle.
        """
        return GraphHandle(self.port, ref)

    def personal(self, graph_id: str) -> GraphHandle:
        """Address one of the caller's personal graphs.

        Args:
            graph_id: The graph name.

        Returns:
            The handle.
        """
        return GraphHandle(self.port, m.GraphRef(scope=Scope.USERS, graph_id=graph_id))

    def organization(self, graph_id: str) -> GraphHandle:
        """Address a graph of the caller's organization.

        Args:
            graph_id: The graph name.

        Returns:
            The handle.
        """
        return GraphHandle(self.port, m.GraphRef(scope=Scope.ORGANIZATIONS, graph_id=graph_id))

    def setup(self, graph_id: str, *, setup_id: str | None = None, version_id: str | None = None) -> GraphHandle:
        """Address a graph of a setup version.

        Without ``setup_id`` or ``version_id``: the current version of the setup the calling task runs.

        Args:
            graph_id: The graph name.
            setup_id: Another setup (``setups:...``), at its current version.
            version_id: One version of a setup (``setup_versions:...``).

        Returns:
            The handle.

        Raises:
            GraphInvalidRequestError: Both ``setup_id`` and ``version_id`` are given.
        """
        if setup_id is not None and version_id is not None:
            msg = "give setup_id or version_id, not both"
            raise GraphInvalidRequestError(msg)
        return GraphHandle(
            self.port,
            m.GraphRef(scope=Scope.SETUP_VERSIONS, graph_id=graph_id, setup_id=setup_id, setup_version_id=version_id),
        )

    async def graphs(
        self,
        *,
        scopes: Sequence[Scope] = (),
        prefix: str = "",
        stats: bool = False,
        visibilities: Sequence[Visibility] = (),
        responsible_user_ids: Sequence[str] = (),
        setup_id: str | None = None,
        version_id: str | None = None,
        page_size: int = 50,
    ) -> AsyncIterator[m.GraphInfo]:
        """Iterate the graph map: every graph the caller can read, never the triples, across pages.

        Args:
            scopes: Keep these scopes (empty: all).
            prefix: Keep graph ids starting with this prefix.
            stats: Include the top classes and predicates of each graph.
            visibilities: Keep these visibilities (empty: all).
            responsible_user_ids: Keep graphs of these users.
            setup_id: List the graphs of another setup (needs ``Scope.SETUP_VERSIONS``).
            version_id: List the graphs of one setup version (needs ``Scope.SETUP_VERSIONS``).
            page_size: Graphs asked per request, at most 100 (50 with ``stats``).

        Yields:
            The graph metadata, most recently updated first.
        """

        async def fetch(offset: int, limit: int) -> tuple[Sequence[m.GraphInfo], int]:
            page = await self.graph_page(
                scopes=scopes,
                prefix=prefix,
                stats=stats,
                visibilities=visibilities,
                responsible_user_ids=responsible_user_ids,
                setup_id=setup_id,
                version_id=version_id,
                offset=offset,
                limit=limit,
            )
            return page.graphs, page.total

        async for info in Pager.iterate(fetch, page_size=page_size):
            yield info

    async def graph_page(
        self,
        *,
        scopes: Sequence[Scope] = (),
        prefix: str = "",
        stats: bool = False,
        visibilities: Sequence[Visibility] = (),
        responsible_user_ids: Sequence[str] = (),
        setup_id: str | None = None,
        version_id: str | None = None,
        offset: int = 0,
        limit: int = 50,
    ) -> m.GraphPage:
        """Read one page of the graph map, with the total count (``graphs`` follows every page).

        Args:
            scopes: Keep these scopes (empty: all).
            prefix: Keep graph ids starting with this prefix.
            stats: Include the top classes and predicates of each graph.
            visibilities: Keep these visibilities (empty: all).
            responsible_user_ids: Keep graphs of these users.
            setup_id: List the graphs of another setup (needs ``Scope.SETUP_VERSIONS``).
            version_id: List the graphs of one setup version (needs ``Scope.SETUP_VERSIONS``).
            offset: Graphs to skip.
            limit: Graphs in the page, at most 100 (50 with ``stats``).

        Returns:
            The page and the number of graphs the caller can read.
        """
        page = await self.port.list_graphs(
            graph_dto_pb2.ListGraphsRequest(
                scopes=[s.name for s in scopes],
                visibilities=[v.name for v in visibilities],
                graph_id_prefix=prefix or None,
                pagination=GraphCodec.pagination(offset, limit),
                setup_id=setup_id,
                setup_version_id=version_id,
                responsible_user_ids=list(responsible_user_ids),
                include_stats=stats,
            )
        )
        return m.GraphPage(
            graphs=tuple(GraphCodec.info_from_proto(g) for g in page.graphs), total=page.pagination.total_count
        )

    def query(  # ruff: ignore[too-many-arguments]
        self,
        sparql: str,
        *,
        over: Sequence[GraphHandle | m.VersionedGraph] | m.GraphSelection,
        bindings: Mapping[str, TermLike] | None = None,
        max_rows: int | None = None,
        page_size: int | None = None,
        max_bytes: int | None = None,
        timeout: float | None = None,
        include_ontology: bool = False,
        check_only: bool = False,
        page_token: str | None = None,
        follow: bool = True,
        construct_format: RdfFormat = RdfFormat.TURTLE,
    ) -> QueryStream:
        """Run a read-only SPARQL query over a closed dataset.

        The default graph of the query is the union of the dataset. ``FROM``, ``FROM NAMED`` and ``SERVICE`` are
        refused. A result cut by a cap continues on its own when the query has an ``ORDER BY``.

        Args:
            sparql: A SELECT (rows), or an ASK or CONSTRUCT through ``ask`` and ``construct``.
            over: Graph handles (``handle.at(v)`` for a past version) to read, at most 16, or a ``GraphSelection``.
            bindings: Variables to pre-bind; bound, never interpolated into the text.
            max_rows: Total rows to deliver, across pages (``None``: until the result ends); above 100 000 it
                needs a ``page_size``.
            page_size: Rows asked per request, at most 100 000 (``None``: the server default, 10 000).
            max_bytes: Byte cap of one request, at most 64 MiB (``None``: the server default, 4 MiB).
            timeout: Deadline of one request, in seconds, at most 30 (``None``: the server default, 5 s).
            include_ontology: Add the pinned ontology to the dataset (strict graphs).
            check_only: Parse and check the query without running it: the stream opens with its ``header`` (form,
                variables) and delivers no row.
            page_token: Continue an earlier result from its ``trailer.next_page_token``.
            follow: Follow continuation tokens across pages; ``False`` reads one page and leaves the cursor in
                ``trailer.next_page_token``.
            construct_format: Serialization of the ``document`` of a CONSTRUCT or DESCRIBE.

        Returns:
            The row stream; use it as ``async with graph.query(...) as rows: async for row in rows``.
        """
        bound: dict[str, Term] = {k: Terms.coerce(v) for k, v in (bindings or {}).items()}

        def open_page(token: str | None, limit: int | None) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
            request = graph_dto_pb2.QueryRequest(
                include_ontology=include_ontology,
                sparql=sparql,
                timeout_ms=GraphCodec.timeout_ms(timeout),
                max_rows=limit,
                max_bytes=max_bytes,
                encoding=graph_enums_pb2.TERMS,
                construct_format=construct_format.name,
                bindings=list(starmap(GraphCodec.binding_to_proto, bound.items())),
                check_only=check_only,
                page_token=token,
            )
            GraphCodec.set_dataset(request, over)
            return self.port.query(request)

        return QueryStream(
            open_page,
            max_rows=max_rows,
            page_size=page_size,
            follow=follow,
            page_token=page_token,
            max_document_bytes=max_bytes or 4_194_304,
        )

    async def ask(
        self,
        sparql: str,
        *,
        over: Sequence[GraphHandle | m.VersionedGraph] | m.GraphSelection,
        bindings: Mapping[str, TermLike] | None = None,
        timeout: float | None = None,  # ruff: ignore[async-function-with-timeout]  # server-side deadline
    ) -> bool:
        """Run a SPARQL ASK.

        Args:
            sparql: The ASK query.
            over: Graph handles to read, or a ``GraphSelection``.
            bindings: Variables to pre-bind.
            timeout: Deadline, in seconds, at most 30 (``None``: the server default, 5 s).

        Returns:
            The answer.

        Raises:
            GraphInvalidRequestError: The query is not an ASK.
        """
        async with self.query(sparql, over=over, bindings=bindings, timeout=timeout) as stream:
            async for _ in stream:
                pass
        if stream.boolean is None:
            msg = "ask() needs an ASK query"
            raise GraphInvalidRequestError(msg)
        return stream.boolean

    async def construct(
        self,
        sparql: str,
        *,
        over: Sequence[GraphHandle | m.VersionedGraph] | m.GraphSelection,
        format: RdfFormat = RdfFormat.TURTLE,  # ruff: ignore[builtin-argument-shadowing]
        bindings: Mapping[str, TermLike] | None = None,
        timeout: float | None = None,  # ruff: ignore[async-function-with-timeout]  # server-side deadline
        max_bytes: int = 4_194_304,
    ) -> bytes:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Run a SPARQL CONSTRUCT or DESCRIBE and return the serialized graph.

        Args:
            sparql: The CONSTRUCT or DESCRIBE query.
            over: Graph handles to read, or a ``GraphSelection``.
            format: The serialization of the result (``TURTLE``, ``N_TRIPLES``, ...).
            bindings: Variables to pre-bind.
            timeout: Deadline, in seconds, at most 30 (``None``: the server default, 5 s).
            max_bytes: Byte cap of the result, at most 64 MiB; it bounds what the client holds in memory.

        Returns:
            The document.

        Raises:
            GraphServiceError: ``QUERY_RESULT_TOO_LARGE`` when the result does not fit ``max_bytes``.
        """
        bound: dict[str, Term] = {k: Terms.coerce(v) for k, v in (bindings or {}).items()}

        def open_page(_token: str | None, _limit: int | None) -> AsyncIterator[graph_dto_pb2.QueryResponse]:
            request = graph_dto_pb2.QueryRequest(
                sparql=sparql,
                timeout_ms=GraphCodec.timeout_ms(timeout),
                max_bytes=max_bytes,
                construct_format=format.name,
                bindings=list(starmap(GraphCodec.binding_to_proto, bound.items())),
            )
            GraphCodec.set_dataset(request, over)
            return self.port.query(request)

        async with QueryStream(
            open_page, max_rows=None, page_size=None, follow=False, max_document_bytes=max_bytes
        ) as stream:
            async for _ in stream:
                pass
        if stream.truncated:
            raise GraphServiceError.of(graph_enums_pb2.QUERY_RESULT_TOO_LARGE, "the result does not fit max_bytes")
        return stream.document

    async def batch(
        self,
        *writes: BoundPatch,
        dry_run: bool = False,
        idempotency_key: str | None = None,
        provenance: Provenance | None = None,
    ) -> m.BatchResult:
        """Write 2 to 16 distinct graphs of one organization, all or nothing.

        Args:
            *writes: The patches, each bound to its graph with ``handle.bind(patch, expected_version=...)``.
            dry_run: Check only, write nothing.
            idempotency_key: A key (16 to 128 characters) to replay an earlier call; default: a fresh UUIDv4.
            provenance: Stored with every version.

        Returns:
            One result per write, in call order.
        """
        result = await self.port.apply_batch(
            graph_dto_pb2.ApplyBatchRequest(
                items=[
                    graph_dto_pb2.BatchItem(
                        ref=GraphCodec.ref_to_proto(w.handle.ref),
                        expected_version=w.expected_version,
                        patch=GraphCodec.patch_to_proto(w.patch),
                    )
                    for w in writes
                ],
                idempotency_key=GraphCodec.key(idempotency_key),
                dry_run=dry_run,
                provenance=GraphCodec.provenance_to_proto(provenance),
            )
        )
        return GraphCodec.batch_from_proto(result)
