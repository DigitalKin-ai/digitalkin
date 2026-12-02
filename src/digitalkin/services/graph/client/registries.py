"""Organization-level registries of the knowledge-graph client: ontologies, gates and named queries."""

from collections.abc import AsyncIterator, Mapping, Sequence
from itertools import starmap

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.client import models as m
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.client.enums import GateStage, RdfFormat, SchemaMode
from digitalkin.services.graph.client.handle import GraphHandle
from digitalkin.services.graph.client.paging import Pager
from digitalkin.services.graph.client.streams import QueryStream
from digitalkin.services.graph.client.terms import Term, TermLike, Terms
from digitalkin.services.graph.errors import GraphInvalidRequestError, GraphNotFoundError
from digitalkin.services.graph.graph_strategy import GraphStrategy


class Ontologies:
    """Strict ontologies, content-addressed by their canonical sha256."""

    def __init__(self, port: GraphStrategy) -> None:
        """Build the registry view.

        Args:
            port: The strategy that carries the calls.
        """
        self._port = port

    async def pin(
        self,
        content: bytes | str,
        *,
        format: RdfFormat,  # ruff: ignore[builtin-argument-shadowing]
        expected_sha256: str | None = None,
    ) -> m.PinResult:
        """Store an ontology in the caller's organization.

        Args:
            content: The serialized ontology.
            format: Its serialization.
            expected_sha256: Its canonical hash (``GraphCanonicalizer.digest`` of its triples); a mismatch is
                refused with ``ONTOLOGY_MISMATCH``. Omitted: computed from ``content`` (Turtle or N-Triples).

        Returns:
            The pinned reference; ``already_pinned`` when it was stored before.

        Raises:
            GraphInvalidRequestError: No ``expected_sha256`` and ``format`` is neither Turtle nor N-Triples, or
                ``content`` does not parse.
        """
        data = content.encode() if isinstance(content, str) else content
        if expected_sha256 is None:
            if format not in {RdfFormat.TURTLE, RdfFormat.N_TRIPLES}:
                msg = "give expected_sha256: only Turtle and N-Triples ontologies are hashed by the client"
                raise GraphInvalidRequestError(msg)
            try:
                expected_sha256 = GraphCanonicalizer.digest_document(
                    data, ox.RdfFormat.TURTLE if format == RdfFormat.TURTLE else ox.RdfFormat.N_TRIPLES
                )
            except SyntaxError as e:
                msg = f"the ontology does not parse: {e}"
                raise GraphInvalidRequestError(msg) from e
        result = await self._port.pin_ontology(
            graph_dto_pb2.PinOntologyRequest(expected_sha256=expected_sha256, format=format.name, content=data)
        )
        return m.PinResult(
            ontology=GraphCodec.ontology_from_proto(result.ontology), already_pinned=result.already_pinned
        )

    async def get(
        self,
        sha256: str,
        *,
        content: bool = False,
        format: RdfFormat | None = None,  # ruff: ignore[builtin-argument-shadowing]
    ) -> m.Ontology:
        """Read a pinned ontology.

        Args:
            sha256: The ontology hash.
            content: Include the serialized document.
            format: The serialization of the document (``None``: the server default).

        Returns:
            The ontology.
        """
        doc = await self._port.get_ontology(
            graph_dto_pb2.GetOntologyRequest(
                sha256=sha256, include_content=content, format=format.name if format else None
            )
        )
        return m.Ontology(ref=GraphCodec.ontology_from_proto(doc.ontology), content=doc.content)


class Gates:
    """Custom gate sets of the caller's organization."""

    def __init__(self, port: GraphStrategy) -> None:
        """Build the registry view.

        Args:
            port: The strategy that carries the calls.
        """
        self._port = port

    async def register(self, gates: Sequence[m.GateDefinition], *, ontology_sha256: str | None = None) -> m.GateSet:
        """Register a gate set; bind it to a graph with ``GraphHandle.rules.set``.

        Args:
            gates: The gates (1 to 64).
            ontology_sha256: The ontology the gates are written against.

        Returns:
            The set: its hash and its first page of gates.
        """
        result = await self._port.register_gates(
            graph_dto_pb2.RegisterGatesRequest(
                gates=[GraphCodec.gate_to_proto(g) for g in gates], ontology_sha256=ontology_sha256
            )
        )
        return m.GateSet(
            gate_set_sha256=result.gate_set_sha256 if result.HasField("gate_set_sha256") else None,
            gates=tuple(GraphCodec.gate_from_proto(g) for g in result.gates),
        )

    async def list(
        self,
        *,
        builtins: bool = True,
        stage: GateStage | None = None,
        schema_mode: SchemaMode | None = None,
        gate_set_sha256: str | None = None,
        sparql_sha256s: Sequence[str] = (),
        graph: GraphHandle | None = None,
        page_size: int = 50,
    ) -> AsyncIterator[m.GateDefinition]:
        """Iterate built-in gates and/or the gates of one registered set, across pages.

        Args:
            builtins: Include the built-in gates.
            stage: Keep the gates of this stage.
            schema_mode: Keep the gates of this schema mode.
            gate_set_sha256: A registered set to list.
            sparql_sha256s: Keep the gates with these query hashes.
            graph: List the gates a graph enforces (its ontology and bound gate set) instead of a set.
            page_size: Gates asked per request, at most 50.

        Yields:
            The gates, ordered by id.
        """

        async def fetch(offset: int, limit: int) -> tuple[Sequence[m.GateDefinition], int]:
            page = await self._port.list_gates(
                graph_dto_pb2.ListGatesRequest(
                    include_builtins=builtins,
                    stage=stage.name if stage else None,
                    schema_mode=schema_mode.name if schema_mode else None,
                    gate_set_sha256=gate_set_sha256,
                    sparql_sha256s=list(sparql_sha256s),
                    graph=GraphCodec.ref_to_proto(graph.ref) if graph is not None else None,
                    pagination=GraphCodec.pagination(offset, limit),
                )
            )
            return [GraphCodec.gate_from_proto(g) for g in page.gates], page.pagination.total_count

        async for gate in Pager.iterate(fetch, page_size=page_size):
            yield gate


class NamedQueries:
    """Registered, parameterized SPARQL queries."""

    def __init__(self, port: GraphStrategy) -> None:
        """Build the registry view.

        Args:
            port: The strategy that carries the calls.
        """
        self._port = port

    async def register(self, queries: Sequence[m.NamedQuery], *, ontology_sha256: str | None = None) -> m.QuerySet:
        """Register a query set in the caller's organization.

        Args:
            queries: The queries (1 to 64).
            ontology_sha256: The ontology the queries are written against.

        Returns:
            The set: its hash and its first page of queries.
        """
        result = await self._port.register_queries(
            graph_dto_pb2.RegisterQueriesRequest(
                queries=[GraphCodec.named_query_to_proto(q) for q in queries], ontology_sha256=ontology_sha256
            )
        )
        return m.QuerySet(
            query_set_sha256=result.query_set_sha256,
            queries=tuple(GraphCodec.named_query_from_proto(q) for q in result.queries),
        )

    async def list(self, query_set_sha256: str, *, page_size: int = 50) -> AsyncIterator[m.NamedQuery]:
        """Iterate the queries of a set, across pages.

        Args:
            query_set_sha256: The set hash.
            page_size: Queries asked per request, at most 50.

        Yields:
            The queries, ordered by id.
        """

        async def fetch(offset: int, limit: int) -> tuple[Sequence[m.NamedQuery], int]:
            page = await self._port.get_query_set(
                graph_dto_pb2.GetQuerySetRequest(
                    query_set_sha256=query_set_sha256, pagination=GraphCodec.pagination(offset, limit)
                )
            )
            return [GraphCodec.named_query_from_proto(q) for q in page.queries], page.pagination.total_count

        async for query in Pager.iterate(fetch, page_size=page_size):
            yield query

    async def get(self, query_set_sha256: str, query_id: str) -> m.NamedQuery | None:
        """Read one query of a set.

        Args:
            query_set_sha256: The set hash.
            query_id: The query id.

        Returns:
            The query, or ``None`` when the set has no such query.

        Raises:
            GraphNotFoundError: The set itself is unknown to the caller's organization.
        """
        try:
            async for query in self.list(query_set_sha256):
                if query.query_id == query_id:
                    return query
        except GraphNotFoundError as e:
            if e.reason != graph_enums_pb2.NAMED_QUERY_NOT_FOUND:
                raise
        return None

    def run(  # ruff: ignore[too-many-arguments]
        self,
        query_set_sha256: str,
        query_id: str,
        *,
        over: Sequence[GraphHandle | m.VersionedGraph] | m.GraphSelection,
        parameters: Mapping[str, TermLike] | None = None,
        max_rows: int | None = None,
        page_size: int | None = None,
        max_bytes: int | None = None,
        timeout: float | None = None,
        include_ontology: bool = False,
        page_token: str | None = None,
        follow: bool = True,
        construct_format: RdfFormat = RdfFormat.TURTLE,
    ) -> QueryStream:
        """Run a registered query with bound parameters; the stream is the one of ``KnowledgeGraph.query``.

        Args:
            query_set_sha256: The set hash.
            query_id: The query id.
            over: Graph handles (or versioned graphs) to read, or a ``GraphSelection``.
            parameters: Values of the query parameters (bound, never interpolated).
            max_rows: Total rows to deliver (``None``: until the result ends); above 100 000 it needs a ``page_size``.
            page_size: Rows asked per request, at most 100 000 (``None``: the server default).
            max_bytes: Byte cap of one request, at most 64 MiB (``None``: the server default, 4 MiB); also the
                largest CONSTRUCT or DESCRIBE document the client keeps.
            timeout: Deadline of one request, in seconds, at most 30 (``None``: the query's ``budget_ms``, else the
                server default).
            include_ontology: Add the pinned ontology to the dataset.
            page_token: Continue an earlier result from its ``trailer.next_page_token``.
            follow: Follow continuation tokens across pages; ``False`` reads one page.
            construct_format: Serialization of the ``document`` of a CONSTRUCT or DESCRIBE query.

        Returns:
            The row stream; use it as an async context manager.
        """
        bound: dict[str, Term] = {k: Terms.coerce(v) for k, v in (parameters or {}).items()}
        if max_bytes is not None:
            # TODO(validate): GRAPH-NAMED-QUERY-MAX-BYTES a named CONSTRUCT keeps a document up to max_bytes
            logger.info("[VALIDATE GRAPH-NAMED-QUERY-MAX-BYTES] query %s keeps up to %d bytes", query_id, max_bytes)

        def open_page(token: str | None, limit: int | None) -> AsyncIterator[graph_dto_pb2.RunNamedQueryResponse]:
            request = graph_dto_pb2.RunNamedQueryRequest(
                query_set_sha256=query_set_sha256,
                query_id=query_id,
                include_ontology=include_ontology,
                parameters=list(starmap(GraphCodec.binding_to_proto, bound.items())),
                timeout_ms=GraphCodec.timeout_ms(timeout),
                max_rows=limit,
                max_bytes=max_bytes,
                encoding=graph_enums_pb2.TERMS,
                construct_format=construct_format.name,
                page_token=token,
            )
            GraphCodec.set_dataset(request, over)
            return self._port.run_named_query(request)

        return QueryStream(
            open_page,
            max_rows=max_rows,
            page_size=page_size,
            follow=follow,
            page_token=page_token,
            max_document_bytes=max_bytes or 4_194_304,
        )
