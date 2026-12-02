"""The only place of the toolkit that talks to the graph service: it calls the typed ``KnowledgeGraph`` client.

Every call site of the toolkit goes through this adapter. It never builds a protobuf message: addresses are
``GraphRef``, terms are ``IRI`` / ``Literal``, writes are ``Patch``, reads are ``QueryStream``. Every read is bounded:
a query answers at most one page of ``max_rows`` rows, a document at most ``max_bytes`` bytes, an export is read in
chunks by its caller.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.community.agno.toolkits.graph.models import LastWriter
from digitalkin.logger import logger
from digitalkin.services.graph.client import ImportMode, RdfFormat, SchemaMode
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.embedded.builtins import EmbeddedBuiltins
from digitalkin.services.graph.errors import GraphServiceError

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping, Sequence

    from digitalkin.community.agno.toolkits.graph.settings import Settings
    from digitalkin.services.graph.client import (
        DropResult,
        ExportStream,
        FileRef,
        GateDefinition,
        GraphDetails,
        GraphHandle,
        GraphPage,
        GraphRef,
        GraphSelection,
        KnowledgeGraph,
        NamedQuery,
        Patch,
        QueryStream,
        QueryTrailer,
        Scope,
        Term,
        ValidationResult,
        WriteResult,
    )


@dataclass
class Answer:
    """One page of a query.

    Attributes:
        form: ``SELECT``, ``ASK``, ``CONSTRUCT`` or ``DESCRIBE`` (empty before the header).
        variables: Column names.
        rows: Solutions of the page; an unbound variable is absent.
        boolean: The ``ASK`` answer.
        data: The serialized graph of a ``CONSTRUCT`` / ``DESCRIBE`` (at most ``max_bytes``).
        trailer: The closing frame (row count, truncation, next page token).
    """

    form: str = ""
    variables: tuple[str, ...] = ()
    rows: list[dict[str, Term]] = field(default_factory=list)
    boolean: bool | None = None
    data: bytes = b""
    trailer: QueryTrailer | None = None


class GraphPort:
    """Requests of the toolkit to the graph service."""

    def __init__(self, graph: KnowledgeGraph, settings: Settings) -> None:
        """Wrap a client.

        Args:
            graph: The graph client (``context.graph``).
            settings: Toolkit configuration (the creation mode of new graphs, the read caps).
        """
        self.graph = graph
        self.settings = settings

    def handle(self, ref: GraphRef) -> GraphHandle:
        """Address a graph.

        Args:
            ref: The graph.

        Returns:
            The handle.
        """
        return self.graph.handle(ref)

    def creation(self, *, open_graph: bool = False) -> dict[str, Any]:
        """Binding of a graph created by a write.

        Args:
            open_graph: Create an open graph whatever the configured mode (schema declarations).

        Returns:
            ``GraphHandle.patch`` / ``load`` keyword arguments.
        """
        # TODO(validate): GRAPH-TOOLKIT-SCHEMA-MODE a write that may create the graph names its schema_mode
        logger.info(
            "[VALIDATE GRAPH-TOOLKIT-SCHEMA-MODE] creating write binds schema_mode %s",
            "open" if open_graph or self.settings.schema_mode != "strict" else "strict",
        )
        if open_graph or self.settings.schema_mode != "strict":
            return {"create": SchemaMode.OPEN}
        return {
            "create": SchemaMode.STRICT,
            "ontology_sha256": self.settings.ontology_sha,
            "gate_set_sha256": self.settings.gate_sha or None,
        }

    async def ontology(self, sha: str) -> bytes:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """N-Triples of a pinned ontology (a schema, read whole but refused over ``max_bytes``).

        Args:
            sha: Ontology sha256.

        Returns:
            The document.

        Raises:
            GraphServiceError: ``QUERY_RESULT_TOO_LARGE`` when the document is over ``max_bytes``.
        """
        content = (await self.graph.ontologies.get(sha, content=True, format=RdfFormat.N_TRIPLES)).content
        if len(content) > self.settings.max_bytes:
            msg = f"ontology {sha} is {len(content)} bytes, over {self.settings.max_bytes}"
            raise GraphServiceError.of(graph_enums_pb2.QUERY_RESULT_TOO_LARGE, msg)
        return content

    async def get_graph(self, ref: GraphRef, *, rules: bool = False, stats: bool = False) -> GraphDetails:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Metadata of a graph.

        Args:
            ref: The graph.
            rules: Include the last gate report and the limits.
            stats: Include the top classes and predicates.

        Returns:
            The details.

        Raises:
            GraphServiceError: ``GRAPH_NOT_FOUND`` (a ``GraphNotFoundError``) when the graph is absent.
        """
        details = await self.handle(ref).get(stats=stats, report=rules, limits=rules)
        if details is None:
            msg = f"graph {ref.graph_id} not found"
            raise GraphServiceError.of(graph_enums_pb2.GRAPH_NOT_FOUND, msg)
        return details

    async def last_writer(self, ref: GraphRef) -> LastWriter | None:
        """Who committed the head version of a graph.

        Args:
            ref: The graph.

        Returns:
            The author of the newest version, or ``None`` for a graph without history.
        """
        async for version in self.handle(ref).versions.list(page_size=1):
            return LastWriter(
                user_id=version.author_user_id,
                org_role=version.author_role.name if version.author_role is not None else None,
                mission_id=version.mission_id,
                at=version.committed_at.isoformat() if version.committed_at is not None else None,
            )
        return None

    async def list_graphs(
        self, scope: Scope, prefix: str | None = None, setup_version_id: str | None = None, *, stats: bool = False
    ) -> GraphPage:
        """First page of the graphs of one scope (50 graphs).

        Args:
            scope: The service scope.
            prefix: Graph id prefix.
            setup_version_id: The setup version of the ``SETUP_VERSIONS`` scope.
            stats: Include the top classes and predicates.

        Returns:
            The page, with the total count of graphs.
        """
        return await self.graph.graph_page(
            scopes=[scope], prefix=prefix or "", version_id=setup_version_id or None, stats=stats, limit=50
        )

    async def gates(self, ref: GraphRef | None) -> AsyncIterator[GateDefinition]:
        """Enforced gates of a graph, or the configured rules when the graph does not exist.

        A graph not created yet has no gates on the service: the built-ins of the configured ontology are compiled
        here as the service does (what its first strict write enforces), then the configured gate set is listed.

        Args:
            ref: The graph, or ``None`` for the configured rules.

        Yields:
            The gates, read 50 at a time.
        """
        seen: set[str] = set()
        if ref is None and self.settings.ontology_sha:
            content = await self.ontology(self.settings.ontology_sha)
            triples = [q.triple for q in ox.parse(content, format=ox.RdfFormat.N_TRIPLES)]
            for built in EmbeddedBuiltins(triples).gates:
                seen.add(built.gate_id)
                yield GraphCodec.gate_from_proto(built)
        async for gate in self.graph.gates.list(
            builtins=True,
            graph=self.handle(ref) if ref is not None else None,
            gate_set_sha256=None if ref is not None else (self.settings.gate_sha or None),
            page_size=50,
        ):
            if gate.gate_id not in seen:
                yield gate

    async def query_set(self) -> AsyncIterator[NamedQuery]:
        """Named queries of the configured set, read 50 at a time (none when no set is configured).

        Yields:
            The queries.
        """
        if self.settings.query_sha:
            async for query in self.graph.queries.list(self.settings.query_sha, page_size=50):
                yield query

    @staticmethod
    async def answer(stream: QueryStream) -> Answer:
        """Read one page of a query stream: its rows, the boolean or the document, and the trailer.

        Args:
            stream: A ``QueryStream`` opened with ``follow=False``.

        Returns:
            The page.
        """
        async with stream:
            rows = [row async for row in stream]
        header = stream.header
        return Answer(
            form=header.form.name if header is not None and header.form is not None else "",
            variables=header.variables if header is not None else (),
            rows=rows,
            boolean=stream.boolean,
            data=stream.document,
            trailer=stream.trailer,
        )

    async def query(
        self,
        sparql: str,
        *,
        over: Sequence[GraphHandle] | GraphSelection,
        check_only: bool = False,
        max_rows: int | None = None,
        page_token: str | None = None,
    ) -> Answer:
        """Run read-only SPARQL over some graphs: one page of at most ``max_rows`` rows.

        Args:
            sparql: The query.
            over: The graphs to read, or a selection of the graph map.
            check_only: Parse and check without running.
            max_rows: Row cap of the page (the service default when ``None``).
            page_token: Page cursor.

        Returns:
            The page.
        """
        return await self.answer(
            self.graph.query(
                sparql,
                over=over,
                check_only=check_only,
                max_rows=max_rows,
                page_size=max_rows,
                max_bytes=self.settings.max_bytes,
                page_token=page_token,
                follow=False,
                construct_format=RdfFormat.N_TRIPLES,
            )
        )

    async def named_query(
        self,
        query: str,
        over: GraphSelection,
        parameters: Mapping[str, Term],
        max_rows: int,
        page_token: str | None,
    ) -> Answer:
        """Run a registered query: one page of at most ``max_rows`` rows.

        Args:
            query: Query id.
            over: The graphs to select from.
            parameters: Parameter name to bound term.
            max_rows: Row cap.
            page_token: Page cursor.

        Returns:
            The page.
        """
        return await self.answer(
            self.graph.queries.run(
                self.settings.query_sha,
                query,
                over=over,
                parameters=parameters,
                max_rows=max_rows,
                page_size=max_rows,
                max_bytes=self.settings.max_bytes,
                page_token=page_token,
                follow=False,
                construct_format=RdfFormat.N_TRIPLES,
            )
        )

    async def apply_patch(
        self,
        ref: GraphRef,
        patch: Patch,
        expected_version: int | None = None,
        *,
        dry_run: bool = False,
        open_graph: bool = False,
    ) -> WriteResult:
        """Apply a patch, creating the graph when it is absent.

        Args:
            ref: The graph.
            patch: The patch.
            expected_version: Compare-and-set token (0: the graph must not exist).
            dry_run: Check without writing.
            open_graph: Create an open graph whatever the configured mode.

        Returns:
            The write result.
        """
        return await self.handle(ref).patch(
            patch, expected_version=expected_version, dry_run=dry_run, **self.creation(open_graph=open_graph)
        )

    async def validate(self, ref: GraphRef, patch: Patch | None) -> ValidationResult:
        """Dry-run a patch, or audit the stored graph when there is none.

        Args:
            ref: The graph.
            patch: The patch (``None``: audit the whole graph on the service).

        Returns:
            The verdict.
        """
        return await self.handle(ref).validate(patch)

    async def import_document(
        self,
        ref: GraphRef,
        source: bytes | FileRef,
        *,
        format: RdfFormat,  # ruff: ignore[builtin-argument-shadowing]
        replace: bool,
        expected_version: int | None,
        dry_run: bool,
    ) -> WriteResult:
        """Load an RDF document, creating the graph when it is absent.

        Args:
            ref: The graph.
            source: The document bytes (at most ``inline_bytes``), or the Filesystem file holding it.
            format: The document format.
            replace: Overwrite the graph instead of merging.
            expected_version: Compare-and-set token.
            dry_run: Check without writing.

        Returns:
            The write result.
        """
        return await self.handle(ref).load(
            source,
            format=format,
            mode=ImportMode.REPLACE if replace else ImportMode.MERGE,
            expected_version=expected_version,
            dry_run=dry_run,
            **self.creation(),
        )

    async def drop(self, ref: GraphRef, expected_version: int) -> DropResult:
        """Make a graph unreachable now; the service purges it later.

        The handle gives the call one idempotency key, and a transport retry resends the same request: a drop whose
        answer is lost is replayed, never applied twice.

        Args:
            ref: The graph.
            expected_version: Compare-and-set token.

        Returns:
            The drop receipt.
        """
        return await self.handle(ref).drop(expected_version=expected_version)

    def export(self, ref: GraphRef, *, to_file: bool, version: int | None, file_name: str | None) -> ExportStream:
        """Dump a graph as a stream or to a Filesystem file.

        Args:
            ref: The graph.
            to_file: Write a Filesystem file (Turtle) instead of streaming N-Triples.
            version: Past version (the head when ``None``).
            file_name: Name of the file.

        Returns:
            The export stream; read it chunk by chunk.
        """
        return self.handle(ref).export(
            format=RdfFormat.TURTLE if to_file else RdfFormat.N_TRIPLES,
            version=version,
            to_filesystem=to_file,
            file_name=file_name,
        )
