"""Read protocols of the graph toolkit: describe and search."""

from __future__ import annotations

import difflib
import re
from typing import TYPE_CHECKING, Any, get_args

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.community.agno.toolkits.graph.models import (
    Description,
    GateFamily,
    GraphBrief,
    GraphMap,
    GraphSection,
    Limits,
    NamedQueryBrief,
    QueryAnswer,
    QueryParameter,
    Scope,
    TopTerm,
    Truncation,
    ViewAnswer,
)
from digitalkin.community.agno.toolkits.graph.ontology import Budget, OntologyIndex
from digitalkin.community.agno.toolkits.graph.refusal import Hints, Refusal
from digitalkin.community.agno.toolkits.graph.terms import TermMaker, TermReader
from digitalkin.community.agno.toolkits.graph.text import Clip, InvalidInputError, InvalidReason
from digitalkin.logger import logger
from digitalkin.services.graph.client import IRI, GraphSelection, Literal
from digitalkin.services.graph.errors import GraphNotFoundError, GraphServiceError
from digitalkin.services.graph.rules.views import ViewRunner

if TYPE_CHECKING:
    from digitalkin.community.agno.toolkits.graph.addressing import Addressing
    from digitalkin.community.agno.toolkits.graph.catalog import OntologyCatalog
    from digitalkin.community.agno.toolkits.graph.port import Answer, GraphPort
    from digitalkin.community.agno.toolkits.graph.settings import Call, Settings
    from digitalkin.services.graph.client import GraphDetails, GraphInfo, GraphRef


class Reader:
    """``describe`` and ``search``: the graph map, the ontology slice, named queries and checked SPARQL."""

    def __init__(self, port: GraphPort, addressing: Addressing, catalog: OntologyCatalog, settings: Settings) -> None:
        """Wire the reader.

        Args:
            port: The graph port.
            addressing: Graph naming.
            catalog: Ontology access.
            settings: Toolkit configuration.
        """
        self.port = port
        self.addr = addressing
        self.catalog = catalog
        self.settings = settings

    async def describe(
        self, call: Call, task: str, graph_id: str | None, scope: str, prefix: str | None, budget_tokens: int | None
    ) -> dict[str, Any]:
        """Graph map, or the budgeted ontology slice of one graph.

        Args:
            call: The call record.
            task: What the agent wants to do.
            graph_id: Graph to describe, or ``None`` for the map.
            scope: Tool scope.
            prefix: Map filter.
            budget_tokens: Answer size cap.

        Returns:
            The description.

        Raises:
            GraphNotFoundError: The graph does not exist and no ontology is configured to describe it from.
            InvalidInputError: ``OUT_OF_RANGE`` for ``budget_tokens`` below 1.
        """
        if budget_tokens is not None and budget_tokens < 1:
            # TODO(validate): GRAPH-TOOLKIT-DESCRIBE-BUDGET-MIN describe refuses budget_tokens below 1
            logger.info(
                "[VALIDATE GRAPH-TOOLKIT-DESCRIBE-BUDGET-MIN] budget_tokens %d refused",
                budget_tokens,
                extra=self.addr.ids(),
            )
            raise InvalidInputError(
                InvalidReason.OUT_OF_RANGE,
                "budget_tokens",
                "budget_tokens is at least 1",
                [f"omit budget_tokens for the default of {self.settings.budget} tokens"],
            )
        if graph_id is None:
            return (await self.overview(scope, prefix)).dump()
        ref = self.addr.ref(scope, graph_id)
        details: GraphDetails | None = None
        try:
            details = await self.port.get_graph(ref, rules=True, stats=True)
        except GraphNotFoundError:
            if not self.settings.ontology_sha:
                raise
        info = details.graph if details is not None else None
        call.version = info.version if info is not None else 0
        onto = await (
            self.catalog.schema_of(ref, info) if info is not None else self.catalog.index(self.settings.ontology_sha)
        )
        call.ontology = onto
        section = GraphSection(
            graph_id=graph_id,
            scope=self.addr.effective(scope),
            exists=info is not None,
            version=call.version,
            triples=info.triple_count if info is not None else 0,
            mode=info.schema_mode.name.lower()
            if info is not None and info.schema_mode is not None
            else self.settings.schema_mode,
            base=self.settings.base,
            prefixes="kg, rdf, rdfs, owl, xsd",
            iri_policy="reject_slash" if self.settings.reject_slash else "allow",
        )
        if call.role is not None:
            section.role = call.role
            section.last_writer = await self.port.last_writer(ref) if info is not None else None
        if details is not None:
            if details.limits is not None:
                section.limits = Limits(
                    max_operations_per_patch=details.limits.max_operations_per_patch,
                    max_query_rows=details.limits.max_query_rows,
                    max_dataset_graphs=details.limits.max_dataset_graphs,
                )
            section.last_gates = Refusal.counts(details.last_gate_report)
        description = Description(graph=section, gates=await self.gates(ref, exists=info is not None))
        if onto is not None:
            classes, props = onto.select(task)
            description.classes = [onto.describe_class(c) for c in classes]
            description.properties = [onto.describe_property(p) for p in props]
            description.templates = [onto.template(c) for c in classes]
            key = (
                info.ontology_sha256
                if info is not None and info.ontology_sha256 is not None
                else ("" if info is not None else self.settings.ontology_sha)
            )
            found = await self.catalog.examples_of(key, onto)
            description.examples = {onto.local(c): t for c, t in found.items() if c in classes}
        else:
            description.note = "no ontology: the graph declares no classes or properties; use schema or inspect"
        sections = description.dump()
        budget = self.settings.budget if budget_tokens is None else budget_tokens
        truncated = Truncation(
            cut={}, marker="…(items cut to fit budget_tokens; narrow `task` or raise `budget_tokens`)"
        ).dump()
        if cut := Budget.fit(sections, budget, ("examples", "templates", "gates", "properties", "classes"), truncated):
            # TODO(validate): GRAPH-TOOLKIT-DESCRIBE-BUDGET a cut describe answer, truncated entry included, fits
            logger.info(
                "[VALIDATE GRAPH-TOOLKIT-DESCRIBE-BUDGET] describe cut %s: %d tokens for a budget of %d",
                cut,
                Budget.tokens(sections),
                budget,
                extra=self.addr.ids(),
            )
        return sections

    async def gates(self, ref: GraphRef, *, exists: bool = True) -> list[GateFamily]:
        """Enforced gates of a graph (or of the configured gate set before it exists), grouped by id prefix.

        Args:
            ref: The graph.
            exists: Whether the graph exists; when not, the configured gate set is listed.

        Returns:
            One entry per gate family: id, count, severity, rule, description.
        """
        grouped: dict[str, GateFamily] = {}
        async for gate in self.port.gates(ref if exists else None):
            name = gate.gate_id.split(":")[0]
            item = grouped.setdefault(
                name,
                GateFamily(
                    gate=name,
                    count=0,
                    severity=gate.severity.name if gate.severity is not None else "",
                    pass_when=gate.pass_when.name if gate.pass_when is not None else "",
                    description=Clip.text(gate.description, 160),
                ),
            )
            item.count += 1
        return [grouped[k] for k in sorted(grouped)]

    async def map(self, scope: str, prefix: str | None) -> tuple[list[GraphBrief], int]:
        """The graph map: metadata and top terms, never triples.

        Args:
            scope: Tool scope.
            prefix: Graph id filter.

        Returns:
            One entry per readable graph (the first 50), and how many more there are.
        """
        wanted = (self.addr.prefix if scope == "mission" else "") + (prefix or "")
        page = await self.port.list_graphs(self.addr.scope(scope), wanted, self.addr.setup_version(scope), stats=True)
        return [self.brief(g) for g in page.graphs], max(page.total - len(page.graphs), 0)

    async def overview(self, scope: str, prefix: str | None) -> GraphMap:
        """The map of the graphs and the named queries on offer.

        Args:
            scope: Tool scope.
            prefix: Graph id filter.

        Returns:
            The map, naming how many graphs it leaves out when there are more than a page.
        """
        graphs, more = await self.map(scope, prefix)
        return GraphMap(graphs=graphs, named_queries=await self.queries(), not_shown=more or None)

    def brief(self, info: GraphInfo) -> GraphBrief:
        """Map entry of one graph.

        Args:
            info: Graph metadata.

        Returns:
            Id, uid, scope, version, size, mode, top classes and predicates.
        """
        short = OntologyIndex([], self.settings.base)
        return GraphBrief(
            graph_id=self.addr.shown(info.ref.graph_id),
            graph_uid=info.graph_uid,
            scope=info.ref.scope.name,
            version=info.version,
            triples=info.triple_count,
            mode=info.schema_mode.name.lower() if info.schema_mode is not None else "",
            top_classes=[
                TopTerm(term=Clip.text(short.local(t.iri)), count=t.count)
                for t in (info.stats.top_classes if info.stats is not None else ())
            ],
            top_predicates=[
                TopTerm(term=Clip.text(short.local(t.iri)), count=t.count)
                for t in (info.stats.top_predicates if info.stats is not None else ())
            ],
        )

    async def queries(self) -> list[NamedQueryBrief]:
        """Named queries on offer.

        Returns:
            One entry per query: id, description, parameters, whether it renders a view.
        """
        return [
            NamedQueryBrief(
                query=q.query_id,
                description=Clip.text(q.description),
                parameters=[
                    QueryParameter(name=p.name, required=p.required, description=Clip.text(p.description))
                    for p in q.parameters
                ],
                view=q.query_id in self.settings.views,
            )
            async for q in self.port.query_set()
        ]

    async def find(self, scope: str, graph_id: str) -> GraphInfo:
        """Locate a graph of the map by name.

        Args:
            scope: Tool scope.
            graph_id: Name chosen by the agent.

        Returns:
            The graph metadata.

        Raises:
            GraphServiceError: ``GRAPH_NOT_FOUND`` with the closest names.
        """
        ref = self.addr.ref(scope, graph_id)
        page = await self.port.list_graphs(ref.scope, ref.graph_id, ref.setup_version_id)
        found = next((g for g in page.graphs if g.ref.graph_id == ref.graph_id), None)
        if found is None:
            names = [m.graph_id for m in (await self.map(scope, None))[0]]
            refused = GraphServiceError.of(
                graph_enums_pb2.GRAPH_NOT_FOUND,
                "graph not found in the map",
                did_you_mean={graph_id: difflib.get_close_matches(graph_id, names, n=3, cutoff=0.5)},
                hints=["call describe without graph_id to see the map"],
            )
            raise refused
        return found

    async def search(
        self,
        call: Call,
        graph_ids: list[str] | None,
        scope: str,
        query: str | None,
        parameters: dict[str, str] | None,
        sparql: str | None,
        limit: int,
        page_token: str | None,
    ) -> dict[str, Any]:
        """Named query first; free SPARQL last, after a ``check_only`` pass.

        Args:
            call: The call record.
            graph_ids: Graphs to read; ``<scope>:<graph_id>`` names a graph of another scope.
            scope: Tool scope of the names without a scope.
            query: Named query id.
            parameters: Named query parameters.
            sparql: Free SPARQL.
            limit: Rows per page.
            page_token: Page cursor.

        Returns:
            Rows, a rendered view, or the map and the named queries.

        Raises:
            InvalidInputError: A query without graphs, or both ``query`` and ``sparql``.
        """
        if not graph_ids:
            if query or sparql:
                raise InvalidInputError(
                    InvalidReason.GRAPHS_REQUIRED,
                    "graph_ids",
                    "name the graphs to read",
                    ["call describe without graph_id for the map, then pass graph_ids"],
                )
            return (await self.overview(scope, None)).dump()
        if query and sparql:
            raise InvalidInputError(InvalidReason.QUERY_AMBIGUOUS, "query", "give a named query or sparql, not both")
        named = []
        for name in graph_ids:
            head, colon, rest = name.partition(":")
            named.append((head, rest) if colon and head in get_args(Scope) else (scope, name))
        infos = [await self.find(s, g) for s, g in named]
        call.graph = ", ".join(graph_ids)
        call.version = infos[0].version if len(infos) == 1 else None
        if query is None and sparql is None:
            return GraphMap(graphs=[self.brief(i) for i in infos], named_queries=await self.queries()).dump()
        readable = GraphSelection(
            scopes=tuple(dict.fromkeys(i.ref.scope for i in infos)), graph_uids=tuple(i.graph_uid for i in infos)
        )
        if query is not None:
            return await self.named(readable, query, parameters or {}, limit, page_token)
        sparql = self.prefixed(sparql or "")
        shas = {i.ontology_sha256 for i in infos if i.ontology_sha256 is not None}
        onto = await self.catalog.index(next(iter(shas))) if len(shas) == 1 and len(infos) == 1 else None
        call.ontology = onto
        self.check_terms(sparql, onto)
        await self.port.query(sparql, over=readable, check_only=True)
        return self.rows(
            await self.port.query(sparql, over=readable, max_rows=self.page_rows(limit), page_token=page_token)
        )

    async def named(
        self,
        readable: GraphSelection,
        query: str,
        parameters: dict[str, str],
        limit: int,
        page_token: str | None,
    ) -> dict[str, Any]:
        """Run a registered query, rendering its view when it has one.

        Args:
            readable: The dataset filter.
            query: Query id.
            parameters: Parameter values by name.
            limit: Rows per page.
            page_token: Page cursor.

        Returns:
            Rows or the rendered view.

        Raises:
            GraphServiceError: ``NAMED_QUERY_NOT_FOUND`` with the closest ids.
        """
        known = [q.query for q in await self.queries()]
        if query not in known:
            refused = GraphServiceError.of(
                graph_enums_pb2.NAMED_QUERY_NOT_FOUND,
                "no such named query",
                did_you_mean={query: difflib.get_close_matches(query, known, n=3, cutoff=0.4)},
                hints=["call search with graph_ids only to list the named queries"],
            )
            raise refused
        maker = TermMaker(self.settings.base)
        bindings = {
            name: (
                IRI(maker.iri(value, name))
                if "://" in value or (":" not in value and value.isidentifier())
                else Literal(value)
            )
            for name, value in parameters.items()
        }
        if query in self.settings.views:
            rendered = await ViewRunner.run_over(
                self.port.graph,
                self.settings.query_sha,
                self.settings.views[query],
                readable,
                bindings,
                limit=self.page_rows(limit),
            )
            return ViewAnswer(
                view=query,
                text=Clip.text(rendered.text, self.settings.view_chars),
                rows=rendered.row_count,
                truncated=rendered.truncated,
                sha256=rendered.text_sha256,
            ).dump()
        return self.rows(await self.port.named_query(query, readable, bindings, self.page_rows(limit), page_token))

    def prefixed(self, sparql: str) -> str:
        """Inject the PREFIX lines of kg, rdf, rdfs, owl and xsd the query does not declare.

        Args:
            sparql: Query text.

        Returns:
            The query with its missing prefixes.
        """
        table = {
            "kg": self.settings.base,
            "rdf": OntologyIndex.RDF,
            "rdfs": OntologyIndex.RDFS,
            "owl": OntologyIndex.OWL,
            "xsd": OntologyIndex.XSD,
        }
        head = "".join(
            f"PREFIX {p}: <{ns}>\n"
            for p, ns in table.items()
            if re.search(rf"PREFIX\s+{p}:", sparql, re.IGNORECASE) is None
        )
        return head + sparql

    def check_terms(self, sparql: str, onto: OntologyIndex | None) -> None:
        """Refuse a query naming a ``kg:`` term the ontology does not declare, with the closest names.

        Args:
            sparql: Query text.
            onto: The graph ontology.

        Raises:
            GraphServiceError: ``QUERY_REJECTED`` with ``did_you_mean``.
        """
        if onto is None:
            return
        unknown = [t for t in Hints.regex_terms(sparql) if not onto.declared(self.settings.base + t)]
        if unknown:
            refused = GraphServiceError.of(
                graph_enums_pb2.QUERY_REJECTED,
                "the query names terms the ontology does not declare",
                did_you_mean={f"kg:{t}": [f"kg:{c}" for c in onto.closest(t)] for t in unknown},
                hints=["use the sparql form of the terms shown by describe"],
            )
            raise refused

    def page_rows(self, limit: int) -> int:
        """Rows of one page: the agent's ``limit``, never above the configured cap.

        Args:
            limit: Rows asked.

        Returns:
            The cap when ``limit`` is not positive, else the smaller of the two.
        """
        return self.settings.max_rows if limit <= 0 else min(limit, self.settings.max_rows)

    def rows(self, got: Answer) -> dict[str, Any]:
        """Agent view of a drained query: rows with clipped cells, a boolean, or constructed triples.

        Args:
            got: The drained stream.

        Returns:
            The result and its paging state.
        """
        out = QueryAnswer(form=got.form)
        if got.form == "ASK":
            out.boolean = got.boolean
        elif got.data:
            out.triples = [
                {
                    "s": self.text(q.triple.subject),
                    "p": self.text(q.triple.predicate),
                    "o": self.text(q.triple.object),
                }
                for q in ox.parse(got.data, format=ox.RdfFormat.N_TRIPLES)
            ]
        else:
            out.variables = list(got.variables)
            out.rows = [TermReader.row(got.variables, r, self.settings.base) for r in got.rows]
        if got.trailer is not None:
            out.row_count = got.trailer.row_count
            out.truncated = got.trailer.truncated
            if got.trailer.truncated:
                # TODO(validate): GRAPH-TOOLKIT-BOUNDED search / construct answers stop at the row and byte caps
                logger.info("[VALIDATE GRAPH-TOOLKIT-BOUNDED] query answer truncated at %d rows", got.trailer.row_count)
            out.next_page_token = got.trailer.next_page_token or None
        return out.dump()

    def text(self, term: Any) -> str:
        """Short clipped text of a pyoxigraph term.

        Args:
            term: A named node, blank node or literal.

        Returns:
            The text.
        """
        if isinstance(term, ox.NamedNode):
            return term.value.removeprefix(self.settings.base)
        if isinstance(term, ox.Literal):
            return Clip.text(term.value) + (f"@{term.language}" if term.language else "")
        return f"_:{term.value}"
