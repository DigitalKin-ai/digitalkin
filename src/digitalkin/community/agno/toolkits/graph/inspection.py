"""Inspect protocol of the graph toolkit: terms and queries checked against the ontology, nothing executed."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pyoxigraph as ox

from digitalkin.community.agno.toolkits.graph.models import Inspected, QueryCheck, TermReport
from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
from digitalkin.community.agno.toolkits.graph.refusal import Refusal
from digitalkin.community.agno.toolkits.graph.terms import TermMaker
from digitalkin.community.agno.toolkits.graph.text import Clip, InvalidInputError
from digitalkin.logger import logger
from digitalkin.services.graph.client import IRI, Literal, SchemaMode
from digitalkin.services.graph.errors import GraphServiceError

if TYPE_CHECKING:
    from digitalkin.community.agno.toolkits.graph.addressing import Addressing
    from digitalkin.community.agno.toolkits.graph.catalog import OntologyCatalog
    from digitalkin.community.agno.toolkits.graph.port import GraphPort
    from digitalkin.community.agno.toolkits.graph.reading import Reader
    from digitalkin.community.agno.toolkits.graph.settings import Call, Settings
    from digitalkin.services.graph.client import GraphRef


class Inspector:
    """``inspect``: how a term resolves, whether the ontology declares it, how the graph uses it."""

    def __init__(
        self, port: GraphPort, addressing: Addressing, catalog: OntologyCatalog, settings: Settings, reader: Reader
    ) -> None:
        """Wire the inspector.

        Args:
            port: The graph port.
            addressing: Graph naming.
            catalog: Ontology access.
            settings: Toolkit configuration.
            reader: Supplies the query prefixes and the term check.
        """
        self.port = port
        self.addr = addressing
        self.catalog = catalog
        self.settings = settings
        self.reader = reader

    async def inspect(
        self,
        call: Call,
        graph_id: str,
        scope: str,
        uris: list[str] | None,
        sparql: str | None,
        expected_result: str | None,
    ) -> dict[str, Any]:
        """Check terms and a query without running anything.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            uris: Terms to check.
            sparql: Query to check.
            expected_result: ``rows``, ``boolean`` or ``graph``.

        Returns:
            One entry per term and the query verdict.
        """
        ref = self.addr.ref(scope, graph_id)
        details = await self.port.get_graph(ref, stats=True)
        call.version = details.graph.version
        onto = await self.catalog.schema_of(ref, details.graph)
        call.ontology = onto
        maker = TermMaker(self.settings.base, onto)
        out = Inspected(terms=[])
        if call.role is not None:
            out.role = call.role
            out.last_writer = await self.port.last_writer(ref)
        resolved: dict[str, TermReport] = {}
        for text in uris or []:
            item = TermReport(input=Clip.text(text))
            out.terms.append(item)
            try:
                iri = maker.iri(text, "uris")
            except InvalidInputError as error:
                item.conforms, item.problem, item.hints = False, error.reason, error.hints
                continue
            name = iri.removeprefix(self.settings.base)
            item.iri = Clip.text(iri)
            item.sparql = f"kg:{name}" if iri.startswith(self.settings.base) else f"<{Clip.text(iri)}>"
            if self.settings.reject_slash and "/" in name and "://" not in text:
                item.conforms, item.problem = False, "IRI_CONVENTION"
                item.hints = [f"names carry no '/': try {name.replace('/', '_')}"]
            else:
                item.conforms = True
            if onto is not None:
                item.declared = onto.declared(iri)
                if not item.declared:
                    item.closest = onto.closest(name)
            resolved[iri] = item
        if resolved:
            strict = details.graph.schema_mode == SchemaMode.STRICT
            well_known = (OntologyIndex.RDF, OntologyIndex.RDFS, OntologyIndex.OWL, OntologyIndex.XSD)
            await self.uses(
                ref,
                resolved,
                [
                    i
                    for i in resolved
                    if not strict or (onto is not None and i in onto.props) or i.startswith(well_known)
                ],
            )
        if sparql is not None:
            out.query = await self.probe(call, ref, onto, sparql, expected_result)
        return out.dump()

    async def uses(self, ref: GraphRef, resolved: dict[str, TermReport], predicates: list[str]) -> None:
        """Fill ``used_as`` of the terms with the roles the graph gives them (at most 3 rows per term).

        Only ``predicates`` are probed in predicate position: on a strict graph the service refuses a whole query
        that binds an undeclared property (a class, an instance) to a predicate variable.

        Args:
            ref: The graph.
            resolved: Term report by IRI, edited in place.
            predicates: The IRIs of ``resolved`` that may stand as a predicate.
        """
        # ``resolved`` holds IRIs that ``TermMaker.iri`` checked; ``NamedNode`` writes each one escaped.
        values = " ".join(str(ox.NamedNode(i)) for i in resolved)
        sparql = (
            f"SELECT DISTINCT ?t ?role WHERE {{ {{ VALUES ?t {{ {values} }} "
            '{ ?t ?p ?o BIND("subject" AS ?role) } UNION { ?s ?p ?t BIND("object" AS ?role) } }'
        )
        if predicates:
            values = " ".join(str(ox.NamedNode(i)) for i in predicates)
            sparql += f' UNION {{ VALUES ?q {{ {values} }} ?s ?q ?o BIND(?q AS ?t) BIND("predicate" AS ?role) }}'
        # TODO(validate): GRAPH-TOOLKIT-INSPECT-ROLES inspect probes only declared properties in predicate position
        logger.info(
            "[VALIDATE GRAPH-TOOLKIT-INSPECT-ROLES] %d terms, %d probed as predicates",
            len(resolved),
            len(predicates),
            extra=self.addr.ids(),
        )
        found = await self.port.query(sparql + " }", over=[self.port.handle(ref)], max_rows=3 * len(resolved))
        for row in found.rows:
            term, role = row["t"], row["role"]
            if isinstance(term, IRI) and isinstance(role, Literal):
                resolved[term.value].used_as = [*(resolved[term.value].used_as or []), role.lexical]
        for item in resolved.values():
            item.used_as = item.used_as or []

    async def probe(
        self,
        call: Call,
        ref: GraphRef,
        onto: OntologyIndex | None,
        sparql: str,
        expected: str | None,
    ) -> QueryCheck:
        """Check a query: terms against the ontology, then the service's ``check_only`` pass.

        Args:
            call: The call record.
            ref: The graph.
            onto: Its ontology.
            sparql: The query.
            expected: Expected result kind.

        Returns:
            The query verdict, or a refusal when the query is rejected.
        """
        sparql = self.reader.prefixed(sparql)
        try:
            self.reader.check_terms(sparql, onto)
            got = await self.port.query(sparql, over=[self.port.handle(ref)], check_only=True)
        except GraphServiceError as error:
            return QueryCheck(valid=False, refusal=Refusal.build(error, onto, call.submission))
        out = QueryCheck(valid=True, form=got.form, variables=list(got.variables))
        forms = {"rows": {"SELECT"}, "boolean": {"ASK"}, "graph": {"CONSTRUCT", "DESCRIBE"}}
        if expected is not None and got.form not in forms[expected]:
            out.valid, out.problem, out.hints = False, "FORM_MISMATCH", [f"the query is a {got.form}, not {expected}"]
        return out
