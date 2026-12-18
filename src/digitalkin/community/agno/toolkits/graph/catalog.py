"""The ontology of a graph as the agent sees it: a pinned one, or the schema an open graph holds itself."""

from __future__ import annotations

import asyncio
import time
from typing import TYPE_CHECKING, ClassVar

import pyoxigraph as ox

from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
from digitalkin.logger import logger
from digitalkin.services.graph.errors import GraphNotFoundError, GraphServiceError, GraphTransportError
from digitalkin.services.graph.rules.compiler import RuleCompiler
from digitalkin.services.graph.rules.examples import ExampleBuilder
from digitalkin.services.graph.rules.instances import GenerationError

if TYPE_CHECKING:
    from digitalkin.community.agno.toolkits.graph.addressing import Addressing
    from digitalkin.community.agno.toolkits.graph.port import GraphPort
    from digitalkin.community.agno.toolkits.graph.settings import Settings
    from digitalkin.services.graph.client import GraphInfo, GraphRef


class OntologyCatalog:
    """Reads and caches ontologies. Only successful reads are cached: a failed read is retried on the next call.

    The examples are a pure function of the ontology, so they are built once per process (every toolkit and run
    shares them), off the event loop, by one caller at a time; an ontology with no valid instance is cached empty.
    """

    built: ClassVar[dict[tuple[str, str], dict[str, str]]] = {}
    building: ClassVar[dict[tuple[str, str], asyncio.Task[dict[str, str]]]] = {}

    def __init__(self, port: GraphPort, settings: Settings, addressing: Addressing) -> None:
        """Start with empty caches.

        Args:
            port: The graph port.
            settings: Toolkit configuration.
            addressing: Gives the session ids attached to log lines.
        """
        self.port = port
        self.settings = settings
        self.addressing = addressing
        self.pinned: dict[str, OntologyIndex] = {}
        self.open: dict[tuple[str, int], OntologyIndex] = {}

    async def index(self, sha: str) -> OntologyIndex | None:
        """Read a pinned ontology (cached by its content hash).

        Args:
            sha: Ontology sha256.

        Returns:
            The index, or ``None`` when it cannot be read.
        """
        if sha not in self.pinned:
            try:
                document = await self.port.ontology(sha)
                triples = [q.triple for q in ox.parse(document, format=ox.RdfFormat.N_TRIPLES)]
            except (GraphServiceError, GraphTransportError, NotImplementedError, SyntaxError, ValueError):
                logger.warning("GraphTools: ontology %s unreadable", sha, extra=self.addressing.ids(), exc_info=True)
                return None
            self.pinned[sha] = OntologyIndex(triples, self.settings.base)
        return self.pinned[sha]

    async def schema_of(self, ref: GraphRef, info: GraphInfo) -> OntologyIndex | None:
        """The ontology of a graph: the pinned one, else the schema triples an open graph holds itself.

        Args:
            ref: The graph.
            info: Its metadata.

        Returns:
            The index, or ``None`` when the graph declares nothing.
        """
        if info.ontology_sha256 is not None:
            return await self.index(info.ontology_sha256)
        key = (info.graph_uid, info.version)
        if key not in self.open:
            owl, rdfs = OntologyIndex.OWL, OntologyIndex.RDFS
            preds = ", ".join(f"<{rdfs}{n}>" for n in ("domain", "range", "subClassOf", "label", "comment"))
            kinds = ", ".join(
                f"<{owl}{n}>"
                for n in ("Class", "ObjectProperty", "DatatypeProperty", "FunctionalProperty", "Restriction")
            )
            cards = ", ".join(f"<{owl}{n}>" for n in ("onProperty", "minCardinality", "maxCardinality", "cardinality"))
            sparql = (
                f"CONSTRUCT {{ ?s ?p ?o }} WHERE {{ ?s ?p ?o . FILTER(?p IN ({preds}, {cards}) "
                f"|| (?p = <{OntologyIndex.RDF}type> && ?o IN ({kinds}))) }}"
            )
            got = await self.port.query(sparql, over=[self.port.handle(ref)], max_rows=5000)
            triples = [q.triple for q in ox.parse(got.data, format=ox.RdfFormat.N_TRIPLES)] if got.data else []
            if len(self.open) > 32:  # ruff: ignore[magic-value-comparison]
                self.open.clear()
            self.open[key] = OntologyIndex(triples, self.settings.base)
        found = self.open[key]
        return found if found.classes or found.props else None

    async def of(self, ref: GraphRef) -> tuple[GraphInfo | None, OntologyIndex | None]:
        """Metadata and ontology of a graph, or the configured ontology when the graph does not exist yet.

        Args:
            ref: The graph.

        Returns:
            The metadata (``None`` when the graph does not exist) and the index (``None`` when nothing is declared).
        """
        try:
            info = (await self.port.get_graph(ref)).graph
        except GraphNotFoundError:
            return None, (await self.index(self.settings.ontology_sha) if self.settings.ontology_sha else None)
        return info, await self.schema_of(ref, info)

    async def examples_of(self, key: str, onto: OntologyIndex) -> dict[str, str]:
        """One valid Turtle instance per class of a strict ontology.

        Args:
            key: The ontology hash (empty for an open graph: no examples).
            onto: The ontology.

        Returns:
            Class IRI to a snippet; empty when the ontology leaves the strict profile or has no valid instance.
        """
        if not key:
            return {}
        k = (key, self.settings.base)
        if k in self.built:
            return self.built[k]
        task = self.building.get(k)
        if task is None:
            task = self.building[k] = asyncio.ensure_future(asyncio.to_thread(self.generate, k, onto))
            task.add_done_callback(lambda _: self.building.pop(k, None))
        return await asyncio.shield(task)

    def generate(self, k: tuple[str, str], onto: OntologyIndex) -> dict[str, str]:
        """Compile the ontology and build its examples (CPU-bound, run in a worker thread).

        Args:
            k: The ontology hash and the ``kg`` base.
            onto: The ontology.

        Returns:
            The examples, cached for the process; empty on failure.
        """
        start = time.perf_counter()
        try:
            rules = RuleCompiler.compile(
                ontology=ox.serialize(onto.triples, format=ox.RdfFormat.N_TRIPLES) or b"",
                fmt=ox.RdfFormat.N_TRIPLES,
            )
            found = ExampleBuilder.build(rules, prefixes={"kg": k[1]})
        except (GraphServiceError, GenerationError, ValueError):
            logger.warning("GraphTools: no examples for ontology %s", k[0], extra=self.addressing.ids(), exc_info=True)
            found = {}
        if len(self.built) >= 32:  # ruff: ignore[magic-value-comparison]
            del self.built[next(iter(self.built))]
        self.built[k] = found
        # TODO(validate): GRAPH-TOOLKIT-EXAMPLES-SHARED examples built once per ontology and process, off the loop
        logger.info(
            "[VALIDATE GRAPH-TOOLKIT-EXAMPLES-SHARED] examples of ontology %s built in %d ms off the event loop: "
            "%d classes, shared by every toolkit",
            k[0],
            (time.perf_counter() - start) * 1000,
            len(found),
            extra=self.addressing.ids(),
        )
        return found
