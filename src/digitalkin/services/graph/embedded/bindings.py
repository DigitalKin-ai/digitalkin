"""What a graph binds: pinned ontologies, registered gate sets and named query sets."""

import itertools
from collections.abc import Iterable
from typing import cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.bench import GateBench
from digitalkin.services.graph.embedded.binder import SparqlBinder
from digitalkin.services.graph.embedded.builtins import EmbeddedBuiltins
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.journal import JournalMixin
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql, GraphTerms
from digitalkin.services.graph.errors import DefinitionInvalidError, GraphServiceError, GraphUnsupportedError
from digitalkin.services.graph.rules.closure import OntologyClosure
from digitalkin.services.graph.rules.function_matrix import FunctionMatrix


class BindingsMixin(JournalMixin):  # RPCs are added by the mixins
    """Ontologies (their built-in gates compiled at pinning), custom gate sets and named queries."""

    def _check_bindings(
        self, organization_id: str, mode: graph_enums_pb2.SchemaMode, ontology_sha: str | None, gate_set_sha: str | None
    ) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check the schema mode, ontology and gate set a new graph binds.

        Args:
            organization_id: The organization the graph is created in.
            mode: The effective schema mode.
            ontology_sha: The ontology to bind.
            gate_set_sha: The gate set to bind.

        Raises:
            GraphServiceError: ``SCHEMA_MODE_MISMATCH``, ``ONTOLOGY_NOT_PINNED`` or ``GATE_DEFINITION_INVALID``.
        """
        if mode == graph_enums_pb2.STRICT and not ontology_sha:
            raise GraphServiceError.of(graph_enums_pb2.SCHEMA_MODE_MISMATCH, "a STRICT graph needs a pinned ontology")
        if mode == graph_enums_pb2.OPEN and ontology_sha:
            raise GraphServiceError.of(
                graph_enums_pb2.SCHEMA_MODE_MISMATCH, "an ontology cannot be bound to an OPEN graph"
            )
        if ontology_sha and (organization_id, ontology_sha) not in self.db.ontologies:
            raise GraphServiceError.of(
                graph_enums_pb2.ONTOLOGY_NOT_PINNED, "the ontology is not pinned in the organization"
            )
        if gate_set_sha and (organization_id, gate_set_sha) not in self.db.gate_sets:
            raise GraphServiceError.of(
                graph_enums_pb2.GATE_DEFINITION_INVALID, "the gate set is not registered in the organization"
            )

    def _gates_for(
        self,
        rec_organization: str,
        gate_set_sha: str | None,
        call_gates: Iterable[graph_messages_pb2.GateDefinition],
        stage: int,
        only: Iterable[str] = (),
        ontology_sha: str | None = None,
    ) -> list[graph_messages_pb2.GateDefinition]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Strict built-ins of the ontology, the bound gates that run at the stage, then call gates (checked).

        A call gate runs on its call: the caller asked for it on this write.

        Args:
            rec_organization: The organization of the graph.
            gate_set_sha: The gate set bound to the graph.
            call_gates: The gates of the call.
            stage: The ``GateStage`` of the call.
            only: Keep these gate ids only (empty = all).
            ontology_sha: The ontology bound to a strict graph, whose built-ins run first.

        Returns:
            The gates to evaluate (registered ones are described already).

        Raises:
            GraphServiceError: ``GATE_DEFINITION_INVALID``.
        """
        gates = list(b.gates if (b := self.db.builtins.get((rec_organization, ontology_sha or ""))) else ())
        ids = {g.gate_id for g in gates}
        for gate in self.db.gate_sets.get((rec_organization, gate_set_sha or ""), ()):
            ids.add(gate.gate_id)
            if EmbeddedGates.runs_at(gate, stage):
                gates.append(gate)
            elif not gate.stages:
                # TODO(validate): GRAPH-GLOBAL-GATE-AUDIT-ONLY a bound GLOBAL gate without stages runs in the audit only
                logger.info(
                    "[VALIDATE GRAPH-GLOBAL-GATE-AUDIT-ONLY] bound GLOBAL gate %s (sparql %s) left out at %s",
                    gate.gate_id,
                    gate.sparql_sha256,
                    graph_enums_pb2.GateStage.Name(stage),
                )
        for gate in call_gates:
            if gate.sparql:
                FunctionMatrix.check(gate.sparql)
            EmbeddedSparql.gate_form(gate)
            if gate.gate_id in ids:
                raise GraphServiceError.of(
                    graph_enums_pb2.GATE_DEFINITION_INVALID, f"gate id {gate.gate_id} is not new"
                )
            ids.add(gate.gate_id)
            gates.append(EmbeddedGates.describe(gate))
        keep = set(only)
        return [g for g in gates if g.gate_id in keep] if keep else gates

    async def pin_ontology(self, request: graph_dto_pb2.PinOntologyRequest) -> graph_dto_pb2.PinOntologyResult:
        """Store an ontology, content-addressed by its canonical sha256, and compile its strict built-ins.

        The built-ins (closed vocabulary, domain, range, cardinality, functional, acyclic) run before the bound
        gate set on every write and audit of a strict graph bound to the ontology, as on the graph service.

        Args:
            request: The request.

        Returns:
            The pinned ontology.
        """
        return await self._offload(self._pin_ontology, self.prepare(request))

    def _pin_ontology(self, request: graph_dto_pb2.PinOntologyRequest) -> graph_dto_pb2.PinOntologyResult:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Store an ontology (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The pinned ontology.

        Raises:
            GraphUnsupportedError: The ontology is not sent as content.
            GraphServiceError: ``ONTOLOGY_PROFILE_VIOLATION`` when the ontology leaves the strict profile,
                ``PATCH_TOO_LARGE`` past ``max_ontology_triples`` statements.
        """
        if request.WhichOneof("source") != "content":
            msg = "DefaultGraph has no Filesystem: send the ontology as content"
            # TODO(validate): GRAPH-UNSUPPORTED-TYPED an unsupported local feature raises GraphUnsupportedError
            logger.info("[VALIDATE GRAPH-UNSUPPORTED-TYPED] %s", msg)
            raise GraphUnsupportedError(msg)
        triples: set[ox.Triple] = set()
        count = 0
        try:
            for q in ox.parse(request.content, format=GraphTerms.rdf_format(request.format)):
                triples.add(q.triple)
                count += 1
        except (SyntaxError, ValueError) as e:
            raise GraphServiceError.of(graph_enums_pb2.RDF_PARSE, str(e)) from e
        if count > EmbeddedLimits.max_ontology_triples:
            # TODO(validate): GRAPH-ONTOLOGY-CAP an ontology document over 200 000 statements is PATCH_TOO_LARGE
            logger.info("[VALIDATE GRAPH-ONTOLOGY-CAP] ontology of %d statements refused", count)
            raise GraphServiceError.of(
                graph_enums_pb2.PATCH_TOO_LARGE,
                f"The document holds more than {EmbeddedLimits.max_ontology_triples} triples",
            )
        GraphTerms.refuse_quoted(triples)
        GraphTerms.refuse_literals(triples)
        sha = GraphCanonicalizer.digest(triples)
        if request.expected_sha256 != sha:
            raise GraphServiceError.of(graph_enums_pb2.ONTOLOGY_MISMATCH, f"the content hashes to {sha}")
        existing = self.db.ontologies.get((self.organization_id, sha))
        if existing is not None:
            return graph_dto_pb2.PinOntologyResult(ontology=existing, already_pinned=True)
        try:
            OntologyClosure.check_strict(triples)
        except DefinitionInvalidError as e:
            raise GraphServiceError.of(graph_enums_pb2.ONTOLOGY_PROFILE_VIOLATION, str(e), hints=e.hints) from e
        builtins = EmbeddedBuiltins(triples)
        missing = "; ".join(
            problem
            for problem, declared in (
                ("no class is declared (owl:Class)", builtins.classes),
                ("no property is declared (owl:ObjectProperty / owl:DatatypeProperty)", builtins.properties),
            )
            if not declared
        )
        if missing:
            # TODO(validate): GRAPH-ONTOLOGY-CLASS-AND-PROPERTY the strict profile wants a class and a property
            logger.info("[VALIDATE GRAPH-ONTOLOGY-CLASS-AND-PROPERTY] ontology %s refused: %s", sha, missing)
            raise GraphServiceError.of(graph_enums_pb2.ONTOLOGY_PROFILE_VIOLATION, missing)
        builtins.gates = [EmbeddedGates.describe(g) for g in builtins.gates]
        for gate in builtins.gates:
            gate.builtin = True  # type: ignore[misc]  # protobuf stub: __slots__
        # TODO(validate): GRAPH-LOCAL-BUILTINS a strict graph refuses locally what the service built-ins refuse
        logger.info("[VALIDATE GRAPH-LOCAL-BUILTINS] ontology %s gives %d built-in gates", sha, len(builtins.gates))
        self.db.builtins[self.organization_id, sha] = builtins
        name = ox.NamedNode(f"urn:dk:onto:{sha}")
        # TODO(validate): GRAPH-ONTO-IRI a pinned ontology is the named graph urn:dk:onto:<sha256>
        logger.info("[VALIDATE GRAPH-ONTO-IRI] ontology pinned as %s", name.value)
        self.db.store.extend(GraphTerms.quads(triples, name))
        ref = graph_messages_pb2.OntologyRef(
            sha256=sha,
            ontology_iri=name.value,
            triple_count=len(triples),
            organization_id=self.organization_id,
            pinned_at=self._ts(None),
        )
        self.db.ontologies[self.organization_id, sha] = ref
        return graph_dto_pb2.PinOntologyResult(ontology=ref)

    async def get_ontology(self, request: graph_dto_pb2.GetOntologyRequest) -> graph_dto_pb2.OntologyDocument:
        """Read a pinned ontology.

        Args:
            request: The request.

        Returns:
            The ontology, with its serialized content when asked.
        """
        return await self._offload(self._get_ontology, self.prepare(request))

    def _get_ontology(self, request: graph_dto_pb2.GetOntologyRequest) -> graph_dto_pb2.OntologyDocument:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Read a pinned ontology (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The ontology, with its serialized content when asked.
        """
        ref = self.db.ontologies.get((self.organization_id, request.sha256))
        if ref is None:
            raise GraphServiceError.of(
                graph_enums_pb2.ONTOLOGY_NOT_PINNED, "the ontology is not pinned in the organization"
            )
        doc = graph_dto_pb2.OntologyDocument(ontology=ref)
        if request.include_content:
            quads = self.db.store.quads_for_pattern(None, None, None, ox.NamedNode(ref.ontology_iri))
            doc.content = cast(  # type: ignore[misc]  # protobuf stub: __slots__
                "bytes",
                ox.serialize(sorted((q.triple for q in quads), key=str), format=GraphTerms.rdf_format(request.format)),
            )
        return doc

    def _ontology_pinned(
        self, request: graph_dto_pb2.RegisterGatesRequest | graph_dto_pb2.RegisterQueriesRequest
    ) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check the ontology a registration names is pinned in the caller's organization.

        Args:
            request: A registration request.

        Raises:
            GraphServiceError: ``ONTOLOGY_NOT_PINNED``.
        """
        if (
            request.HasField("ontology_sha256")
            and (self.organization_id, request.ontology_sha256) not in self.db.ontologies
        ):
            raise GraphServiceError.of(
                graph_enums_pb2.ONTOLOGY_NOT_PINNED, "the ontology is not pinned in the organization"
            )

    async def register_gates(self, request: graph_dto_pb2.RegisterGatesRequest) -> graph_dto_pb2.GateSet:
        """Register a custom gate set (parse, form and pass rule checked; ontology vocabulary is not).

        Args:
            request: The request.

        Returns:
            The set with ``sparql_sha256`` and ``scope_class`` filled.
        """
        return await self._offload(self._register_gates, self.prepare(request))

    def _register_gates(self, request: graph_dto_pb2.RegisterGatesRequest) -> graph_dto_pb2.GateSet:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Register a custom gate set (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The set with ``sparql_sha256`` and ``scope_class`` filled.
        """
        self._ontology_pinned(request)
        ids: set[str] = set()
        for gate in request.gates:
            if gate.HasField("max_rows"):
                GraphChecks.gate_max_rows(gate.max_rows, EmbeddedLimits().gate_max_rows_cap)
            if gate.sparql:
                # Same refusal as the service, before parsing: no function missing from an engine, nothing
                # irreproducible (pyoxigraph would otherwise fail on an unknown function with a bare error)
                FunctionMatrix.check(gate.sparql)
            EmbeddedSparql.gate_form(gate)
            if gate.gate_id in ids:
                raise GraphServiceError.of(
                    graph_enums_pb2.GATE_DEFINITION_INVALID, f"gate id {gate.gate_id} is repeated"
                )
            ids.add(gate.gate_id)
        gates = [EmbeddedGates.describe(g) for g in request.gates]
        if self.db.measure_gates:
            GateBench.measure(gates, self.db.clock)
        sha = GraphDigests.gate_set(gates, request.ontology_sha256 if request.HasField("ontology_sha256") else None)
        self.db.gate_sets[self.organization_id, sha] = gates
        return graph_dto_pb2.GateSet(gates=gates, gate_set_sha256=sha)

    async def list_gates(self, request: graph_dto_pb2.ListGatesRequest) -> graph_dto_pb2.GateSet:
        """List the gates of a registered set, of a graph (with its ontology built-ins), or by verdict sha.

        Args:
            request: The request.

        Returns:
            One page of gates, ordered by ``gate_id``.
        """
        return await self._offload(self._list_gates, self.prepare(request))

    def _list_gates(self, request: graph_dto_pb2.ListGatesRequest) -> graph_dto_pb2.GateSet:  # ruff: ignore[complex-structure]
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """List gates (worker thread).

        Args:
            request: The prepared request.

        Returns:
            One page of gates, ordered by ``gate_id``, the ``ACYCLIC:<prop>`` of a graph's ontology last.
        """
        gates: list[graph_messages_pb2.GateDefinition] = []
        sha = request.gate_set_sha256 if request.HasField("gate_set_sha256") else None
        mode, with_builtins = request.schema_mode, request.include_builtins
        if request.HasField("graph"):
            rec = self._get(request.graph)
            self._require(rec, graph_enums_pb2.VIEW_CURRENT)
            sha, mode = rec.gate_set_sha, rec.schema_mode
            with_builtins = with_builtins or mode == graph_enums_pb2.STRICT
            if with_builtins and (b := self.db.builtins.get((rec.organization_id, rec.ontology_sha or ""))):
                # TODO(validate): GRAPH-LIST-ACYCLIC a graph lists the ACYCLIC:<prop> gates of its ontology
                logger.info("[VALIDATE GRAPH-LIST-ACYCLIC] graph %s lists its ontology acyclic gates", rec.graph_id)
                gates.extend(g for g in b.gates if g.gate_id.startswith("ACYCLIC:"))
        wanted = set(request.sparql_sha256s)
        if with_builtins or wanted:
            for gate in EmbeddedBuiltins(()).gates:
                listed = EmbeddedGates.describe(gate)
                listed.builtin = True  # type: ignore[misc]  # protobuf stub: __slots__
                if listed.sparql_sha256 in wanted or (
                    with_builtins and (mode != graph_enums_pb2.OPEN or gate.gate_id not in EmbeddedBuiltins.STRICT_ONLY)
                ):
                    gates.append(listed)
        if sha:
            if (self.organization_id, sha) not in self.db.gate_sets:
                raise GraphServiceError.of(graph_enums_pb2.GATE_DEFINITION_INVALID, "the gate set is not registered")
            gates.extend(self.db.gate_sets[self.organization_id, sha])
        if wanted:
            # TODO(validate): GRAPH-LIST-GATES-BUILTIN-SHA sparql_sha256s also finds the built-ins of every ontology
            logger.info(
                "[VALIDATE GRAPH-LIST-GATES-BUILTIN-SHA] %d sha(s) looked up in the built-ins and the gate sets",
                len(wanted),
            )
            gates.extend(
                g
                for (org, _), gs in itertools.chain(
                    ((k, b.gates) for k, b in self.db.builtins.items()), self.db.gate_sets.items()
                )
                if org == self.organization_id
                for g in gs
                if g.sparql_sha256 in wanted and g not in gates
            )
        if request.stage:
            gates = [g for g in gates if EmbeddedGates.runs_at(g, request.stage)]
        gates.sort(key=lambda g: (g.gate_id.startswith("ACYCLIC:"), g.gate_id))
        page, info = self._page(gates, request.pagination, 50)
        out = graph_dto_pb2.GateSet(gates=page, pagination=info)
        if sha:
            out.gate_set_sha256 = sha  # type: ignore[misc]  # protobuf stub: __slots__
        return out

    async def register_queries(self, request: graph_dto_pb2.RegisterQueriesRequest) -> graph_dto_pb2.QuerySet:
        """Register a named query set (guard and parameters checked once, here).

        Args:
            request: The request.

        Returns:
            The set with ``form`` and ``sparql_sha256`` filled and its ``query_set_sha256``.
        """
        return await self._offload(self._register_queries, self.prepare(request))

    def _register_queries(self, request: graph_dto_pb2.RegisterQueriesRequest) -> graph_dto_pb2.QuerySet:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Register a named query set (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The set with ``form`` and ``sparql_sha256`` filled and its ``query_set_sha256``.
        """
        self._ontology_pinned(request)
        queries = []
        for query in request.queries:
            form, _ = EmbeddedSparql.form(query.sparql)
            GraphChecks.query_cost(query.sparql)
            read = SparqlBinder.read(SparqlBinder.mask(EmbeddedSparql.normalize(query.sparql)))
            for param in query.parameters:
                if param.name not in read:
                    # TODO(validate): GRAPH-NAMED-PARAMETER-RULES a parameter is read by a WHERE, projected or not
                    logger.info(
                        "[VALIDATE GRAPH-NAMED-PARAMETER-RULES] %s: parameter %s is not read by a WHERE",
                        query.query_id,
                        param.name,
                    )
                    raise GraphServiceError.of(
                        graph_enums_pb2.QUERY_PARAMETER_INVALID,
                        f"{query.query_id}: the parameter {param.name} is not a variable its WHERE reads",
                    )
                if param.HasField("datatype") and param.kind != graph_enums_pb2.PARAMETER_LITERAL:
                    raise GraphServiceError.of(
                        graph_enums_pb2.QUERY_PARAMETER_INVALID,
                        f"{query.query_id}: {param.name} has a datatype, so it is a LITERAL parameter",
                    )
            described = graph_messages_pb2.NamedQuery()
            described.CopyFrom(query)
            described.form = form  # type: ignore[misc]  # protobuf stub: __slots__
            described.sparql_sha256 = GraphDigests.sparql(query.sparql)  # type: ignore[misc]  # protobuf stub: __slots__
            queries.append(described)
        sha = GraphDigests.query_set(queries, request.ontology_sha256 if request.HasField("ontology_sha256") else None)
        self.db.query_sets[self.organization_id, sha] = queries
        if request.HasField("ontology_sha256"):
            self.db.query_ontologies[self.organization_id, sha] = request.ontology_sha256
        return graph_dto_pb2.QuerySet(queries=queries, query_set_sha256=sha)

    async def get_query_set(self, request: graph_dto_pb2.GetQuerySetRequest) -> graph_dto_pb2.QuerySet:
        """Read a registered query set, a page at a time (ordered by ``query_id``).

        Args:
            request: The request.

        Returns:
            One page of the set.
        """
        return await self._offload(self._get_query_set, self.prepare(request))

    def _get_query_set(self, request: graph_dto_pb2.GetQuerySetRequest) -> graph_dto_pb2.QuerySet:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Read a registered query set (worker thread).

        Args:
            request: The prepared request.

        Returns:
            One page of the set.
        """
        queries = self.db.query_sets.get((self.organization_id, request.query_set_sha256))
        if queries is None:
            raise GraphServiceError.of(graph_enums_pb2.NAMED_QUERY_NOT_FOUND, "unknown query set")
        page, info = self._page(sorted(queries, key=lambda q: q.query_id), request.pagination, 50)
        return graph_dto_pb2.QuerySet(queries=page, query_set_sha256=request.query_set_sha256, pagination=info)
