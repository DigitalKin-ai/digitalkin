"""Write protocols of the graph toolkit: edit, validate and schema."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.community.agno.toolkits.graph.models import Findings, Verdict, Written
from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
from digitalkin.community.agno.toolkits.graph.refusal import Hints, Refusal
from digitalkin.community.agno.toolkits.graph.schema import SchemaWriter
from digitalkin.community.agno.toolkits.graph.terms import Change, TermMaker
from digitalkin.community.agno.toolkits.graph.text import InvalidInputError, InvalidReason
from digitalkin.logger import logger
from digitalkin.services.graph.client import (
    IRI,
    AddTriple,
    BlankNode,
    Literal,
    Patch,
    RemoveMatching,
    RemoveTriple,
    SchemaMode,
    Triple,
)
from digitalkin.services.graph.errors import (
    GateViolationError,
    GraphNotFoundError,
    GraphServiceError,
    QuotaExceededError,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from digitalkin.community.agno.toolkits.graph.addressing import Addressing
    from digitalkin.community.agno.toolkits.graph.catalog import OntologyCatalog
    from digitalkin.community.agno.toolkits.graph.port import GraphPort
    from digitalkin.community.agno.toolkits.graph.settings import Call, Settings
    from digitalkin.community.agno.toolkits.graph.terms import ClassDef, ConstraintDef, PropertyDef
    from digitalkin.services.graph.client import GateReport, GraphRef, OperationProblem, WriteResult


class Writer:
    """``edit``, ``validate`` and ``schema``: every change is a patch, checked by the gates before it is written."""

    INCOMING: ClassVar[int] = 900

    def __init__(self, port: GraphPort, addressing: Addressing, catalog: OntologyCatalog, settings: Settings) -> None:
        """Wire the writer.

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

    @staticmethod
    def written(result: WriteResult) -> dict[str, Any]:
        """Agent view of a write result.

        Args:
            result: The write result.

        Returns:
            Version, counts, warnings.
        """
        warnings = [g for g in Refusal.gates(result.gate_report) if g.severity == "WARNING"]
        return Written(
            graph_version=result.graph.version,
            triples=result.graph.triple_count,
            triples_added=result.triples_added,
            triples_removed=result.triples_removed,
            unchanged=result.unchanged,
            created=result.created,
            dry_run=result.dry_run,
            warnings=warnings or None,
        ).dump()

    def local(self, maker: TermMaker, iri: str) -> str:
        """Short name of an IRI, as the ontology (or the base) writes it.

        Args:
            maker: The term maker, holding the ontology.
            iri: An IRI.

        Returns:
            The short name.
        """
        return maker.ontology.local(iri) if maker.ontology is not None else iri.removeprefix(self.settings.base)

    async def incoming(self, ref: GraphRef, nodes: list[IRI]) -> list[RemoveTriple]:
        """Removals of the triples that point at some nodes (a patch pattern cannot leave the subject open).

        Reads at most ``INCOMING`` triples: a node with more is refused, never loaded whole.

        Args:
            ref: The graph.
            nodes: The IRI terms removed.

        Returns:
            One removal per incoming triple (self-references are removed with their subject).

        Raises:
            QuotaExceededError: More incoming triples than one edit can remove.
        """
        values = " ".join(str(ox.NamedNode(n.value)) for n in nodes)
        found = await self.port.query(
            f"SELECT ?n ?s ?p WHERE {{ VALUES ?n {{ {values} }} ?s ?p ?n }}",
            over=[self.port.handle(ref)],
            max_rows=self.INCOMING,
        )
        if found.trailer is not None and found.trailer.truncated:
            raise QuotaExceededError(
                graph_enums_pb2.PATCH_TOO_LARGE,
                f"more than {self.INCOMING} triples point at the removed entities",
                hints=["remove the entities in several edits, or use remove_entities_mode subject_only"],
            )
        out: list[RemoveTriple] = []
        for row in found.rows:
            subject, predicate = row["s"], row["p"]
            if subject != row["n"] and isinstance(subject, IRI | BlankNode) and isinstance(predicate, IRI):
                out.append(RemoveTriple(triple=Triple(subject=subject, predicate=predicate, object=row["n"])))
        # TODO(validate): GRAPH-TOOLKIT-REMOVE-REFS remove_entities removes the incoming triples (<= 900) explicitly
        logger.info("[VALIDATE GRAPH-TOOLKIT-REMOVE-REFS] %d incoming triples removed explicitly", len(out))
        return out

    async def operations(self, ref: GraphRef, maker: TermMaker, call: Call, change: Change, mode: str) -> Patch:
        """Patch of a change, and the submission a refusal builds its corrections from.

        Args:
            ref: The graph (read to find the references to removed entities).
            maker: The term maker.
            call: The call record (receives the submission).
            change: What to add and remove.
            mode: ``subject_only`` or ``subject_and_object``.

        Returns:
            The patch (no operation when the change is empty).
        """
        ops: list[AddTriple | RemoveTriple | RemoveMatching] = []
        sub = call.submission
        rdf_type = IRI(OntologyIndex.RDF + "type")
        label = IRI(OntologyIndex.RDFS + "label")

        def add(s: IRI, p: IRI, o: IRI | Literal) -> None:
            ops.append(AddTriple(triple=Triple(subject=s, predicate=p, object=o)))
            sub.adds.append((
                self.local(maker, s.value),
                self.local(maker, p.value),
                self.local(maker, o.value) if isinstance(o, IRI) else o.lexical,
            ))
            if isinstance(o, Literal):
                sub.literals.add(len(sub.adds) - 1)

        for entity in change.add_entities:
            subject = maker.term(entity.uri, "uri")
            klass = maker.term(entity.rdf_type, "rdf_type")
            add(subject, rdf_type, klass)
            sub.types.setdefault(self.local(maker, subject.value), []).append(self.local(maker, klass.value))
            if entity.label is not None:
                add(subject, label, Literal(entity.label))
            for prop in entity.properties:
                own = maker.term(prop.subject or entity.uri, "subject")
                add(own, maker.term(prop.predicate, "predicate"), maker.object(prop))
        for triple in change.add_triples:
            add(maker.term(triple.subject, "subject"), maker.term(triple.predicate, "predicate"), maker.object(triple))
        ops.extend(
            RemoveTriple(
                triple=Triple(
                    subject=maker.term(triple.subject, "subject"),
                    predicate=maker.term(triple.predicate, "predicate"),
                    object=maker.object(triple),
                )
            )
            for triple in change.remove_triples
        )
        nodes = [maker.term(name, "remove_entities") for name in change.remove_entities]
        ops.extend(RemoveMatching(subject=node) for node in nodes)
        if nodes and mode == "subject_and_object":
            ops.extend(await self.incoming(ref, nodes))
        return Patch(operations=tuple(ops))

    async def edit(
        self, call: Call, graph_id: str, scope: str, change: Change, mode: str, expected_version: int | None
    ) -> dict[str, Any]:
        """Apply a change atomically.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            change: What to add and remove.
            mode: Removal mode.
            expected_version: Compare-and-set token.

        Returns:
            The new version and the counts.

        Raises:
            InvalidInputError: Nothing to do.
        """
        ref = self.addr.ref(scope, graph_id)
        call.ontology = await self.catalog.of(ref)
        patch = await self.operations(
            ref,
            TermMaker(self.settings.base, call.ontology, reject_slash=self.settings.reject_slash),
            call,
            change,
            mode,
        )
        if not patch.operations:
            raise InvalidInputError(
                InvalidReason.NO_CHANGE,
                "add_entities",
                "no change requested",
                ["send add_entities, add_triples, remove_triples or remove_entities"],
            )
        result = await self.port.apply_patch(ref, patch, expected_version)
        call.wrote(result)
        return self.written(result)

    async def validate(self, call: Call, graph_id: str, scope: str, change: Change, mode: str) -> dict[str, Any]:
        """Dry-run a change, or audit the stored graph when there is none.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            change: What to add and remove.
            mode: Removal mode.

        Returns:
            The verdict, the version to pass as ``expected_version`` and the findings.

        Raises:
            GraphNotFoundError: An audit of a graph that does not exist.
        """
        ref = self.addr.ref(scope, graph_id)
        call.ontology = await self.catalog.of(ref)
        patch = await self.operations(
            ref,
            TermMaker(self.settings.base, call.ontology, reject_slash=self.settings.reject_slash),
            call,
            change,
            mode,
        )
        try:
            result = await self.port.validate(ref, patch if patch.operations else None)
        except GraphNotFoundError:
            if not patch.operations:
                raise
            return await self.validate_new(call, ref, patch)
        call.timing = result.timing
        return self.verdict(
            call,
            result.verdict.name if result.verdict is not None else "",
            result.report,
            result.operation_problems,
            (result.graph_version, result.next_version, result.expected_version_required),
        )

    async def validate_new(self, call: Call, ref: GraphRef, patch: Patch) -> dict[str, Any]:
        """Dry-run the first write of a graph that does not exist yet (expected version 0).

        Args:
            call: The call record.
            ref: The graph.
            patch: The patch.

        Returns:
            The verdict, as for an existing graph.
        """
        try:
            written = await self.port.apply_patch(ref, patch, 0, dry_run=True)
        except GateViolationError as error:
            return self.verdict(call, "WOULD_FAIL", Refusal.report(error), Refusal.problems(error), (0, 1, True))
        call.timing = written.timing
        return self.verdict(call, "WOULD_PASS", written.gate_report, [], (0, written.next_version or 1, True))

    @staticmethod
    def verdict(
        call: Call,
        verdict: str,
        report: GateReport | None,
        problems: Sequence[OperationProblem],
        versions: tuple[int, int, bool],
    ) -> dict[str, Any]:
        """Agent view of a validation: verdict, version to pass back, findings with patches.

        Args:
            call: The call record.
            verdict: ``WOULD_PASS``, ``WOULD_FAIL``, ``AUDIT_PASS`` or ``AUDIT_FAIL``.
            report: The gate report.
            problems: Per-operation problems.
            versions: ``(graph_version, next_version, expected_version_required)``.

        Returns:
            The output.
        """
        call.version, call.report = versions[0], report
        out = Verdict(
            verdict=verdict,
            passes=verdict in {"WOULD_PASS", "AUDIT_PASS"},
            graph_version=versions[0],
            next_version=versions[1],
            expected_version_required=versions[2],
        )
        if not out.passes or problems:
            found = Refusal.build(
                GateViolationError(graph_enums_pb2.GATE_VIOLATION, ""),
                call.ontology,
                call.submission,
                report=report,
                problems=problems,
            )
            out.findings = Findings(gates=found.gates or [], problems=found.problems or [], patch=found.patch)
        return out.dump()

    async def schema(
        self,
        call: Call,
        graph_id: str,
        scope: str,
        classes: list[ClassDef] | None,
        properties: list[PropertyDef] | None,
        constraints: list[ConstraintDef] | None,
        expected_version: int | None,
    ) -> dict[str, Any]:
        """Write class, property and constraint declarations into an open graph.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            classes: Classes to declare.
            properties: Properties to declare.
            constraints: Constraints to declare.
            expected_version: Compare-and-set token.

        Returns:
            The new version and the counts.

        Raises:
            GraphServiceError: ``SCHEMA_LOCKED`` on a strict graph.
            InvalidInputError: Nothing to declare.
        """
        ref = self.addr.ref(scope, graph_id)
        try:
            locked = (await self.port.get_graph(ref)).graph.schema_mode == SchemaMode.STRICT
        except GraphNotFoundError:
            locked = self.settings.schema_mode == "strict"
        if locked:
            refusal = Hints.schema_locked()
            refused = GraphServiceError.of(graph_enums_pb2.SCHEMA_LOCKED, refusal.message, hints=refusal.hints)
            raise refused
        patch = SchemaWriter.operations(TermMaker(self.settings.base), classes, properties, constraints)
        result = await self.port.apply_patch(ref, patch, expected_version, open_graph=True)
        call.wrote(result)
        return self.written(result)
