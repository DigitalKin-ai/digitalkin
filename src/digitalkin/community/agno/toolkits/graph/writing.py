"""Write protocols of the graph toolkit: edit, validate, schema, define_rules and drop."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.community.agno.toolkits.graph.models import (
    Dropped,
    Findings,
    RuleProblem,
    RulesDefined,
    Verdict,
    Written,
)
from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
from digitalkin.community.agno.toolkits.graph.refusal import Hints, Refusal
from digitalkin.community.agno.toolkits.graph.rule_check import RulesCheck
from digitalkin.community.agno.toolkits.graph.schema import SchemaWriter
from digitalkin.community.agno.toolkits.graph.terms import Change, TermMaker
from digitalkin.community.agno.toolkits.graph.text import InvalidInputError, InvalidReason, Problems
from digitalkin.logger import logger
from digitalkin.services.graph.client import (
    IRI,
    AddTriple,
    BlankNode,
    Literal,
    Patch,
    RdfFormat,
    RemoveMatching,
    RemoveTriple,
    SchemaMode,
    Triple,
)
from digitalkin.services.graph.embedded.builtins import EmbeddedBuiltins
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
    from digitalkin.community.agno.toolkits.graph.terms import ClassDef, ConstraintDef, GateIn, PropertyDef
    from digitalkin.services.graph.client import (
        GateReport,
        GraphRef,
        OperationProblem,
        WriteResult,
    )


class Writer:
    """``edit``, ``validate``, ``schema``, ``define_rules`` (every change checked by the gates first) and ``drop``."""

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

    def written(self, call: Call, result: WriteResult) -> dict[str, Any]:
        """Record a write result in the call and render it for the agent.

        A dry run never raises on a failing gate (the service returns the report): it answers ``passes`` and, when
        a blocking gate failed, the findings ``validate`` gives.

        Args:
            call: The call record.
            result: The write result.

        Returns:
            Version, counts, warnings; on a dry run the verdict and the findings.
        """
        call.wrote(result)
        warnings = [g for g in Refusal.gates(result.gate_report) if g.severity == "WARNING"]
        out = Written(
            graph_version=result.graph.version,
            triples=result.graph.triple_count,
            triples_added=result.triples_added,
            triples_removed=result.triples_removed,
            unchanged=result.unchanged,
            created=result.created,
            dry_run=result.dry_run,
            warnings=warnings or None,
        )
        if result.dry_run:
            out.passes = result.gate_report is None or result.gate_report.passed
            if not out.passes:
                # TODO(validate): GRAPH-TOOLKIT-DRY-RUN-VERDICT a dry run whose gates fail answers passes false
                logger.info(
                    "[VALIDATE GRAPH-TOOLKIT-DRY-RUN-VERDICT] dry run of %s fails its gates",
                    call.op,
                    extra=self.addr.ids(),
                )
                out.findings = self.findings(call, result.gate_report, [])
        return out.dump()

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

    async def operations(  # ruff: ignore[complex-structure, too-many-branches, too-many-statements] - one problem per operation kind
        self, ref: GraphRef, maker: TermMaker, call: Call, change: Change, mode: str
    ) -> Patch:
        """Patch of a change, and the submission a refusal builds its corrections from.

        Args:
            ref: The graph (read to find the references to removed entities).
            maker: The term maker.
            call: The call record (receives the submission).
            change: What to add and remove.
            mode: ``subject_only`` or ``subject_and_object``.

        Returns:
            The patch (no operation when the change is empty).

        Raises:
            InvalidInputError: The first refused operation, its ``problems`` listing every one (patch index, input
                path, predicate, clipped value); nothing is sent.
        """
        ops: list[AddTriple | RemoveTriple | RemoveMatching] = []
        problems = Problems()
        skipped = 0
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

        for e, entity in enumerate(change.add_entities):
            subject: IRI | None = None
            try:
                node, klass = maker.term(entity.uri, "uri"), maker.term(entity.rdf_type, "rdf_type")
            except InvalidInputError as error:
                problems.add(error, len(ops) + skipped, f"add_entities[{e}].{error.field}", "rdf:type")
                skipped += 1 if entity.label is None else 2
            else:
                subject = node
                add(node, rdf_type, klass)
                sub.types.setdefault(self.local(maker, node.value), []).append(self.local(maker, klass.value))
                if entity.label is not None:
                    add(node, label, Literal(entity.label))
            for k, prop in enumerate(entity.properties):
                try:
                    own = maker.term(prop.subject, "subject") if prop.subject else subject
                    if own is not None:
                        add(own, maker.term(prop.predicate, "predicate"), maker.object(prop))
                        continue
                except InvalidInputError as error:
                    where = f"add_entities[{e}].properties[{k}].{error.field}"
                    problems.add(error, len(ops) + skipped, where, prop.predicate)
                skipped += 1
        for t, triple in enumerate(change.add_triples):
            try:
                add(
                    maker.term(triple.subject, "subject"),
                    maker.term(triple.predicate, "predicate"),
                    maker.object(triple),
                )
            except InvalidInputError as error:
                problems.add(error, len(ops) + skipped, f"add_triples[{t}].{error.field}", triple.predicate)
                skipped += 1
        for t, triple in enumerate(change.remove_triples):
            try:
                ops.append(
                    RemoveTriple(
                        triple=Triple(
                            subject=maker.term(triple.subject, "subject"),
                            predicate=maker.term(triple.predicate, "predicate"),
                            object=maker.object(triple),
                        )
                    )
                )
            except InvalidInputError as error:
                problems.add(error, len(ops) + skipped, f"remove_triples[{t}].{error.field}", triple.predicate)
                skipped += 1
        nodes: list[IRI] = []
        for r, name in enumerate(change.remove_entities):
            try:
                nodes.append(maker.term(name, "remove_entities"))
            except InvalidInputError as error:
                problems.add(error, len(ops) + skipped + r, f"remove_entities[{r}]")
        problems.raise_any()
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
        info, call.ontology = await self.catalog.of(ref)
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
        rdf_type = OntologyIndex.RDF + "type"
        if (
            (info.schema_mode == SchemaMode.STRICT if info is not None else self.settings.schema_mode == "strict")
            and (info is None or info.triple_count == 0)
            and not any(isinstance(op, AddTriple) and op.triple.predicate.value == rdf_type for op in patch.operations)
        ):
            # TODO(validate): GRAPH-TOOLKIT-UNTYPED-FIRST-WRITE an empty strict graph refuses an untyped edit locally
            logger.info(
                "[VALIDATE GRAPH-TOOLKIT-UNTYPED-FIRST-WRITE] untyped edit of an empty strict graph refused before the "
                "write",
                extra=self.addr.ids(),
            )
            raise InvalidInputError(
                InvalidReason.NO_TYPED_ENTITY,
                "add_entities",
                "the graph is strict and empty: an edit that adds no typed entity is refused (NON-EMPTY)",
                ["add at least one entity in add_entities, its rdf_type a class of the ontology (describe lists them)"],
            )
        return self.written(call, await self.port.apply_patch(ref, patch, expected_version))

    async def drop(self, call: Call, graph_id: str, scope: str, expected_version: int) -> dict[str, Any]:
        """Drop a graph: unreachable at once, purged later by the service.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            expected_version: Compare-and-set token.

        Returns:
            The graph, the scope really addressed, the dropped version and whether the purge is pending.
        """
        result = await self.port.drop(self.addr.ref(scope, graph_id), expected_version)
        call.version = result.dropped_version
        return Dropped(
            graph=graph_id,
            scope=self.addr.effective(scope),
            dropped_version=result.dropped_version,
            purge_pending=result.purge_pending,
        ).dump()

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
        _, call.ontology = await self.catalog.of(ref)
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
        written = await self.port.apply_patch(ref, patch, 0, dry_run=True)
        call.timing = written.timing
        passes = written.gate_report is None or written.gate_report.passed
        if not passes:
            # TODO(validate): GRAPH-TOOLKIT-DRY-RUN-VERDICT a dry run whose gates fail answers passes false
            logger.info(
                "[VALIDATE GRAPH-TOOLKIT-DRY-RUN-VERDICT] dry run of %s fails its gates", call.op, extra=self.addr.ids()
            )
        return self.verdict(
            call,
            "WOULD_PASS" if passes else "WOULD_FAIL",
            written.gate_report,
            [],
            (0, written.next_version or 1, True),
        )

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
            out.findings = Writer.findings(call, report, problems)
        return out.dump()

    @staticmethod
    def findings(call: Call, report: GateReport | None, problems: Sequence[OperationProblem]) -> Findings:
        """Failing gates, operation problems and the patch actions built from them.

        Args:
            call: The call record (ontology and submission).
            report: The gate report.
            problems: Per-operation problems.

        Returns:
            The findings.
        """
        found = Refusal.build(
            GateViolationError(graph_enums_pb2.GATE_VIOLATION, ""),
            call.ontology,
            call.submission,
            report=report,
            problems=problems,
        )
        return Findings(gates=found.gates or [], problems=found.problems or [], patch=found.patch)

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
        # TODO(validate): GRAPH-TOOLKIT-SCHEMA-SLASH schema names follow the IRI policy (reject_slash refuses Bad/Slash)
        logger.info(
            "[VALIDATE GRAPH-TOOLKIT-SCHEMA-SLASH] schema names checked with reject_slash=%s",
            self.settings.reject_slash,
            extra=self.addr.ids(),
        )
        patch = SchemaWriter.operations(
            TermMaker(self.settings.base, reject_slash=self.settings.reject_slash), classes, properties, constraints
        )
        return self.written(call, await self.port.apply_patch(ref, patch, expected_version, open_graph=True))

    async def define_rules(  # ruff: ignore[complex-structure]
        self, call: Call, graph_id: str, scope: str, ontology: str, gates: list[GateIn], *, dry_run: bool
    ) -> dict[str, Any]:
        """Check an ontology and custom rules, then bind them to a strict graph, created empty when absent.

        Every problem of the texts is reported at once, placed at the agent's line. ``dry_run`` writes nothing to the
        graph: on a strict graph it pins the rules (content-addressed) and audits the stored data against them.

        Args:
            call: The call record.
            graph_id: Graph name.
            scope: Tool scope.
            ontology: The ontology, Turtle.
            gates: The custom rules.
            dry_run: Check only.

        Returns:
            The bound hashes and the graph version, or the check.

        Raises:
            InvalidInputError: ``RULES_INVALID`` listing every problem (not on a dry run).
            GateViolationError: The stored data breaks the new rules.
        """
        ref = self.addr.ref(scope, graph_id)
        check = RulesCheck(self.settings.base)
        triples, problems = check.ontology(ontology)
        builtins = EmbeddedBuiltins(triples) if triples and not problems else None
        defs, gate_problems = check.gates(
            gates,
            OntologyIndex(triples, self.settings.base) if triples else None,
            {g.gate_id for g in builtins.gates} if builtins is not None else set(),
        )
        problems += gate_problems
        try:
            graph = (await self.port.get_graph(ref)).graph
        except GraphNotFoundError:
            graph = None
        if graph is not None and graph.schema_mode != SchemaMode.STRICT:
            problems.append(
                RuleProblem(
                    where="graph",
                    problem=f"graph {graph_id} is open: rules bind to a strict graph only",
                    fix=(
                        "call define_rules with a new graph_id, then export_graph this graph and import_graph it into "
                        "the new one: every triple is checked against the rules"
                    ),
                )
            )
        out = RulesDefined(
            passes=not problems,
            dry_run=dry_run,
            builtins=[g.gate_id for g in builtins.gates] if builtins is not None else [],
            problems=problems,
            graph_version=graph.version if graph is not None else None,
        )
        if problems:
            if dry_run:
                return out.dump()
            raise InvalidInputError(
                InvalidReason.RULES_INVALID,
                "gates" if problems[0].where.startswith("gates") else problems[0].where,
                f"{len(problems)} problem(s) in the rules; nothing was pinned or bound",
                [p.text() for p in problems],
            )
        if graph is None:
            out.note = "the graph starts empty: its first edit adds an entity typed with a declared class (NON-EMPTY)"
            if dry_run:
                return out.dump()
        out.ontology_sha256 = (
            await self.port.graph.ontologies.pin(check.inline(ontology, turtle=True)[0], format=RdfFormat.TURTLE)
        ).ontology.sha256
        if defs:
            out.gate_set_sha256 = (
                await self.port.graph.gates.register(defs, ontology_sha256=out.ontology_sha256)
            ).gate_set_sha256
        if graph is None:
            created = await self.port.handle(ref).create(
                mode=SchemaMode.STRICT, ontology_sha256=out.ontology_sha256, gate_set_sha256=out.gate_set_sha256
            )
            call.version = out.graph_version = created.version
            out.created = True
            return out.dump()
        call.version = graph.version
        if graph.ontology_sha256 == out.ontology_sha256 and graph.gate_set_sha256 == out.gate_set_sha256:
            out.unchanged = True
            return out.dump()
        try:
            result = await self.port.handle(ref).rules.set(
                expected_version=graph.version,
                ontology_sha256=out.ontology_sha256,
                gate_set_sha256=out.gate_set_sha256,
                clear_gate_set=out.gate_set_sha256 is None and graph.gate_set_sha256 is not None,
                dry_run=dry_run,
            )
        except GateViolationError as error:
            if not dry_run:
                raise
            out.passes = False
            out.audit = Refusal.gates(Refusal.report(error))
            return out.dump()
        call.wrote(result)
        out.graph_version, out.unchanged = result.graph.version, result.unchanged
        return out.dump()
