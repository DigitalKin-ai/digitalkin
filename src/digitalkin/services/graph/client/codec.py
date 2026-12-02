"""Conversions between the client models and ``agentic_mesh_protocol.graph.v1`` messages.

This is the only module of the client that builds or reads protobuf messages.
"""

import datetime as dt
import math
import uuid
from collections.abc import Iterable, Sequence
from typing import Any, TypeVar

from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from google.protobuf import json_format
from google.protobuf.timestamp_pb2 import Timestamp

from digitalkin.services.graph.client import models as m
from digitalkin.services.graph.client.enums import (
    AclEntryOrigin,
    AclEntryState,
    ChangeKind,
    GatePassRule,
    GateScopeClass,
    GateSeverity,
    GateStage,
    GateStatus,
    GraphAction,
    GraphStatus,
    OrgRole,
    QueryForm,
    QueryParameterKind,
    RdfFormat,
    ResponsibleChangeReason,
    SchemaMode,
    Scope,
    TruncationReason,
    ValidationVerdict,
    VersionKind,
    Visibility,
)
from digitalkin.services.graph.client.patch import (
    AddTriple,
    Patch,
    Provenance,
    RemoveMatching,
    RemoveTriple,
    ReplaceValues,
)
from digitalkin.services.graph.client.terms import IRI, BlankNode, Literal, Term, Triple
from digitalkin.services.graph.errors import GraphServiceError

_E = TypeVar("_E")


class GraphCodec:  # ruff: ignore[too-many-public-methods]
    """Proto to model and model to proto conversions of the graph service."""

    @staticmethod
    def enum(kind: type[_E], value: int) -> _E | None:
        """Convert a proto enum number; 0 (``*_UNSPECIFIED``) gives ``None``.

        Args:
            kind: The Python enum.
            value: The proto number.

        Returns:
            The member, or ``None``.
        """
        return kind(value) if value else None  # type: ignore[call-arg]

    @staticmethod
    def when(present: bool, stamp: Timestamp) -> dt.datetime | None:  # ruff: ignore[boolean-type-hint-positional-argument]
        """Convert a timestamp when its field is set.

        Args:
            present: Whether the field is set.
            stamp: The timestamp.

        Returns:
            A timezone-aware UTC datetime, or ``None``.
        """
        return stamp.ToDatetime(tzinfo=dt.UTC) if present else None

    # ------------------------------------------------------------------ terms

    @staticmethod
    def term_to_proto(term: Term) -> graph_messages_pb2.Term:
        """Convert a term.

        Args:
            term: The term.

        Returns:
            The proto term.
        """
        if isinstance(term, IRI):
            return graph_messages_pb2.Term(iri=term.value)
        if isinstance(term, BlankNode):
            return graph_messages_pb2.Term(blank_node=term.label)
        return graph_messages_pb2.Term(
            literal=graph_messages_pb2.Literal(
                lexical=term.lexical, datatype=term.datatype, language=term.language, direction=term.direction
            )
        )

    @staticmethod
    def term_from_proto(term: graph_messages_pb2.Term) -> Term | None:
        """Convert a term; an empty term (an unbound variable) gives ``None``.

        ``xsd:string`` and ``rdf:langString`` are normalized to an empty datatype.

        Args:
            term: The proto term.

        Returns:
            The term, or ``None`` when unbound.
        """
        kind = term.WhichOneof("value")
        if kind == "iri":
            return IRI(term.iri)
        if kind == "blank_node":
            return BlankNode(term.blank_node)
        if kind == "literal":
            lit = term.literal
            xsd = Literal.XSD
            datatype = "" if lit.language or lit.datatype in {f"{xsd}string", ""} else lit.datatype
            return Literal(
                lit.lexical, lang=lit.language or None, direction=lit.direction or None, datatype=datatype or None
            )
        return None

    @classmethod
    def triple_to_proto(cls, triple: Triple) -> graph_messages_pb2.Triple:
        """Convert a triple.

        Args:
            triple: The triple.

        Returns:
            The proto triple.
        """
        return graph_messages_pb2.Triple(
            subject=cls.term_to_proto(triple.subject),
            predicate=cls.term_to_proto(triple.predicate),
            object=cls.term_to_proto(triple.object),
        )

    @classmethod
    def triple_from_proto(cls, triple: graph_messages_pb2.Triple) -> Triple:
        """Convert a triple.

        Args:
            triple: The proto triple.

        Returns:
            The triple.
        """
        return Triple.model_validate({
            "subject": cls.term_from_proto(triple.subject),
            "predicate": cls.term_from_proto(triple.predicate),
            "object": cls.term_from_proto(triple.object),
        })

    @classmethod
    def row_from_proto(cls, variables: Iterable[str], solution: graph_dto_pb2.Solution) -> dict[str, Term]:
        """Convert a solution; unbound variables are left out.

        Args:
            variables: The header variables.
            solution: The solution.

        Returns:
            The row.
        """
        row: dict[str, Term] = {}
        for name, value in zip(variables, solution.values, strict=False):
            term = cls.term_from_proto(value)
            if term is not None:
                row[name] = term
        return row

    # ------------------------------------------------------------------ requests

    @staticmethod
    def ref_to_proto(ref: m.GraphRef) -> graph_messages_pb2.GraphRef:
        """Convert a graph address.

        Args:
            ref: The address.

        Returns:
            The proto ref.
        """
        return graph_messages_pb2.GraphRef(
            scope=ref.scope.name, graph_id=ref.graph_id, setup_id=ref.setup_id, setup_version_id=ref.setup_version_id
        )

    @staticmethod
    def ref_from_proto(ref: graph_messages_pb2.GraphRef) -> m.GraphRef:
        """Convert a graph address.

        Args:
            ref: The proto ref.

        Returns:
            The address.
        """
        target = ref.WhichOneof("setup_target")
        return m.GraphRef(
            scope=Scope(ref.scope),
            graph_id=ref.graph_id,
            setup_id=ref.setup_id if target == "setup_id" else None,
            setup_version_id=ref.setup_version_id if target == "setup_version_id" else None,
        )

    @classmethod
    def patch_to_proto(cls, patch: Patch) -> graph_messages_pb2.PatchBody:
        """Convert a patch.

        Args:
            patch: The patch.

        Returns:
            The proto patch body.
        """
        if patch.update:
            return graph_messages_pb2.PatchBody(sparql_update=patch.update)
        ops: list[graph_messages_pb2.PatchOperation] = []
        for op in patch.operations:
            if isinstance(op, AddTriple):
                ops.append(graph_messages_pb2.PatchOperation(add=cls.triple_to_proto(op.triple)))
            elif isinstance(op, RemoveTriple):
                ops.append(graph_messages_pb2.PatchOperation(remove=cls.triple_to_proto(op.triple)))
            elif isinstance(op, RemoveMatching):
                pattern = graph_messages_pb2.TriplePattern()
                if op.subject is not None:
                    pattern.subject.CopyFrom(cls.term_to_proto(op.subject))
                if op.predicate is not None:
                    pattern.predicate.CopyFrom(cls.term_to_proto(op.predicate))
                if op.object is not None:
                    pattern.object.CopyFrom(cls.term_to_proto(op.object))
                ops.append(graph_messages_pb2.PatchOperation(remove_matching=pattern))
            elif isinstance(op, ReplaceValues):
                ops.append(
                    graph_messages_pb2.PatchOperation(
                        replace_values=graph_messages_pb2.ReplaceValues(
                            subject=cls.term_to_proto(op.subject),
                            predicate=cls.term_to_proto(op.predicate),
                            values=[cls.term_to_proto(v) for v in op.values],
                        )
                    )
                )
        return graph_messages_pb2.PatchBody(operations=ops)

    @staticmethod
    def provenance_to_proto(provenance: Provenance | None) -> graph_messages_pb2.WriteProvenance:
        """Convert a provenance.

        Args:
            provenance: The provenance, if any.

        Returns:
            The proto provenance (empty when ``None``).
        """
        if provenance is None:
            return graph_messages_pb2.WriteProvenance()
        return graph_messages_pb2.WriteProvenance(model=provenance.model, reasoning_ref=provenance.reasoning_ref)

    @staticmethod
    def gate_to_proto(gate: m.GateDefinition) -> graph_messages_pb2.GateDefinition:
        """Convert a gate definition.

        Args:
            gate: The gate.

        Returns:
            The proto gate.
        """
        return graph_messages_pb2.GateDefinition(
            gate_id=gate.gate_id,
            version=gate.version,
            sparql=gate.sparql,
            pass_when=gate.pass_when.name if gate.pass_when else None,
            stages=[s.name for s in gate.stages],
            graph_patterns=list(gate.graph_patterns),
            max_rows=gate.max_rows,
            severity=gate.severity.name if gate.severity else None,
            description=gate.description,
            scope_class=gate.scope_class.name if gate.scope_class else None,
            budget_ms=gate.budget_ms,
        )

    @staticmethod
    def named_query_to_proto(query: m.NamedQuery) -> graph_messages_pb2.NamedQuery:
        """Convert a named query.

        Args:
            query: The query.

        Returns:
            The proto query.
        """
        return graph_messages_pb2.NamedQuery(
            query_id=query.query_id,
            version=query.version,
            sparql=query.sparql,
            parameters=[
                graph_messages_pb2.QueryParameter(
                    name=p.name,
                    kind=p.kind.name if p.kind else None,
                    datatype=p.datatype,
                    required=p.required,
                    description=p.description,
                )
                for p in query.parameters
            ],
            description=query.description,
            budget_ms=query.budget_ms,
            form=query.form.name if query.form else None,
        )

    @staticmethod
    def acl_entry_to_proto(entry: m.AclEntry) -> graph_messages_pb2.AclEntry:
        """Convert an ACL entry.

        Args:
            entry: The entry.

        Returns:
            The proto entry.
        """
        return graph_messages_pb2.AclEntry(
            action=entry.action.name,
            user_id=entry.user_id,
            org_id=entry.org_id,
            role=entry.role.name if entry.role is not None else None,
        )

    @staticmethod
    def binding_to_proto(name: str, value: Term) -> graph_messages_pb2.Binding:
        """Convert a variable binding.

        Args:
            name: The variable name.
            value: The bound term.

        Returns:
            The proto binding.
        """
        return graph_messages_pb2.Binding(name=name, value=GraphCodec.term_to_proto(value))

    @staticmethod
    def pagination(offset: int, limit: int) -> pagination_pb2.PaginationRequest:
        """Build a page request.

        Args:
            offset: Items to skip.
            limit: Page size.

        Returns:
            The proto pagination request.
        """
        return pagination_pb2.PaginationRequest(offset=offset, limit=limit)

    # ------------------------------------------------------------------ results

    @staticmethod
    def timing_from_proto(timing: graph_messages_pb2.ServerTiming) -> m.ServerTiming:
        """Convert server timing.

        Args:
            timing: The proto timing.

        Returns:
            The timing.
        """
        return m.ServerTiming(
            total_ms=timing.total_ms,
            auth_ms=timing.auth_ms,
            queue_ms=timing.queue_ms,
            exec_ms=timing.exec_ms,
            gates_ms=timing.gates_ms,
            journal_ms=timing.journal_ms,
            shard_id=timing.shard_id,
        )

    @classmethod
    def info_from_proto(cls, info: graph_messages_pb2.GraphInfo) -> m.GraphInfo:
        """Convert graph metadata.

        Args:
            info: The proto info.

        Returns:
            The info.
        """
        return m.GraphInfo(
            ref=cls.ref_from_proto(info.ref),
            graph_uid=info.graph_uid,
            graph_iri=info.graph_iri,
            status=cls.enum(GraphStatus, info.status),
            version=info.version,
            triple_count=info.triple_count,
            stored_bytes=info.stored_bytes,
            visibility=cls.enum(Visibility, info.visibility),
            schema_mode=cls.enum(SchemaMode, info.schema_mode),
            ontology_sha256=info.ontology_sha256 if info.HasField("ontology_sha256") else None,
            gate_set_sha256=info.gate_set_sha256 if info.HasField("gate_set_sha256") else None,
            context_id=info.context_id,
            responsible_user_id=info.responsible_user_id,
            organization_id=info.organization_id,
            created_by=info.created_by,
            updated_by=info.updated_by,
            created_at=cls.when(info.HasField("created_at"), info.created_at),
            updated_at=cls.when(info.HasField("updated_at"), info.updated_at),
            caller_actions=tuple(GraphAction(a) for a in info.caller_actions if a),
            stats=(
                m.GraphStats(
                    top_classes=tuple(m.TermCount(iri=t.iri, count=t.count) for t in info.stats.top_classes),
                    top_predicates=tuple(m.TermCount(iri=t.iri, count=t.count) for t in info.stats.top_predicates),
                    computed_at=cls.when(info.stats.HasField("computed_at"), info.stats.computed_at),
                )
                if info.HasField("stats")
                else None
            ),
        )

    @staticmethod
    def limits_from_proto(limits: graph_messages_pb2.GraphLimits) -> m.GraphLimits:
        """Convert limits.

        Args:
            limits: The proto limits.

        Returns:
            The limits.
        """
        return m.GraphLimits.model_validate({f.name: v for f, v in limits.ListFields()})

    @staticmethod
    def problem_from_proto(problem: graph_messages_pb2.OperationProblem) -> m.OperationProblem:
        """Convert an operation problem.

        Args:
            problem: The proto problem.

        Returns:
            The problem.
        """
        return m.OperationProblem(
            operation_index=problem.operation_index if problem.HasField("operation_index") else None,
            reason=GraphServiceError.name_of(problem.reason),
            message=problem.message,
            hints=tuple(problem.hints),
        )

    @classmethod
    def gate_from_proto(cls, gate: graph_messages_pb2.GateDefinition) -> m.GateDefinition:
        """Convert a gate definition.

        Args:
            gate: The proto gate.

        Returns:
            The gate.
        """
        return m.GateDefinition(
            gate_id=gate.gate_id,
            sparql=gate.sparql,
            version=gate.version,
            pass_when=cls.enum(GatePassRule, gate.pass_when),
            stages=tuple(GateStage(s) for s in gate.stages if s),
            graph_patterns=tuple(gate.graph_patterns),
            max_rows=gate.max_rows if gate.HasField("max_rows") else None,
            severity=cls.enum(GateSeverity, gate.severity),
            description=gate.description,
            builtin=gate.builtin,
            scope_class=cls.enum(GateScopeClass, gate.scope_class),
            budget_ms=gate.budget_ms if gate.HasField("budget_ms") else None,
            sparql_sha256=gate.sparql_sha256 if gate.HasField("sparql_sha256") else None,
        )

    @classmethod
    def report_from_proto(cls, report: graph_messages_pb2.GateReport) -> m.GateReport:
        """Convert a gate report.

        Args:
            report: The proto report.

        Returns:
            The report.
        """

        def verdict(v: graph_messages_pb2.GateVerdict) -> m.GateVerdict:
            return m.GateVerdict(
                gate_id=v.gate_id,
                version=v.version,
                status=cls.enum(GateStatus, v.status),
                severity=cls.enum(GateSeverity, v.severity),
                row_count=v.row_count,
                rows=tuple(json_format.MessageToDict(r) for r in v.rows),
                hints=tuple(v.hints),
                elapsed_ms=v.elapsed_ms,
                delta_only=v.delta_only,
                over_budget=v.over_budget,
                sparql_sha256=v.sparql_sha256 if v.HasField("sparql_sha256") else None,
                scope_class=cls.enum(GateScopeClass, v.scope_class),
            )

        return m.GateReport(
            passed=report.passed,
            verdicts=tuple(verdict(v) for v in report.verdicts),
            gate_set_sha256=report.gate_set_sha256,
            hints=tuple(report.hints),
            evaluated_at=cls.when(report.HasField("evaluated_at"), report.evaluated_at),
            ontology_sha256=report.ontology_sha256 if report.HasField("ontology_sha256") else None,
            truncated=report.truncated,
            call_gates=tuple(cls.gate_from_proto(g) for g in report.call_gates),
        )

    @classmethod
    def version_from_proto(cls, v: graph_messages_pb2.VersionInfo) -> m.VersionInfo:
        """Convert a version entry.

        Args:
            v: The proto version.

        Returns:
            The version.
        """
        return m.VersionInfo(
            version=v.version,
            kind=cls.enum(VersionKind, v.kind),
            patch_id=v.patch_id,
            author_user_id=v.author_user_id,
            author_role=cls.enum(OrgRole, v.author_role),
            mission_id=v.mission_id if v.HasField("mission_id") else None,
            setup_version_id=v.setup_version_id if v.HasField("setup_version_id") else None,
            task_id=v.task_id if v.HasField("task_id") else None,
            triples_added=v.triples_added,
            triples_removed=v.triples_removed,
            triple_count_after=v.triple_count_after,
            content_sha256=v.content_sha256 if v.HasField("content_sha256") else None,
            idempotency_key=v.idempotency_key if v.HasField("idempotency_key") else None,
            committed_at=cls.when(v.HasField("committed_at"), v.committed_at),
            snapshot=v.snapshot,
            label=v.label if v.HasField("label") else None,
            commit_id=v.commit_id if v.HasField("commit_id") else None,
            provenance=(
                Provenance(
                    model=v.provenance.model if v.provenance.HasField("model") else None,
                    reasoning_ref=v.provenance.reasoning_ref if v.provenance.HasField("reasoning_ref") else None,
                )
                if v.HasField("provenance")
                else None
            ),
            receipt=cls.report_from_proto(v.receipt) if v.HasField("receipt") else None,
        )

    @classmethod
    def write_from_proto(cls, r: graph_messages_pb2.WriteResult) -> m.WriteResult:
        """Convert a write result.

        Args:
            r: The proto result.

        Returns:
            The result.
        """
        return m.WriteResult(
            graph=cls.info_from_proto(r.graph),
            triples_added=r.triples_added,
            triples_removed=r.triples_removed,
            operations_skipped=r.operations_skipped,
            unchanged=r.unchanged,
            dry_run=r.dry_run,
            next_version=r.next_version,
            gate_report=cls.report_from_proto(r.gate_report) if r.HasField("gate_report") else None,
            version_info=cls.version_from_proto(r.version) if r.HasField("version") else None,
            idempotent_replay=r.idempotent_replay,
            created=r.created,
            timing=cls.timing_from_proto(r.timing) if r.HasField("timing") else None,
        )

    @classmethod
    def batch_from_proto(cls, r: graph_dto_pb2.BatchResult) -> m.BatchResult:
        """Convert a batch result.

        Args:
            r: The proto result.

        Returns:
            The result.
        """
        return m.BatchResult(
            commit_id=r.commit_id if r.HasField("commit_id") else None,
            results=tuple(cls.write_from_proto(w) for w in r.results),
            idempotent_replay=r.idempotent_replay,
            timing=cls.timing_from_proto(r.timing) if r.HasField("timing") else None,
        )

    @classmethod
    def validation_from_proto(cls, r: graph_dto_pb2.ValidationResult) -> m.ValidationResult:
        """Convert a validation result.

        Args:
            r: The proto result.

        Returns:
            The result.
        """
        return m.ValidationResult(
            verdict=cls.enum(ValidationVerdict, r.verdict),
            report=cls.report_from_proto(r.report) if r.HasField("report") else None,
            operation_problems=tuple(cls.problem_from_proto(p) for p in r.operation_problems),
            graph_version=r.graph_version,
            next_version=r.next_version,
            expected_version_required=r.expected_version_required,
            timing=cls.timing_from_proto(r.timing) if r.HasField("timing") else None,
        )

    @classmethod
    def acl_entry_from_proto(cls, e: graph_messages_pb2.AclEntry) -> m.AclEntry:
        """Convert an ACL entry.

        Args:
            e: The proto entry.

        Returns:
            The entry.
        """
        subject = e.WhichOneof("subject")
        return m.AclEntry(
            user_id=e.user_id if subject == "user_id" else None,
            org_id=e.org_id if subject == "org_id" else None,
            role=OrgRole(e.role) if subject == "role" else None,
            action=GraphAction(e.action),
            entry_id=e.entry_id if e.HasField("entry_id") else None,
            granted_by=e.granted_by if e.HasField("granted_by") else None,
            granted_at=cls.when(e.HasField("granted_at"), e.granted_at),
            state=cls.enum(AclEntryState, e.state),
            revoked_by=e.revoked_by if e.HasField("revoked_by") else None,
            revoked_at=cls.when(e.HasField("revoked_at"), e.revoked_at),
            origin=cls.enum(AclEntryOrigin, e.origin),
            origin_id=e.origin_id if e.HasField("origin_id") else None,
        )

    @classmethod
    def responsible_from_proto(cls, c: graph_messages_pb2.ResponsibleChange) -> m.ResponsibleChange:
        """Convert a responsible change.

        Args:
            c: The proto change.

        Returns:
            The change.
        """
        return m.ResponsibleChange(
            previous_user_id=c.previous_user_id,
            responsible_user_id=c.responsible_user_id,
            reason=cls.enum(ResponsibleChangeReason, c.reason),
            changed_by=c.changed_by if c.HasField("changed_by") else None,
            changed_at=cls.when(c.HasField("changed_at"), c.changed_at),
            previous_graph_id=c.previous_graph_id if c.HasField("previous_graph_id") else None,
        )

    @classmethod
    def acl_from_proto(cls, acl: graph_messages_pb2.GraphAcl) -> m.GraphAcl:
        """Convert a graph ACL.

        Args:
            acl: The proto ACL.

        Returns:
            The ACL.
        """
        return m.GraphAcl(
            ref=cls.ref_from_proto(acl.ref),
            visibility=cls.enum(Visibility, acl.visibility),
            entries=tuple(cls.acl_entry_from_proto(e) for e in acl.entries),
            acl_version=acl.acl_version,
            updated_by=acl.updated_by,
            updated_at=cls.when(acl.HasField("updated_at"), acl.updated_at),
            responsible_user_id=acl.responsible_user_id,
            responsible_history=tuple(cls.responsible_from_proto(c) for c in acl.responsible_history),
            revoked_entries=tuple(cls.acl_entry_from_proto(e) for e in acl.revoked_entries),
            revoked_total=acl.revoked_total,
            responsible_changes_total=acl.responsible_changes_total,
        )

    @classmethod
    def history_from_proto(cls, e: graph_messages_pb2.AclHistoryEvent) -> m.AclHistoryEvent:
        """Convert an ACL history event.

        Args:
            e: The proto event.

        Returns:
            The event.
        """
        change = e.WhichOneof("change")
        return m.AclHistoryEvent(
            occurred_at=cls.when(e.HasField("occurred_at"), e.occurred_at),
            entry=cls.acl_entry_from_proto(e.entry) if change == "entry" else None,
            responsible_change=cls.responsible_from_proto(e.responsible_change)
            if change == "responsible_change"
            else None,
            visibility_change=cls.enum(Visibility, e.visibility_change) if change == "visibility_change" else None,
            changed_by=e.changed_by if e.HasField("changed_by") else None,
            acl_version=e.acl_version,
        )

    @classmethod
    def ontology_from_proto(cls, o: graph_messages_pb2.OntologyRef) -> m.OntologyRef:
        """Convert a pinned ontology reference.

        Args:
            o: The proto reference.

        Returns:
            The reference.
        """
        return m.OntologyRef(
            sha256=o.sha256,
            ontology_iri=o.ontology_iri,
            triple_count=o.triple_count,
            organization_id=o.organization_id,
            pinned_at=cls.when(o.HasField("pinned_at"), o.pinned_at),
        )

    @classmethod
    def details_from_proto(cls, d: graph_dto_pb2.GraphDetails) -> m.GraphDetails:
        """Convert graph details.

        Args:
            d: The proto details.

        Returns:
            The details.
        """
        return m.GraphDetails(
            graph=cls.info_from_proto(d.graph),
            limits=cls.limits_from_proto(d.limits) if d.HasField("limits") else None,
            acl=cls.acl_from_proto(d.acl) if d.HasField("acl") else None,
            last_gate_report=cls.report_from_proto(d.last_gate_report) if d.HasField("last_gate_report") else None,
            ontology=cls.ontology_from_proto(d.ontology) if d.HasField("ontology") else None,
        )

    @classmethod
    def named_query_from_proto(cls, q: graph_messages_pb2.NamedQuery) -> m.NamedQuery:
        """Convert a named query.

        Args:
            q: The proto query.

        Returns:
            The query.
        """
        return m.NamedQuery(
            query_id=q.query_id,
            sparql=q.sparql,
            version=q.version,
            parameters=tuple(
                m.QueryParameter(
                    name=p.name,
                    kind=cls.enum(QueryParameterKind, p.kind),
                    datatype=p.datatype if p.HasField("datatype") else None,
                    required=p.required,
                    description=p.description,
                )
                for p in q.parameters
            ),
            description=q.description,
            budget_ms=q.budget_ms if q.HasField("budget_ms") else None,
            form=cls.enum(QueryForm, q.form),
            sparql_sha256=q.sparql_sha256 if q.HasField("sparql_sha256") else None,
        )

    @classmethod
    def query_header_from_proto(cls, h: graph_dto_pb2.QueryHeader) -> m.QueryHeader:
        """Convert a query header.

        Args:
            h: The proto header.

        Returns:
            The header.
        """
        return m.QueryHeader(
            form=cls.enum(QueryForm, h.form),
            variables=tuple(h.variables),
            graphs_read=tuple(
                m.GraphVersionRead(
                    ref=cls.ref_from_proto(g.ref) if g.HasField("ref") else None,
                    graph_iri=g.graph_iri,
                    version=g.version,
                    past_version=g.past_version,
                    graph_uid=g.graph_uid,
                    responsible_user_id=g.responsible_user_id,
                )
                for g in h.graphs_read
            ),
            ontology_included=h.ontology_included,
        )

    @classmethod
    def change_from_proto(cls, t: graph_messages_pb2.Triple, kind: ChangeKind) -> m.Change:
        """Convert one triple of a diff page.

        Args:
            t: The proto triple.
            kind: Added or removed.

        Returns:
            The change.
        """
        return m.Change(kind=kind, triple=cls.triple_from_proto(t))

    @staticmethod
    def truncation(reason: int) -> TruncationReason | None:
        """Convert a truncation reason.

        Args:
            reason: The proto number.

        Returns:
            The member, or ``None``.
        """
        return TruncationReason(reason) if reason else None

    @staticmethod
    def visibility(value: Visibility | None) -> str | None:
        """Convert an optional visibility to its proto name.

        Args:
            value: The visibility, or ``None``.

        Returns:
            The name (``None`` lets the server choose).
        """
        return value.name if value is not None else None

    # ------------------------------------------------------------------ query plumbing

    @staticmethod
    def key(value: str | None) -> str:
        """Return the idempotency key of a call: the caller's, or a fresh UUIDv4.

        Args:
            value: The key the caller passed, if any.

        Returns:
            The key.
        """
        return value or str(uuid.uuid4())

    @staticmethod
    def timeout_ms(timeout: float | None) -> int | None:
        """Convert a timeout in seconds to whole milliseconds (at least 1).

        Args:
            timeout: Seconds, or ``None``.

        Returns:
            Milliseconds, or ``None``.
        """
        return None if timeout is None else max(1, math.ceil(timeout * 1000))

    @classmethod
    def set_dataset(cls, request: Any, over: "Sequence[Any] | m.GraphSelection") -> None:
        """Set the dataset of a ``QueryRequest`` or a ``RunNamedQueryRequest``.

        Args:
            request: The request.
            over: Handles or versioned graphs (named graphs), or a ``GraphSelection``.
        """
        if isinstance(over, m.GraphSelection):
            request.readable.CopyFrom(
                graph_dto_pb2.GraphFilter(
                    scopes=[s.name for s in over.scopes],
                    graph_uids=list(over.graph_uids),
                    graph_id_prefix=over.prefix or None,
                    responsible_user_ids=list(over.responsible_user_ids),
                )
            )
            return
        graphs = []
        for item in over:
            versioned = isinstance(item, m.VersionedGraph)
            graphs.append(
                graph_messages_pb2.DatasetGraph(
                    ref=cls.ref_to_proto(item.ref),
                    at_version=item.version if versioned else None,
                )
            )
        request.graphs.CopyFrom(graph_dto_pb2.DatasetGraphs(graphs=graphs))
