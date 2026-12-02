"""Typed, frozen results and inputs of the knowledge-graph client (no protobuf)."""

import datetime as dt
from typing import Any, Self

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from digitalkin.logger import logger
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
from digitalkin.services.graph.client.patch import Provenance
from digitalkin.services.graph.client.terms import Triple
from digitalkin.services.graph.errors import GraphInvalidRequestError


class GraphModel(BaseModel):
    """Base of every model of the client: frozen, unknown fields refused."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    def __init__(self, **data: Any) -> None:
        """Validate the fields; a ``GraphInvalidRequestError`` of a validator reaches the caller as itself.

        Args:
            **data: The field values.

        Raises:
            GraphInvalidRequestError: A validator refused the values (pydantic would wrap it in a ``ValidationError``).
            ValidationError: A field has the wrong type or is missing.
        """
        try:
            super().__init__(**data)
        except ValidationError as e:
            error = e.errors()[0].get("ctx", {}).get("error")
            if not isinstance(error, GraphInvalidRequestError):
                raise
            # TODO(validate): GRAPH-MODEL-INVALID-REQUEST a bad AclEntry or GraphSelection is GraphInvalidRequestError
            logger.info("[VALIDATE GRAPH-MODEL-INVALID-REQUEST] %s refused: %s", type(self).__name__, error)
            raise error from None


class GraphRef(GraphModel):
    """Address of a graph: a scope kind and a caller-chosen id.

    Attributes:
        scope: The kind of context.
        graph_id: The name of the graph in its context.
        setup_id: A setup other than the caller's own (``SETUP_VERSIONS`` only).
        setup_version_id: One version of a setup (``SETUP_VERSIONS`` only).
    """

    scope: Scope
    graph_id: str
    setup_id: str | None = None
    setup_version_id: str | None = None


class ServerTiming(GraphModel):
    """Server-side timing of a call, in milliseconds."""

    total_ms: float = 0.0
    auth_ms: float = 0.0
    queue_ms: float = 0.0
    exec_ms: float = 0.0
    gates_ms: float = 0.0
    journal_ms: float = 0.0
    shard_id: str = ""


class TermCount(GraphModel):
    """A class or predicate IRI with its usage count."""

    iri: str
    count: int


class GraphStats(GraphModel):
    """Most used classes and predicates of a graph."""

    top_classes: tuple[TermCount, ...] = ()
    top_predicates: tuple[TermCount, ...] = ()
    computed_at: dt.datetime | None = None


class GraphInfo(GraphModel):
    """Metadata of a graph (never its triples).

    Attributes:
        ref: The address of the graph.
        graph_uid: Stable server id, usable in a ``GraphSelection``.
        graph_iri: The graph IRI minted by the server.
        status: The lifecycle state.
        version: The head version.
        triple_count: Triples at the head.
        stored_bytes: Stored size.
        visibility: Who can see the graph.
        schema_mode: ``OPEN`` or ``STRICT``.
        ontology_sha256: The bound ontology, if any.
        gate_set_sha256: The bound custom gate set, if any.
        context_id: The resolved context (``users:...``, ``organizations:...``, ``setup_versions:...``).
        responsible_user_id: The single responsible user.
        organization_id: The owning organization.
        created_by: The creator.
        updated_by: The last writer.
        created_at: Creation time.
        updated_at: Last write time.
        caller_actions: The actions the caller holds on the graph.
        stats: Top classes and predicates, when asked.
    """

    ref: GraphRef
    graph_uid: str
    graph_iri: str
    status: GraphStatus | None
    version: int
    triple_count: int
    stored_bytes: int
    visibility: Visibility | None
    schema_mode: SchemaMode | None
    ontology_sha256: str | None = None
    gate_set_sha256: str | None = None
    context_id: str = ""
    responsible_user_id: str = ""
    organization_id: str = ""
    created_by: str = ""
    updated_by: str = ""
    created_at: dt.datetime | None = None
    updated_at: dt.datetime | None = None
    caller_actions: tuple[GraphAction, ...] = ()
    stats: GraphStats | None = None


class GraphPage(GraphModel):
    """One page of the graph map.

    Attributes:
        graphs: The graphs of the page, most recently updated first.
        total: Graphs the caller can read in all (the page holds at most ``limit`` of them).
    """

    graphs: tuple[GraphInfo, ...] = ()
    total: int = 0


class GraphLimits(GraphModel):
    """Limits that apply to the caller on a graph (0 means unlimited or unknown)."""

    max_triples_per_graph: int = 0
    max_triples_per_organization: int = 0
    max_graphs_per_scope: int = 0
    max_operations_per_patch: int = 0
    max_request_bytes: int = 0
    max_query_timeout_ms: int = 0
    max_query_rows: int = 0
    max_query_bytes: int = 0
    max_import_bytes: int = 0
    chunk_bytes: int = 0
    versions_retained: int = 0
    max_at_version_triples: int = 0
    max_dataset_graphs: int = 0
    max_dataset_triples: int = 0


class OperationProblem(GraphModel):
    """A problem attached to one operation of a patch.

    Attributes:
        operation_index: The operation at fault, when known.
        reason: The ``GraphErrorReason`` name.
        message: Human-readable explanation.
        hints: Corrective suggestions.
    """

    operation_index: int | None = None
    reason: str
    message: str = ""
    hints: tuple[str, ...] = ()


class GateDefinition(GraphModel):
    """A SPARQL gate: a check that runs on writes, imports or audits.

    Attributes:
        gate_id: The gate id.
        sparql: The SPARQL ``SELECT`` or ``ASK`` of the gate.
        version: Free-form version label.
        pass_when: What the query must return for the gate to pass.
        stages: When the gate runs.
        graph_patterns: Graph patterns the gate applies to.
        max_rows: Rows kept in a verdict, 1 to 50 (``None``: 20).
        severity: ``BLOCKING`` (the default) refuses the write.
        description: Human-readable purpose.
        builtin: Whether the gate ships with the service.
        scope_class: How much of the graph the gate reads (``None``: ``LOCAL`` with ``$focus``, else ``GLOBAL``).
        budget_ms: Time budget, 1 to 30 000 ms (``None``: 250, 1000 or 10 000 ms by scope class).
        sparql_sha256: Hash of the query text.
    """

    gate_id: str
    sparql: str = ""
    version: str = ""
    pass_when: GatePassRule | None = None
    stages: tuple[GateStage, ...] = ()
    graph_patterns: tuple[str, ...] = ()
    max_rows: int | None = None
    severity: GateSeverity | None = None
    description: str = ""
    builtin: bool = False
    scope_class: GateScopeClass | None = None
    budget_ms: int | None = None
    sparql_sha256: str | None = None


class GateVerdict(GraphModel):
    """Outcome of one gate on one write."""

    gate_id: str
    version: str = ""
    status: GateStatus | None = None
    severity: GateSeverity | None = None
    row_count: int = 0
    rows: tuple[dict[str, Any], ...] = ()
    hints: tuple[str, ...] = ()
    elapsed_ms: float = 0.0
    delta_only: bool = False
    over_budget: bool = False
    sparql_sha256: str | None = None
    scope_class: GateScopeClass | None = None


class GateReport(GraphModel):
    """Verdicts of the gates that ran on a write.

    Attributes:
        passed: Whether no blocking gate failed.
        verdicts: One verdict per gate.
        gate_set_sha256: The custom gate set that ran.
        hints: Corrective suggestions.
        evaluated_at: When the gates ran.
        ontology_sha256: The ontology the gates came from.
        truncated: Whether the report was cut.
        call_gates: Gates sent with the call.
    """

    passed: bool
    verdicts: tuple[GateVerdict, ...] = ()
    gate_set_sha256: str = ""
    hints: tuple[str, ...] = ()
    evaluated_at: dt.datetime | None = None
    ontology_sha256: str | None = None
    truncated: bool = False
    call_gates: tuple[GateDefinition, ...] = ()

    @property
    def failed(self) -> tuple[GateVerdict, ...]:
        """The verdicts that failed or errored."""
        return tuple(v for v in self.verdicts if v.status in {GateStatus.FAIL, GateStatus.GATE_ERROR})


class VersionInfo(GraphModel):
    """One entry of the version history."""

    version: int
    kind: VersionKind | None = None
    patch_id: str = ""
    author_user_id: str = ""
    author_role: OrgRole | None = None
    mission_id: str | None = None
    setup_version_id: str | None = None
    task_id: str | None = None
    triples_added: int = 0
    triples_removed: int = 0
    triple_count_after: int = 0
    content_sha256: str | None = None
    idempotency_key: str | None = None
    committed_at: dt.datetime | None = None
    snapshot: bool = False
    label: str | None = None
    commit_id: str | None = None
    provenance: Provenance | None = None
    receipt: GateReport | None = None


class WriteResult(GraphModel):
    """Outcome of a write (patch, load, restore, rules).

    Attributes:
        graph: The graph after the write (``graph.version`` is the new head).
        triples_added: Triples added.
        triples_removed: Triples removed.
        operations_skipped: Operations that changed nothing.
        unchanged: Whether the write changed nothing (no new version).
        dry_run: Whether nothing was written.
        next_version: The version the write mints (or would mint).
        gate_report: Verdicts of the gates.
        version_info: The minted version.
        idempotent_replay: Whether the stored result of an earlier identical call was returned.
        created: Whether the write created the graph.
        timing: Server timing.
    """

    graph: GraphInfo
    triples_added: int = 0
    triples_removed: int = 0
    operations_skipped: int = 0
    unchanged: bool = False
    dry_run: bool = False
    next_version: int = 0
    gate_report: GateReport | None = None
    version_info: VersionInfo | None = None
    idempotent_replay: bool = False
    created: bool = False
    timing: ServerTiming | None = None

    @property
    def version(self) -> int:
        """The head version after the write."""
        return self.graph.version


class BatchResult(GraphModel):
    """Outcome of an all-or-nothing batch.

    Attributes:
        commit_id: The shared commit id.
        results: One result per write, in call order.
        idempotent_replay: Whether the stored result of an earlier identical call was returned.
        timing: Server timing.
    """

    commit_id: str | None = None
    results: tuple[WriteResult, ...] = ()
    idempotent_replay: bool = False
    timing: ServerTiming | None = None


class ValidationResult(GraphModel):
    """Outcome of a dry run or an audit (a failing verdict is a result, not an error).

    Attributes:
        verdict: ``WOULD_PASS``, ``WOULD_FAIL``, ``AUDIT_PASS`` or ``AUDIT_FAIL``.
        report: Verdicts of the gates.
        operation_problems: Problems attached to single operations.
        graph_version: The head the check ran against.
        next_version: The version a write would mint.
        expected_version_required: Whether the graph needs ``expected_version`` to be written.
        timing: Server timing.
    """

    verdict: ValidationVerdict | None = None
    report: GateReport | None = None
    operation_problems: tuple[OperationProblem, ...] = ()
    graph_version: int = 0
    next_version: int = 0
    expected_version_required: bool = False
    timing: ServerTiming | None = None

    @property
    def ok(self) -> bool:
        """Whether the verdict is ``WOULD_PASS`` or ``AUDIT_PASS``."""
        return self.verdict in {ValidationVerdict.WOULD_PASS, ValidationVerdict.AUDIT_PASS}


class OntologyRef(GraphModel):
    """A pinned ontology."""

    sha256: str
    ontology_iri: str = ""
    triple_count: int = 0
    organization_id: str = ""
    pinned_at: dt.datetime | None = None


class Ontology(GraphModel):
    """A pinned ontology with its serialized content, when asked."""

    ref: OntologyRef
    content: bytes = b""


class PinResult(GraphModel):
    """Outcome of pinning an ontology."""

    ontology: OntologyRef
    already_pinned: bool = False


class AclEntry(GraphModel):
    """One right granted on a graph, to exactly one subject.

    Attributes:
        user_id: A user subject (``users:...``).
        org_id: An organization subject (``organizations:...``).
        role: An organization-role subject.
        action: The granted action.
        entry_id: Server id of the entry.
        granted_by: Who granted it.
        granted_at: When.
        state: Whether the entry is in force.
        revoked_by: Who revoked it.
        revoked_at: When.
        origin: How the entry was created.
        origin_id: Id of the origin (rule, delegation).
    """

    user_id: str | None = None
    org_id: str | None = None
    role: OrgRole | None = None
    action: GraphAction
    entry_id: str | None = None
    granted_by: str | None = None
    granted_at: dt.datetime | None = None
    state: AclEntryState | None = None
    revoked_by: str | None = None
    revoked_at: dt.datetime | None = None
    origin: AclEntryOrigin | None = None
    origin_id: str | None = None

    @model_validator(mode="after")
    def _one_subject(self) -> Self:
        """Check that exactly one subject is set.

        Returns:
            The entry.

        Raises:
            GraphInvalidRequestError: Zero or several subjects.
        """
        if sum(s is not None for s in (self.user_id, self.org_id, self.role)) != 1:
            msg = "an ACL entry needs exactly one of user_id, org_id or role"
            raise GraphInvalidRequestError(msg)
        return self


class ResponsibleChange(GraphModel):
    """A change of the responsible user."""

    previous_user_id: str
    responsible_user_id: str
    reason: ResponsibleChangeReason | None = None
    changed_by: str | None = None
    changed_at: dt.datetime | None = None
    previous_graph_id: str | None = None


class GraphAcl(GraphModel):
    """Access control of a graph."""

    ref: GraphRef
    visibility: Visibility | None = None
    entries: tuple[AclEntry, ...] = ()
    acl_version: int = 0
    updated_by: str = ""
    updated_at: dt.datetime | None = None
    responsible_user_id: str = ""
    responsible_history: tuple[ResponsibleChange, ...] = ()
    revoked_entries: tuple[AclEntry, ...] = ()
    revoked_total: int = 0
    responsible_changes_total: int = 0


class AclHistoryEvent(GraphModel):
    """One change of a graph's ACL: an entry, a responsible change or a visibility change."""

    occurred_at: dt.datetime | None = None
    entry: AclEntry | None = None
    responsible_change: ResponsibleChange | None = None
    visibility_change: Visibility | None = None
    changed_by: str | None = None
    acl_version: int = 0


class GraphDetails(GraphModel):
    """A graph with the optional parts asked for."""

    graph: GraphInfo
    limits: GraphLimits | None = None
    acl: GraphAcl | None = None
    last_gate_report: GateReport | None = None
    ontology: OntologyRef | None = None


class DropResult(GraphModel):
    """Outcome of a drop (the purge is asynchronous)."""

    ref: GraphRef
    dropped_version: int
    purge_pending: bool = False


class SnapshotResult(GraphModel):
    """Outcome of a snapshot."""

    version: VersionInfo
    snapshot_id: str = ""
    file_id: str | None = None


class QueryParameter(GraphModel):
    """A parameter of a named query."""

    name: str
    kind: QueryParameterKind | None = None
    datatype: str | None = None
    required: bool = False
    description: str = ""


class NamedQuery(GraphModel):
    """A registered, parameterized SPARQL query."""

    query_id: str
    sparql: str = ""
    version: str = ""
    parameters: tuple[QueryParameter, ...] = ()
    description: str = ""
    budget_ms: int | None = None
    form: QueryForm | None = None
    sparql_sha256: str | None = None


class QuerySet(GraphModel):
    """A named query set: its content hash and its first page of queries (``NamedQueries.list`` reads all)."""

    query_set_sha256: str
    queries: tuple[NamedQuery, ...] = ()


class GateSet(GraphModel):
    """A gate set: its hash and its first page of gates (``Gates.list`` reads all)."""

    gate_set_sha256: str | None = None
    gates: tuple[GateDefinition, ...] = ()


class GraphVersionRead(GraphModel):
    """A graph version a query read."""

    ref: GraphRef | None = None
    graph_iri: str = ""
    version: int = 0
    past_version: bool = False
    graph_uid: str = ""
    responsible_user_id: str = ""


class QueryHeader(GraphModel):
    """First frame of a query: its form, variables and what was read."""

    form: QueryForm | None = None
    variables: tuple[str, ...] = ()
    graphs_read: tuple[GraphVersionRead, ...] = ()
    ontology_included: bool = False


class QueryTrailer(GraphModel):
    """Totals of a query, summed over its pages.

    Attributes:
        row_count: Rows delivered.
        bytes: Bytes read.
        truncated: Whether the result stops before its end (a cap, or no way to continue).
        truncated_by: The cap that stopped it.
        next_page_token: Cursor of the rest of the result, when it continues past the rows delivered.
        timing: Timing of the last page.
        billed_cpu_ms: CPU billed over all pages.
    """

    row_count: int = 0
    bytes: int = 0
    truncated: bool = False
    truncated_by: TruncationReason | None = None
    next_page_token: str | None = None
    timing: ServerTiming | None = None
    billed_cpu_ms: float = 0.0


class DiffHeader(GraphModel):
    """First frame of a diff."""

    graph: GraphInfo
    from_version: int = 0
    to_version: int = 0


class DiffTrailer(GraphModel):
    """Last frame of a diff."""

    added_count: int = 0
    removed_count: int = 0
    versions_merged: int = 0
    timing: ServerTiming | None = None


class Change(GraphModel):
    """One triple of a diff."""

    kind: ChangeKind
    triple: Triple


class ExportHeader(GraphModel):
    """First frame of an export."""

    graph: GraphInfo
    format: RdfFormat | None = None
    version: int = 0


class ExportTrailer(GraphModel):
    """Last frame of an export: integrity data of the document."""

    total_chunks: int = 0
    total_bytes: int = 0
    sha256: str = ""
    triple_count: int = 0
    file_id: str | None = None
    timing: ServerTiming | None = None


class GraphSelection(GraphModel):
    """A dataset picked from the graph map instead of named graph by graph.

    Attributes:
        scopes: Scopes to read (at least one).
        graph_uids: Narrow to these graphs (``GraphInfo.graph_uid``).
        prefix: Narrow to ``graph_id`` values starting with this prefix.
        responsible_user_ids: Narrow to graphs of these users.
    """

    scopes: tuple[Scope, ...]
    graph_uids: tuple[str, ...] = ()
    prefix: str = ""
    responsible_user_ids: tuple[str, ...] = ()

    @model_validator(mode="after")
    def _has_scope(self) -> Self:
        """Check that a scope is selected.

        Returns:
            The selection.

        Raises:
            GraphInvalidRequestError: No scope.
        """
        if not self.scopes:
            msg = "a graph selection needs at least one scope"
            raise GraphInvalidRequestError(msg)
        return self


class FileRef(GraphModel):
    """A document held by the Filesystem service, loaded by reference.

    Attributes:
        file_id: The Filesystem file id.
    """

    file_id: str


class VersionedGraph(GraphModel):
    """A graph read at a past version (``GraphHandle.at``), for queries.

    Attributes:
        ref: The address of the graph.
        version: The version to read.
    """

    ref: GraphRef
    version: int
