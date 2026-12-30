"""Typed shapes of what the graph toolkit hands back to the agent: summaries, refusals, patches, tool outputs."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

Scope = Literal["mission", "user", "organization", "setup"]
Format = Literal["turtle", "ntriples", "nquads", "trig"]


class Shape(BaseModel):
    """Base of every structure sent to the agent; ``dump`` leaves out what is unset."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    def dump(self) -> dict[str, Any]:
        """JSON-ready dict of the shape.

        Returns:
            The fields that are not ``None``, keyed by alias.
        """
        return self.model_dump(mode="json", by_alias=True, exclude_none=True)


class GateCounts(Shape):
    """Gates passed and failed."""

    passed: int
    failed: int


class Summary(Shape):
    """Short account of a call (metadata of the envelope)."""

    operation: str
    graph: str | None = None
    scope: str | None = None
    stored_as: str | None = None
    version: int | None = None
    server_ms: float | None = None
    shard: str | None = None
    gates: GateCounts | None = None


class GateFailure(Shape):
    """One failed gate of a report, with its rows."""

    gate: str
    status: str
    severity: str
    row_count: int
    rows: list[dict[str, Any]] = Field(default_factory=list)
    hints: list[str] = Field(default_factory=list)


class ProblemOut(Shape):
    """A problem attached to one operation of a patch: where it is, the predicate and the value at fault."""

    operation: int | None = None
    field: str | None = None
    predicate: str | None = None
    value: str | None = None
    reason: str
    detail: str
    hints: list[str] = Field(default_factory=list)


class Versions(Shape):
    """Versions of a compare-and-set refusal."""

    expected: int | None = None
    actual: int | None = None


class TripleRef(Shape):
    """A triple named in a patch action."""

    subject: str
    predicate: str
    object: str


class PatchAction(Shape):
    """A correction the agent can apply: the closest term, a datatype, an edge to remove, a missing value..."""

    action: str
    term: str | None = None
    replacement: str | None = Field(default=None, serialization_alias="with")
    alternatives: list[str] | None = None
    value: int | None = None
    then: str | None = None
    how: str | None = None
    triple: TripleRef | None = None
    why: str | None = None
    subject: str | None = None
    predicate: str | None = None
    datatype: str | None = None
    expected: str | None = None
    needs_type: list[str] | None = None
    row: dict[str, Any] | None = None


class RefusalOut(Shape):
    """A refusal as data: family, reason, static message and what the agent can do about it."""

    family: str
    reason: str
    message: str
    detail: str | None = None
    hints: list[str] = Field(default_factory=list)
    closest: dict[str, list[str]] | None = None
    gates: list[GateFailure] | None = None
    problems: list[ProblemOut] | None = None
    versions: Versions | None = None
    patch: list[PatchAction] = Field(default_factory=list)


class Findings(Shape):
    """Failing gates, operation problems and patch actions of a validation."""

    gates: list[GateFailure]
    problems: list[ProblemOut]
    patch: list[PatchAction]


class Written(Shape):
    """Agent view of a write result; a dry run also says whether the write would pass, with the findings if not."""

    graph_version: int
    triples: int
    triples_added: int
    triples_removed: int
    unchanged: bool
    created: bool
    dry_run: bool
    passes: bool | None = None
    warnings: list[GateFailure] | None = None
    findings: Findings | None = None


class Dropped(Shape):
    """Agent view of a drop: the graph is unreachable, its purge runs later."""

    graph: str
    scope: str
    dropped_version: int
    purge_pending: bool


class RuleProblem(Shape):
    """One problem of an ontology or a rule, placed in the text the agent sent."""

    where: str
    line: int | None = None
    column: int | None = None
    excerpt: str | None = None
    problem: str
    fix: str

    def text(self) -> str:
        """One-line rendering for a refusal hint.

        Returns:
            ``where line:column: problem | excerpt | fix``.
        """
        place = f"{self.where} {self.line}:{self.column}" if self.line is not None else self.where
        excerpt = f" | {self.excerpt}" if self.excerpt else ""
        return f"{place}: {self.problem}{excerpt} | fix: {self.fix}"


class RulesDefined(Shape):
    """Agent view of the rules bound to a strict graph, or of their check (``dry_run``)."""

    passes: bool = True
    dry_run: bool = False
    ontology_sha256: str | None = None
    gate_set_sha256: str | None = None
    graph_version: int | None = None
    created: bool = False
    unchanged: bool = False
    builtins: list[str] = Field(default_factory=list)
    problems: list[RuleProblem] = Field(default_factory=list)
    audit: list[GateFailure] | None = None
    note: str | None = None


class Verdict(Shape):
    """Agent view of a validation."""

    verdict: str
    passes: bool
    graph_version: int
    next_version: int
    expected_version_required: bool
    findings: Findings | None = None


class TopTerm(Shape):
    """A class or predicate of the map, with its count."""

    term: str
    count: int


class GraphBrief(Shape):
    """Map entry of one graph."""

    graph_id: str
    graph_uid: str
    scope: str
    version: int
    triples: int
    mode: str
    top_classes: list[TopTerm]
    top_predicates: list[TopTerm]


class QueryParameter(Shape):
    """A parameter of a named query."""

    name: str
    required: bool
    description: str


class NamedQueryBrief(Shape):
    """A named query on offer."""

    query: str
    description: str
    parameters: list[QueryParameter]
    view: bool


class GraphMap(Shape):
    """The graphs the agent can read and the named queries on offer."""

    graphs: list[GraphBrief]
    named_queries: list[NamedQueryBrief]
    not_shown: int | None = None


class GateFamily(Shape):
    """Enforced gates sharing an id prefix."""

    gate: str
    count: int
    severity: str
    pass_when: str
    description: str


class Limits(Shape):
    """Service limits of a graph."""

    max_operations_per_patch: int
    max_query_rows: int
    max_dataset_graphs: int


class LastWriter(Shape):
    """Who committed the head version of a graph, as the service recorded it."""

    user_id: str
    org_role: str | None = None
    mission_id: str | None = None
    at: str | None = None


class GraphSection(Shape):
    """Identity, size and rules of the described graph."""

    graph_id: str
    scope: str
    exists: bool
    version: int
    triples: int
    mode: str
    base: str
    prefixes: str
    iri_policy: str
    limits: Limits | None = None
    last_gates: GateCounts | None = None
    role: str | None = None
    last_writer: LastWriter | None = None


class QueryAnswer(Shape):
    """Result of a query: rows, a boolean, constructed triples, or a rendered view."""

    form: str | None = None
    boolean: bool | None = None
    triples: list[dict[str, str]] | None = None
    variables: list[str] | None = None
    rows: list[dict[str, str]] | None = None
    row_count: int | None = None
    truncated: bool | None = None
    next_page_token: str | None = None


class ViewAnswer(Shape):
    """A view rendered from a named query."""

    view: str
    text: str
    rows: int
    truncated: bool
    sha256: str


class TermReport(Shape):
    """What ``inspect`` knows of one term."""

    input: str
    iri: str | None = None
    sparql: str | None = None
    conforms: bool | None = None
    problem: str | None = None
    hints: list[str] | None = None
    declared: bool | None = None
    closest: list[str] | None = None
    used_as: list[str] | None = None


class QueryCheck(Shape):
    """Verdict of a query check."""

    valid: bool
    form: str | None = None
    variables: list[str] | None = None
    problem: str | None = None
    hints: list[str] | None = None
    refusal: RefusalOut | None = None


class Inspected(Shape):
    """Answer of ``inspect``."""

    terms: list[TermReport]
    query: QueryCheck | None = None
    role: str | None = None
    last_writer: LastWriter | None = None


class Exported(Shape):
    """Answer of ``export_graph``."""

    triple_count: int | None = None
    sha256: str | None = None
    file_id: str | None = None
    text: str | None = None
    truncated: bool | None = None
    marker: str | None = None


class ClassView(Shape):
    """Agent view of a class."""

    class_: str = Field(serialization_alias="class")
    label: str | None = None
    subclass_of: list[str] | None = None
    cardinality: dict[str, str] | None = None


class PropertyView(Shape):
    """Agent view of a property."""

    property: str
    kind: str
    domain: list[str] | None = None
    range: list[str] | None = None
    functional: bool | None = None
    acyclic: bool | None = None


class Slot(Shape):
    """A predicate and the placeholder of its object in an edit skeleton."""

    predicate: str
    object: str


class SkeletonEntity(Shape):
    """An ``add_entities`` item with placeholders."""

    uri: str
    rdf_type: str
    properties: list[Slot]


class EditSkeleton(Shape):
    """A ready ``edit`` payload."""

    add_entities: list[SkeletonEntity]


class Template(Shape):
    """An edit skeleton of one class."""

    class_: str = Field(serialization_alias="class")
    required: list[str]
    optional: list[str]
    edit: EditSkeleton


class Truncation(Shape):
    """What a token budget cut."""

    cut: dict[str, int]
    marker: str


class Description(Shape):
    """Answer of ``describe`` for one graph."""

    graph: GraphSection
    gates: list[GateFamily]
    classes: list[ClassView] = Field(default_factory=list)
    properties: list[PropertyView] = Field(default_factory=list)
    templates: list[Template] = Field(default_factory=list)
    examples: dict[str, str] = Field(default_factory=dict)
    note: str | None = None
    truncated: Truncation | None = None
