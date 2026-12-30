"""Structured refusals: what the graph said, in data, with a patch the agent can apply."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.community.agno.toolkits.graph.models import (
    GateCounts,
    GateFailure,
    PatchAction,
    ProblemOut,
    RefusalOut,
    TripleRef,
    Versions,
)
from digitalkin.community.agno.toolkits.graph.text import Clip, InvalidInputError
from digitalkin.logger import logger
from digitalkin.services.graph.client import GateStatus
from digitalkin.services.graph.client.codec import GraphCodec
from digitalkin.services.graph.errors import (
    BatchError,
    DatasetTooLargeError,
    DefinitionInvalidError,
    GateViolationError,
    GraphAlreadyExistsError,
    GraphInvalidRequestError,
    GraphNotFoundError,
    GraphPermissionError,
    GraphServiceError,
    GraphTransportError,
    GraphUnsupportedError,
    IdempotencyKeyReusedError,
    OntologyError,
    QueryRefusedError,
    QuotaExceededError,
    RdfDocumentError,
    VersionConflictError,
    VersionNotRestorableError,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
    from digitalkin.services.graph.client import GateReport, OperationProblem


@dataclass
class Submission:
    """What the agent tried to write, as short names, to build patches from.

    Attributes:
        adds: ``(subject, predicate, object)`` added, as short names; literal objects are flagged in ``literals``.
        literals: Indexes of ``adds`` whose object is a literal.
        types: Subject to its declared classes.
    """

    adds: list[tuple[str, str, str]] = field(default_factory=list)
    literals: set[int] = field(default_factory=set)
    types: dict[str, list[str]] = field(default_factory=dict)


class Refusal:
    """Turns a graph refusal into agent data. Messages are static: graph values only ever appear in ``data``."""

    FAMILIES: tuple[tuple[type[GraphServiceError], str, str], ...] = (
        (GateViolationError, "gate_violation", "A blocking gate failed; nothing was written."),
        (VersionConflictError, "version_conflict", "The graph version is not the one expected; nothing was written."),
        (QueryRefusedError, "query_refused", "The query was refused."),
        (DatasetTooLargeError, "dataset_too_large", "The selected graphs are too large to read in one query."),
        (QuotaExceededError, "quota", "A size or quota limit is exceeded; nothing was written."),
        (GraphNotFoundError, "not_found", "The graph, query or version was not found."),
        (GraphAlreadyExistsError, "already_exists", "A graph with this name already exists."),
        (GraphPermissionError, "permission", "The caller is not allowed to do this on this graph."),
        (OntologyError, "ontology", "The ontology does not fit this graph."),
        (DefinitionInvalidError, "definition_invalid", "A rule definition is refused."),
        (RdfDocumentError, "document", "The document does not parse or holds no triple."),
        (IdempotencyKeyReusedError, "idempotency", "The idempotency key was already used by another request."),
        (VersionNotRestorableError, "version_not_restorable", "The version cannot be restored."),
        (BatchError, "batch", "A batch item is refused."),
    )

    @classmethod
    def family(cls, error: GraphServiceError) -> tuple[str, str]:
        """Family and static message of a graph error.

        Args:
            error: The error.

        Returns:
            ``(family, message)``.
        """
        return next(
            ((f, m) for c, f, m in cls.FAMILIES if isinstance(error, c)),
            ("refused", "The graph service refused the call."),
        )

    @classmethod
    def local(cls, error: InvalidInputError) -> RefusalOut:
        """Refusal of an input rejected before any call.

        Args:
            error: The input error.

        Returns:
            The structured refusal.
        """
        return RefusalOut(
            family="invalid_input",
            reason=error.reason,
            message=f"Invalid input in '{error.field}' ({error.reason}); nothing was written.",
            detail=Clip.text(str(error)),
            hints=[Clip.text(h) for h in error.hints],
            problems=error.problems or None,
        )

    @classmethod
    def simple(cls, family: str, reason: str, message: str, hints: list[str] | None = None) -> RefusalOut:
        """A refusal produced by the toolkit itself.

        Args:
            family: The family name.
            reason: Machine-readable reason.
            message: Static message (no graph value).
            hints: Corrective suggestions.

        Returns:
            The structured refusal.
        """
        return RefusalOut(family=family, reason=reason, message=message, hints=hints or [])

    @classmethod
    def failure(cls, error: Exception) -> RefusalOut:
        """Refusal of a call that did not reach a verdict: the request, the configuration or the transport failed.

        Each family tells the agent what to do next: fix its input, give up on the feature, ask for access, retry
        later, or stop retrying.

        Args:
            error: A ``GraphInvalidRequestError``, ``GraphUnsupportedError`` (or ``NotImplementedError``),
                ``GraphTransportError`` or any unexpected exception.

        Returns:
            The structured refusal.
        """
        if isinstance(error, GraphInvalidRequestError):
            out = cls.simple(
                "invalid_input",
                "INVALID_REQUEST",
                "The request breaks a rule of the graph service; nothing was written. Fix the input before resending.",
                ["the rule is in `detail`; change the arguments it names"],
            )
        elif isinstance(error, GraphUnsupportedError | NotImplementedError):
            out = cls.simple(
                "unsupported",
                "UNSUPPORTED",
                "This service configuration does not support this call; do not retry it.",
                ["use another protocol, or ask the operator to enable the feature"],
            )
        elif isinstance(error, GraphTransportError):
            if error.code in {"PERMISSION_DENIED", "UNAUTHENTICATED"}:
                out = cls.simple(
                    "permission",
                    error.code,
                    "The caller has no access to the graph service for this call; do not retry it.",
                    ["the operator must grant access"],
                )
            elif error.code == "NOT_FOUND":
                # TODO(validate): GRAPH-TOOLKIT-TRANSPORT-NOT-FOUND a bare NOT_FOUND status (file relay) is not_found
                logger.info("[VALIDATE GRAPH-TOOLKIT-TRANSPORT-NOT-FOUND] NOT_FOUND status -> not_found")
                out = cls.simple(
                    "not_found",
                    error.reason or error.code,
                    "The graph service did not find what the call names; retrying the same call will not help.",
                    ["check the file_id with the Filesystem service, or call describe to list your graphs"],
                )
            elif error.retryable:
                out = cls.simple(
                    "unavailable",
                    error.reason or error.code,
                    "The graph service is temporarily unavailable; retry later.",
                    [f"status: {error.code}"],
                )
            else:
                out = cls.simple(
                    "service_failure",
                    error.reason or error.code,
                    "The graph service could not complete the call; retrying the same call will not help.",
                    [f"status: {error.code}"],
                )
        else:
            # TODO(validate): GRAPH-TOOLKIT-ERROR-FAMILY a failed call is refused per error family, not as "retry later"
            logger.info("[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY] %s -> unavailable", type(error).__name__)
            return cls.simple(
                "unavailable",
                "UNAVAILABLE",
                "The graph service failed; retry later.",
                [f"error type: {type(error).__name__}"],
            )
        # TODO(validate): GRAPH-TOOLKIT-ERROR-FAMILY a failed call is refused per error family, not as "retry later"
        logger.info("[VALIDATE GRAPH-TOOLKIT-ERROR-FAMILY] %s -> %s", type(error).__name__, out.family)
        out.detail = Clip.text(str(error))
        return out

    @classmethod
    def build(
        cls,
        error: GraphServiceError,
        ontology: OntologyIndex | None = None,
        submission: Submission | None = None,
        *,
        report: GateReport | None = None,
        problems: Sequence[OperationProblem] | None = None,
    ) -> RefusalOut:
        """Structured refusal with hints, closest terms, gate rows and patches.

        Args:
            error: The graph error.
            ontology: The graph ontology, when known, to build patches.
            submission: What the agent tried to write.
            report: The gate report, when it did not come with ``error`` (a failed dry run).
            problems: Per-operation problems, when they did not come with ``error``.

        Returns:
            The refusal with family, reason, message, detail, hints, closest, gates, problems, versions and patch.
        """
        family, message = cls.family(error)
        out = RefusalOut(
            family=family,
            reason=error.reason_name,
            message=message,
            detail=Clip.text(error.message),
            hints=[Clip.text(h) for h in error.hints],
            closest={Clip.text(t): [Clip.text(c) for c in cs] for t, cs in error.did_you_mean.items()},
            gates=cls.gates(report or cls.report(error)),
            problems=[
                ProblemOut(
                    operation=p.operation_index,
                    reason=p.reason,
                    detail=Clip.text(p.message),
                    hints=[Clip.text(h) for h in p.hints],
                )
                for p in (problems if problems is not None else cls.problems(error))
            ],
        )
        if error.expected_version is not None or error.actual_version is not None:
            out.versions = Versions(expected=error.expected_version, actual=error.actual_version)
        out.patch = Patches.propose(error, out, ontology, submission or Submission())
        return out

    @staticmethod
    def report(error: GraphServiceError) -> GateReport | None:
        """The gate report an error carries.

        Args:
            error: The graph error.

        Returns:
            The report, or ``None``.
        """
        return GraphCodec.report_from_proto(error.gate_report) if error.gate_report is not None else None

    @staticmethod
    def problems(error: GraphServiceError) -> list[OperationProblem]:
        """The per-operation problems an error carries.

        Args:
            error: The graph error.

        Returns:
            The problems.
        """
        return [GraphCodec.problem_from_proto(p) for p in error.operation_problems]

    @classmethod
    def gates(cls, report: GateReport | None) -> list[GateFailure]:
        """Rows of the failing gates of a report.

        Args:
            report: The gate report, or ``None``.

        Returns:
            One entry per failed gate: id, severity, row count, clipped rows, hints.
        """
        if report is None:
            return []
        return [
            GateFailure(
                gate=v.gate_id,
                status=v.status.name if v.status is not None else "",
                severity=v.severity.name if v.severity is not None else "",
                row_count=v.row_count,
                rows=[Clip.data(r) for r in v.rows],
                hints=[Clip.text(h) for h in v.hints],
            )
            for v in report.failed
        ]

    @classmethod
    def counts(cls, report: GateReport | None) -> GateCounts:
        """Gates passed and failed.

        Args:
            report: The gate report, or ``None``.

        Returns:
            The counts.
        """
        if report is None:
            return GateCounts(passed=0, failed=0)
        passed = sum(1 for v in report.verdicts if v.status == GateStatus.PASS)
        return GateCounts(passed=passed, failed=len(report.verdicts) - passed)


class Patches:
    """Concrete corrections built from refusal content, the ontology and what was submitted."""

    @classmethod
    def short(cls, text: str, ontology: OntologyIndex | None) -> str:
        """Short form of a gate-row value such as ``<kin://kg/step_a>``.

        Args:
            text: Row text.
            ontology: The ontology (gives the base IRI).

        Returns:
            The text without angle brackets and base IRI.
        """
        value = text.strip()
        if value.startswith("<") and value.endswith(">"):
            value = value[1:-1]
        return ontology.local(value) if ontology is not None else value

    @classmethod
    def propose(
        cls, error: GraphServiceError, data: RefusalOut, ontology: OntologyIndex | None, sub: Submission
    ) -> list[PatchAction]:
        """Build the patch list of a refusal.

        Args:
            error: The graph error.
            data: The refusal built so far (closest terms and failing gates).
            ontology: The graph ontology, when known.
            sub: What the agent tried to write.

        Returns:
            Actions: ``replace_term``, ``use_datatype``, ``remove_edge``, ``add_value``, ``set_expected_version``...
        """
        patch = [
            PatchAction(action="replace_term", term=term, replacement=candidates[0], alternatives=candidates[1:])
            for term, candidates in (data.closest or {}).items()
            if candidates
        ]
        if isinstance(error, VersionConflictError):
            if error.actual_version is not None:
                patch.append(
                    PatchAction(
                        action="set_expected_version",
                        value=error.actual_version,
                        then="describe or validate, then retry",
                    )
                )
            else:
                patch.append(
                    PatchAction(action="read_version_first", how="call validate or describe to get graph_version")
                )
        elif isinstance(error, DatasetTooLargeError):
            patch.append(PatchAction(action="narrow_read", how="query fewer graphs, add a LIMIT, or use a named query"))
        elif isinstance(error, QuotaExceededError):
            patch.append(
                PatchAction(
                    action="split_or_import",
                    how="send fewer operations per edit, or load bulk data with import_graph",
                )
            )
        elif isinstance(error, QueryRefusedError) and error.reason == graph_enums_pb2.QUERY_RESULT_TOO_LARGE:
            patch.append(
                PatchAction(action="add_limit", how="add LIMIT to the query or pass limit and page with page_token")
            )
        gates = data.gates or []
        if gates and ontology is not None:
            patch.extend(cls.gate_patches(gates, ontology, sub))
        return patch

    @classmethod
    def gate_patches(cls, gates: list[GateFailure], ontology: OntologyIndex, sub: Submission) -> list[PatchAction]:
        """Corrections for the built-in gates of the service that failed (ids and rows as the service sends them).

        Args:
            gates: The failing gates.
            ontology: The graph ontology.
            sub: What the agent tried to write.

        Returns:
            Patch actions.
        """
        out: list[PatchAction] = []
        for name, build in (
            ("ACYCLIC", cls.cycle),
            ("CARDINALITY", cls.required),
            ("RANGE", cls.range_),
            ("FUNCTIONAL", cls.functional),
            ("SCHEMA-DOMAIN", cls.domain),
            ("CLOSED-VOCAB", cls.vocabulary),
        ):
            rows = [r for g in gates if g.gate.split(":")[0] == name for r in g.rows]
            if any(g.gate.split(":")[0] == name for g in gates):
                out.extend(build(rows, ontology, sub))
        return out

    @classmethod
    def cycle(cls, rows: list[dict[str, Any]], ontology: OntologyIndex, sub: Submission) -> list[PatchAction]:
        """Edges to remove to break a cycle: the submitted edges of acyclic properties that close it.

        Args:
            rows: Rows of the failing gate (the nodes of the cycle).
            ontology: The graph ontology.
            sub: What the agent tried to write.

        Returns:
            ``remove_edge`` actions.
        """
        acyclic = {ontology.local(p) for p, i in ontology.props.items() if i.acyclic}
        nodes = {cls.short(v, ontology) for r in rows for v in r.values()}
        edges = [a for a in sub.adds if a[1] in acyclic]
        closing = [a for a in edges if a[0] in nodes and a[2] in nodes] or edges
        return [
            PatchAction(action="remove_edge", triple=TripleRef(subject=s, predicate=p, object=o), why="closes a cycle")
            for s, p, o in closing
        ]

    @classmethod
    def required(cls, rows: list[dict[str, Any]], ontology: OntologyIndex, sub: Submission) -> list[PatchAction]:
        """Values to add where a minimum or exact cardinality lacks values.

        Args:
            rows: Rows of the failing gate (``s`` is the node, ``kind`` min / max / exact).
            ontology: The graph ontology.
            sub: What the agent tried to write.

        Returns:
            ``add_value`` actions.
        """
        lacking = [r for r in rows if cls.number(r.get("count")) < cls.number(r.get("limit"))]
        return cls.missing(ontology, sub, [r.get("s", "") for r in lacking]) if lacking else []

    @staticmethod
    def number(text: object) -> int:
        """The integer of a row value such as ``"2"^^xsd:integer``.

        Args:
            text: The row value.

        Returns:
            The integer, 0 when there is none.
        """
        found = re.search(r"-?\d+", str(text))
        return int(found.group()) if found else 0

    @classmethod
    def range_(cls, rows: list[dict[str, Any]], ontology: OntologyIndex, sub: Submission) -> list[PatchAction]:  # ruff: ignore[unused-class-method-argument]
        """The datatype or class a value must have.

        Args:
            rows: Rows of the failing gate (``s``, ``p``, ``o``, ``range``).
            ontology: The graph ontology.
            sub: What the agent tried to write.

        Returns:
            ``use_datatype`` / ``use_class`` actions.
        """
        out: list[PatchAction] = []
        for r in rows:
            focus = cls.short(r.get("s", ""), ontology)
            prop = cls.short(r.get("p", ""), ontology)
            info = ontology.props.get(ontology.base + prop) if prop else None
            if info is not None and info.range:
                out.append(
                    PatchAction(
                        action="use_datatype" if info.range[0].startswith(ontology.XSD) else "use_class",
                        subject=focus,
                        predicate=prop,
                        expected=ontology.local(info.range[0]),
                    )
                )
        return out

    @classmethod
    def functional(cls, rows: list[dict[str, Any]], ontology: OntologyIndex, sub: Submission) -> list[PatchAction]:  # ruff: ignore[unused-class-method-argument]
        """Replace, not add, the value of a functional property.

        Args:
            rows: Rows of the failing gate.
            ontology: The graph ontology.
            sub: What the agent tried to write.

        Returns:
            ``replace_value`` actions.
        """
        return [
            PatchAction(
                action="replace_value",
                row=r,
                how="remove the old value in remove_triples, then add the new one in the same edit",
            )
            for r in rows
        ]

    @classmethod
    def domain(cls, rows: list[dict[str, Any]], ontology: OntologyIndex, sub: Submission) -> list[PatchAction]:  # ruff: ignore[unused-class-method-argument]
        """The class a subject must have to carry a property.

        Args:
            rows: Rows of the failing gate (``s``, ``p``, ``domain``).
            ontology: The graph ontology.
            sub: What the agent tried to write.

        Returns:
            ``type_subject`` actions.
        """
        out: list[PatchAction] = []
        for r in rows:
            info = ontology.props.get(ontology.base + cls.short(r.get("p", ""), ontology))
            out.append(
                PatchAction(
                    action="type_subject",
                    subject=cls.short(r.get("s", ""), ontology),
                    needs_type=[ontology.local(d) for d in info.domain] if info else [],
                )
            )
        return out

    @classmethod
    def vocabulary(
        cls,
        rows: list[dict[str, Any]],  # ruff: ignore[unused-class-method-argument]
        ontology: OntologyIndex,
        sub: Submission,
    ) -> list[PatchAction]:
        """The closest declared names of the submitted undeclared predicates and types.

        Args:
            rows: Rows of the failing gate.
            ontology: The graph ontology.
            sub: What the agent tried to write.

        Returns:
            ``replace_term`` actions.
        """
        known = {ontology.local(i) for i in (*ontology.classes, *ontology.props)}
        out: list[PatchAction] = []
        for _, p, o in sub.adds:
            for name in (p, o) if p == "rdf:type" else (p,):
                if name not in known and not name.startswith(("rdf:", "rdfs:", "owl:", "xsd:")):
                    near = ontology.closest(name)
                    out.append(
                        PatchAction(
                            action="replace_term",
                            term=name,
                            replacement=near[0] if near else None,
                            alternatives=near[1:],
                        )
                    )
        return out

    @classmethod
    def missing(cls, ontology: OntologyIndex, sub: Submission, focus: list[str]) -> list[PatchAction]:
        """Required values missing on the submitted entities.

        Args:
            ontology: The graph ontology.
            sub: What the agent tried to write.
            focus: Row ``focus`` values of the cardinality gate.

        Returns:
            ``add_value`` actions, one per missing predicate.
        """
        out: list[PatchAction] = []
        wanted = {cls.short(f, ontology) for f in focus}
        for subject, classes in sub.types.items():
            if wanted and subject not in wanted:
                continue
            have = {p for s, p, _ in sub.adds if s == subject}
            for klass in classes:
                for prop in ontology.required_for(ontology.base + klass):
                    name = ontology.local(prop)
                    info = ontology.props.get(prop)
                    if name not in have:
                        out.append(
                            PatchAction(
                                action="add_value",
                                subject=subject,
                                predicate=name,
                                datatype=ontology.local(info.range[0]) if info and info.range else None,
                            )
                        )
        return out


class Hints:
    """Reasons that the toolkit words itself."""

    @staticmethod
    def schema_locked() -> RefusalOut:
        """Refusal of ``schema`` on a graph whose ontology is pinned.

        Returns:
            The structured refusal.
        """
        return Refusal.simple(
            "gate_violation",
            "SCHEMA_LOCKED",
            "The ontology of this graph is pinned (strict mode); schema cannot change it.",
            ["call describe to read the pinned ontology and write data with edit; change the rules with define_rules"],
        )

    @staticmethod
    def drop(reason: str) -> list[str]:
        """What to do after a refused ``drop_graph``.

        Args:
            reason: The ``GraphErrorReason`` name.

        Returns:
            The hint of the reason, or none.
        """
        hint = {
            "GRAPH_NOT_FOUND": "no such graph in this scope: call describe without graph_id to list your graphs",
            "GRAPH_PURGING": "the graph is already dropped and being purged: nothing is left to delete",
            "VERSION_CONFLICT": "the graph changed since you read it: call describe, check it, then retry its version",
            "NOT_RESPONSIBLE": "only the graph's responsible or an organization admin can delete an organization graph",
            "ROLE_DENIED": "your role may not delete this graph: ask an organization admin to do it",
        }.get(reason)
        return [hint] if hint is not None else []

    @staticmethod
    def regex_terms(sparql: str) -> list[str]:
        """Names of the ``kg:`` classes (after ``a``) and predicates (after a subject or ``;``) a query uses.

        Args:
            sparql: Query text.

        Returns:
            The bare names, sorted.
        """
        name = r"kg:([A-Za-z_][\w-]*)"
        found = re.findall(rf"\ba\s+{name}", sparql)
        found += re.findall(rf"(?:\?\w+|kg:[\w-]+|<[^>]+>|\])\s+\^?{name}[+*?]?(?=\s)", sparql)
        found += re.findall(rf";\s*\^?{name}", sparql)
        return sorted(set(found))
