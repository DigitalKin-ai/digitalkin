"""Configuration and per-call record shared by the parts of the graph toolkit."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

from digitalkin.community.agno.toolkits.graph.refusal import Submission

if TYPE_CHECKING:
    from collections.abc import Mapping

    from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
    from digitalkin.services.graph.client import GateReport, ServerTiming, WriteResult
    from digitalkin.services.graph.rules.views import ViewFile


@dataclass(frozen=True)
class Settings:
    """What the module configured: vocabulary, creation mode, pinned sets, limits.

    ``max_rows`` caps the rows of one ``search`` page, ``max_bytes`` the bytes the toolkit keeps of one answer.
    """

    base: str
    reject_slash: bool
    schema_mode: Literal["open", "strict"]
    ontology_sha: str
    gate_sha: str
    query_sha: str
    views: Mapping[str, ViewFile]
    budget: int
    view_chars: int
    inline_bytes: int
    max_rows: int
    max_bytes: int


@dataclass
class Call:
    """What one tool call learned: the summary, and what a refusal needs to build its patch."""

    op: str
    graph: str | None = None
    scope: str | None = None
    stored_as: str | None = None
    version: int | None = None
    timing: ServerTiming | None = None
    report: GateReport | None = None
    ontology: OntologyIndex | None = None
    role: Literal["admin", "member"] | None = None
    submission: Submission = field(default_factory=Submission)

    def wrote(self, result: WriteResult) -> None:
        """Record a ``WriteResult``.

        Args:
            result: The write result.
        """
        self.version = result.graph.version
        self.timing = result.timing
        self.report = result.gate_report
