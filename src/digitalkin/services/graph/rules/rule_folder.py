"""A rules folder (``gates/``, ``queries/``, ``views/``, ``tests/``): load, validate, replay, pin.

Layout::

    rules/
      gates/<name>.sparql              @kind gate
      queries/<name>.sparql            @kind query
      views/<id>.sparql                @kind view
      views/<id>.template.md           its template (one per view)
      tests/<name>.jsonl               suites (see suites.py)

``RuleFolder.load`` checks everything locally (header, function matrix, forms, templates, suites) and raises on the
first mistake. ``RulePinner.pin`` replays the suites with ``Validate`` and only then registers the gates and the
queries (views included) on the strategy.
"""

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_messages_pb2

from digitalkin.services.graph.graph_strategy import GraphStrategy
from digitalkin.services.graph.rules.sparql_files import Problem, SparqlFile, SparqlFileError, SparqlFileReader
from digitalkin.services.graph.rules.suites import SuiteCase, SuiteReader, SuiteRunner
from digitalkin.services.graph.rules.views import RenderedView, ViewFile, ViewRunner, ViewTemplate


@dataclass(frozen=True, slots=True)
class RuleFolder:
    """A validated rules folder.

    Attributes:
        gates: The gate files.
        queries: The query files.
        views: The views.
        cases: The suite cases, in file order.
    """

    gates: tuple[SparqlFile, ...]
    queries: tuple[SparqlFile, ...]
    views: tuple[ViewFile, ...]
    cases: tuple[SuiteCase, ...]

    MAX_REGISTERED: ClassVar[int] = 64

    @classmethod
    def load(cls, root: Path) -> "RuleFolder":
        """Read and validate a folder (files in name order, so the result does not depend on the filesystem).

        Args:
            root: The folder.

        Returns:
            The validated folder.

        Raises:
            SparqlFileError: The folder is missing or empty, a file is unexpected, or any file is malformed.
        """
        if not root.is_dir():
            raise SparqlFileError(Problem.FOLDER_MISSING, root, 0, "not a folder")
        gates = cls.sparql_files(root / "gates", "gate")
        queries = cls.sparql_files(root / "queries", "query")
        specs = cls.sparql_files(root / "views", "view")
        templates = {
            p.name.removesuffix(".template.md"): p
            for p in cls.listing(root / "views", ".sparql", ".template.md")
            if p.name.endswith(".template.md")
        }
        views = []
        for spec in specs:
            template_path = templates.pop(spec.id, None)
            if template_path is None:
                msg = f"view {spec.id} has no template; expected {root / 'views' / (spec.id + '.template.md')}"
                raise SparqlFileError(Problem.VIEW_NO_TEMPLATE, spec.path, 0, msg)
            text = template_path.read_text(encoding="utf-8")
            template = ViewTemplate.parse(template_path, text, spec.variables, tuple(p.name for p in spec.params))
            views.append(ViewFile(spec, template, hashlib.sha256(text.encode()).hexdigest()))
        for orphan in templates.values():
            raise SparqlFileError(Problem.TEMPLATE_ORPHAN, orphan, 0, "no view with this id in views/")
        cases = [c for p in cls.listing(root / "tests", ".jsonl") for c in SuiteReader.read(p)]
        if not (gates or queries or views or cases):
            raise SparqlFileError(Problem.EMPTY_FOLDER, root, 0, "no gates/, queries/, views/ or tests/ content")
        for label, items in (
            ("gate", [g.id for g in gates]),
            ("query", [q.id for q in queries] + [v.spec.id for v in views]),
        ):
            if len(set(items)) != len(items):
                again = next(i for i in items if items.count(i) > 1)
                raise SparqlFileError(Problem.DUPLICATE_ID, root, 0, f"{label} id {again} is defined twice")
            if len(items) > cls.MAX_REGISTERED:
                raise SparqlFileError(Problem.TOO_MANY, root, 0, f"{len(items)} {label}s, over the 64 per registration")
        return cls(tuple(gates), tuple(queries), tuple(views), tuple(cases))

    @classmethod
    def listing(cls, folder: Path, *suffixes: str) -> list[Path]:
        """List the files of a sub-folder, refusing any visible file of another kind.

        Args:
            folder: The sub-folder (absent = empty).
            suffixes: The accepted file name endings of the folder (``.sparql``, ``.template.md``, ``.jsonl``).

        Returns:
            Every file, sorted by name.

        Raises:
            SparqlFileError: A visible file that does not end with one of the suffixes.
        """
        if not folder.is_dir():
            return []
        found = [p for p in sorted(folder.iterdir()) if not p.name.startswith(".")]
        for path in found:
            if not (path.is_file() and path.name.endswith(suffixes)):
                msg = f"unexpected file in {folder.name}/ (expected *{' or *'.join(suffixes)})"
                raise SparqlFileError(Problem.UNEXPECTED_FILE, path, 0, msg)
        return found

    @classmethod
    def sparql_files(cls, folder: Path, kind: str) -> list[SparqlFile]:
        """Read the ``.sparql`` files of a sub-folder.

        Args:
            folder: The sub-folder.
            kind: The kind it stands for.

        Returns:
            The validated files.
        """
        suffixes = (".sparql", ".template.md") if kind == "view" else (".sparql",)
        return [SparqlFileReader.read(p, kind) for p in cls.listing(folder, *suffixes) if p.suffix == ".sparql"]


@dataclass(frozen=True, slots=True)
class PinnedRules:
    """What a pinning registered.

    Attributes:
        gate_set_sha256: The registered gate set (empty when the folder has no gate); bind it at ``CreateGraph``.
        query_set_sha256: The registered query set (empty when the folder has no query or view).
        views: The views by id.
    """

    gate_set_sha256: str
    query_set_sha256: str
    views: Mapping[str, ViewFile]

    async def render(
        self,
        strategy: GraphStrategy,
        view_id: str,
        graphs: graph_dto_pb2.DatasetGraphs,
        params: Mapping[str, graph_messages_pb2.Term] | None = None,
        *,
        limit: int = 0,
    ) -> RenderedView:
        """Render a pinned view (query run + template, no LLM).

        Args:
            strategy: The strategy the rules were pinned on.
            view_id: The view.
            graphs: The dataset read.
            params: Parameter name to bound term.
            limit: Row limit (0 = the view's ``@max_rows``, else 1000).

        Returns:
            The rendered view.
        """
        return await ViewRunner.run(strategy, self.query_set_sha256, self.views[view_id], graphs, params, limit=limit)


class RulePinner:
    """Pins a rules folder on a graph strategy."""

    @classmethod
    async def pin(
        cls,
        strategy: GraphStrategy,
        folder: RuleFolder,
        replay_on: graph_messages_pb2.GraphRef | None = None,
        ontology_sha256: str = "",
    ) -> PinnedRules:
        """Replay the suites, then register gates and queries.

        Args:
            strategy: The graph strategy.
            folder: The validated folder.
            replay_on: The graph the suites are dry-run against (required when the folder has suites).
            ontology_sha256: The ontology the gates and queries are checked against (empty = open mode).

        Returns:
            The registered sets and the views.

        Raises:
            SuiteFailedError: A suite fails; nothing was registered.
            ValueError: The folder has suites and ``replay_on`` is missing.
        """
        gates = [g.to_gate() for g in folder.gates]
        queries = [q.to_query() for q in (*folder.queries, *(v.spec for v in folder.views))]
        if folder.cases:
            if replay_on is None:
                msg = "the folder has test suites: pass replay_on, the graph they are dry-run against"
                raise ValueError(msg)
            await SuiteRunner.replay(strategy, replay_on, gates, list(folder.cases))
        extra = {"ontology_sha256": ontology_sha256} if ontology_sha256 else {}
        gate_sha = query_sha = ""
        if gates:
            gate_sha = (
                await strategy.register_gates(graph_dto_pb2.RegisterGatesRequest(gates=gates, **extra))
            ).gate_set_sha256
        if queries:
            query_sha = (
                await strategy.register_queries(graph_dto_pb2.RegisterQueriesRequest(queries=queries, **extra))
            ).query_set_sha256
        return PinnedRules(gate_sha, query_sha, {v.spec.id: v for v in folder.views})
