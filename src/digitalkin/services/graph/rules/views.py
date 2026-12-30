"""Views: a named query plus a logic-less template, rendered by algorithm (no LLM, no token).

A view is ``views/<id>.sparql`` (``@kind view``, a SELECT with an explicit top-level ``ORDER BY``) and
``views/<id>.template.md``. The SDK runs the query (``RunNamedQuery``), then fills the template with the rows:
the same data, version and template always give the same text, byte for byte.

Template language (everything is computed in the query: ``BIND``, ``IF``, ``GROUP_CONCAT``):

* ``{{name}}``: a column of the current row, a group column inside ``{{#group}}``, or a parameter value. Text is
  inserted as is (no escaping); an unbound column is the empty string.
* ``{{#rows}} ... {{/rows}}``: repeats for every row (of the view, or of the current group).
* ``{{#group by=col}} ... {{/group}}``: repeats for every run of consecutive rows sharing the value of ``col``
  (sort the query by ``col`` first). Inside, ``{{col}}`` is the section value and ``{{#rows}}`` the section rows.
  A group may hold a group on another column. Rows and groups cannot be nested in ``{{#rows}}``.
* A block tag alone on its line removes the whole line.
* Tree convention: the query flattens the tree in depth-first order and returns an integer column ``depth``
  (0 = root); ``{{indent}}`` (inside ``{{#rows}}``) is two spaces per level, which Markdown reads as nested lists.
  The variable name ``indent`` is reserved.
* No conditions, no computation. Anything else between ``{{ }}`` is refused at registration.

Beyond the row limit (default 1000) the view stops after the last row that fits and ends with a ``tronqué`` line.
"""

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_messages_pb2

from digitalkin.exceptions import DigitalKinError
from digitalkin.services.graph.client import (
    IRI,
    BlankNode,
    GraphHandle,
    GraphSelection,
    KnowledgeGraph,
    Literal,
    Term,
    TermLike,
    VersionedGraph,
)
from digitalkin.services.graph.client.terms import Terms
from digitalkin.services.graph.graph_strategy import GraphStrategy
from digitalkin.services.graph.rules.sparql_files import Problem, SparqlFile, SparqlFileError


class ViewRenderError(DigitalKinError, ValueError):
    """The rows cannot be rendered (for example a ``depth`` that is not a non-negative integer)."""


class TemplateNode:
    """A node of a parsed template."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class TextNode(TemplateNode):
    """Literal template text."""

    text: str


@dataclass(frozen=True, slots=True)
class VarNode(TemplateNode):
    """A variable.

    Attributes:
        source: ``r`` (row column), ``g`` (group column) or ``p`` (parameter).
        name: The name; ``" indent"`` (with its space, so no column collides) is the computed indentation of a row.
    """

    source: str
    name: str


@dataclass(frozen=True, slots=True)
class BlockNode(TemplateNode):
    """A ``rows`` or ``group`` loop."""

    kind: str
    by: str
    body: list[TemplateNode]


@dataclass(frozen=True, slots=True)
class ViewTemplate:
    """A parsed template.

    Attributes:
        nodes: The syntax tree.
        indent: The template uses ``{{indent}}``.
    """

    nodes: list[TemplateNode]
    indent: bool

    TAG: ClassVar[re.Pattern[str]] = re.compile(
        r"(?P<sa>^[ \t]*\{\{[ \t]*(?P<sb>[#/][^{}\n]*?)[ \t]*\}\}[ \t]*(?:\n|\Z))|\{\{(?P<t>[^{}\n]*)\}\}", re.MULTILINE
    )
    NAME: ClassVar[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
    GROUP: ClassVar[re.Pattern[str]] = re.compile(r"^#group\s+by=([A-Za-z_][A-Za-z0-9_]*)$")

    @staticmethod
    def line_of(text: str, offset: int) -> int:
        """Give the 1-based line of an offset.

        Args:
            text: The template text.
            offset: A character offset.

        Returns:
            The line number.
        """
        return text.count("\n", 0, offset) + 1

    @classmethod
    def parse(cls, path: Path, text: str, variables: tuple[str, ...], params: tuple[str, ...]) -> "ViewTemplate":
        """Parse and check a template against the query it renders.

        Args:
            path: The template file (for errors).
            text: The template text.
            variables: The SELECT variables of the view query.
            params: The parameter names of the view.

        Returns:
            The parsed template.

        Raises:
            SparqlFileError: Unbalanced or unsupported tag, unknown variable, column used out of its scope.
        """
        root: list[TemplateNode] = []
        stack: list[BlockNode] = []
        out = root
        uses_indent = False
        pos = 0
        for m in [*cls.TAG.finditer(text), None]:
            literal = text[pos : len(text) if m is None else m.start()]
            cls.check_braces(path, text, pos, literal, m)
            if literal:
                out.append(TextNode(literal))
            if m is None:
                break
            pos = m.end()
            tag = (m.group("sb") or m.group("t")).strip()
            line = cls.line_of(text, m.start())
            if tag.startswith("#"):
                block = cls.open_block(path, line, tag, variables, stack)
                out.append(block)
                stack.append(block)
                out = block.body
            elif tag.startswith("/"):
                if not stack or stack[-1].kind != tag[1:]:
                    msg = (
                        f"{{{{{tag}}}}} closes nothing" if not stack else f"{{{{{tag}}}}} but {stack[-1].kind} is open"
                    )
                    raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, line, msg)
                stack.pop()
                out = stack[-1].body if stack else root
            elif cls.NAME.match(tag):
                node = cls.variable(path, line, tag, variables, params, stack)
                uses_indent = uses_indent or node.name == " indent"
                out.append(node)
            else:
                msg = f"{{{{{tag}}}}} is not supported: no conditions, no computation; compute it in the query"
                raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, line, msg)
        if stack:
            msg = f"{{{{#{stack[-1].kind}}}}} is never closed"
            raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, cls.line_of(text, len(text)), msg)
        return cls(root, uses_indent)

    @classmethod
    def check_braces(cls, path: Path, text: str, pos: int, literal: str, tag: re.Match[str] | None) -> None:
        """Refuse braces that are not part of a tag.

        Args:
            path: The template file.
            text: The template text.
            pos: Offset of ``literal`` in ``text``.
            literal: The text between two tags.
            tag: The tag that follows, if any.

        Raises:
            SparqlFileError: ``TEMPLATE_SYNTAX``.
        """
        msg = "unbalanced or unsupported braces; a tag is {{name}}, {{#rows}}, {{#group by=col}}"
        if "{{" in literal or "}}" in literal:
            stray = min(i for i in (literal.find("{{"), literal.find("}}")) if i >= 0)
            raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, cls.line_of(text, pos + stray), msg)
        if tag is not None and (literal.endswith("{") or text.startswith("}", tag.end())):
            raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, cls.line_of(text, tag.start()), msg)

    @classmethod
    def open_block(
        cls, path: Path, line: int, tag: str, variables: tuple[str, ...], stack: list[BlockNode]
    ) -> BlockNode:
        """Check and build the opening of a ``rows`` or ``group`` block.

        Args:
            path: The template file.
            line: Line of the tag.
            tag: The tag text (``#rows``, ``#group by=col``).
            variables: The SELECT variables.
            stack: The open blocks.

        Returns:
            The block.

        Raises:
            SparqlFileError: Not a rows or group tag, nested in rows, unknown or repeated group column.
        """
        found = cls.GROUP.match(tag)
        if tag != "#rows" and found is None:
            msg = (
                "a group is written {{#group by=column}}"
                if tag.startswith("#group")
                else f"{{{{{tag}}}}} is not supported: no conditions, compute it in the query"
            )
            raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, line, msg)
        if any(b.kind == "rows" for b in stack):
            raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, line, "rows and groups cannot be nested in {{#rows}}")
        by = found.group(1) if found else ""
        if by and by not in variables:
            msg = f"group by {by}: not a column of the query ({', '.join(variables)})"
            raise SparqlFileError(Problem.TEMPLATE_UNKNOWN_VARIABLE, path, line, msg)
        if by and any(b.by == by for b in stack):
            raise SparqlFileError(Problem.TEMPLATE_SYNTAX, path, line, f"already grouped by {by}")
        return BlockNode("group" if by else "rows", by, [])

    @classmethod
    def variable(
        cls,
        path: Path,
        line: int,
        name: str,
        variables: tuple[str, ...],
        params: tuple[str, ...],
        stack: list[BlockNode],
    ) -> VarNode:
        """Resolve ``{{name}}`` in its scope.

        Args:
            path: The template file.
            line: Line of the tag.
            name: The variable name.
            variables: The SELECT variables.
            params: The parameter names.
            stack: The open blocks.

        Returns:
            The variable node (row column, group column, parameter or indent).

        Raises:
            SparqlFileError: Unknown variable, column used outside its scope, ``indent`` without ``depth``.
        """
        in_rows = any(b.kind == "rows" for b in stack)
        problem, msg = Problem.TEMPLATE_UNKNOWN_VARIABLE, ""
        if name == "indent":
            if not in_rows:
                problem, msg = Problem.TEMPLATE_SYNTAX, "{{indent}} is for rows: use it inside {{#rows}}"
            elif "depth" not in variables:
                msg = "{{indent}} needs a depth column in the query"
            else:
                return VarNode("r", " indent")
        elif in_rows and name in variables:
            return VarNode("r", name)
        elif any(b.by == name for b in stack):
            return VarNode("g", name)
        elif name in params:
            return VarNode("p", name)
        elif name in variables:
            msg = f"column {name} is only available inside {{{{#rows}}}} (or as the column of a group)"
        else:
            msg = f"unknown variable {name!r}; the query provides: {', '.join([*variables, *params])}"
        raise SparqlFileError(problem, path, line, msg)


@dataclass(frozen=True, slots=True)
class ViewFile:
    """A view: its query file and parsed template.

    Attributes:
        spec: The ``.sparql`` file.
        template: The parsed ``.template.md``.
        template_sha256: Hash of the template text (part of the render identity).
    """

    spec: SparqlFile
    template: ViewTemplate
    template_sha256: str


@dataclass(frozen=True, slots=True)
class RenderedView:
    """The result of one view run.

    Attributes:
        text: The rendered text, handed to the agent as is.
        row_count: Rows rendered.
        truncated: The row limit was hit (the text ends with the ``tronqué`` line).
        view_id: The view.
        version: The ``@version`` of the view.
        text_sha256: Hash of ``text``.
    """

    text: str
    row_count: int
    truncated: bool
    view_id: str
    version: str
    text_sha256: str


class ViewRenderer:
    """Fills a template with rows. Pure and deterministic: same input, same text."""

    DEFAULT_LIMIT: ClassVar[int] = 1000

    @classmethod
    def render(
        cls,
        view: ViewFile,
        rows: list[dict[str, str]],
        params: Mapping[str, str],
        *,
        truncated: bool = False,
        limit: int = 0,
    ) -> RenderedView:
        """Render rows.

        Args:
            view: The view.
            rows: One mapping column to text per row, in query order.
            params: Parameter name to text.
            truncated: More rows existed than ``limit``.
            limit: The row limit announced in the ``tronqué`` line.

        Returns:
            The rendered view.

        Raises:
            ViewRenderError: ``depth`` is not a non-negative integer.
        """
        if view.template.indent:
            for number, row in enumerate(rows, 1):
                depth = row["depth"]
                if not depth.isdigit():
                    msg = f"view {view.spec.id} row {number}: depth {depth!r} is not a non-negative integer"
                    raise ViewRenderError(msg)
                row[" indent"] = "  " * int(depth)
        out: list[str] = []
        cls.emit(view.template.nodes, rows, {}, {}, params, out)
        if truncated:
            out.append(f"\n[tronqué : limite de {limit} lignes atteinte]\n")
        text = "".join(out)
        return RenderedView(
            text=text,
            row_count=len(rows),
            truncated=truncated,
            view_id=view.spec.id,
            version=view.spec.version,
            text_sha256=hashlib.sha256(text.encode()).hexdigest(),
        )

    @classmethod
    def emit(
        cls,
        nodes: list[TemplateNode],
        rows: list[dict[str, str]],
        row: dict[str, str],
        group: dict[str, str],
        params: Mapping[str, str],
        out: list[str],
    ) -> None:
        """Append the text of nodes.

        Args:
            nodes: The nodes of the current block.
            rows: The rows of the current scope.
            row: The current row (empty outside ``{{#rows}}``).
            group: The group columns in scope.
            params: Parameter name to text.
            out: The output pieces.
        """
        scopes = {"r": row, "g": group, "p": params}
        for node in nodes:
            if isinstance(node, TextNode):
                out.append(node.text)
            elif isinstance(node, VarNode):
                out.append(scopes[node.source].get(node.name, ""))
            elif isinstance(node, BlockNode):
                if node.kind == "rows":
                    for each in rows:
                        cls.emit(node.body, rows, each, group, params, out)
                else:
                    cls.emit_groups(node, rows, row, group, params, out)

    @classmethod
    def emit_groups(
        cls,
        node: BlockNode,
        rows: list[dict[str, str]],
        row: dict[str, str],
        group: dict[str, str],
        params: Mapping[str, str],
        out: list[str],
    ) -> None:
        """Append a ``{{#group}}`` block once per run of consecutive rows sharing the column value.

        Args:
            node: The group block.
            rows: The rows of the current scope.
            row: The current row (empty outside ``{{#rows}}``).
            group: The group columns in scope.
            params: Parameter name to text.
            out: The output pieces.
        """
        start = 0
        while start < len(rows):
            key = rows[start][node.by]
            stop = start + 1
            while stop < len(rows) and rows[stop][node.by] == key:
                stop += 1
            cls.emit(node.body, rows[start:stop], row, {**group, node.by: key}, params, out)
            start = stop


class ViewRunner:
    """Runs a registered view query and renders it."""

    @classmethod
    async def run(
        cls,
        strategy: GraphStrategy,
        query_set_sha256: str,
        view: ViewFile,
        graphs: graph_dto_pb2.DatasetGraphs | graph_dto_pb2.GraphFilter,
        params: Mapping[str, graph_messages_pb2.Term] | None = None,
        *,
        limit: int = 0,
    ) -> RenderedView:
        """Run the view query with bound parameters and render the rows. No model is called.

        Args:
            strategy: The graph strategy the query set was registered on.
            query_set_sha256: The registered set holding the view query.
            view: The view.
            graphs: The dataset read: named graphs (``DatasetGraphs``) or a selection from the graph map
                (``GraphFilter``, sent as ``readable``).
            params: Parameter name to bound term.
            limit: Row limit (0 = the view's ``@max_rows``, else 1000).

        Returns:
            The rendered view.
        """
        params = params or {}
        limit = limit or view.spec.max_rows or ViewRenderer.DEFAULT_LIMIT
        dataset = {"readable": graphs} if isinstance(graphs, graph_dto_pb2.GraphFilter) else {"graphs": graphs}
        request = graph_dto_pb2.RunNamedQueryRequest(
            query_set_sha256=query_set_sha256,
            query_id=view.spec.id,
            **dataset,
            parameters=[graph_messages_pb2.Binding(name=n, value=t) for n, t in params.items()],
            max_rows=limit + 1,
        )
        variables: list[str] = []
        rows: list[dict[str, str]] = []
        truncated = False
        async for frame in strategy.run_named_query(request):
            kind = frame.WhichOneof("frame")
            if kind == "header":
                variables = list(frame.header.variables)
            elif kind == "solutions":
                rows.extend(
                    {v: cls.text(t) for v, t in zip(variables, solution.values, strict=True)}
                    for solution in frame.solutions.rows
                )
            elif kind == "trailer":
                truncated = frame.trailer.truncated
        if len(rows) > limit:
            rows, truncated = rows[:limit], True
        shown = {n: cls.text(t) for n, t in params.items()}
        return ViewRenderer.render(view, rows, shown, truncated=truncated, limit=limit)

    @classmethod
    async def run_over(
        cls,
        graph: KnowledgeGraph,
        query_set_sha256: str,
        view: ViewFile,
        over: Sequence[GraphHandle | VersionedGraph] | GraphSelection,
        params: Mapping[str, TermLike] | None = None,
        *,
        limit: int = 0,
    ) -> RenderedView:
        """Run the view query through the typed client and render the rows. No model is called.

        At most ``limit + 1`` rows are read, one page at a time; the rendered text is the only thing kept.

        Args:
            graph: The graph client the query set was registered on.
            query_set_sha256: The registered set holding the view query.
            view: The view.
            over: The graphs read: handles (or versioned graphs), or a selection from the graph map.
            params: Parameter name to bound term or Python value.
            limit: Row limit (0 = the view's ``@max_rows``, else 1000).

        Returns:
            The rendered view.
        """
        limit = limit or view.spec.max_rows or ViewRenderer.DEFAULT_LIMIT
        bound = {n: Terms.coerce(v) for n, v in (params or {}).items()}
        rows: list[dict[str, str]] = []
        async with graph.queries.run(
            query_set_sha256, view.spec.id, over=over, parameters=bound, max_rows=limit + 1
        ) as stream:
            variables = stream.header.variables if stream.header is not None else ()
            rows.extend([{v: cls.plain(row.get(v)) for v in variables} async for row in stream])
        truncated = stream.truncated
        if len(rows) > limit:
            rows, truncated = rows[:limit], True
        return ViewRenderer.render(
            view, rows, {n: cls.plain(t) for n, t in bound.items()}, truncated=truncated, limit=limit
        )

    @staticmethod
    def plain(term: Term | None) -> str:
        """Write a client term as plain text (an unbound value is empty).

        Args:
            term: The term.

        Returns:
            The IRI, the literal's lexical form or the blank node label.
        """
        if isinstance(term, IRI):
            return term.value
        if isinstance(term, Literal):
            return term.lexical
        return term.label if isinstance(term, BlankNode) else ""

    @staticmethod
    def text(term: graph_messages_pb2.Term) -> str:
        """Write a term as plain text (an unbound value is empty).

        Args:
            term: The term.

        Returns:
            The IRI, the literal's lexical form or the blank node label.
        """
        kind = term.WhichOneof("value")
        if kind == "iri":
            return term.iri
        if kind == "literal":
            return term.literal.lexical
        return term.blank_node if kind == "blank_node" else ""
