"""Pure checks of a graph request that need no server state: usable before sending as well as by the local engine.

Nothing here reads a database, a clock or a global: each method takes what it checks and raises the refusal the graph
service would send in-band. ``GraphChecks.cost_guard`` is the cost guard of the service (``QUERY_REJECTED``),
``with_now`` the ``NOW()`` rewrite of a gate, the others the limits a request can break on its own. The function matrix
is ``rules.function_matrix.FunctionMatrix``.
"""

import re
import threading
from typing import Any, ClassVar

from agentic_mesh_protocol.graph.v1 import graph_enums_pb2
from pyparsing import ParseResults
from rdflib import Variable
from rdflib.plugins.sparql.parser import parseQuery
from rdflib.plugins.sparql.parserutils import CompValue

from digitalkin.logger import logger
from digitalkin.services.graph.errors import GraphServiceError, QueryRefusedError


class GraphChecks:
    """Cost guard, ``NOW()`` rewrite and stateless limit checks.

    The cost guard is the service's, port of its ``checkQuerySafety``. It walks the whole parse tree (``EXISTS`` in a
    projection, ``HAVING``, ``ORDER BY``, ``GROUP BY``, ``FILTER`` and ``BIND``, subqueries included) and refuses a
    query that:

    * (a) is a cartesian product: in a block, the triple patterns and the ``OPTIONAL`` / ``UNION`` / ``GRAPH ?g`` /
      subquery blocks must form one group connected by the variables they mention (a nested plain group and
      ``GRAPH <iri>`` are part of their block; a subquery counts by the variables it projects and reads; an
      aggregate subquery without ``GROUP BY`` is one row and joins nothing), and every nested block (``OPTIONAL``,
      a ``UNION`` branch, ``MINUS``, ``EXISTS``) must touch what surrounds it, ``GRAPH ?g`` aside; ``VALUES``,
      ``BIND``, ``FILTER`` and ``MINUS`` connect nothing; blank nodes connect nothing, only variables do;
    * (b) holds more than 3 patterns on three distinct variables (``?s ?p ?o``), a ``*`` / ``+`` closure between two
      variables counting as one;
    * (c) takes a ``*`` / ``+`` closure over a negated property set, however nested.

    A query is refused as ``The query is refused: <message>`` (``query_cost``), a gate as
    ``<gate_id>: the query is too costly to run on every write: <message>``, the ``WHERE`` of a SPARQL Update with
    the bare message.
    """

    MAX_OPEN_PATTERNS: ClassVar[int] = 3
    CLOSURES: ClassVar[frozenset[str]] = frozenset({"*", "+"})
    LEXEMES: ClassVar[str] = (
        r"#[^\r\n]*"
        r"|<[^<>\"{}|^`\\\x00-\x20]*>"
        r"|\"\"\"(?:[^\"\\]|\\[\s\S]|\"(?!\"\"))*\"\"\""
        r"|'''(?:[^'\\]|\\[\s\S]|'(?!''))*'''"
        r"|\"(?:\\.|[^\"\\\r\n])*\""
        r"|'(?:\\.|[^'\\\r\n])*'"
    )
    NOW_CALL: ClassVar[re.Pattern[str]] = re.compile(LEXEMES + r"|(?<![\w:?$])NOW\s*\(\s*\)(?!\w)", re.IGNORECASE)
    PARSER: ClassVar[threading.Lock] = threading.Lock()  # the pyparsing grammar keeps a global packrat cache

    @classmethod
    def with_now(cls, sparql: str, now: str) -> str:
        """Replace every ``NOW()`` call by a literal, leaving strings, IRIs and comments alone.

        Args:
            sparql: The query text.
            now: The SPARQL literal that stands for the time (an ``xsd:dateTime``).

        Returns:
            The text with each call replaced, whatever its depth (subqueries and ``EXISTS`` included).
        """
        return cls.NOW_CALL.sub(lambda m: now if m.group(0)[0] in "Nn" else m.group(0), sparql)

    @classmethod
    def patch_operations(cls, count: int, limit: int, *, batch: bool = False) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Refuse a patch (or a whole batch) with too many operations.

        Args:
            count: Operations of the patch, or of every item of the batch.
            limit: ``max_operations_per_patch``.
            batch: ``count`` is the total of an ``ApplyBatch``.

        Raises:
            GraphServiceError: ``PATCH_TOO_LARGE``.
        """
        if count > limit:
            where = " in the batch" if batch else ""
            raise GraphServiceError.of(graph_enums_pb2.PATCH_TOO_LARGE, f"{count} operations{where}, at most {limit}")

    @classmethod
    def dataset_graphs(cls, count: int, limit: int) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Refuse a dataset with too many graphs.

        Args:
            count: Graphs the dataset selects.
            limit: ``max_dataset_graphs``.

        Raises:
            GraphServiceError: ``DATASET_TOO_LARGE``.
        """
        if count > limit:
            raise GraphServiceError.of(
                graph_enums_pb2.DATASET_TOO_LARGE,
                f"the dataset selects {count} graphs, at most {limit}",
                hints=["narrow the filter with graph_uids taken from ListGraphs"],
            )

    @classmethod
    def gate_max_rows(cls, max_rows: int, cap: int) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Refuse a gate that asks for more offending rows than the cap.

        Args:
            max_rows: ``GateDefinition.max_rows``.
            cap: The largest value allowed.

        Raises:
            GraphServiceError: ``GATE_DEFINITION_INVALID``.
        """
        if not 1 <= max_rows <= cap:
            raise GraphServiceError.of(
                graph_enums_pb2.GATE_DEFINITION_INVALID, f"max_rows is {max_rows}, it must be between 1 and {cap}"
            )

    @classmethod
    def cost_guard(cls, sparql: str) -> None:
        """Refuse a query the service would not run for its cost (rules a, b and c of the class docstring).

        Args:
            sparql: A query that already parses.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED`` with the message and hints of the service; also when the query
                cannot be analyzed.
        """
        try:
            with cls.PARSER:
                tree = parseQuery(sparql)[1]
        except Exception as e:  # pyparsing raises its own family; an unanalyzable query is refused, not run
            msg = f"the cost guard cannot analyze this query: {e}"
            raise QueryRefusedError(graph_enums_pb2.QUERY_REJECTED, msg) from e
        open_patterns = [0]
        cls._query(tree, set(), open_patterns)
        if open_patterns[0] > cls.MAX_OPEN_PATTERNS:
            msg = (
                f"At most {cls.MAX_OPEN_PATTERNS} all-variable patterns (?s ?p ?o) are allowed, "
                f"the query has {open_patterns[0]}"
            )
            raise QueryRefusedError(
                graph_enums_pb2.QUERY_REJECTED, msg, hints=["Bind the predicate or one end of each pattern to an IRI."]
            )

    @classmethod
    def query_cost(cls, sparql: str) -> None:
        """Apply the cost guard to a query as the service's query guard does.

        Args:
            sparql: A query that already parses.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED``, ``The query is refused: <message>``, the hints led by the message.
        """
        try:
            cls.cost_guard(sparql)
        except QueryRefusedError as e:
            # TODO(validate): GRAPH-COST-GUARD-QUERY a query the service refuses for its cost is refused here, same text
            logger.info("[VALIDATE GRAPH-COST-GUARD-QUERY] query refused: %s", e.message)
            raise QueryRefusedError(e.reason, f"The query is refused: {e.message}", hints=[e.message, *e.hints]) from e

    @staticmethod
    def _listed(node: Any) -> list[Any]:
        """Give a parse node as a list (a lone node, a list or nothing).

        Args:
            node: A parse tree child.

        Returns:
            Its items.
        """
        if node is None:
            return []
        return list(node) if isinstance(node, list | tuple | ParseResults) else [node]

    @classmethod
    def _parts(cls, group: Any) -> list[CompValue]:
        """Give the patterns of a block (a subquery stands for itself).

        Args:
            group: A ``GroupGraphPatternSub``, a ``SubSelect`` or nothing.

        Returns:
            The patterns.
        """
        if isinstance(group, CompValue) and group.name == "SubSelect":
            return [group]
        return cls._listed(dict.get(group, "part")) if isinstance(group, CompValue) else []

    @staticmethod
    def _triples(block: CompValue) -> list[tuple[Any, Any, Any]]:
        """Split a ``TriplesBlock`` into its ``(subject, path or predicate, object)`` triples.

        Args:
            block: The block (a list may be several triples written flat, three terms each).

        Returns:
            The triples.
        """
        flat = [term for triple in dict.get(block, "triples", []) for term in triple]
        return [(flat[i], flat[i + 1], flat[i + 2]) for i in range(0, len(flat), 3)]

    @classmethod
    def _has_closure(cls, path: Any) -> bool:
        """Whether a path holds a ``*`` / ``+`` anywhere.

        Args:
            path: A path node.

        Returns:
            True when a closure is found.
        """
        if isinstance(path, CompValue):
            return dict.get(path, "mod") in cls.CLOSURES or any(cls._has_closure(c) for c in path.values())
        if isinstance(path, list | tuple | ParseResults):
            return any(cls._has_closure(c) for c in path)
        return False

    @classmethod
    def _has_negation(cls, path: Any) -> bool:
        """Whether a path holds a negated property set anywhere.

        Args:
            path: A path node.

        Returns:
            True when one is found.
        """
        if isinstance(path, CompValue):
            return path.name == "PathNegatedPropertySet" or any(cls._has_negation(c) for c in path.values())
        if isinstance(path, list | tuple | ParseResults):
            return any(cls._has_negation(c) for c in path)
        return False

    @classmethod
    def _negated_closure(cls, path: Any) -> bool:
        """Whether a ``*`` / ``+`` step of a path covers a negated property set, however nested.

        Args:
            path: A path node.

        Returns:
            True when one is found.
        """
        if isinstance(path, CompValue):
            return (
                path.name == "PathElt"
                and dict.get(path, "mod") in cls.CLOSURES
                and cls._has_negation(dict.get(path, "part"))
            ) or any(cls._negated_closure(c) for c in path.values())
        if isinstance(path, list | tuple | ParseResults):
            return any(cls._negated_closure(c) for c in path)
        return False

    @classmethod
    def _exists(cls, tree: Any) -> list[list[CompValue]]:
        """Collect the patterns of the outermost ``EXISTS`` / ``NOT EXISTS`` of an expression.

        The inner ones are checked with them.

        Args:
            tree: An expression node, list or leaf.

        Returns:
            One list of patterns per ``EXISTS``.
        """
        if isinstance(tree, CompValue):
            if tree.name in {"Builtin_EXISTS", "Builtin_NOTEXISTS"}:
                return [cls._parts(dict.get(tree, "graph"))]
            return [group for child in tree.values() for group in cls._exists(child)]
        if isinstance(tree, list | tuple | ParseResults):
            return [group for child in tree for group in cls._exists(child)]
        return []

    @classmethod
    def _mentioned(cls, parts: list[CompValue]) -> set[str]:
        """Variables a block mentions: triples, ``GRAPH`` names, nested blocks, subqueries by their projection.

        Args:
            parts: The patterns of the block.

        Returns:
            Their names (``FILTER``, ``BIND``, ``VALUES`` and ``MINUS`` mention nothing).
        """
        found: set[str] = set()
        for part in parts:
            if part.name == "TriplesBlock":
                found.update(str(t) for triple in cls._triples(part) for t in triple if isinstance(t, Variable))
            elif part.name == "GraphGraphPattern":
                if isinstance(dict.get(part, "term"), Variable):
                    found.add(str(part["term"]))
                found |= cls._mentioned(cls._parts(dict.get(part, "graph")))
            elif part.name == "OptionalGraphPattern":
                found |= cls._mentioned(cls._parts(dict.get(part, "graph")))
            elif part.name == "GroupOrUnionGraphPattern":
                for branch in cls._listed(dict.get(part, "graph")):
                    found |= cls._mentioned(cls._parts(branch))
            elif part.name == "SubSelect":
                found |= cls._projected(part)
        return found

    @classmethod
    def _projected(cls, query: CompValue) -> set[str]:
        """Variables a subquery projects among those it mentions (``SELECT *`` projects them all).

        Args:
            query: A ``SubSelect``.

        Returns:
            Their names.
        """
        mentioned = cls._mentioned(cls._parts(dict.get(query, "where")))
        projection = dict.get(query, "projection")
        if projection is None:
            return mentioned
        return {
            str(item["var"])
            for item in cls._listed(projection)
            if dict.get(item, "expr") is None and dict.get(item, "var") is not None and str(item["var"]) in mentioned
        }

    @classmethod
    def _single_row(cls, query: CompValue) -> bool:
        """Whether a subquery is an aggregate without ``GROUP BY``: one row, whatever it reads.

        Args:
            query: A ``SubSelect``.

        Returns:
            True for a projection holding a bare aggregate and no ``GROUP BY``.
        """
        if dict.get(query, "groupby") is not None:
            return False
        for item in cls._listed(dict.get(query, "projection")):
            expr = dict.get(item, "expr")
            while (
                isinstance(expr, CompValue)
                and expr.name.endswith("Expression")
                and dict.get(expr, "op") is None
                and dict.get(expr, "other") is None
            ):
                expr = dict.get(expr, "expr")
            if isinstance(expr, CompValue) and expr.name.startswith("Aggregate_"):
                return True
        return False

    @classmethod
    def _query(cls, query: CompValue, outer: set[str], open_patterns: list[int]) -> None:
        """Check the ``WHERE`` of a query, then every ``EXISTS`` of its projection, ``HAVING``, ``ORDER BY``...

        Args:
            query: A query or a ``SubSelect``.
            outer: The variables of the blocks around it.
            open_patterns: One counter, the all-variable patterns found so far (rule b), updated in place.
        """
        where = cls._parts(dict.get(query, "where"))
        cls._group(where, outer, open_patterns)
        scope = outer | cls._mentioned(where)
        for key, value in dict.items(query):
            if key != "where":
                for group in cls._exists(value):
                    cls._group(group, scope, open_patterns)

    @classmethod
    def _unit(cls, subject: Any, predicate: Any, obj: Any, open_patterns: list[int]) -> set[str]:
        """Give the variables of a triple pattern, counting it for rule (b) and checking its path for rule (c).

        Args:
            subject: The subject term.
            predicate: A variable or a path node.
            obj: The object term.
            open_patterns: The rule (b) counter, updated in place.

        Returns:
            The variable names (blank nodes are none).

        Raises:
            QueryRefusedError: ``QUERY_REJECTED`` for a closure over a negated property set.
        """
        names = {str(t) for t in (subject, obj) if isinstance(t, Variable)}
        if isinstance(predicate, Variable):
            names.add(str(predicate))
            open_patterns[0] += len(names) == cls.MAX_OPEN_PATTERNS
        else:
            if cls._negated_closure(predicate):
                raise QueryRefusedError(
                    graph_enums_pb2.QUERY_REJECTED,
                    "A * or + closure over a negated property set is not allowed",
                    hints=["Name the properties the closure may follow instead of excluding some."],
                )
            if isinstance(subject, Variable) and isinstance(obj, Variable) and cls._has_closure(predicate):
                open_patterns[0] += 1
        return names

    @classmethod
    def _group(  # ruff: ignore[complex-structure, too-many-branches]
        cls, parts: list[CompValue], outer: set[str], open_patterns: list[int]
    ) -> None:
        """Rule (a) for one block: its units must form one group, or each touch ``outer``; then its nested blocks.

        Triple patterns and ``OPTIONAL``, ``UNION``, ``GRAPH ?g`` blocks and subqueries are units (the variables they
        mention). A nested plain group and ``GRAPH <iri>`` join the block. ``VALUES``, ``BIND``, ``FILTER`` and
        ``MINUS`` add no unit. A nested block is checked against what surrounds it, never against its own variables.

        Args:
            parts: The patterns of the block.
            outer: The variables of the blocks around it (none at the top: one free group is then allowed).
            open_patterns: The rule (b) counter, updated in place.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED`` when the block is a cartesian product.
        """
        units: list[set[str]] = []
        nested: list[tuple[list[CompValue], int | None, bool]] = []  # patterns, index of its own unit, GRAPH ?g
        queue = list(parts)
        for part in queue:
            if part.name == "TriplesBlock":
                units.extend(cls._unit(s, p, o, open_patterns) for s, p, o in cls._triples(part))
            elif part.name == "GroupOrUnionGraphPattern":
                branches = cls._listed(dict.get(part, "graph"))
                if len(branches) == 1:
                    queue.extend(cls._parts(branches[0]))
                else:
                    units.append(cls._mentioned([part]))
                    nested.extend((cls._parts(branch), len(units) - 1, False) for branch in branches)
            elif part.name == "SubSelect":
                cls._query(part, set(), open_patterns)
                if projected := cls._projected(part):
                    units.append(projected)
                elif not cls._single_row(part):
                    units.append({f"\0{id(part)}"})  # reads many rows, projects none: joins nothing
            elif part.name == "OptionalGraphPattern":
                inner = cls._parts(dict.get(part, "graph"))
                units.append(cls._mentioned(inner))
                nested.append((inner, len(units) - 1, False))
            elif part.name == "GraphGraphPattern":
                inner = cls._parts(dict.get(part, "graph"))
                if isinstance(dict.get(part, "term"), Variable):
                    units.append(cls._mentioned([part]))
                    nested.append((inner, len(units) - 1, True))
                else:
                    queue.extend(inner)
            elif part.name == "MinusGraphPattern":
                nested.append((cls._parts(dict.get(part, "graph")), None, False))
            elif part.name in {"Filter", "Bind"}:
                nested.extend((group, None, False) for group in cls._exists(part))
        groups: list[set[str]] = []
        for unit in units:
            if unit:
                touching = [g for g in groups if g & unit]
                groups = [g for g in groups if g not in touching]
                groups.append(unit.union(*touching))
        free = [g for g in groups if not g & outer]
        if len(free) > (0 if outer else 1):
            raise QueryRefusedError(
                graph_enums_pb2.QUERY_REJECTED,
                "The query joins patterns that share no variable (a cartesian product)",
                hints=[
                    "Every pattern of a block must be linked to the others by a shared variable.",
                    "A FILTER does not link two patterns: join them on a shared variable instead.",
                ],
            )
        for inner, own, graph_var in nested:
            around = set().union(*(u for i, u in enumerate(units) if i != own))
            cls._group(inner, set() if graph_var else outer | around, open_patterns)
