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
from rdflib import BNode, Variable
from rdflib.plugins.sparql.parser import parseQuery
from rdflib.plugins.sparql.parserutils import CompValue

from digitalkin.services.graph.errors import GraphServiceError, QueryRefusedError


class GraphChecks:
    """Cost guard, ``NOW()`` rewrite and stateless limit checks.

    The cost guard walks the whole parse tree (``EXISTS`` in a projection, ``HAVING``, ``ORDER BY``, ``GROUP BY``,
    ``FILTER`` and ``BIND``, subqueries included) and refuses a query that:

    * (a) is a cartesian product: in a block, the triple patterns and the ``OPTIONAL`` / ``UNION`` / ``GRAPH`` / nested
      group / subquery blocks must form one group connected by the variables they mention (a subquery counts by its
      projected simple variables, ``VALUES`` / ``BIND`` / ``FILTER`` / ``MINUS`` connect nothing; an item that
      mentions no variable cannot multiply rows and is ignored);
    * (b) holds more than 3 ``?s ?p ?o`` patterns, a ``*`` / ``+`` closure between two variables counting as one;
    * (c) takes a ``*`` / ``+`` closure over a negated property set, however nested.
    """

    MAX_OPEN_PATTERNS: ClassVar[int] = 3
    CLOSURES: ClassVar[frozenset[str]] = frozenset({"*", "+"})
    CONNECTS_NOTHING: ClassVar[frozenset[str]] = frozenset({"Filter", "Bind", "InlineData", "MinusGraphPattern"})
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
            QueryRefusedError: ``QUERY_REJECTED`` naming the rule and the offending part, with a hint; also when the
                query cannot be analyzed.
        """
        try:
            with cls.PARSER:
                tree = parseQuery(sparql)[1]
        except Exception as e:  # pyparsing raises its own family; an unanalyzable query is refused, not run
            msg = f"the cost guard cannot analyze this query: {e}"
            raise QueryRefusedError(graph_enums_pb2.QUERY_REJECTED, msg) from e
        open_patterns: list[str] = []
        cls._walk(tree, open_patterns)
        if len(open_patterns) > cls.MAX_OPEN_PATTERNS:
            msg = (
                f"cost guard (b): {len(open_patterns)} all-variable patterns ({', '.join(open_patterns[:5])}"
                f"{', ...' if open_patterns[5:] else ''}), at most {cls.MAX_OPEN_PATTERNS}"
            )
            raise QueryRefusedError(
                graph_enums_pb2.QUERY_REJECTED, msg, hints=["bind the predicate or one end of each pattern"]
            )

    @classmethod
    def _walk(cls, node: Any, open_patterns: list[str]) -> None:  # ruff: ignore[complex-structure]
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Visit the whole tree: rule (a) per block, (b) per triple pattern, (c) per path element.

        Args:
            node: A parse tree node, list or leaf.
            open_patterns: The all-variable patterns found so far (rule b), appended to.
        """
        if isinstance(node, CompValue):
            if node.name == "GroupGraphPatternSub":
                cls._connected(node)
            elif node.name == "TriplesBlock":
                for s, p, o in cls._triples(node):
                    both = isinstance(s, Variable) and isinstance(o, Variable)
                    if isinstance(p, Variable) and both:
                        open_patterns.append(f"?{s} ?{p} ?{o}")
                    elif both and cls._has_closure(p):
                        open_patterns.append(f"?{s} <closure> ?{o}")
            elif (
                node.name == "PathElt"
                and dict.get(node, "mod") in cls.CLOSURES
                and cls._has_negation(dict.get(node, "part"))
            ):
                msg = f"cost guard (c): a '{dict.get(node, 'mod')}' closure over a negated property set"
                raise QueryRefusedError(
                    graph_enums_pb2.QUERY_REJECTED, msg, hints=["name the properties instead of negating them"]
                )
            for child in node.values():
                cls._walk(child, open_patterns)
        elif isinstance(node, list | tuple | ParseResults):
            for child in node:
                cls._walk(child, open_patterns)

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
    def _variables(cls, node: Any) -> set[str]:  # ruff: ignore[complex-structure]
        """Variables (and blank nodes) a pattern mentions, a subquery by its projected simple variables.

        Args:
            node: A parse tree node.

        Returns:
            Their names.
        """
        found: set[str] = set()
        if isinstance(node, Variable):
            found.add("?" + str(node))
        elif isinstance(node, BNode):
            found.add("_:" + str(node))
        elif isinstance(node, CompValue):
            if node.name in cls.CONNECTS_NOTHING:
                return found
            if node.name == "SubSelect" and dict.get(node, "projection") is not None:
                for item in node["projection"]:
                    if (
                        isinstance(item, CompValue)
                        and dict.get(item, "expr") is None
                        and dict.get(item, "var") is not None
                    ):
                        found.add("?" + str(item["var"]))
                return found
            for child in node.values():
                found |= cls._variables(child)
        elif isinstance(node, list | tuple | ParseResults):
            for child in node:
                found |= cls._variables(child)
        return found

    @classmethod
    def _connected(cls, block: CompValue) -> None:
        """Rule (a) for one block: its items must form a single group.

        Args:
            block: A ``GroupGraphPatternSub``.

        Raises:
            QueryRefusedError: ``QUERY_REJECTED`` when the items form several groups.
        """
        items: list[set[str]] = []
        for part in dict.get(block, "part", []):
            if not isinstance(part, CompValue) or part.name in cls.CONNECTS_NOTHING:
                continue
            if part.name == "TriplesBlock":
                items.extend(cls._variables(list(t)) for t in cls._triples(part))
            else:
                items.append(cls._variables(part))
        groups: list[set[str]] = []
        for names in (i for i in items if i):
            touching = [g for g in groups if g & names]
            merged = names.union(*touching)
            groups = [g for g in groups if g not in touching]
            groups.append(merged)
        if len(groups) > 1:
            shown = " and ".join("{" + ", ".join(sorted(g)) + "}" for g in groups[:4])
            msg = f"cost guard (a): cartesian product, the patterns on {shown} share no variable"
            raise QueryRefusedError(
                graph_enums_pb2.QUERY_REJECTED, msg, hints=["join the groups through a shared variable"]
            )
