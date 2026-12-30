"""Gate construction: options, stable ids, SPARQL text of the gate shapes shared by SHACL and the strict built-ins."""

import hashlib
import re
from dataclasses import dataclass
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql
from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules.function_matrix import FunctionMatrix
from digitalkin.services.graph.rules.triple_index import Term


@dataclass(frozen=True, slots=True)
class RuleOptions:
    """How compiled gates are described.

    Attributes:
        version: The ``GateDefinition.version`` recorded in every verdict.
        stages: Stages the gates run at (empty = every stage).
        graph_patterns: ``fnmatch`` patterns over the graph id (empty = every graph).
        local_budget_ms: Budget of a LOCAL gate, at most the class default (250 ms).
        path_budget_ms: Budget of a PATH gate, at most the class default (1 s).
        global_budget_ms: Budget of a GLOBAL gate, at most the class default (10 s).
        max_rows: Offending rows reported per gate (0 = server default).
        strict_unsupported: Refuse a SHACL component the compiler does not translate (else skip it).
    """

    version: str = "1"
    stages: tuple[int, ...] = ()
    graph_patterns: tuple[str, ...] = ()
    local_budget_ms: int = EmbeddedLimits.gate_budget_local_ms
    path_budget_ms: int = EmbeddedLimits.gate_budget_path_ms
    global_budget_ms: int = EmbeddedLimits.gate_budget_global_ms
    max_rows: int = 0
    strict_unsupported: bool = True


class GateFactory:
    """Builds ``GateDefinition`` messages after the function matrix, form and size checks."""

    MAX_BYTES: ClassVar[int] = 16384
    SCOPES: ClassVar[dict[str, int]] = {
        "LOCAL": graph_enums_pb2.LOCAL,
        "PATH": graph_enums_pb2.PATH,
        "GLOBAL": graph_enums_pb2.GLOBAL,
    }

    def __init__(self, options: RuleOptions) -> None:
        """Keep the options and the budget of each scope class, capped at the class default.

        Args:
            options: How gates are described.
        """
        self.options = options
        self.gates: dict[str, graph_messages_pb2.GateDefinition] = {}
        asked = {"LOCAL": options.local_budget_ms, "PATH": options.path_budget_ms, "GLOBAL": options.global_budget_ms}
        self.budgets = {
            s: min(ms, EmbeddedGates.default_budget(self.SCOPES[s]))  # type: ignore[arg-type]  # protobuf enum int
            for s, ms in asked.items()
        }
        # TODO(validate): GRAPH-SHACL-BUDGETS compiled gates get at most LOCAL 250, PATH 1000, GLOBAL 10000 ms
        logger.info(
            "[VALIDATE GRAPH-SHACL-BUDGETS] compiled gate budgets LOCAL %d, PATH %d, GLOBAL %d ms (asked %d, %d, %d)",
            *self.budgets.values(),
            *asked.values(),
        )

    def add(
        self,
        prefix: str,
        key: tuple[str, ...],
        sparql: str,
        *,
        scope: str,
        warning: bool = False,
        description: str = "",
    ) -> str:
        """Build a gate and keep it (the same constraint met twice is kept once).

        Args:
            prefix: Upper-case family of the gate (``SHACL-MINCOUNT``).
            key: The semantic identity of the constraint (shape, targets, path, component, parameters).
            sparql: The gate query (SELECT, pass when empty).
            scope: ``LOCAL``, ``PATH`` or ``GLOBAL``.
            warning: ``WARNING`` severity instead of ``BLOCKING``.
            description: What the gate protects.

        Returns:
            The gate id.
        """
        gate = self.make(prefix, key, sparql, scope=scope, warning=warning, description=description)
        self.gates.setdefault(gate.gate_id, gate)
        return gate.gate_id

    def make(
        self,
        prefix: str,
        key: tuple[str, ...],
        sparql: str,
        *,
        scope: str,
        warning: bool = False,
        description: str = "",
    ) -> graph_messages_pb2.GateDefinition:
        """Build and check one gate.

        The id is ``PREFIX:`` plus the first 12 hex digits of the sha256 of ``key``, so the same shape always gives
        the same id.

        Args:
            prefix: Upper-case family of the gate (``SHACL-MINCOUNT``).
            key: The semantic identity of the constraint (shape, targets, path, component, parameters).
            sparql: The gate query (SELECT, pass when empty).
            scope: ``LOCAL``, ``PATH`` or ``GLOBAL``.
            warning: ``WARNING`` severity instead of ``BLOCKING``.
            description: What the gate protects.

        Returns:
            The gate.

        Raises:
            DefinitionInvalidError: The query leaves the function matrix, exceeds 16 KiB or is not a SELECT.
        """
        o = self.options
        gate = graph_messages_pb2.GateDefinition(
            gate_id=f"{prefix}:{hashlib.sha256(chr(0).join(key).encode()).hexdigest()[:12]}",
            version=o.version,
            sparql=sparql,
            pass_when=graph_enums_pb2.EMPTY,
            stages=o.stages,  # type: ignore[arg-type]
            graph_patterns=o.graph_patterns,
            severity=graph_enums_pb2.WARNING if warning else graph_enums_pb2.BLOCKING,
            description=description[:2048],
            max_rows=o.max_rows or None,
            scope_class=self.SCOPES[scope],  # type: ignore[arg-type]
            budget_ms=self.budgets[scope],
        )
        self.check(gate)
        return gate

    def check(self, gate: graph_messages_pb2.GateDefinition) -> None:
        """Run the registration checks the service runs on a gate.

        Args:
            gate: The gate.

        Raises:
            DefinitionInvalidError: ``QUERY_FUNCTION_UNSUPPORTED`` or ``GATE_DEFINITION_INVALID``.
        """
        size = len(gate.sparql.encode())
        if size > self.MAX_BYTES:
            msg = f"gate {gate.gate_id} is {size} bytes, over the 16 KiB limit"
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg)
        FunctionMatrix.check(gate.sparql)
        EmbeddedSparql.gate_form(gate)


class SparqlText:
    """SPARQL fragments of the gate shapes. Variables: ``?focus`` the node, ``?value`` a value node."""

    VALUE_VARIABLE: ClassVar[re.Pattern[str]] = re.compile(EmbeddedSparql.LEXEMES.pattern + r"|\?value\b")

    @staticmethod
    def term(term: Term) -> str:
        """Write a term in a query.

        Args:
            term: An IRI or a literal.

        Returns:
            Its N-Triples form.

        Raises:
            DefinitionInvalidError: A blank node, which a query cannot name.
        """
        if isinstance(term, ox.BlankNode):
            raise DefinitionInvalidError(
                graph_enums_pb2.GATE_DEFINITION_INVALID, "a blank node cannot appear in a gate query"
            )
        return str(term)

    @classmethod
    def alt(cls, iris: list[ox.NamedNode]) -> str:
        """Write properties as a path alternative.

        Args:
            iris: One or more properties.

        Returns:
            ``<p>`` or ``(<p>|<q>)``.
        """
        return str(iris[0]) if len(iris) == 1 else "(" + "|".join(str(i) for i in iris) + ")"

    @classmethod
    def targets(
        cls, classes: list[ox.NamedNode], nodes: list[Term], subjects_of: list[Term], objects_of: list[Term]
    ) -> str:
        """Write the pattern binding ``?focus`` to the target nodes.

        Args:
            classes: Target classes with their subclasses (instances of any).
            nodes: Target nodes.
            subjects_of: Properties whose subjects are targets.
            objects_of: Properties whose objects are targets.

        Returns:
            A group pattern (a union when several kinds of target exist).
        """
        parts = []
        if classes:
            parts.append(f"VALUES ?tc {{ {' '.join(str(c) for c in classes)} }} ?focus a ?tc")
        if nodes:
            parts.append(f"VALUES ?focus {{ {' '.join(cls.term(n) for n in nodes)} }}")
        parts += [f"?focus {cls.term(p)} ?tx" for p in subjects_of]
        parts += [f"?tx {cls.term(p)} ?focus" for p in objects_of]
        return " UNION ".join(f"{{ {p} }}" for p in parts)

    @classmethod
    def value_gate(cls, target: str, path: str | None, expr: str) -> str:
        """Gate listing the value nodes that do not satisfy ``expr``.

        Args:
            target: The target pattern.
            path: The SPARQL path to the value nodes, or None when the focus is the value.
            expr: Boolean expression over ``?value``.

        Returns:
            The query; pass when empty.
        """
        values = f"?focus {path} ?value"
        if not path:
            # TODO(validate): GRAPH-COST-GUARD-GENERATED a node-level gate tests ?focus, which a BIND does not connect
            logger.info(
                "[VALIDATE GRAPH-COST-GUARD-GENERATED] node-level gate reads ?focus, not a BIND of it: %s", expr
            )
            values = "BIND(?focus AS ?value)"
            expr = cls.VALUE_VARIABLE.sub(lambda m: "?focus" if m.group() == "?value" else m.group(), expr)
        return f"SELECT DISTINCT ?focus ?value WHERE {{ GRAPH {{{{data}}}} {{ {target} {values} FILTER(!({expr})) }} }}"

    @classmethod
    def count_gate(cls, target: str, path: str, *, minimum: int | None = None, maximum: int | None = None) -> str:
        """Gate on the number of distinct values of a path.

        Args:
            target: The target pattern.
            path: The SPARQL path.
            minimum: Fewer values than this fail.
            maximum: More values than this fail.

        Returns:
            The query; pass when empty.
        """
        if minimum is not None:
            return (
                f"SELECT ?focus (COUNT(DISTINCT ?value) AS ?count) WHERE {{ GRAPH {{{{data}}}} {{ {target} "
                f"OPTIONAL {{ ?focus {path} ?value }} }} }} GROUP BY ?focus HAVING (COUNT(DISTINCT ?value) < {minimum})"
            )
        return (
            f"SELECT ?focus (COUNT(DISTINCT ?value) AS ?count) WHERE {{ GRAPH {{{{data}}}} {{ {target} "
            f"?focus {path} ?value }} }} GROUP BY ?focus HAVING (COUNT(DISTINCT ?value) > {maximum})"
        )
