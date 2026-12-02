"""Checks of an agent-written ontology and its SPARQL rules, each problem placed in the text the agent sent."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, ClassVar

import pyoxigraph as ox

from digitalkin.community.agno.toolkits.graph.models import RuleProblem
from digitalkin.community.agno.toolkits.graph.ontology import OntologyIndex
from digitalkin.community.agno.toolkits.graph.refusal import Hints
from digitalkin.services.graph.client import GateDefinition, GatePassRule, GateSeverity
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules.closure import OntologyClosure
from digitalkin.services.graph.rules.function_matrix import FunctionMatrix

if TYPE_CHECKING:
    from digitalkin.community.agno.toolkits.graph.terms import GateIn


class RulesCheck:
    """Parse, profile and term checks run before anything is pinned; every problem is reported at once.

    The missing prefixes (kg, rdf, rdfs, owl, xsd) are injected on the first line of the agent's text, so a line
    number always points at the agent's own line.
    """

    GATE_ID: ClassVar[re.Pattern[str]] = re.compile(r"^[A-Z0-9][A-Z0-9_-]*$")
    TURTLE_AT: ClassVar[re.Pattern[str]] = re.compile(r"^Parser error at line \d+ (?:between columns|column) [^:]*: ")
    SPARQL_AT: ClassVar[re.Pattern[str]] = re.compile(r"error at (\d+):(\d+): ([^\n]*)")
    PROFILE_FIX: ClassVar[str] = (
        "keep to the strict profile: owl:Class, owl:ObjectProperty / owl:DatatypeProperty, rdfs:subClassOf, "
        "rdfs:subPropertyOf, rdfs:domain, rdfs:range, owl:inverseOf, owl:FunctionalProperty, cardinality "
        "restrictions (owl:Restriction + owl:onProperty + owl:min/max/cardinality) and kg:AcyclicProperty"
    )

    def __init__(self, base: str) -> None:
        """Bind the known prefixes.

        Args:
            base: The IRI of ``kg:``.
        """
        self.base = base
        self.table = {
            "kg": base,
            "rdf": OntologyIndex.RDF,
            "rdfs": OntologyIndex.RDFS,
            "owl": OntologyIndex.OWL,
            "xsd": OntologyIndex.XSD,
        }

    def inline(self, text: str, *, turtle: bool) -> tuple[str, int]:
        """Put the prefixes the text does not declare in front of its first line.

        Args:
            text: Turtle or SPARQL.
            turtle: Write ``@prefix`` directives instead of ``PREFIX`` lines.

        Returns:
            The text, and the number of characters added to its first line.
        """
        head = "".join(
            f"@prefix {p}: <{ns}> . " if turtle else f"PREFIX {p}: <{ns}> "
            for p, ns in self.table.items()
            if re.search(rf"PREFIX\s+{p}:", text, re.IGNORECASE) is None
        )
        return head + text, len(head)

    @staticmethod
    def excerpt(text: str, line: int | None, column: int | None = None) -> str | None:
        """The agent's line, ``▶`` at the column, cut to 120 characters around it.

        Args:
            text: The agent's text.
            line: 1-based line.
            column: 1-based column.

        Returns:
            The excerpt, or None when the line does not exist.
        """
        lines = text.splitlines()
        if line is None or not 1 <= line <= len(lines):
            return None
        src = lines[line - 1]
        if column is None or column < 1:
            return src.strip()[:120]
        at = min(column - 1, len(src))
        return (src[max(0, at - 60) : at] + "▶" + src[at : at + 60]).strip()

    @staticmethod
    def locate(text: str, needle: str) -> int | None:
        """First line of the text holding a name.

        Args:
            text: The agent's text.
            needle: An IRI ``<...>`` or a name; its local part is searched.

        Returns:
            The 1-based line, or None.
        """
        local = re.split(r"[/#:]", needle.strip("<>"))[-1]
        if not local:
            return None
        return next(
            (i for i, src in enumerate(text.splitlines(), 1) if re.search(rf"\b{re.escape(local)}\b", src)), None
        )

    def ontology(self, text: str) -> tuple[list[ox.Triple], list[RuleProblem]]:
        """Parse the ontology and check its profile.

        Args:
            text: Turtle as the agent wrote it.

        Returns:
            The triples (none when the text does not parse) and the problems.
        """
        full, shift = self.inline(text, turtle=True)
        try:
            triples = [q.triple for q in ox.parse(full.encode(), format=ox.RdfFormat.TURTLE)]
        except SyntaxError as error:
            line = error.lineno or 1
            column = (error.offset or 1) - (shift if line == 1 else 0)
            message = re.sub(r" \(line \d+\)$", "", self.TURTLE_AT.sub("", str(error)))
            if "has not been declared" in message:
                fix = "declare it with @prefix, or use a known prefix: kg, rdf, rdfs, owl, xsd"
            elif "dot is expected" in message:
                fix = "end every statement with ' .' (the statement before this line lacks it)"
            else:
                fix = "write statements as `subject predicate object .`, ';' between predicates of one subject"
            excerpt = self.excerpt(text, line, column)
            return [], [
                RuleProblem(where="ontology", line=line, column=column, excerpt=excerpt, problem=message, fix=fix)
            ]
        problems: list[RuleProblem] = []
        try:
            OntologyClosure.check_strict(triples)
        except DefinitionInvalidError as error:
            for item in error.message.split("; "):
                iri = re.search(r"<[^>]+>", item)
                at = self.locate(text, iri.group()) if iri else None
                problems.append(
                    RuleProblem(
                        where="ontology",
                        line=at,
                        excerpt=self.excerpt(text, at),
                        problem=item,
                        fix=self.PROFILE_FIX,
                    )
                )
        if not any(
            t.predicate.value == OntologyIndex.RDF + "type" and t.object.value == OntologyIndex.OWL + "Class"
            for t in triples
        ):
            problems.append(
                RuleProblem(
                    where="ontology",
                    problem="no owl:Class is declared: a strict graph needs at least one typed entity (NON-EMPTY)",
                    fix="declare the classes of your data, e.g. `kg:Task a owl:Class .`",
                )
            )
        return triples, problems

    def gates(
        self, rules: list[GateIn], onto: OntologyIndex | None, taken: set[str]
    ) -> tuple[list[GateDefinition], list[RuleProblem]]:
        """Check the custom rules: id, syntax, form against ``pass_when``, functions, terms of the ontology.

        Args:
            rules: The rules as the agent wrote them.
            onto: The parsed ontology (None when it does not parse: terms are not checked).
            taken: Ids of the built-in gates.

        Returns:
            The gate definitions to register, and the problems.
        """
        defs: list[GateDefinition] = []
        problems: list[RuleProblem] = []
        seen: set[str] = set()
        for i, rule in enumerate(rules):
            gate_id = rule.gate_id.upper()
            where = f"gates[{i}] {gate_id}"
            if not self.GATE_ID.match(gate_id):
                problems.append(RuleProblem(where=where, problem="invalid gate_id", fix="use letters, digits, - and _"))
            elif gate_id in seen or gate_id in taken or gate_id.startswith("ACYCLIC:"):
                problems.append(
                    RuleProblem(
                        where=where, problem="gate_id already used (another rule or a built-in)", fix="rename it"
                    )
                )
            seen.add(gate_id)
            sparql, shift = self.inline(rule.sparql, turtle=False)
            probe = EmbeddedGates.BASE.sub("<urn:dk:check>", sparql).replace("{{ontology}}", "<urn:dk:onto:check>")
            try:
                FunctionMatrix.check(sparql)
                result = ox.Store().query(probe)
            except DefinitionInvalidError as error:
                problems.append(
                    RuleProblem(
                        where=where,
                        problem=error.message,
                        fix="use deterministic SPARQL 1.1 functions only (no RAND, UUID, STRUUID, BNODE)",
                    )
                )
                continue
            except SyntaxError as error:
                at = self.SPARQL_AT.search(str(error))
                line = int(at.group(1)) if at else None
                column = (int(at.group(2)) - (shift if line == 1 else 0)) if at else None
                detail = at.group(3) if at else str(error)
                problems.append(
                    RuleProblem(
                        where=where,
                        line=line,
                        column=column,
                        excerpt=self.excerpt(rule.sparql, line, column),
                        problem="invalid SPARQL" if detail.startswith("expected one of") else detail[:200],
                        fix="check braces, dots and terms here (prefixes kg, rdf, rdfs, owl, xsd are known)",
                    )
                )
                continue
            ask = isinstance(result, ox.QueryBoolean)
            if not ask and not isinstance(result, ox.QuerySolutions):
                problems.append(
                    RuleProblem(where=where, problem="a rule is a SELECT or an ASK", fix="rewrite it as one")
                )
            elif ask == (rule.pass_when == "empty"):
                problems.append(
                    RuleProblem(
                        where=where,
                        problem=f"pass_when {rule.pass_when} does not fit {'an ASK' if ask else 'a SELECT'}",
                        fix="ASK takes ask_true or ask_false; SELECT takes empty (it lists the offending nodes)",
                    )
                )
            for term in Hints.regex_terms(rule.sparql):
                if onto is not None and not onto.declared(self.base + term):
                    near = onto.closest(term)
                    line = self.locate(rule.sparql, term)
                    problems.append(
                        RuleProblem(
                            where=where,
                            line=line,
                            excerpt=self.excerpt(rule.sparql, line),
                            problem=f"kg:{term} is not declared in the ontology",
                            fix=f"use {' or '.join(f'kg:{n}' for n in near)}" if near else "declare it in the ontology",
                        )
                    )
            defs.append(
                GateDefinition(
                    gate_id=gate_id,
                    sparql=sparql,
                    pass_when=GatePassRule[rule.pass_when.upper()],
                    severity=GateSeverity.BLOCKING,
                    description=rule.description,
                )
            )
        return defs, problems
