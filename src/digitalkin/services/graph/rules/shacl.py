# ruff: file-ignore[complex-structure, boolean-type-hint-positional-argument, too-many-return-statements, too-many-arguments, too-many-locals, too-many-positional-arguments, docstring-missing-exception]
"""SHACL Core and SHACL-SPARQL to gates.

Each constraint of a shape becomes one LOCAL gate (``SELECT ?focus ?value``, pass when empty) bound to the shape's
targets through ``$focus``; the closure of ``rdfs:subClassOf*`` under a target class or ``sh:class`` is inlined from
the ontology at compile time, so a gate never reads the ontology graph.

Supported: ``sh:minCount`` ``maxCount`` ``hasValue`` ``uniqueLang`` ``in`` ``datatype`` ``class`` ``nodeKind``
``min/maxInclusive`` ``min/maxExclusive`` ``min/maxLength`` ``pattern`` (``flags``) ``languageIn`` ``or`` ``and``
``not`` ``xone`` (their members are value-level shapes), ``sh:property``, every property path, the targets
``targetClass`` ``targetNode`` ``targetSubjectsOf`` ``targetObjectsOf`` and implicit class targets, ``sh:severity``,
``sh:deactivated``, ``sh:message``, SHACL-SPARQL ``sh:select`` (``$this``, ``$PATH``, ``sh:prefixes``). Refused (or
skipped with ``strict_unsupported=False``): ``sh:node`` ``closed`` ``equals`` ``disjoint`` ``lessThan``
``qualifiedValueShape``, nested ``sh:property``, ``sh:ask``, SPARQL-based constraint components.

Not mirrored: well-formedness of a literal is only checked for the SPARQL 1.1 casts (integer, decimal, float,
double, boolean, dateTime); ``sh:pattern`` runs on the engine's regex dialect, not Python's ``re``.
"""

import re
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2

from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.rules.closure import OntologyClosure
from digitalkin.services.graph.rules.gate_factory import GateFactory, SparqlText
from digitalkin.services.graph.rules.mutation import Mutation, MutationGrid
from digitalkin.services.graph.rules.triple_index import Term, TripleIndex, Vocab
from digitalkin.services.graph.xsd import XsdLexical


class ShaclCompiler:
    """Compiles the shapes of a SHACL graph into gates on a ``GateFactory``."""

    SH: ClassVar[str] = Vocab.SH
    META: ClassVar[frozenset[str]] = frozenset([
        "path",
        "property",
        "targetClass",
        "targetNode",
        "targetSubjectsOf",
        "targetObjectsOf",
        "severity",
        "message",
        "name",
        "description",
        "order",
        "group",
        "deactivated",
        "flags",
        "sparql",
        "prefixes",
    ])
    VALUE: ClassVar[frozenset[str]] = frozenset([
        "datatype",
        "class",
        "nodeKind",
        "in",
        "minInclusive",
        "maxInclusive",
        "minExclusive",
        "maxExclusive",
        "minLength",
        "maxLength",
        "pattern",
        "languageIn",
        "or",
        "and",
        "not",
        "xone",
    ])
    COUNT: ClassVar[frozenset[str]] = frozenset(["minCount", "maxCount", "hasValue", "uniqueLang"])
    COMPARE: ClassVar[dict[str, str]] = {
        "minInclusive": ">=",
        "maxInclusive": "<=",
        "minExclusive": ">",
        "maxExclusive": "<",
    }
    NODE_KINDS: ClassVar[dict[str, str]] = {
        "IRI": "isIRI(?value)",
        "BlankNode": "isBlank(?value)",
        "Literal": "isLiteral(?value)",
        "BlankNodeOrIRI": "(isBlank(?value) || isIRI(?value))",
        "BlankNodeOrLiteral": "(isBlank(?value) || isLiteral(?value))",
        "IRIOrLiteral": "(isIRI(?value) || isLiteral(?value))",
    }
    PREFIX_HEAD: ClassVar[re.Pattern[str]] = re.compile(
        r"((?:\s*(?:PREFIX\s+[\w.-]*:\s*<[^>]*>|BASE\s*<[^>]*>))*)\s*(.*)", re.DOTALL | re.IGNORECASE
    )

    def __init__(self, shapes: TripleIndex, schema: TripleIndex, factory: GateFactory) -> None:
        """Prepare a compilation.

        Args:
            shapes: The SHACL graph.
            schema: Shapes and ontology together, where ``rdfs:subClassOf`` is read.
            factory: Where the gates go.
        """
        self.s = shapes
        self.schema = schema
        self.f = factory
        self.mutations: list[Mutation] = []
        self.skipped: list[str] = []

    @staticmethod
    def sh(local: str) -> str:
        """Expand a SHACL local name.

        Args:
            local: The local name.

        Returns:
            The IRI.
        """
        return Vocab.SH + local

    def refuse(self, message: str) -> None:
        """Refuse or skip something the compiler does not translate.

        Args:
            message: What and where.

        Raises:
            DefinitionInvalidError: ``GATE_DEFINITION_INVALID`` when ``strict_unsupported`` holds.
        """
        if self.f.options.strict_unsupported:
            raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, message)
        self.skipped.append(message)

    def compile(self) -> None:
        """Compile every targeted shape; gates land in the factory, mutations and skipped shapes in ``self``."""
        sh = self.sh
        referenced = {o for n in self.s.nodes() for o in self.s.objects(n, sh("property"))}
        roots: list[Term] = []
        for node in self.s.nodes():
            kinds = {str(o) for o in self.s.objects(node, Vocab.TYPE)}
            is_shape = f"<{sh('NodeShape')}>" in kinds or f"<{sh('PropertyShape')}>" in kinds
            implicit = is_shape and bool(kinds & {f"<{Vocab.RDFS}Class>", f"<{Vocab.OWL}Class>"})
            if (
                any(
                    p in self.s.predicates(node)
                    for p in map(sh, ("targetClass", "targetNode", "targetSubjectsOf", "targetObjectsOf"))
                )
                or implicit
            ):
                roots.append(node)
            elif is_shape and node not in referenced:
                self.skipped.append(f"shape {node} has no target and is not referenced: nothing to validate")
        for node in roots:
            self.shape(node, *self.targets(node))

    def targets(self, node: Term) -> tuple[str, tuple[str, ...]]:
        """Build the target pattern of a shape.

        Args:
            node: The shape.

        Returns:
            The SPARQL pattern binding ``?focus`` and the declared targets (N-Triples) for the mutation grid.
        """
        s, sh = self.s, self.sh
        declared = list(s.objects(node, sh("targetClass")))
        if {str(o) for o in s.objects(node, Vocab.TYPE)} & {f"<{Vocab.RDFS}Class>", f"<{Vocab.OWL}Class>"}:
            declared.append(node)
        classes: set[ox.NamedNode] = set()
        for c in declared:
            if isinstance(c, ox.NamedNode):
                classes.update(OntologyClosure.descendants(self.schema, c))
        nodes = s.objects(node, sh("targetNode"))
        pattern = SparqlText.targets(
            sorted(classes, key=str),
            nodes,
            s.objects(node, sh("targetSubjectsOf")),
            s.objects(node, sh("targetObjectsOf")),
        )
        names = tuple(sorted({str(d) for d in declared} | {str(n) for n in nodes}))
        return pattern, names

    def path(self, node: Term) -> tuple[str, str | None, bool]:
        """Translate a ``sh:path`` value to a SPARQL path.

        Args:
            node: The path node.

        Returns:
            The path text, the property IRI when it is one property (or its inverse), and whether it is inverse.
        """
        s, sh = self.s, self.sh
        if isinstance(node, ox.NamedNode):
            return str(node), node.value, False
        if (inner := s.value(node, sh("inversePath"))) is not None:
            text, simple, inverse = self.path(inner)
            return f"^({text})", simple, not inverse
        if (head := s.value(node, sh("alternativePath"))) is not None:
            return "(" + "|".join(self.path(m)[0] for m in s.items(head)) + ")", None, False
        for local, op in (("zeroOrMorePath", "*"), ("oneOrMorePath", "+"), ("zeroOrOnePath", "?")):
            if (inner := s.value(node, sh(local))) is not None:
                return f"({self.path(inner)[0]}){op}", None, False
        if s.value(node, Vocab.FIRST) is not None:
            return "(" + "/".join(self.path(m)[0] for m in s.items(node)) + ")", None, False
        msg = f"unsupported sh:path {node}"
        raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg)

    def member(self, node: Term) -> tuple[str, list[Term], list[ox.NamedNode]]:
        """Conjunction of the value-level constraints of a shape used inside ``sh:or`` and its kin.

        Args:
            node: The member shape.

        Returns:
            The expression over ``?value``, the witness hints and the classes it mentions.
        """
        parts: list[str] = []
        hints: list[Term] = []
        classes: list[ox.NamedNode] = []
        for p in self.s.predicates(node):
            local = p[len(Vocab.SH) :] if p.startswith(Vocab.SH) else ""
            if local in self.VALUE:
                for obj in self.s.objects(node, p):
                    expr, h, c = self.value_expr(node, local, obj)
                    parts.append(expr)
                    hints += h
                    classes += c
            elif local not in {"flags", "name", "message", "description"} and p != Vocab.TYPE:
                self.refuse(f"sh:{local or p} inside a logical constraint is not supported")
        return (" && ".join(parts) or "true"), hints, classes

    def value_expr(self, node: Term, local: str, obj: Term) -> tuple[str, list[Term], list[ox.NamedNode]]:
        """Boolean expression over ``?value`` that holds when a value node satisfies a constraint (never errors).

        Args:
            node: The shape holding the constraint.
            local: The constraint (``datatype``, ``class``...).
            obj: Its value.

        Returns:
            The expression, the witness hints and the classes it mentions.
        """
        t = SparqlText.term
        if local == "datatype":
            if obj.value == Vocab.RDF + "langString":
                return '(isLiteral(?value) && LANG(?value) != "")', [], []
            form = XsdLexical.cast_check(obj.value, t(obj)) if isinstance(obj, ox.NamedNode) else ""
            return f"(isLiteral(?value) && sameTerm(DATATYPE(?value), {t(obj)}){form})", [], []
        if local == "class":
            named = [obj] if isinstance(obj, ox.NamedNode) else []
            below = OntologyClosure.descendants(self.schema, named[0]) if named else []
            below_text = " ".join(str(c) for c in below)
            return f"(!isLiteral(?value) && EXISTS {{ VALUES ?c {{ {below_text} }} ?value a ?c }})", [], named
        if local == "nodeKind":
            return self.NODE_KINDS[obj.value.removeprefix(Vocab.SH)], [], []
        if local == "in":
            items = self.s.items(obj)
            return "(" + (" || ".join(f"sameTerm(?value, {t(i)})" for i in items) or "false") + ")", items, []
        if local in self.COMPARE:
            return (
                f"COALESCE(isLiteral(?value) && ?value {self.COMPARE[local]} {t(obj)}, false)",
                MutationGrid.around(obj),
                [],
            )
        if local in {"minLength", "maxLength"}:
            n = int(obj.value)
            op = ">=" if local == "minLength" else "<="
            hints: list[Term] = [ox.Literal("a" * k) for k in {max(n - 1, 0), n, n + 1}]
            return f"COALESCE(!isBlank(?value) && STRLEN(STR(?value)) {op} {n}, false)", hints, []
        if local == "pattern":
            flags = self.s.value(node, self.sh("flags"))
            extra = f", {t(flags)}" if flags is not None else ""
            return f"COALESCE(REGEX(STR(?value), {t(obj)}{extra}), false)", [], []
        if local == "languageIn":
            tags = self.s.items(obj)
            test = " || ".join(f"LANGMATCHES(LANG(?value), {t(i)})" for i in tags) or "false"
            return (
                f'COALESCE(isLiteral(?value) && LANG(?value) != "" && ({test}), false)',
                [ox.Literal("x", language=i.value) for i in tags],
                [],
            )
        members = [self.member(m) for m in (self.s.items(obj) if local != "not" else [obj])]
        exprs = [m[0] for m in members]
        hints = [h for m in members for h in m[1]]
        classes = [c for m in members for c in m[2]]
        if local == "or":
            return "(" + (" || ".join(exprs) or "false") + ")", hints, classes
        if local == "and":
            return "(" + (" && ".join(exprs) or "true") + ")", hints, classes
        if local == "not":
            return f"(!({exprs[0]}))", hints, classes
        return "((" + " + ".join(f"IF({e}, 1, 0)" for e in exprs) + ") = 1)", hints, classes

    def shape(self, node: Term, target: str, names: tuple[str, ...]) -> None:
        """Compile the constraints of one shape (and, for a node shape, its property shapes).

        Args:
            node: The shape.
            target: The target pattern of the focus nodes.
            names: The declared targets, for the grid.
        """
        s, sh, _f = self.s, self.sh, self.f
        if any(o.value == "true" for o in s.objects(node, sh("deactivated")) if isinstance(o, ox.Literal)):
            return
        warning = ox.NamedNode(sh("Warning")) in s.objects(node, sh("severity"))
        message = next((o.value for o in s.objects(node, sh("message")) if isinstance(o, ox.Literal)), "")
        ident = node.value if isinstance(node, ox.NamedNode) else ""
        raw_path = s.value(node, sh("path"))
        text, simple, inverse = self.path(raw_path) if raw_path is not None else (None, None, False)
        scope = "LOCAL" if raw_path is None or simple is not None else "PATH"
        where = f"shape {node}"
        for p in s.predicates(node):
            if not p.startswith(Vocab.SH):
                continue
            local = p[len(Vocab.SH) :]
            base = ("SHACL", ident, target, text or "", local)
            if local == "property":
                if raw_path is not None:
                    self.refuse(f"{where}: sh:property nested in a property shape is not supported")
                    continue
                for child in s.objects(node, p):
                    self.shape(child, target, names)
            elif local == "sparql":
                for constraint in s.objects(node, p):
                    self.sparql(node, constraint, target, text, ident, warning)
            elif local in self.COUNT or local in self.VALUE:
                if local in self.COUNT and text is None:
                    self.refuse(f"{where}: sh:{local} needs a sh:path")
                    continue
                for obj in s.objects(node, p):
                    self.constraint(
                        node, local, obj, target, names, text, simple, inverse, scope, warning, message, base
                    )
            elif local not in self.META:
                self.refuse(f"{where}: sh:{local} is not supported")

    def label(self, obj: Term) -> str:
        """Text of a constraint value for a gate description, free of blank node labels.

        Args:
            obj: The value: a term, an RDF list (its members in order) or a blank shape (its SHACL constraints).

        Returns:
            The text.
        """
        if isinstance(obj, ox.BlankNode) and self.s.value(obj, Vocab.FIRST) is None:
            parts = (
                f"sh:{p[len(Vocab.SH) :]} {self.label(o)}"
                for p in self.s.predicates(obj)
                if p.startswith(Vocab.SH)
                for o in self.s.objects(obj, p)
            )
            return "[" + " ; ".join(parts) + "]"
        if isinstance(obj, ox.BlankNode) or (isinstance(obj, ox.NamedNode) and obj.value == Vocab.NIL):
            return "(" + " ".join(self.label(i) for i in self.s.items(obj)) + ")"
        return str(obj)

    def constraint(
        self,
        node: Term,
        local: str,
        obj: Term,
        target: str,
        names: tuple[str, ...],
        text: str | None,
        simple: str | None,
        inverse: bool,
        scope: str,
        warning: bool,
        message: str,
        base: tuple[str, ...],
    ) -> None:
        """Emit the gate and the mutation of one constraint value.

        Args:
            node: The shape.
            local: The constraint local name.
            obj: Its value.
            target: Target pattern.
            names: Declared targets.
            text: SPARQL path or None.
            simple: Property IRI when the path is one property.
            inverse: Inverse path.
            scope: Gate scope class.
            warning: Severity.
            message: ``sh:message`` of the shape.
            base: Identity prefix of the gate key.
        """
        grid = MutationGrid
        prefix = f"SHACL-{local.upper()}"
        key = (*base, str(obj))
        comp = f"sh:{local}"
        desc = message or f"{comp} {self.label(obj)} on {text or 'the focus node'}"
        if local in {"minCount", "maxCount"}:
            n = int(obj.value)
            if local == "minCount" and n <= 0:
                return
            sparql = SparqlText.count_gate(
                target, text or "", **({"minimum": n} if local == "minCount" else {"maximum": n})
            )
            gid = self.f.add(prefix, key, sparql, scope=scope, warning=warning, description=desc)
            if simple is not None:
                counts = (n - 1, n) if local == "minCount" else (n + 1, n)
                self.mutations.append(
                    grid.cardinality(
                        gid, comp, names, simple, inverse=inverse, break_count=counts[0], pass_count=counts[1]
                    )
                )
            return
        if local == "hasValue":
            held = f"?focus {text} ?value FILTER(sameTerm(?value, {SparqlText.term(obj)}))"
            sparql = (
                f"SELECT DISTINCT ?focus WHERE {{ GRAPH {{{{data}}}} {{ {target} FILTER NOT EXISTS {{ {held} }} }} }}"
            )
            gid = self.f.add(prefix, key, sparql, scope=scope, warning=warning, description=desc)
            if simple is not None:
                self.mutations.append(Mutation(gid, comp, names, simple, inverse, (grid.fresh(),), (), (obj,), ()))
            return
        if local == "uniqueLang":
            if obj.value != "true":
                return
            sparql = (
                f"SELECT ?focus ?lang WHERE {{ GRAPH {{{{data}}}} {{ {target} ?focus {text} ?value "
                f'FILTER(isLiteral(?value) && LANG(?value) != "") BIND(LCASE(LANG(?value)) AS ?lang) }} }} '
                "GROUP BY ?focus ?lang HAVING (COUNT(DISTINCT ?value) > 1)"
            )
            gid = self.f.add(prefix, key, sparql, scope=scope, warning=warning, description=desc)
            if simple is not None:
                en, fr = ox.Literal("a", language="en"), ox.Literal("b", language="fr")
                self.mutations.append(
                    Mutation(gid, comp, names, simple, inverse, (en, ox.Literal("b", language="en")), (), (en, fr), ())
                )
            return
        expr, hints, classes = self.value_expr(node, local, obj)
        key = (*base, expr)
        gid = self.f.add(
            prefix, key, SparqlText.value_gate(target, text, expr), scope=scope, warning=warning, description=desc
        )
        if simple is not None:
            self.mutations.append(
                grid.values(gid, comp, names, simple, inverse=inverse, expr=expr, hints=hints, classes=classes)
            )

    def sparql(self, shape: Term, constraint: Term, target: str, text: str | None, ident: str, warning: bool) -> None:
        """Compile a SHACL-SPARQL constraint: its query becomes a gate, ``$this`` bound as ``$focus``.

        Args:
            shape: The shape.
            constraint: The ``sh:sparql`` node.
            target: Target pattern (restricts the focus nodes when the shape has targets).
            text: SPARQL path of a property shape, substituted for ``$PATH``.
            ident: The shape IRI, part of the gate identity.
            warning: Severity.
        """
        s, sh = self.s, self.sh
        if any(o.value == "true" for o in s.objects(constraint, sh("deactivated")) if isinstance(o, ox.Literal)):
            return
        select = s.value(constraint, sh("select"))
        if select is None:
            self.refuse(f"shape {shape}: only sh:select is supported in sh:sparql (sh:ask is not)")
            return
        query = select.value
        for var in ("shapesGraph", "currentShape"):
            if re.search(rf"[?$]{var}\b", query):
                self.refuse(f"shape {shape}: ${var} is not bound by the graph service")
                return
        query = re.sub(r"[?$]this\b", "?focus", query)
        if text is not None:
            query = re.sub(r"[?$]PATH\b", lambda _: text, query)
        found = self.PREFIX_HEAD.match(query)
        head, body = found.groups() if found else ("", query)
        if not re.match(r"SELECT\b", body, re.IGNORECASE):
            self.refuse(f"shape {shape}: sh:select is not a SELECT query")
            return
        declared = self.prefixes(constraint) or self.prefixes(shape)
        if target:
            body = f"SELECT * WHERE {{ GRAPH {{{{data}}}} {{ {target} }} {{ {body} }} }}"
        sparql = "\n".join([*declared, head.strip(), body]).strip()
        scope = "LOCAL" if re.search(r"\?focus\b", sparql) else "GLOBAL"
        message = next((o.value for o in s.objects(constraint, sh("message")) if isinstance(o, ox.Literal)), "")
        self.f.add(
            "SHACL-SPARQL",
            ("SHACL", ident, target, text or "", "sparql", " ".join(query.split())),
            sparql,
            scope=scope,
            warning=warning,
            description=message or f"SHACL-SPARQL constraint of {shape}",
        )

    def prefixes(self, holder: Term) -> list[str]:
        """Read ``sh:prefixes`` / ``sh:declare`` (following ``owl:imports``) into PREFIX lines.

        Args:
            holder: The node carrying ``sh:prefixes``.

        Returns:
            PREFIX declarations.
        """
        lines: list[str] = []
        todo = list(self.s.objects(holder, self.sh("prefixes")))
        seen: set[Term] = set()
        while todo:
            if (ont := todo.pop()) in seen:
                continue
            seen.add(ont)
            todo += self.s.objects(ont, Vocab.OWL + "imports")
            for decl in self.s.objects(ont, self.sh("declare")):
                pfx, ns = self.s.value(decl, self.sh("prefix")), self.s.value(decl, self.sh("namespace"))
                if pfx is not None and ns is not None:
                    lines.append(f"PREFIX {pfx.value}: <{ns.value}>")
        return sorted(set(lines))
