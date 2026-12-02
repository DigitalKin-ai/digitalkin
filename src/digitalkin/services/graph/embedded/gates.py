"""Custom gate evaluation of the local graph strategy (EMPTY / ASK_FALSE / ASK_TRUE pass rules)."""

import datetime as dt
import fnmatch
import functools
import re
import time
from collections.abc import Callable, Iterable
from typing import ClassVar, cast

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2
from google.protobuf.struct_pb2 import Struct
from google.protobuf.timestamp_pb2 import Timestamp

from digitalkin.logger import logger
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.digests import GraphDigests
from digitalkin.services.graph.embedded.builtins import EmbeddedBuiltins
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql, GraphTerms
from digitalkin.services.graph.errors import GraphServiceError


class EmbeddedGates:
    """Describe and evaluate custom gates.

    ``{{base}}`` and ``{{data}}`` expand to the IRI of the evaluated graph (use them as
    ``GRAPH {{data}} { ... }``), ``{{ontology}}`` to ``urn:dk:onto:<sha256>`` of the
    pinned ontology (the data graph itself for an OPEN graph, which has none). The dataset of a gate holds the data and
    the ontology, merged in the default graph and as named graphs. A ``$focus`` gate is LOCAL:
    it runs once per subject touched by the patch, ``?focus`` bound and projected. Above ``batch_above`` touched
    nodes (a write passes ``min(500, max(16, triples // 200))``, else ``LOCAL_BATCH``) it runs once over the graph,
    on the GLOBAL budget, rewritten as the graph service rewrites it (``GraphChecks.one_pass``: an ASK becomes
    ``SELECT DISTINCT ?focus``), and keeps what the touched nodes match; a gate one pass would change the meaning of
    runs node by node, and fails closed past 500 nodes, as on the graph service.

    Time is read from an injected ``clock`` (seconds, monotonic), so a verdict never depends on the wall clock of
    the test machine; budgets stay enforced (``budget_ms`` capped at the default of the scope class, else that
    default: LOCAL 250 ms, PATH 1 s, GLOBAL 10 s; at the audit stage the GLOBAL default caps every gate). ``NOW()``
    is replaced, before the query runs and at any depth, by the receipt's ``evaluated_at`` as an ``xsd:dateTime``
    literal, so a time-dependent verdict replays identically.
    """

    LOCAL_BATCH: ClassVar[int] = 64
    HINT_CHARS: ClassVar[int] = 1024
    TOO_MANY_NODES: ClassVar[str] = "Import the document with REPLACE, or in smaller MERGEs."
    FOCUS: ClassVar[re.Pattern[str]] = re.compile(r"[?$]focus\b")
    BASE: ClassVar[re.Pattern[str]] = re.compile(r"\{\{(base|data)\}\}")

    @staticmethod
    def sparql_sha(sparql: str) -> str:
        """Hash a query with its whitespace normalized.

        Args:
            sparql: The query text.

        Returns:
            The hex sha256.
        """
        return GraphDigests.sparql(sparql)

    @staticmethod
    def default_budget(scope_class: graph_enums_pb2.GateScopeClass) -> int:
        """Give the budget of a gate that sets none.

        Args:
            scope_class: The effective scope class of the gate.

        Returns:
            The default budget in milliseconds.
        """
        return {
            graph_enums_pb2.LOCAL: EmbeddedLimits.gate_budget_local_ms,
            graph_enums_pb2.PATH: EmbeddedLimits.gate_budget_path_ms,
        }.get(scope_class, EmbeddedLimits.gate_budget_global_ms)

    @staticmethod
    def runs_at(gate: graph_messages_pb2.GateDefinition, stage: int) -> bool:
        """Whether a registered gate runs at a stage: the stages it lists, else every stage but a custom GLOBAL gate's.

        An unfocused gate reads the whole graph, so without stages it runs in the audit only.

        Args:
            gate: A described gate.
            stage: The ``GateStage``.

        Returns:
            Whether the gate runs.
        """
        if gate.stages:
            return stage in gate.stages
        return gate.builtin or gate.scope_class != graph_enums_pb2.GLOBAL or stage == graph_enums_pb2.STAGE_AUDIT

    @classmethod
    def describe(cls, gate: graph_messages_pb2.GateDefinition) -> graph_messages_pb2.GateDefinition:
        """Fill the output fields of a gate (sha, effective scope class, version).

        Args:
            gate: The gate as registered.

        Returns:
            A copy with ``sparql_sha256``, ``scope_class`` and ``version`` set.
        """
        out = graph_messages_pb2.GateDefinition()
        out.CopyFrom(gate)
        out.builtin = False  # type: ignore[misc]  # protobuf stub: __slots__
        out.sparql_sha256 = cls.sparql_sha(gate.sparql)  # type: ignore[misc]  # protobuf stub: __slots__
        if not out.version:
            out.version = "1"  # type: ignore[misc]  # protobuf stub: __slots__
        if not out.scope_class:
            out.scope_class = (  # type: ignore[misc]  # protobuf stub: __slots__
                graph_enums_pb2.LOCAL if cls.FOCUS.search(gate.sparql) else graph_enums_pb2.GLOBAL
            )
        return out

    @classmethod
    def set_sha(cls, gates: Iterable[graph_messages_pb2.GateDefinition]) -> str:
        """Hash a gate set independently of order.

        Args:
            gates: The gates.

        Returns:
            The hex sha256.
        """
        return GraphDigests.sorted_lines(
            f"{g.gate_id}|{g.sparql_sha256 or cls.sparql_sha(g.sparql)}|{g.pass_when}|{g.severity}|{g.version}"
            for g in gates
        )

    @staticmethod
    @functools.lru_cache(maxsize=1024)
    def expanded(sparql: str, data: str, ontology: str) -> str:
        """Expand a gate's placeholders and guard the result, once per query and dataset.

        Args:
            sparql: The gate query.
            data: The IRI of the evaluated graph (``{{base}}``, ``{{data}}``).
            ontology: The IRI of the ontology graph (``{{ontology}}``).

        Returns:
            The guarded query text (a refusal is raised again on every call, never cached).
        """
        return EmbeddedSparql.checked_query(
            EmbeddedGates.BASE.sub(f"<{data}>", sparql).replace("{{ontology}}", f"<{ontology}>")
        )

    @classmethod
    def evaluate(  # ruff: ignore[too-many-arguments]
        cls,
        gates: Iterable[graph_messages_pb2.GateDefinition],
        stage: int,
        graph_id: str,
        graph_iri: str,
        content: Iterable[ox.Triple],
        touched: set[ox.NamedNode | ox.BlankNode] | None,
        ontology_sha256: str | None,
        *,
        store: ox.Store | None = None,
        clock: Callable[[], float] = time.perf_counter,
        described: bool = False,
        wall: Callable[[], dt.datetime] | None = None,
        batch_above: int | None = None,
        builtins: EmbeddedBuiltins | None = None,
    ) -> graph_messages_pb2.GateReport:
        """Evaluate the applicable gates on a candidate content.

        Args:
            gates: Bound gates then call gates.
            stage: The ``GateStage`` of the write.
            graph_id: The graph name, matched by ``graph_patterns``.
            graph_iri: The IRI the content is evaluated under.
            content: The candidate triples, for a caller that holds them outside any store (the test harness): they
                are loaded into a private store. The engine always passes ``store``, so a graph is never copied.
            touched: Subjects touched by the patch (``None`` = audit, the whole graph).
            ontology_sha256: The pinned ontology of the graph, recorded in the report.
            store: A store that already holds the candidate content in the graph ``graph_iri`` (the live store,
                with the delta applied); the content is then ignored.
            clock: Monotonic seconds, read around every gate for ``elapsed_ms`` and the budget.
            described: The gates went through ``describe`` already (registered or described call gates).
            wall: The wall clock stamping ``evaluated_at`` and replacing ``NOW()`` (UTC now when ``None``).
            batch_above: Touched nodes above which a LOCAL gate runs once over the graph (``LOCAL_BATCH`` when
                ``None``): a run per node costs the number of touched nodes, one pass costs the size of the graph.
            builtins: The built-ins of the graph ontology, whose failures get the service's corrective hints.

        Returns:
            The verdict receipt; ``passed`` is false when a blocking gate failed or errored.
        """
        applicable = [
            g if described else cls.describe(g)
            for g in gates
            if (not g.stages or stage in g.stages)
            and (not g.graph_patterns or any(fnmatch.fnmatchcase(graph_id, p) for p in g.graph_patterns))
        ]
        report = graph_messages_pb2.GateReport(passed=True, gate_set_sha256=cls.set_sha(applicable))
        if ontology_sha256:
            report.ontology_sha256 = ontology_sha256  # type: ignore[misc]  # protobuf stub: __slots__
        report.evaluated_at.FromDatetime((wall or (lambda: dt.datetime.now(dt.UTC)))())
        if not applicable:
            return report
        name = ox.NamedNode(graph_iri)
        graphs: list[ox.NamedNode | ox.BlankNode] = (
            [name, ox.NamedNode(f"urn:dk:onto:{ontology_sha256}")] if ontology_sha256 else [name]
        )
        if store is None:
            store = ox.Store()
            store.extend(GraphTerms.quads(content, name))
        now = f'"{report.evaluated_at.ToJsonString()}"^^<{GraphTerms.XSD_DATETIME}>'
        for gate in applicable:
            verdict = cls._run(
                store,
                graphs,
                gate,
                touched,
                now,
                clock,
                (stage, cls.LOCAL_BATCH if batch_above is None else batch_above),
            )
            if builtins is not None and gate.builtin and verdict.status == graph_enums_pb2.FAIL:
                del verdict.hints[:]
                verdict.hints.extend(
                    builtins.hints(
                        gate.gate_id, [{k: v.string_value for k, v in r.fields.items()} for r in verdict.rows]
                    )
                )
            report.verdicts.append(verdict)
            if verdict.status != graph_enums_pb2.PASS and verdict.severity != graph_enums_pb2.WARNING:
                report.passed = False  # type: ignore[misc]  # protobuf stub: __slots__
        return report

    @classmethod
    def _run(
        cls,
        store: ox.Store,
        graphs: list[ox.NamedNode | ox.BlankNode],
        gate: graph_messages_pb2.GateDefinition,
        touched: set[ox.NamedNode | ox.BlankNode] | None,
        now: str,
        clock: Callable[[], float],
        run: tuple[int, int],
    ) -> graph_messages_pb2.GateVerdict:
        """Run one gate and build its verdict.

        Args:
            store: A store holding the candidate content in ``graphs[0]``, and the ontology in ``graphs[1]`` if any.
            graphs: The dataset: the graph name, then the ontology graph of a strict graph.
            gate: A described gate.
            touched: Touched subjects, or ``None`` for a full evaluation.
            now: The ``xsd:dateTime`` literal that replaces ``NOW()`` (the receipt's ``evaluated_at``).
            clock: Monotonic seconds.
            run: The ``GateStage`` and the touched nodes above which a LOCAL gate runs once.

        Returns:
            The verdict (``GATE_ERROR`` on any evaluation failure: fail closed).
        """
        audit = run[0] == graph_enums_pb2.STAGE_AUDIT and touched is None
        verdict = graph_messages_pb2.GateVerdict(
            gate_id=gate.gate_id,
            version=gate.version,
            severity=gate.severity or graph_enums_pb2.BLOCKING,
            sparql_sha256=gate.sparql_sha256,
            scope_class=gate.scope_class,
            status=graph_enums_pb2.PASS,
        )
        local = gate.scope_class == graph_enums_pb2.LOCAL and touched is not None
        one_pass = local and touched is not None and len(touched) > run[1]
        max_rows = gate.max_rows if gate.HasField("max_rows") else EmbeddedLimits.gate_max_rows_default
        focuses: list[ox.NamedNode | ox.BlankNode | None] = list(touched) if local and touched is not None else [None]
        own = gate.budget_ms if gate.HasField("budget_ms") else cls.default_budget(gate.scope_class)
        default = cls.default_budget(graph_enums_pb2.GLOBAL if one_pass or audit else gate.scope_class)
        budget = min(gate.budget_ms, default) if gate.HasField("budget_ms") and not one_pass else default
        if budget < own and gate.HasField("budget_ms"):
            # TODO(validate): GRAPH-GATE-BUDGET-CAP an explicit budget_ms above its cap is lowered; a wider audit or
            #  one-pass budget is the rule and is not logged (one line per gate per audit flooded the logs)
            logger.info(
                "[VALIDATE GRAPH-GATE-BUDGET-CAP] gate %s runs on %d ms (own %d, stage %s, one pass: %s)",
                gate.gate_id,
                budget,
                own,
                graph_enums_pb2.GateStage.Name(run[0]),
                one_pass,
            )
        started = clock()
        if "{{ontology}}" in gate.sparql:
            # TODO(validate): GRAPH-GATE-ONTOLOGY-DATASET {{ontology}} is urn:dk:onto:<sha256> (data graph if OPEN)
            logger.info(
                "[VALIDATE GRAPH-GATE-ONTOLOGY-DATASET] gate %s reads {{ontology}} as %s",
                gate.gate_id,
                graphs[-1].value,
            )
        try:
            sparql = GraphChecks.with_now(cls.expanded(gate.sparql, graphs[0].value, graphs[-1].value), now)
            if one_pass and touched is not None and (once := GraphChecks.one_pass(sparql)) is not None:
                cls._query_once(store, graphs, once, touched, gate, verdict, max_rows)
            else:
                cls._query(store, graphs, sparql, focuses, gate, verdict, max_rows, audit=audit)
        except (GraphServiceError, RuntimeError, SyntaxError, ValueError, OSError) as e:
            logger.warning("[embedded graph] gate %s could not be evaluated: %s", gate.gate_id, e)
            verdict.status = graph_enums_pb2.GATE_ERROR  # type: ignore[misc]  # protobuf stub: __slots__
            # An OSError may carry a host path: its text stays out of the hint.
            cause = (
                e.message
                if isinstance(e, GraphServiceError)
                else "gate evaluation failed"
                if isinstance(e, OSError)
                else str(e)
            )
            hint = f"{gate.gate_id}: {cause} (fail closed)"
            if GraphChecks.utf16(hint) > cls.HINT_CHARS:  # cut in UTF-16 code units, as the service's JS slice
                hint = f"{hint.encode('utf-16-le')[: 2 * cls.HINT_CHARS].decode('utf-16-le', 'ignore')}…"
            # TODO(validate): GRAPH-GATE-ERROR-CAUSE a GATE_ERROR verdict carries "<gate_id>: <cause> (fail closed)"
            logger.info("[VALIDATE GRAPH-GATE-ERROR-CAUSE] %s", hint)
            verdict.hints.append(hint)
        verdict.elapsed_ms = (clock() - started) * 1000  # type: ignore[misc]  # protobuf stub: __slots__
        verdict.delta_only = local  # type: ignore[misc]  # protobuf stub: __slots__
        if verdict.elapsed_ms > budget:
            # TODO(validate): GRAPH-GATE-BUDGETS a gate without budget_ms gets its class default; the verdict says so
            logger.info(
                "[VALIDATE GRAPH-GATE-BUDGETS] gate %s took %.1f ms, budget %d ms",
                gate.gate_id,
                verdict.elapsed_ms,
                budget,
            )
            verdict.status = graph_enums_pb2.GATE_ERROR  # type: ignore[misc]  # protobuf stub: __slots__
            verdict.over_budget = True  # type: ignore[misc]  # protobuf stub: __slots__
            del verdict.hints[:]
            verdict.hints.append(
                cls.TOO_MANY_NODES if one_pass else f"{gate.gate_id}: over its budget of {budget} ms (fail closed)"
            )
        elif verdict.status == graph_enums_pb2.PASS and verdict.row_count:
            verdict.status = graph_enums_pb2.FAIL  # type: ignore[misc]  # protobuf stub: __slots__
            if gate.description:
                verdict.hints.append(f"{gate.gate_id}: {gate.description}")
        return verdict

    @classmethod
    def _query(
        cls,
        store: ox.Store,
        graphs: list[ox.NamedNode | ox.BlankNode],
        sparql: str,
        focuses: list[ox.NamedNode | ox.BlankNode | None],
        gate: graph_messages_pb2.GateDefinition,
        verdict: graph_messages_pb2.GateVerdict,
        max_rows: int,
        *,
        audit: bool,
    ) -> None:
        """Run a gate query once per focus and accumulate the rows into the verdict.

        An audit asks a LOCAL or PATH ASK gate about every IRI subject of the graph, one by one: unbound, the ASK
        would turn existential. Every other audit gate runs unbound.

        Args:
            store: A store holding the dataset of the gate.
            graphs: The graph name, then the ontology graph of a strict graph.
            sparql: The expanded, guarded gate query.
            focuses: The ``?focus`` bindings (``None`` = unbound).
            gate: A described gate.
            verdict: The verdict, updated in place.
            max_rows: Cap on the sample rows kept in the verdict.
            audit: The audit stage.

        Raises:
            ValueError: More than ``local_batch_max`` touched nodes, or ``audit_ask_nodes`` audited subjects, to
                check one by one (the gate fails closed).
        """
        if audit and gate.scope_class != graph_enums_pb2.GLOBAL and gate.pass_when != graph_enums_pb2.EMPTY:
            cap = EmbeddedLimits.audit_ask_nodes
            focuses = [
                row["s"]
                for row in cast(
                    "ox.QuerySolutions",
                    store.query(
                        f"SELECT DISTINCT ?s WHERE {{ ?s ?p ?o FILTER(isIRI(?s)) }} LIMIT {cap + 1}",
                        default_graph=graphs[0],
                    ),
                )
            ]
            # TODO(validate): GRAPH-AUDIT-ASK-NODES an audit asks a LOCAL / PATH ASK gate node by node, 10000 at most
            logger.info(
                "[VALIDATE GRAPH-AUDIT-ASK-NODES] gate %s asked about %d subjects one by one",
                gate.gate_id,
                len(focuses),
            )
            if len(focuses) > cap:
                msg = f"more than {cap} nodes to ask one by one; write the gate as a SELECT"
                raise ValueError(msg)
        elif len(focuses) > EmbeddedLimits.local_batch_max:
            # TODO(validate): GRAPH-LOCAL-BATCH-CAP node by node past 500 touched nodes fails closed, as the service
            logger.info(
                "[VALIDATE GRAPH-LOCAL-BATCH-CAP] gate %s: %d nodes to check one by one, fail closed",
                gate.gate_id,
                len(focuses),
            )
            msg = f"the patch touches more than {EmbeddedLimits.local_batch_max} nodes. {cls.TOO_MANY_NODES}"
            raise ValueError(msg)
        for focus in focuses:
            result = store.query(
                sparql,
                prefixes=EmbeddedSparql.PREDECLARED,
                default_graph=[*graphs],
                named_graphs=graphs,
                substitutions=None if focus is None else {ox.Variable("focus"): focus},
            )
            cls._collect(result, gate, verdict, max_rows, None)

    @classmethod
    def _query_once(
        cls,
        store: ox.Store,
        graphs: list[ox.NamedNode | ox.BlankNode],
        sparql: str,
        touched: set[ox.NamedNode | ox.BlankNode],
        gate: graph_messages_pb2.GateDefinition,
        verdict: graph_messages_pb2.GateVerdict,
        max_rows: int,
    ) -> None:
        """Run a LOCAL gate once over the graph, ``?focus`` free, and keep what the touched nodes match.

        An EMPTY gate keeps the rows whose ``?focus`` was touched. An ASK gate, rewritten to list the nodes it
        matches, fails on each touched node it matches (``ASK_FALSE``) or does not match (``ASK_TRUE``).

        Args:
            store: A store holding the dataset of the gate.
            graphs: The graph name, then the ontology graph of a strict graph.
            sparql: The gate rewritten by ``GraphChecks.one_pass``.
            touched: The nodes the write touched.
            gate: A described gate.
            verdict: The verdict, updated in place.
            max_rows: Cap on the sample rows kept in the verdict.
        """
        # TODO(validate): GRAPH-GATE-BATCH a LOCAL gate over many touched nodes runs once, rewritten as the service does
        logger.info(
            "[VALIDATE GRAPH-GATE-BATCH] gate %s ran once over the graph for %d touched nodes",
            gate.gate_id,
            len(touched),
        )
        result = store.query(sparql, prefixes=EmbeddedSparql.PREDECLARED, default_graph=[*graphs], named_graphs=graphs)
        if gate.pass_when == graph_enums_pb2.EMPTY:
            cls._collect(result, gate, verdict, max_rows, touched)
            return
        matched = {row["focus"] for row in cast("ox.QuerySolutions", result)} & touched
        verdict.row_count += len(matched if gate.pass_when == graph_enums_pb2.ASK_FALSE else touched - matched)  # type: ignore[misc]  # protobuf stub: __slots__

    @staticmethod
    def _collect(
        result: ox.QuerySolutions | ox.QueryBoolean | ox.QueryTriples,
        gate: graph_messages_pb2.GateDefinition,
        verdict: graph_messages_pb2.GateVerdict,
        max_rows: int,
        only: set[ox.NamedNode | ox.BlankNode] | None,
    ) -> None:
        """Add the rows of one evaluation to the verdict.

        Args:
            result: The engine result.
            gate: A described gate.
            verdict: The verdict, updated in place.
            max_rows: Cap on the sample rows kept in the verdict.
            only: Keep the rows whose ``?focus`` is in this set (``None`` = keep all).
        """
        if isinstance(result, ox.QuerySolutions):
            variables = [v.value for v in result.variables]
            for row in result:
                if only is not None and row["focus"] not in only:
                    continue
                verdict.row_count += 1  # type: ignore[misc]  # protobuf stub: __slots__
                if len(verdict.rows) < max_rows:
                    verdict.rows.append(Struct())
                    verdict.rows[-1].update({v: str(row[v]) for v in variables if row[v] is not None})
        elif bool(result) == (gate.pass_when == graph_enums_pb2.ASK_FALSE):
            verdict.row_count += 1  # type: ignore[misc]  # protobuf stub: __slots__
