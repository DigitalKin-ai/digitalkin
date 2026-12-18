"""Writes: create, patch, batch, validate, restore, drop and rule rebinding.

A write is planned, then committed. Planning applies the delta to the live store (``_stage``), runs the gates on it
and, when it is refused or only a dry run, takes it back (``_discard``); committing keeps the staged delta and
appends the version to the journal. A batch plans every item first and discards all of them if one is refused.
"""

import datetime as dt
import itertools
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import cast

import pyoxigraph as ox
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.checks import GraphChecks
from digitalkin.services.graph.embedded.bindings import BindingsMixin
from digitalkin.services.graph.embedded.db import GraphRecord, JournalEntry
from digitalkin.services.graph.embedded.delta import DeltaBuilder
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import EmbeddedSparql, GraphTerms
from digitalkin.services.graph.errors import GraphServiceError
from digitalkin.services.graph.rules.triple_index import Vocab


@dataclass
class _Plan:
    """A checked write, ready to commit."""

    rec: GraphRecord
    created: bool
    added: set[ox.Triple]
    removed: set[ox.Triple]
    skipped: int
    report: graph_messages_pb2.GateReport
    kind: graph_enums_pb2.VersionKind
    key: str = ""
    provenance: graph_messages_pb2.WriteProvenance | None = None
    staged: bool = False

    @property
    def unchanged(self) -> bool:
        """True when the patch changes nothing."""
        return not self.added and not self.removed and not self.created and self.kind != graph_enums_pb2.RULES


class WriteMixin(BindingsMixin):  # RPCs are added by the mixins
    """Every RPC that changes a graph, with its CAS, quotas and gates."""

    def _new_record(
        self,
        ref: graph_messages_pb2.GraphRef,
        visibility: common_enums_pb2.Visibility,
        schema_mode: graph_enums_pb2.SchemaMode,
        ontology_sha: str | None,
        gate_set_sha: str | None,
    ) -> GraphRecord:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check the caller may create a graph and build its (unregistered) record.

        Args:
            ref: The graph name.
            visibility: The requested visibility (only meaningful for ``USERS``).
            schema_mode: ``STRICT`` / ``OPEN`` (unspecified = open).
            ontology_sha: The ontology to bind.
            gate_set_sha: The gate set to bind.

        Returns:
            The record, at version 0.

        Raises:
            GraphServiceError: Taken name, quota, refused visibility, bad schema binding or no right to create.
        """
        target = self._target(ref)
        setup = target.setup
        if setup is not None and (
            target.context_id != setup.current_version_id
            or not (self.user_id == setup.owner_id or self.role == common_enums_pb2.ORG_ADMIN)
            or setup.organization_id != self.organization_id
        ):
            raise GraphServiceError.of(
                graph_enums_pb2.SETUP_VERSION_READ_ONLY,
                "only the setup owner or an organization admin writes the current version",
            )
        existing = self.db.graphs.get((target.context_id, target.organization_id, ref.graph_id))
        if existing is not None and existing.status != graph_enums_pb2.PURGING:
            raise GraphServiceError.of(
                graph_enums_pb2.GRAPH_ALREADY_EXISTS, f"graph {ref.graph_id!r} already exists", ref=ref
            )
        if self.db.scope_graphs.get((target.context_id, target.organization_id), 0) >= self.limits.max_graphs_per_scope:
            # TODO(validate): GRAPH-LIMITS-TS defaults are the TS values (100 graphs per scope, 10 M triples per graph)
            logger.warning(
                "[VALIDATE GRAPH-LIMITS-TS] graph quota of the scope reached: %d graphs",
                self.limits.max_graphs_per_scope,
                extra={"organization_id": target.organization_id},
            )
            raise GraphServiceError.of(graph_enums_pb2.QUOTA_GRAPHS, "graph count quota exceeded")
        if ref.scope == graph_enums_pb2.USERS:
            if visibility == common_enums_pb2.PUBLIC:
                raise GraphServiceError.of(graph_enums_pb2.ACL_SUBJECT_REJECTED, "a personal graph is never PUBLIC")
            visibility = visibility or common_enums_pb2.PRIVATE
        else:
            visibility = common_enums_pb2.INTERNAL
        mode = schema_mode or graph_enums_pb2.OPEN
        self._check_bindings(target.organization_id, mode, ontology_sha, gate_set_sha)
        now = dt.datetime.now(dt.UTC)
        rec = GraphRecord(
            uid=f"graph:{uuid.uuid4().hex}",
            scope=ref.scope,
            graph_id=ref.graph_id,
            context_id=target.context_id,
            organization_id=target.organization_id,
            responsible=setup.owner_id if setup is not None else self.user_id,
            visibility=visibility,
            schema_mode=mode,
            created_by=self.user_id,
            created_at=now,
            updated_by=self.user_id,
            updated_at=now,
            ontology_sha=ontology_sha or None,
            gate_set_sha=gate_set_sha or None,
            acl_updated_by=self.user_id,
            acl_updated_at=now,
        )
        if ref.scope == graph_enums_pb2.USERS and visibility == common_enums_pb2.INTERNAL:
            self._grant(rec, org_id=rec.organization_id, action=graph_enums_pb2.VIEW)
        return rec

    @staticmethod
    def _cas(rec: GraphRecord, expected: int | None, *, created: bool) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Apply the ``expected_version`` rules of a write.

        Args:
            rec: The graph (version 0 when it is about to be created).
            expected: The token; ``None`` = absent.
            created: Whether the write creates the graph.

        Raises:
            GraphServiceError: ``EXPECTED_VERSION_REQUIRED`` or ``VERSION_CONFLICT``.
        """
        if expected is None:
            if rec.schema_mode == graph_enums_pb2.STRICT and not created:
                raise GraphServiceError.of(
                    graph_enums_pb2.EXPECTED_VERSION_REQUIRED, "a strict graph needs expected_version"
                )
            return
        if expected != rec.version:
            raise GraphServiceError.of(
                graph_enums_pb2.VERSION_CONFLICT,
                f"expected version {expected}, head is {rec.version}",
                expected_version=expected,
                actual_version=rec.version,
            )

    def _delta(
        self, rec: GraphRecord, patch: graph_messages_pb2.PatchBody
    ) -> tuple[set[ox.Triple], set[ox.Triple], int]:
        # raised through the GraphServiceError factory
        """Turn a patch into the net triples added and removed.

        Args:
            rec: The target graph (empty when it is about to be created).
            patch: Typed operations or a SPARQL update.

        Returns:
            ``(added, removed, operations_skipped)``.

        Raises:
            GraphServiceError: ``PATCH_TOO_LARGE``, ``QUERY_REJECTED``, ``QUERY_SYNTAX``, ``IRI_CONVENTION``.
        """
        GraphChecks.patch_operations(len(patch.operations), self.limits.max_operations_per_patch)
        if patch.sparql_update:
            return self._sparql_delta(rec, patch.sparql_update)
        builder = DeltaBuilder(self.db.store, ox.NamedNode(rec.iri))
        for op in patch.operations:
            builder.apply(op)
        return builder.added, builder.removed, builder.skipped

    def _sparql_delta(self, rec: GraphRecord, update: str) -> tuple[set[ox.Triple], set[ox.Triple], int]:
        """Turn a SPARQL update into the net triples it adds and removes, operation by operation, on the live store.

        An operation with a ``WHERE`` runs it once on the graph and fills its templates per solution, deletes first,
        as the graph service does; a data operation takes its triples as written. Only an operation with a ``WHERE``
        comes first, so it reads the head. An update of several operations stages each delta before the next one
        (the presence of a triple decides whether it changes) and takes them all back out before returning: the
        caller stages the net delta when it needs to. After each operation the net delta holds at most
        ``max_delta_triples`` triples and ``max_delta_bytes`` of N-Triples text.

        Args:
            rec: The target graph (empty when it is about to be created).
            update: The SPARQL update text.

        Returns:
            ``(added, removed, operations_skipped)``.

        Raises:
            GraphServiceError: ``QUERY_REJECTED`` for a forbidden keyword or operation, ``QUERY_SYNTAX`` when the
                update does not parse, ``PATCH_TOO_LARGE`` past the delta caps.
        """
        steps = EmbeddedSparql.update_steps(update)
        staged = len(steps) > 1
        # TODO(validate): GRAPH-UPDATE-DELTA sparql_update runs as per-operation template deltas on the live store
        logger.info("[VALIDATE GRAPH-UPDATE-DELTA] update applied as %d template delta step(s)", len(steps))
        added: set[ox.Triple] = set()
        removed: set[ox.Triple] = set()
        try:
            for step in steps:
                self._update_step(rec, step, added, removed, stage=staged)
                DeltaBuilder.refuse(
                    len(added) + len(removed),
                    sum(GraphChecks.utf16(str(t)) + 3 for t in itertools.chain(added, removed)),
                )
        finally:
            if staged:
                self._stage(rec, removed, added)
        return added, removed, 0

    def _update_step(  # ruff: ignore[complex-structure, too-many-branches, too-many-locals, too-many-statements] - one path per cap
        self,
        rec: GraphRecord,
        step: tuple[str | None, str | None, str | None],
        added: set[ox.Triple],
        removed: set[ox.Triple],
        *,
        stage: bool,
    ) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Add the delta of one update operation, read from the live store, to the net delta of the update.

        The ``WHERE`` matches at most ``max_delta_triples`` solutions. Each solution fills the delete templates, then
        the insert templates; an instance with an unbound variable, a literal subject or a predicate that is no IRI
        is left out, a template blank node is fresh per solution. Every instance counts, a repeated one included,
        as on the graph service: each side holds at most ``max_delta_triples`` of them and both together at most
        ``max_delta_bytes`` of N-Triples text. SPARQL deletes first and inserts second: a triple in both stays.

        Args:
            rec: The target graph.
            step: The ``(deleted, inserted, where)`` queries of the operation.
            added: The net triples added so far, updated here.
            removed: The net triples removed so far, updated here.
            stage: Apply the delta to the live store so that the next operation reads it.

        Raises:
            GraphServiceError: ``QUERY_SYNTAX`` or ``QUERY_REJECTED`` when the engine refuses a query,
                ``PATCH_TOO_LARGE`` past a cap.
        """
        name = ox.NamedNode(rec.iri)
        store = self.db.store
        deleted, inserted, where = step
        cap = EmbeddedLimits.max_delta_triples
        prefixes = EmbeddedSparql.PREDECLARED
        try:
            templates = [
                [(t.subject, t.predicate, t.object) for t in cast("ox.QueryTriples", store.query(q, prefixes=prefixes))]
                if q
                else []
                for q in (deleted, inserted)
            ]
            solutions: list[ox.QuerySolution | None] = (
                list(
                    cast(
                        "ox.QuerySolutions",
                        store.query(
                            f"{where} LIMIT {cap + 1}", prefixes=prefixes, default_graph=[name], named_graphs=[name]
                        ),
                    )
                )
                if where is not None
                else [None]
            )
        except SyntaxError as e:
            refusal = EmbeddedSparql.prefix_refusal(deleted, inserted)
            if refusal is not None:
                raise refusal from e
            raise GraphServiceError.of(graph_enums_pb2.QUERY_SYNTAX, str(e)) from e
        except (RuntimeError, ValueError, OSError) as e:
            logger.warning("[embedded graph] update refused by the engine: %s", e)
            raise GraphServiceError.of(graph_enums_pb2.QUERY_REJECTED, "the engine refused the update") from e
        if len(solutions) > cap:
            # TODO(validate): GRAPH-UPDATE-CAPS an update WHERE past 50 000 solutions is PATCH_TOO_LARGE
            logger.info("[VALIDATE GRAPH-UPDATE-CAPS] update WHERE past %d solutions refused", cap)
            raise GraphServiceError.of(
                graph_enums_pb2.PATCH_TOO_LARGE,
                f"The WHERE matches more than {cap} solutions",
                hints=["Narrow the WHERE, or split the change."],
            )
        mark = EmbeddedSparql.TEMPLATE_VARIABLE
        sides: tuple[set[ox.Triple], set[ox.Triple]] = (set(), set())
        counts = [0, 0]
        text = 0
        for row in solutions:
            blanks: dict[ox.BlankNode, ox.BlankNode] = {}
            for side, built in enumerate(templates):
                for template in built:
                    s, p, o = (
                        t
                        if row is None
                        else row[t.value[len(mark) :]]
                        if isinstance(t, ox.NamedNode) and t.value.startswith(mark)
                        else blanks.setdefault(t, ox.BlankNode())
                        if isinstance(t, ox.BlankNode)
                        else t
                        for t in template
                    )
                    if s is None or o is None or isinstance(s, ox.Literal) or not isinstance(p, ox.NamedNode):
                        continue
                    triple = ox.Triple(s, p, o)
                    if row is not None:
                        text += GraphChecks.utf16(str(triple)) + 3
                        if text > EmbeddedLimits.max_delta_bytes:
                            DeltaBuilder.refuse(0, text)
                        counts[side] += 1
                        if counts[side] > cap:
                            # TODO(validate): GRAPH-UPDATE-CAPS each filled template triple counts, repeats included
                            logger.info(
                                "[VALIDATE GRAPH-UPDATE-CAPS] update side past %d filled triples refused (%d distinct)",
                                cap,
                                len(sides[side]),
                            )
                            raise GraphServiceError.of(
                                graph_enums_pb2.PATCH_TOO_LARGE,
                                f"The update changes more than {cap} triples on one side",
                                hints=["Narrow the WHERE, use fewer templates, or split the change."],
                            )
                    sides[side].add(triple)
        gone, new = sides
        GraphTerms.refuse_quoted(new)
        GraphTerms.refuse_literals(new)
        dropped = {t for t in gone - new if ox.Quad(t.subject, t.predicate, t.object, name) in store}
        fresh = {t for t in new if ox.Quad(t.subject, t.predicate, t.object, name) not in store}
        for t in dropped:
            if t in added:
                added.discard(t)
            else:
                removed.add(t)
        for t in fresh:
            if t in removed:
                removed.discard(t)
            else:
                added.add(t)
        if stage:
            self._stage(rec, fresh, dropped)

    def _stage(self, rec: GraphRecord, added: Iterable[ox.Triple], removed: Iterable[ox.Triple]) -> None:
        """Apply a delta to the live store, noting it on the graph so lock-free readers can tell.

        Args:
            rec: The graph.
            added: Triples to add.
            removed: Triples to remove.
        """
        name = ox.NamedNode(rec.iri)
        rec.epoch += 1
        for t in removed:
            self.db.store.remove(ox.Quad(t.subject, t.predicate, t.object, name))
        self.db.store.extend(GraphTerms.quads(added, name))

    def _discard(self, plan: _Plan) -> None:
        """Take a staged delta back out of the live store.

        Args:
            plan: A plan that may be staged.
        """
        if plan.staged:
            self._stage(plan.rec, plan.removed, plan.added)
            plan.staged = False

    def _plan(  # ruff: ignore[too-many-arguments]
        self,
        rec: GraphRecord,
        added: set[ox.Triple],
        removed: set[ox.Triple],
        skipped: int,
        call_gates: Iterable[graph_messages_pb2.GateDefinition],
        stage: graph_enums_pb2.GateStage,
        kind: graph_enums_pb2.VersionKind,
        key: str = "",
        provenance: graph_messages_pb2.WriteProvenance | None = None,
        only: Iterable[str] = (),
        *,
        created: bool,
        dry_run: bool = False,
    ) -> _Plan:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check quota and gates of a computed delta.

        The gates run on the live store with the delta applied; the returned plan keeps it staged (``commit`` keeps
        it, ``discard`` takes it back). A refusal takes it back before it is raised. A dry run never raises on a
        failing gate: its plan carries the report, as the service returns it.

        Args:
            rec: The graph.
            added: Net triples added.
            removed: Net triples removed.
            skipped: Operations that changed nothing.
            call_gates: Call-level gates.
            stage: The ``GateStage`` of the write.
            kind: The ``VersionKind`` to mint.
            key: The idempotency key.
            provenance: What the caller declares about the write.
            only: Evaluate these gate ids only (empty = all).
            created: Whether the write creates the graph.
            dry_run: Return a failing report instead of raising ``GATE_VIOLATION``.

        Returns:
            The plan.

        Raises:
            GraphServiceError: ``QUOTA_TRIPLES`` or ``GATE_VIOLATION`` (not on a dry run).
        """
        net = len(added) - len(removed)
        if rec.triple_count + net > self.limits.max_triples_per_graph:
            raise GraphServiceError.of(graph_enums_pb2.QUOTA_TRIPLES, "triple quota exceeded for the graph")
        if self.db.org_triples.get(rec.organization_id, 0) + net > self.limits.max_triples_per_organization:
            raise GraphServiceError.of(graph_enums_pb2.QUOTA_TRIPLES, "triple quota exceeded for the organization")
        gates = self._gates_for(rec.organization_id, rec.gate_set_sha, call_gates, stage, only, rec.ontology_sha)
        plan = _Plan(rec, created, added, removed, skipped, graph_messages_pb2.GateReport(), kind, key, provenance)
        changes = bool(added or removed or created or kind == graph_enums_pb2.RULES)
        try:
            if gates and changes:
                self._stage(rec, added, removed)
                plan.staged = True
            plan.report = self._gate_report(plan, gates if changes else [], stage, call_gates)
        except BaseException:
            self._discard(plan)
            raise
        if not plan.report.passed and dry_run:
            # TODO(validate): GRAPH-DRY-RUN-REPORT a dry run whose gates fail returns its report, not GATE_VIOLATION
            logger.info("[VALIDATE GRAPH-DRY-RUN-REPORT] dry run of %s returns a failing gate report", rec.graph_id)
        elif not plan.report.passed:
            self._discard(plan)
            raise GraphServiceError.of(
                graph_enums_pb2.GATE_VIOLATION, "a blocking gate failed", gate_report=plan.report
            )
        return plan

    def _gate_report(
        self,
        plan: _Plan,
        gates: list[graph_messages_pb2.GateDefinition],
        stage: graph_enums_pb2.GateStage,
        call_gates: Iterable[graph_messages_pb2.GateDefinition],
    ) -> graph_messages_pb2.GateReport:
        """Evaluate the gates of a plan on the live store, its delta applied.

        Args:
            plan: The plan.
            gates: The described gates to evaluate.
            stage: The ``GateStage`` of the write.
            call_gates: The gates of the call, listed in the receipt.

        Returns:
            The verdict receipt.
        """
        rec = plan.rec
        touched: set[ox.NamedNode | ox.BlankNode] | None = None
        if gates and plan.kind == graph_enums_pb2.IMPORT_REPLACE:
            # TODO(validate): GRAPH-IMPORT-REPLACE-WHOLE an Import REPLACE runs its gates on the whole new graph
            logger.info(
                "[VALIDATE GRAPH-IMPORT-REPLACE-WHOLE] import REPLACE of %s gated on the whole graph", rec.graph_id
            )
        elif gates and plan.kind != graph_enums_pb2.RULES:
            # Both ends of every changed triple: a LOCAL gate on an inverse path focuses the object
            # (``[ sh:inversePath ex:knows ]`` on ex:a changes when ``ex:x ex:knows ex:a`` is added)
            touched = cast(
                "set[ox.NamedNode | ox.BlankNode]",
                {
                    node
                    for t in itertools.chain(plan.added, plan.removed)
                    for node in (t.subject, t.object)
                    if isinstance(node, (ox.NamedNode, ox.BlankNode))
                },
            )
            # RANGE reads the type of an object from its subject: a removed type re-checks the incoming references
            name = ox.NamedNode(rec.iri)
            referrers = (
                cast(
                    "set[ox.NamedNode | ox.BlankNode]",
                    {
                        q.subject
                        for t in plan.removed
                        if t.predicate.value == Vocab.TYPE
                        for q in self.db.store.quads_for_pattern(None, None, t.subject, name)
                    },
                )
                - touched
            )
            if referrers:
                # TODO(validate): GRAPH-RANGE-UNTYPED-REFERRERS a removed rdf:type re-gates the subjects referring to it
                logger.info(
                    "[VALIDATE GRAPH-RANGE-UNTYPED-REFERRERS] %d referrer(s) of an untyped node re-gated on %s",
                    len(referrers),
                    rec.graph_id,
                )
                touched |= referrers
        report = EmbeddedGates.evaluate(
            gates,
            stage,
            rec.graph_id,
            rec.iri,
            (),
            touched,
            rec.ontology_sha,
            store=self.db.store,
            clock=self.db.clock,
            wall=self.db.now,
            described=True,
            builtins=self.db.builtins.get((rec.organization_id, rec.ontology_sha or "")),
            batch_above=min(
                EmbeddedLimits.local_batch_max,
                max(EmbeddedLimits.local_batch_min, rec.triple_count // EmbeddedLimits.local_batch_divisor),
            ),
        )
        report.call_gates.extend(EmbeddedGates.describe(g) for g in call_gates)
        return report

    def _mint(
        self,
        rec: GraphRecord,
        kind: graph_enums_pb2.VersionKind,
        added: set[ox.Triple],
        removed: set[ox.Triple],
        key: str,
        provenance: graph_messages_pb2.WriteProvenance | None,
        report: graph_messages_pb2.GateReport | None,
        commit_id: str = "",
        *,
        staged: bool = False,
        gone: int = 0,
    ) -> graph_messages_pb2.VersionInfo:
        """Apply a delta to the store (unless staged) and append one version to the journal.

        Args:
            rec: The graph (registered here when new).
            kind: The ``VersionKind``.
            added: Triples added.
            removed: Triples removed.
            key: The idempotency key.
            provenance: Declared provenance.
            report: The verdict receipt.
            commit_id: Shared by the versions of one batch.
            staged: The delta is in the live store already.
            gone: Triples removed beyond ``removed`` (a dropped graph is cleared, not listed).

        Returns:
            The minted ``VersionInfo``.
        """
        if not staged:
            self._stage(rec, added, removed)
        if not rec.journal:
            self.db.register(rec)
        net = len(added) - len(removed) - gone
        rec.triple_count += net
        self.db.org_triples[rec.organization_id] = self.db.org_triples.get(rec.organization_id, 0) + net
        now = dt.datetime.now(dt.UTC)
        info = graph_messages_pb2.VersionInfo(
            version=rec.version + 1,
            kind=kind,
            patch_id=f"graph_patch:{uuid.uuid4().hex}",
            author_user_id=self.user_id,
            author_role=self._eff_role(),
            triples_added=len(added),
            triples_removed=len(removed) + gone,
            triple_count_after=rec.triple_count,
            idempotency_key=key,
            committed_at=self._ts(now),
        )
        self._stamp(rec, info, 1000)
        if self.mission_id:
            info.mission_id = self.mission_id  # type: ignore[misc]  # protobuf stub: __slots__
        if self.setup_version_id:
            info.setup_version_id = self.setup_version_id  # type: ignore[misc]  # protobuf stub: __slots__
        if commit_id:
            info.commit_id = commit_id  # type: ignore[misc]  # protobuf stub: __slots__
        if provenance is not None:
            info.provenance.CopyFrom(provenance)
        if report is not None:
            info.receipt.CopyFrom(report)
        # TODO(validate): GRAPH-MINTED-ID-PREFIX patch_id is graph_patch:<hex>, commit_id graph_commit:<hex>
        logger.info(
            "[VALIDATE GRAPH-MINTED-ID-PREFIX] version %d minted as %s, commit %s",
            info.version,
            info.patch_id,
            commit_id or "none",
        )
        rec.journal.append(JournalEntry(info, added, removed))
        rec.updated_by = self.user_id
        rec.updated_at = now
        return info

    def _result(
        self, plan: _Plan, info: graph_messages_pb2.VersionInfo | None, *, dry_run: bool
    ) -> graph_messages_pb2.WriteResult:
        """Build the ``WriteResult`` of a plan.

        Args:
            plan: The plan.
            info: The minted version (``None`` when nothing was committed).
            dry_run: Whether the call was a dry run.

        Returns:
            The write result.
        """
        result = graph_messages_pb2.WriteResult(
            graph=self._info(plan.rec),
            triples_added=len(plan.added),
            triples_removed=len(plan.removed),
            operations_skipped=plan.skipped,
            unchanged=plan.unchanged,
            dry_run=dry_run,
            next_version=plan.rec.version + (0 if plan.unchanged else 1) if info is None else info.version,
            created=plan.created,
            gate_report=plan.report,
        )
        result.timing.shard_id = "local"  # type: ignore[misc]  # protobuf stub: __slots__
        if info is not None:
            result.version.CopyFrom(info)
        return result

    def _commit(self, plan: _Plan, commit_id: str = "") -> graph_messages_pb2.VersionInfo:
        """Mint the version of a plan, taking its staged delta back out if the commit fails.

        Args:
            plan: The plan.
            commit_id: Shared by the versions of one batch.

        Returns:
            The ``VersionInfo`` appended to the journal.
        """
        try:
            info = self._mint(
                plan.rec,
                plan.kind,
                plan.added,
                plan.removed,
                plan.key,
                plan.provenance,
                plan.report,
                commit_id,
                staged=plan.staged,
            )
        except BaseException:
            self._discard(plan)
            raise
        plan.staged = False
        return info

    def _write_target(
        self,
        ref: graph_messages_pb2.GraphRef,
        visibility: common_enums_pb2.Visibility = common_enums_pb2.VISIBILITY_UNSPECIFIED,
        schema_mode: graph_enums_pb2.SchemaMode = graph_enums_pb2.SCHEMA_MODE_UNSPECIFIED,
        ontology_sha: str | None = None,
        gate_set_sha: str | None = None,
        *,
        create_if_missing: bool,
    ) -> tuple[GraphRecord, bool]:
        """Find the graph of a write or build the one it creates.

        Args:
            ref: The graph name.
            visibility: Visibility of a created graph.
            schema_mode: Schema mode of a created graph.
            ontology_sha: Ontology of a created graph.
            gate_set_sha: Gate set of a created graph.
            create_if_missing: Create it when absent.

        Returns:
            ``(record, created)``; the caller already holds EDIT on an existing record.
        """
        rec = self._find(ref)
        if rec is not None and rec.status != graph_enums_pb2.PURGING:
            rec = self._get(ref)
            self._require(rec, graph_enums_pb2.EDIT)
            return rec, False
        if create_if_missing:
            return self._new_record(ref, visibility, schema_mode, ontology_sha, gate_set_sha), True
        return self._get(ref), False

    async def create_graph(self, request: graph_dto_pb2.CreateGraphRequest) -> graph_dto_pb2.CreateGraphResult:
        """Create an empty graph (version 1, kind ``CREATE``).

        Args:
            request: The request.

        Returns:
            The created graph.
        """
        return await self._offload(self._create_graph, self.prepare(request))

    def _create_graph(self, request: graph_dto_pb2.CreateGraphRequest) -> graph_dto_pb2.CreateGraphResult:
        """Create an empty graph (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The created graph.
        """
        existing = self._find(request.ref)
        if existing is not None and self._actions(existing):
            replay = self._replay("CreateGraph", request)
            if replay is not None:
                return replay
        rec = self._new_record(
            request.ref,
            request.visibility,
            request.schema_mode,
            request.ontology_sha256 if request.HasField("ontology_sha256") else None,
            request.gate_set_sha256 if request.HasField("gate_set_sha256") else None,
        )
        self._mint(rec, graph_enums_pb2.CREATE, set(), set(), request.idempotency_key, None, None)
        result = graph_dto_pb2.CreateGraphResult(graph=self._info(rec))
        self._remember("CreateGraph", request, result)
        return result

    async def drop_graph(self, request: graph_dto_pb2.DropGraphRequest) -> graph_dto_pb2.DropResult:
        """Make a graph unreachable now (status ``PURGING``).

        Args:
            request: The request.

        Returns:
            The drop confirmation.
        """
        return await self._offload(self._drop_graph, self.prepare(request))

    def _drop_graph(self, request: graph_dto_pb2.DropGraphRequest) -> graph_dto_pb2.DropResult:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Make a graph unreachable now (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The drop confirmation.

        Raises:
            GraphServiceError: ``GRAPH_PURGING`` for a drop of a purging graph that is not a keyed retry.
        """
        rec = self._get(request.ref, purging=True)
        self._require(rec, graph_enums_pb2.ARCHIVE)
        replay = self._replay("DropGraph", request)
        if replay is not None:
            # TODO(validate): GRAPH-DROP-REPLAY a keyed DropGraph retry returns its stored result, even once PURGING
            logger.info(
                "[VALIDATE GRAPH-DROP-REPLAY] DropGraph of %s replayed (dropped version %d)",
                rec.graph_id,
                replay.dropped_version,
            )
            return replay
        if rec.status == graph_enums_pb2.PURGING:
            raise GraphServiceError.of(
                graph_enums_pb2.GRAPH_PURGING, f"graph {rec.graph_id!r} is being purged", ref=request.ref
            )
        self._cas(rec, request.expected_version, created=False)
        # the graph is unreachable from now on: its content is cleared, not journaled
        rec.epoch += 1
        self.db.store.clear_graph(ox.NamedNode(rec.iri))
        info = self._mint(
            rec,
            graph_enums_pb2.DROP,
            set(),
            set(),
            request.idempotency_key,
            None,
            None,
            staged=True,
            gone=rec.triple_count,
        )
        rec.status = graph_enums_pb2.PURGING
        key = (rec.context_id, rec.organization_id)
        self.db.scope_graphs[key] = self.db.scope_graphs.get(key, 1) - 1
        result = graph_dto_pb2.DropResult(ref=request.ref, dropped_version=info.version, purge_pending=True)
        self._remember("DropGraph", request, result)
        return result

    async def apply_patch(self, request: graph_dto_pb2.ApplyPatchRequest) -> graph_messages_pb2.WriteResult:
        """Apply an atomic patch to one graph.

        Args:
            request: The request.

        Returns:
            The write result (``unchanged`` when the patch changes nothing).
        """
        return await self._offload(self._apply_patch, self.prepare(request))

    def _apply_patch(self, request: graph_dto_pb2.ApplyPatchRequest) -> graph_messages_pb2.WriteResult:
        """Apply an atomic patch to one graph (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The write result.
        """
        rec, created = self._write_target(
            request.ref,
            request.visibility,
            request.schema_mode,
            request.ontology_sha256 if request.HasField("ontology_sha256") else None,
            request.gate_set_sha256 if request.HasField("gate_set_sha256") else None,
            create_if_missing=request.create_if_missing,
        )
        if not request.dry_run:
            replay = self._replay("ApplyPatch", request)
            if replay is not None:
                return replay
        self._cas(rec, request.expected_version if request.HasField("expected_version") else None, created=created)
        added, removed, skipped = self._delta(rec, request.patch)
        plan = self._plan(
            rec,
            added,
            removed,
            skipped,
            request.call_gates,
            graph_enums_pb2.STAGE_EDIT,
            graph_enums_pb2.CREATE if created else graph_enums_pb2.PATCH,
            request.idempotency_key,
            request.provenance,
            created=created,
            dry_run=request.dry_run,
        )
        if request.dry_run or plan.unchanged:
            self._discard(plan)
            return self._result(plan, None, dry_run=request.dry_run)
        result = self._result(plan, self._commit(plan), dry_run=False)
        self._remember("ApplyPatch", request, result)
        return result

    async def apply_batch(self, request: graph_dto_pb2.ApplyBatchRequest) -> graph_dto_pb2.BatchResult:
        """Write 2 to 16 distinct graphs, all or nothing, each with its own CAS and gates.

        Args:
            request: The request.

        Returns:
            One result per item, in request order.
        """
        return await self._offload(self._apply_batch, self.prepare(request))

    def _apply_batch(self, request: graph_dto_pb2.ApplyBatchRequest) -> graph_dto_pb2.BatchResult:
        # raised through the GraphServiceError factory
        """Write the graphs of a batch (worker thread).

        Args:
            request: The prepared request.

        Returns:
            One result per item, in request order.

        Raises:
            GraphServiceError: The first refusal, with ``batch_item_index``; nothing is written.
        """
        self._batch_access(request)
        if not request.dry_run:
            replay = self._replay("ApplyBatch", request)
            if replay is not None:
                return replay
        total_ops = sum(len(i.patch.operations) for i in request.items)
        GraphChecks.patch_operations(total_ops, self.limits.max_operations_per_patch, batch=True)
        plans: list[_Plan] = []
        try:
            result = self._batch_write(request, plans)
        except BaseException:
            for plan in plans:
                self._discard(plan)
            raise
        if not request.dry_run:
            self._remember("ApplyBatch", request, result)
        return result

    def _batch_access(self, request: graph_dto_pb2.ApplyBatchRequest) -> None:
        # raised through the GraphServiceError factory
        """Check the caller may edit every graph of a batch.

        Args:
            request: The prepared request.

        Raises:
            GraphServiceError: The first refusal, with ``batch_item_index``.
        """
        for index, item in enumerate(request.items):
            try:
                self._require(self._get(item.ref), graph_enums_pb2.EDIT)
            except GraphServiceError as e:
                e.batch_item_index = index
                e.message = f"Batch item {index}: {e.message}"
                e.args = (f"{e.reason_name}: {e.message}",)
                # TODO(validate): GRAPH-BATCH-ITEM-MESSAGE a batch refusal names its item: "Batch item <n>: <message>"
                logger.info("[VALIDATE GRAPH-BATCH-ITEM-MESSAGE] %s", e.message)
                raise

    def _batch_write(self, request: graph_dto_pb2.ApplyBatchRequest, plans: list[_Plan]) -> graph_dto_pb2.BatchResult:
        # raised through the GraphServiceError factory
        """Plan every item of a batch, then commit them (or only report, for a dry run).

        Args:
            request: The prepared request.
            plans: Filled with the plans, so the caller can take them back out if this raises.

        Returns:
            One result per item, in request order.

        Raises:
            GraphServiceError: The first refusal, with ``batch_item_index``.
        """
        seen: set[str] = set()
        for index, item in enumerate(request.items):
            try:
                plans.append(self._batch_plan(request, item, seen))
            except GraphServiceError as e:
                e.batch_item_index = index
                e.message = f"Batch item {index}: {e.message}"
                e.args = (f"{e.reason_name}: {e.message}",)
                # TODO(validate): GRAPH-BATCH-ITEM-MESSAGE a batch refusal names its item: "Batch item <n>: <message>"
                logger.info("[VALIDATE GRAPH-BATCH-ITEM-MESSAGE] %s", e.message)
                raise
        commit_id = "" if request.dry_run else f"graph_commit:{uuid.uuid4().hex}"
        result = graph_dto_pb2.BatchResult()
        for plan in plans:
            if request.dry_run or plan.unchanged:
                self._discard(plan)
                info = None
            else:
                info = self._commit(plan, commit_id)
            result.results.append(self._result(plan, info, dry_run=request.dry_run))
        if commit_id and any(not p.unchanged for p in plans):
            result.commit_id = commit_id  # type: ignore[misc]  # protobuf stub: __slots__
        return result

    def _batch_plan(
        self, request: graph_dto_pb2.ApplyBatchRequest, item: graph_dto_pb2.BatchItem, seen: set[str]
    ) -> _Plan:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check one item of a batch and plan its write.

        Args:
            request: The batch request.
            item: The item.
            seen: The graph uids already planned in this batch, updated here.

        Returns:
            The plan of the item.

        Raises:
            GraphServiceError: ``BATCH_DUPLICATE_GRAPH`` or any refusal of the single write.
        """
        rec = self._get(item.ref)
        if rec.uid in seen:
            raise GraphServiceError.of(graph_enums_pb2.BATCH_DUPLICATE_GRAPH, "the same graph appears twice")
        seen.add(rec.uid)
        self._require(rec, graph_enums_pb2.EDIT)
        self._cas(rec, item.expected_version if item.HasField("expected_version") else None, created=False)
        added, removed, skipped = self._delta(rec, item.patch)
        return self._plan(
            rec,
            added,
            removed,
            skipped,
            (),
            graph_enums_pb2.STAGE_EDIT,
            graph_enums_pb2.PATCH,
            request.idempotency_key,
            request.provenance,
            created=False,
            dry_run=request.dry_run,
        )

    async def validate(self, request: graph_dto_pb2.ValidateRequest) -> graph_dto_pb2.ValidationResult:
        """Dry-run a patch (``WOULD_PASS`` / ``WOULD_FAIL``) or audit the whole graph (``AUDIT_*``).

        Args:
            request: The request.

        Returns:
            The verdict; a failing verdict is a result, not an error.
        """
        return await self._offload(self._validate, self.prepare(request))

    def _validate(self, request: graph_dto_pb2.ValidateRequest) -> graph_dto_pb2.ValidationResult:
        """Dry-run a patch or audit the whole graph (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The verdict.
        """
        rec = self._get(request.ref)
        result = graph_dto_pb2.ValidationResult(
            graph_version=rec.version,
            next_version=rec.version + 1,
            expected_version_required=rec.schema_mode == graph_enums_pb2.STRICT,
        )
        if request.WhichOneof("subject") == "whole_graph":
            self._require(rec, graph_enums_pb2.VIEW)
            gates = self._gates_for(
                rec.organization_id,
                rec.gate_set_sha,
                request.call_gates,
                graph_enums_pb2.STAGE_AUDIT,
                request.gate_ids,
                rec.ontology_sha,
            )
            result.report.CopyFrom(
                EmbeddedGates.evaluate(
                    gates,
                    graph_enums_pb2.STAGE_AUDIT,
                    rec.graph_id,
                    rec.iri,
                    (),
                    None,
                    rec.ontology_sha,
                    store=self.db.store,
                    clock=self.db.clock,
                    wall=self.db.now,
                    described=True,
                    builtins=self.db.builtins.get((rec.organization_id, rec.ontology_sha or "")),
                )
            )
            result.verdict = graph_enums_pb2.AUDIT_PASS if result.report.passed else graph_enums_pb2.AUDIT_FAIL  # type: ignore[misc]  # protobuf stub: __slots__
            return result
        self._require(rec, graph_enums_pb2.EDIT)
        try:
            added, removed, skipped = self._delta(rec, request.patch)
            plan = self._plan(
                rec,
                added,
                removed,
                skipped,
                request.call_gates,
                graph_enums_pb2.STAGE_EDIT,
                graph_enums_pb2.PATCH,
                only=request.gate_ids,
                created=False,
            )
            self._discard(plan)
            result.report.CopyFrom(plan.report)
            result.verdict = graph_enums_pb2.WOULD_PASS  # type: ignore[misc]  # protobuf stub: __slots__
        except GraphServiceError as e:
            if e.gate_report is not None:
                result.report.CopyFrom(e.gate_report)
            else:
                result.operation_problems.append(
                    graph_messages_pb2.OperationProblem(reason=e.reason, message=e.message, hints=e.hints)
                )
            result.verdict = graph_enums_pb2.WOULD_FAIL  # type: ignore[misc]  # protobuf stub: __slots__
        return result

    async def restore_version(self, request: graph_dto_pb2.RestoreVersionRequest) -> graph_messages_pb2.WriteResult:
        """Mint head + 1 equal to ``target_version`` (gated, CAS).

        Args:
            request: The request.

        Returns:
            The write result.
        """
        return await self._offload(self._restore_version, self.prepare(request))

    def _restore_version(self, request: graph_dto_pb2.RestoreVersionRequest) -> graph_messages_pb2.WriteResult:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Mint head + 1 equal to ``target_version`` (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The write result.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.SET_CURRENT_VERSION)
        if not request.dry_run:
            replay = self._replay("RestoreVersion", request)
            if replay is not None:
                return replay
        self._cas(rec, request.expected_version, created=False)
        if request.target_version < 1:
            raise GraphServiceError.of(graph_enums_pb2.VERSION_NOT_RESTORABLE, "versions start at 1")
        self._check_version(rec, request.target_version)
        since_added, since_removed = self._net(rec, request.target_version, rec.version)
        plan = self._plan(
            rec,
            since_removed,
            since_added,
            0,
            (),
            graph_enums_pb2.STAGE_EDIT,
            graph_enums_pb2.RESTORE,
            request.idempotency_key,
            request.provenance,
            created=False,
            dry_run=request.dry_run,
        )
        if request.dry_run or plan.unchanged:
            self._discard(plan)
            return self._result(plan, None, dry_run=request.dry_run)
        result = self._result(plan, self._commit(plan), dry_run=False)
        self._remember("RestoreVersion", request, result)
        return result

    async def set_graph_rules(self, request: graph_dto_pb2.SetGraphRulesRequest) -> graph_messages_pb2.WriteResult:
        """Bind another ontology and/or gate set after auditing the whole graph (``RULES`` version).

        Args:
            request: The request.

        Returns:
            The write result.
        """
        return await self._offload(self._set_graph_rules, self.prepare(request))

    def _set_graph_rules(self, request: graph_dto_pb2.SetGraphRulesRequest) -> graph_messages_pb2.WriteResult:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Bind another ontology and/or gate set (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The write result.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.SET_RULES)
        if not request.dry_run:
            replay = self._replay("SetGraphRules", request)
            if replay is not None:
                return replay
        self._cas(rec, request.expected_version, created=False)
        ontology = request.ontology_sha256 if request.HasField("ontology_sha256") else rec.ontology_sha
        gate_set = (
            None
            if request.clear_gate_set
            else (request.gate_set_sha256 if request.HasField("gate_set_sha256") else rec.gate_set_sha)
        )
        if ontology and rec.schema_mode == graph_enums_pb2.OPEN:
            raise GraphServiceError.of(
                graph_enums_pb2.SCHEMA_MODE_MISMATCH, "an ontology cannot be bound to an OPEN graph"
            )
        if not ontology and rec.schema_mode == graph_enums_pb2.STRICT:
            raise GraphServiceError.of(graph_enums_pb2.SCHEMA_MODE_MISMATCH, "a STRICT graph keeps an ontology")
        if ontology and (rec.organization_id, ontology) not in self.db.ontologies:
            raise GraphServiceError.of(
                graph_enums_pb2.ONTOLOGY_NOT_PINNED, "the ontology is not pinned in the organization"
            )
        if gate_set and (rec.organization_id, gate_set) not in self.db.gate_sets:
            raise GraphServiceError.of(
                graph_enums_pb2.GATE_DEFINITION_INVALID, "the gate set is not registered in the organization"
            )
        # TODO(validate): GRAPH-RULES-NO-NON-EMPTY rules of an empty strict graph change (NON-EMPTY guards writes only)
        logger.info("[VALIDATE GRAPH-RULES-NO-NON-EMPTY] SetGraphRules audit runs without NON-EMPTY")
        report = EmbeddedGates.evaluate(
            [
                g
                for g in self._gates_for(rec.organization_id, gate_set, (), graph_enums_pb2.STAGE_AUDIT, (), ontology)
                if g.gate_id != "NON-EMPTY"
            ],
            graph_enums_pb2.STAGE_AUDIT,
            rec.graph_id,
            rec.iri,
            (),
            None,
            ontology,
            store=self.db.store,
            clock=self.db.clock,
            wall=self.db.now,
            described=True,
            builtins=self.db.builtins.get((rec.organization_id, ontology or "")),
        )
        if not report.passed:
            raise GraphServiceError.of(
                graph_enums_pb2.GATE_VIOLATION, "the graph fails the new rules", gate_report=report
            )
        plan = _Plan(
            rec=rec,
            created=False,
            added=set(),
            removed=set(),
            skipped=0,
            report=report,
            kind=graph_enums_pb2.RULES,
            key=request.idempotency_key,
            provenance=request.provenance,
        )
        if request.dry_run:
            return self._result(plan, None, dry_run=True)
        rec.ontology_sha, rec.gate_set_sha = ontology or None, gate_set or None
        result = self._result(plan, self._commit(plan), dry_run=False)
        self._remember("SetGraphRules", request, result)
        return result
