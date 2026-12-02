"""Access control, the graph map (``GetGraph`` / ``ListGraphs``) and the ACL RPCs."""

import datetime as dt
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any, ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from google.protobuf.timestamp_pb2 import Timestamp

from digitalkin.logger import logger
from digitalkin.services.graph.embedded.db import EmbeddedSetup, GraphRecord
from digitalkin.services.graph.embedded.idempotency import IdempotencyMixin
from digitalkin.services.graph.errors import GraphInvalidRequestError, GraphServiceError


@dataclass
class _Target:
    """Where a ``GraphRef`` points once resolved."""

    context_id: str
    organization_id: str
    setup: EmbeddedSetup | None = None


class AclMixin(IdempotencyMixin):  # RPCs are added by the mixins
    """Who may do what on which graph, how a graph is described, and the ACL RPCs."""

    FULL: ClassVar[tuple[graph_enums_pb2.GraphAction, ...]] = (
        graph_enums_pb2.VIEW,
        graph_enums_pb2.VIEW_CURRENT,
        graph_enums_pb2.EDIT,
        graph_enums_pb2.SET_CURRENT_VERSION,
        graph_enums_pb2.ARCHIVE,
        graph_enums_pb2.GRANT,
        graph_enums_pb2.SET_RULES,
    )
    READ: ClassVar[frozenset[graph_enums_pb2.GraphAction]] = frozenset({
        graph_enums_pb2.VIEW,
        graph_enums_pb2.VIEW_CURRENT,
    })

    def _eff_role(self) -> common_enums_pb2.OrgRole:
        """The caller's role, ``ORG_ROLE_UNSPECIFIED`` counting as member.

        Returns:
            The effective ``OrgRole``.
        """
        return self.role or common_enums_pb2.ORG_MEMBER

    def _target(self, ref: graph_messages_pb2.GraphRef) -> _Target:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Resolve the context a ``GraphRef`` names.

        Args:
            ref: The graph reference.

        Returns:
            The resolved context.

        Raises:
            GraphInvalidRequestError: A setup target with a scope other than ``SETUP_VERSIONS``, or no setup.
            GraphServiceError: ``GRAPH_NOT_FOUND`` for an unknown setup.
        """
        if ref.scope == graph_enums_pb2.USERS:
            target = _Target(self.user_id, self.organization_id)
        elif ref.scope == graph_enums_pb2.ORGANIZATIONS:
            target = _Target(self.organization_id, self.organization_id)
        elif ref.scope == graph_enums_pb2.SETUP_VERSIONS:
            kind = ref.WhichOneof("setup_target")
            if kind == "setup_id":
                setup = self.db.setups.get(ref.setup_id)
                vid = setup.current_version_id if setup else ""
            elif kind == "setup_version_id":
                vid = ref.setup_version_id
                setup = self.db.setup_of(vid)
            else:
                setup = self.db.setups.get(self.setup_id)
                vid = self.setup_version_id
            if setup is None or not vid:
                raise GraphServiceError.of(graph_enums_pb2.GRAPH_NOT_FOUND, "no such setup", ref=ref)
            target = _Target(vid, setup.organization_id, setup)
        else:
            msg = "scope is required"
            raise GraphInvalidRequestError(msg)
        if ref.WhichOneof("setup_target") and ref.scope != graph_enums_pb2.SETUP_VERSIONS:
            msg = "setup_id and setup_version_id are only allowed with scope SETUP_VERSIONS"
            raise GraphInvalidRequestError(msg)
        return target

    def _setup_of(self, rec: GraphRecord) -> EmbeddedSetup | None:
        """The setup a ``SETUP_VERSIONS`` graph belongs to.

        Args:
            rec: The graph.

        Returns:
            The setup, or ``None`` for a graph of another scope or an unknown setup.
        """
        return self.db.setup_of(rec.context_id) if rec.scope == graph_enums_pb2.SETUP_VERSIONS else None

    def _matches(self, entry: graph_messages_pb2.AclEntry) -> bool:
        """Whether an ACL entry names the caller (role matches exactly, never a superset).

        Args:
            entry: The entry.

        Returns:
            True when the entry is active and names the caller.
        """
        if entry.state != graph_enums_pb2.ENTRY_ACTIVE:
            return False
        kind = entry.WhichOneof("subject")
        if kind == "user_id":
            return entry.user_id == self.user_id
        if kind == "org_id":
            return entry.org_id == self.organization_id
        return entry.role == self._eff_role()

    def _granted(self, rec: GraphRecord) -> set[graph_enums_pb2.GraphAction]:
        """The actions the caller's active entries grant, within what the scope lets an entry give.

        Args:
            rec: The graph.

        Returns:
            The granted actions: a ``USERS`` graph takes role and organization entries for ``VIEW``, an
            ``ORGANIZATIONS`` graph role and person entries for ``VIEW`` or ``EDIT``.
        """
        if rec.scope == graph_enums_pb2.USERS:
            subjects, actions = {"role", "org_id"}, {graph_enums_pb2.VIEW}
        else:
            subjects, actions = {"role", "user_id"}, {graph_enums_pb2.VIEW, graph_enums_pb2.EDIT}
        return {
            e.action
            for e in rec.entries
            if e.WhichOneof("subject") in subjects and e.action in actions and self._matches(e)
        }

    def _actions(self, rec: GraphRecord) -> set[graph_enums_pb2.GraphAction]:
        """The actions the caller holds on a graph, per the service matrix (DEV-1000).

        Args:
            rec: The graph.

        Returns:
            The held actions (``VIEW`` covers ``VIEW_CURRENT``, no other implication).
        """
        if rec.scope == graph_enums_pb2.USERS:
            return self._user_actions(rec)
        if rec.scope == graph_enums_pb2.ORGANIZATIONS:
            return self._org_actions(rec)
        return self._setup_actions(rec)

    def _user_actions(self, rec: GraphRecord) -> set[graph_enums_pb2.GraphAction]:
        """The actions the caller holds on a ``USERS`` graph.

        Args:
            rec: The graph.

        Returns:
            The held actions.
        """
        if rec.responsible == self.user_id and rec.organization_id == self.organization_id:
            return set(self.FULL)
        if rec.organization_id != self.organization_id or rec.visibility != common_enums_pb2.INTERNAL:
            return set()
        return set(self.READ) if self._granted(rec) else set()

    def _org_actions(self, rec: GraphRecord) -> set[graph_enums_pb2.GraphAction]:
        """The actions the caller holds on an ``ORGANIZATIONS`` graph.

        Args:
            rec: The graph.

        Returns:
            The held actions.
        """
        if rec.organization_id != self.organization_id:
            return set()
        if rec.responsible == self.user_id or self.role == common_enums_pb2.ORG_ADMIN:
            return set(self.FULL)
        return self._granted(rec) | self.READ

    def _setup_actions(self, rec: GraphRecord) -> set[graph_enums_pb2.GraphAction]:
        """The actions the caller holds on a ``SETUP_VERSIONS`` graph.

        Args:
            rec: The graph.

        Returns:
            The held actions, reads only on a past version.
        """
        setup = self._setup_of(rec)
        if setup is None:
            return set()
        if setup.organization_id == self.organization_id:
            held = (
                set(self.FULL)
                if self.user_id == setup.owner_id or self.role == common_enums_pb2.ORG_ADMIN
                else set(self.READ)
            )
        elif setup.public or self.organization_id in setup.shared_with:
            held = {graph_enums_pb2.VIEW_CURRENT}
        else:
            return set()
        return held if rec.context_id == setup.current_version_id else held & self.READ

    def _find(self, ref: graph_messages_pb2.GraphRef) -> GraphRecord | None:
        """Look a graph up by name, whatever its status.

        Args:
            ref: The graph reference.

        Returns:
            The record, or ``None`` when absent.
        """
        target = self._target(ref)
        return self.db.graphs.get((target.context_id, target.organization_id, ref.graph_id))

    def _get(self, ref: graph_messages_pb2.GraphRef, *, purging: bool = False) -> GraphRecord:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Look a graph up by name and check the caller can read it.

        Args:
            ref: The graph reference.
            purging: Return a graph being purged instead of refusing it.

        Returns:
            The record.

        Raises:
            GraphServiceError: ``GRAPH_NOT_FOUND`` (absent or unreadable), ``GRAPH_PURGING``.
        """
        rec = self._find(ref)
        if rec is None or not self._actions(rec):
            raise GraphServiceError.of(graph_enums_pb2.GRAPH_NOT_FOUND, f"graph {ref.graph_id!r} not found", ref=ref)
        if rec.status == graph_enums_pb2.PURGING and not purging:
            raise GraphServiceError.of(
                graph_enums_pb2.GRAPH_PURGING, f"graph {ref.graph_id!r} is being purged", ref=ref
            )
        return rec

    def _require(self, rec: GraphRecord, action: graph_enums_pb2.GraphAction) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Check the caller holds an action on a graph.

        Args:
            rec: The graph.
            action: The ``GraphAction`` the RPC needs (``VIEW_CURRENT`` = any read of the head).

        Raises:
            GraphServiceError: ``ACTION_DENIED`` / ``NOT_RESPONSIBLE`` / ``ROLE_DENIED`` /
                ``SETUP_VERSION_READ_ONLY`` / ``READ_ONLY_SCOPE``.
        """
        if action in self._actions(rec):
            if action not in self.READ and rec.status == graph_enums_pb2.READ_ONLY:
                raise GraphServiceError.of(graph_enums_pb2.READ_ONLY_SCOPE, "the graph is read-only")
            return
        name = graph_enums_pb2.GraphAction.Name(action)
        # TODO(validate): GRAPH-ACL-MATRIX refusal reasons follow the service matrix (DEV-1000)
        logger.info("[VALIDATE GRAPH-ACL-MATRIX] %s refused on graph %s", name, rec.graph_id)
        if rec.scope == graph_enums_pb2.SETUP_VERSIONS:
            if action == graph_enums_pb2.VIEW:
                raise GraphServiceError.of(
                    graph_enums_pb2.ACTION_DENIED, "only the current state of this graph is shared"
                )
            raise GraphServiceError.of(
                graph_enums_pb2.SETUP_VERSION_READ_ONLY,
                "a setup graph is written by the setup's owner or an admin, on the current version only",
            )
        if rec.scope == graph_enums_pb2.USERS:
            raise GraphServiceError.of(
                graph_enums_pb2.READ_ONLY_SCOPE, "a personal graph is written by its own user only"
            )
        if action == graph_enums_pb2.EDIT:
            raise GraphServiceError.of(
                graph_enums_pb2.ROLE_DENIED, "editing an organization graph takes an admin role or an EDIT entry"
            )
        raise GraphServiceError.of(
            graph_enums_pb2.NOT_RESPONSIBLE, f"{name} is reserved to the graph's responsible and the admins"
        )

    @staticmethod
    def _ref_of(rec: GraphRecord) -> graph_messages_pb2.GraphRef:
        """The reference a caller names a graph by.

        Args:
            rec: The graph.

        Returns:
            The ``GraphRef``.
        """
        return graph_messages_pb2.GraphRef(scope=rec.scope, graph_id=rec.graph_id)

    def _visibility(self, rec: GraphRecord) -> common_enums_pb2.Visibility:
        """The visibility of a graph as the caller sees it.

        Args:
            rec: The graph.

        Returns:
            ``INTERNAL`` for an organization graph, the setup's for a setup graph, else the graph's own.
        """
        if rec.scope == graph_enums_pb2.ORGANIZATIONS:
            return common_enums_pb2.INTERNAL
        setup = self._setup_of(rec)
        if setup is not None:
            return common_enums_pb2.PUBLIC if setup.public else common_enums_pb2.INTERNAL
        return rec.visibility

    def _stats(self, rec: GraphRecord) -> graph_messages_pb2.GraphStats:
        """Top classes and predicates of a graph, computed once per version.

        Args:
            rec: The graph.

        Returns:
            The ``GraphStats``.
        """
        if rec.stats is not None and rec.stats[0] == rec.version:
            return rec.stats[1]
        name = ox.NamedNode(rec.iri)
        stats = graph_messages_pb2.GraphStats(computed_at=self._ts(None))
        queries = (
            (
                stats.top_classes,
                "SELECT ?x (COUNT(?s) AS ?n) WHERE { ?s a ?x } GROUP BY ?x ORDER BY DESC(?n) ?x LIMIT 10",
            ),
            (
                stats.top_predicates,
                "SELECT ?x (COUNT(?s) AS ?n) WHERE { ?s ?x ?o } GROUP BY ?x ORDER BY DESC(?n) ?x LIMIT 10",
            ),
        )
        for target, sparql in queries:
            rows = self.db.store.query(sparql, default_graph=[name], named_graphs=[name])
            for row in rows:  # type: ignore[union-attr]
                target.append(graph_messages_pb2.TermCount(iri=row["x"].value, count=int(row["n"].value)))
        rec.stats = (rec.version, stats)
        return stats

    def _info(self, rec: GraphRecord, *, stats: bool = False) -> graph_messages_pb2.GraphInfo:
        """Describe a graph as the caller sees it.

        Args:
            rec: The graph.
            stats: Add top classes and predicates.

        Returns:
            The ``GraphInfo``.
        """
        held = self._actions(rec)
        info = graph_messages_pb2.GraphInfo(
            ref=self._ref_of(rec),
            graph_uid=rec.uid,
            graph_iri=rec.iri,
            status=rec.status,
            version=rec.version,
            triple_count=rec.triple_count,
            stored_bytes=rec.triple_count * 100,
            visibility=self._visibility(rec),
            schema_mode=rec.schema_mode,
            context_id=rec.context_id,
            responsible_user_id=rec.responsible,
            organization_id=rec.organization_id,
            created_by=rec.created_by,
            updated_by=rec.updated_by,
            created_at=self._ts(rec.created_at),
            updated_at=self._ts(rec.updated_at),
            caller_actions=[a for a in self.FULL if a in held],
            ontology_sha256=rec.ontology_sha,
            gate_set_sha256=rec.gate_set_sha,
        )
        if stats:
            info.stats.CopyFrom(self._stats(rec))
        return info

    @staticmethod
    def _excluded(
        rec: GraphRecord, scopes: set[Any], prefix: str | None, responsibles: set[str], uids: set[str]
    ) -> bool:
        """Whether a graph is filtered out by the scope, prefix, responsible or uid filters.

        Args:
            rec: The graph.
            scopes: Scopes to keep (empty = all).
            prefix: ``graph_id`` prefix.
            responsibles: Responsible users to keep (empty = all).
            uids: ``graph_uid`` values to keep (empty = all).

        Returns:
            True when the graph does not match.
        """
        if scopes and rec.scope not in scopes:
            return True
        if prefix and not rec.graph_id.startswith(prefix):
            return True
        if responsibles and rec.responsible not in responsibles:
            return True
        return bool(uids) and rec.uid not in uids

    def _select(
        self,
        scopes: Iterable[graph_enums_pb2.GraphScope],
        prefix: str | None,
        responsibles: Iterable[str],
        uids: Iterable[str] = (),
        visibilities: Iterable[common_enums_pb2.Visibility] = (),
        setup_version: str | None = None,
    ) -> list[GraphRecord]:
        """The graphs the caller can read that match a filter, most recently updated first.

        Args:
            scopes: Scopes to keep (empty = all).
            prefix: ``graph_id`` prefix.
            responsibles: Responsible users to keep (empty = all).
            uids: ``graph_uid`` values to keep (empty = all).
            visibilities: Visibilities to keep (empty = all).
            setup_version: List the graphs of this setup version only (a ``setup_target``).

        Returns:
            The records.
        """
        scope_set, responsible_set, uid_set, visibility_set = (
            set(scopes),
            set(responsibles),
            set(uids),
            set(visibilities),
        )
        out = []
        for rec in self.db.graphs.values():
            if rec.status == graph_enums_pb2.PURGING or not self._actions(rec):
                continue
            if self._excluded(rec, scope_set, prefix, responsible_set, uid_set):
                continue
            if visibility_set and self._visibility(rec) not in visibility_set:
                continue
            if setup_version is not None:
                if rec.context_id != setup_version:
                    continue
            elif rec.scope == graph_enums_pb2.SETUP_VERSIONS:
                setup = self._setup_of(rec)
                if (
                    setup is None
                    or rec.context_id != setup.current_version_id
                    or setup.organization_id != self.organization_id
                ):
                    continue
            out.append(rec)
        return sorted(out, key=lambda r: r.updated_at, reverse=True)

    async def get_graph(self, request: graph_dto_pb2.GetGraphRequest) -> graph_dto_pb2.GraphDetails:
        """Describe one graph.

        Args:
            request: The request.

        Returns:
            The details.
        """
        return await self._offload(self._get_graph, self.prepare(request))

    def _get_graph(self, request: graph_dto_pb2.GetGraphRequest) -> graph_dto_pb2.GraphDetails:
        """Describe one graph (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The details.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.VIEW_CURRENT)
        details = graph_dto_pb2.GraphDetails(graph=self._info(rec, stats=request.include_stats))
        if request.include_limits:
            details.limits.CopyFrom(self.limits)
        if request.include_acl:
            self._require(rec, graph_enums_pb2.VIEW)
            details.acl.CopyFrom(self._acl(rec))
        if request.include_gate_report and rec.journal:
            details.last_gate_report.CopyFrom(rec.journal[-1].info.receipt)
        ontology = self.db.ontologies.get((rec.organization_id, rec.ontology_sha or ""))
        if ontology is not None:
            details.ontology.CopyFrom(ontology)
        return details

    async def list_graphs(self, request: graph_dto_pb2.ListGraphsRequest) -> graph_dto_pb2.GraphPage:
        """Return the graph map (metadata and optional stats, never triples).

        Args:
            request: The request.

        Returns:
            One page, ``updated_at`` descending unless ``pagination.order`` says otherwise.
        """
        return await self._offload(self._list_graphs, self.prepare(request))

    def _list_graphs(self, request: graph_dto_pb2.ListGraphsRequest) -> graph_dto_pb2.GraphPage:
        """Return the graph map (worker thread).

        Args:
            request: The prepared request.

        Returns:
            One page.

        Raises:
            GraphInvalidRequestError: A setup target without ``SETUP_VERSIONS`` in scopes, or an unsupported order.
        """
        kind = request.WhichOneof("setup_target")
        version: str | None = None
        if kind is not None:
            if graph_enums_pb2.SETUP_VERSIONS not in request.scopes:
                msg = "a setup target needs SETUP_VERSIONS in scopes"
                raise GraphInvalidRequestError(msg)
            version = (
                request.setup_version_id
                if kind == "setup_version_id"
                else (self.db.setups[request.setup_id].current_version_id if request.setup_id in self.db.setups else "")
            )
        recs = self._select(
            request.scopes,
            request.graph_id_prefix if request.HasField("graph_id_prefix") else None,
            request.responsible_user_ids,
            visibilities=request.visibilities,
            setup_version=version,
        )
        order = request.pagination.order
        if order:
            keys: dict[str, Callable[[GraphRecord], Any]] = {
                "created_at": lambda r: r.created_at,
                "updated_at": lambda r: r.updated_at,
                "graph_id": lambda r: r.graph_id,
                "triple_count": lambda r: r.triple_count,
            }
            if order not in keys:
                msg = f"unsupported order {order!r}"
                raise GraphInvalidRequestError(msg)
            recs.sort(key=keys[order], reverse=request.pagination.descending)
        page, info = self._page(recs, request.pagination, 50)
        return graph_dto_pb2.GraphPage(
            graphs=[self._info(r, stats=request.include_stats) for r in page], pagination=info
        )

    def _event(self, rec: GraphRecord, **change: Any) -> None:
        """Append an ACL history event.

        Args:
            rec: The graph.
            **change: One of ``entry``, ``responsible_change``, ``visibility_change``.
        """
        event = graph_messages_pb2.AclHistoryEvent(
            occurred_at=self._ts(None), changed_by=self.user_id, acl_version=rec.acl_version, **change
        )
        rec.acl_history.append(event)

    def _grant(self, rec: GraphRecord, **subject: Any) -> graph_messages_pb2.AclEntry:
        """Create an ACTIVE entry stamped by the server and log it.

        Args:
            rec: The graph.
            **subject: ``user_id`` / ``org_id`` / ``role`` and ``action``.

        Returns:
            The stored entry.
        """
        entry = graph_messages_pb2.AclEntry(
            entry_id=str(uuid.uuid4()),
            granted_by=self.user_id,
            granted_at=self._ts(None),
            state=graph_enums_pb2.ENTRY_ACTIVE,
            origin=graph_enums_pb2.MANUAL,
            **subject,
        )
        rec.entries.append(entry)
        self._event(rec, entry=entry)
        return entry

    def _acl(self, rec: GraphRecord) -> graph_messages_pb2.GraphAcl:
        """Render the ACL of a graph (the 20 latest revocations and responsible changes, plus totals).

        Args:
            rec: The graph.

        Returns:
            The ``GraphAcl``.
        """
        revoked = sorted(
            (e for e in rec.entries if e.state == graph_enums_pb2.ENTRY_REVOKED),
            key=lambda e: e.revoked_at.ToDatetime(),
            reverse=True,
        )
        return graph_messages_pb2.GraphAcl(
            ref=self._ref_of(rec),
            visibility=self._visibility(rec),
            entries=[e for e in rec.entries if e.state == graph_enums_pb2.ENTRY_ACTIVE],
            acl_version=rec.acl_version,
            updated_by=rec.acl_updated_by,
            updated_at=self._ts(rec.acl_updated_at),
            responsible_user_id=rec.responsible,
            responsible_history=list(reversed(rec.responsible_history[-20:])),
            revoked_entries=revoked[:20],
            revoked_total=len(revoked),
            responsible_changes_total=len(rec.responsible_history),
        )

    @staticmethod
    def _acl_cas(rec: GraphRecord, expected: int) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Compare-and-set on ``acl_version``.

        Args:
            rec: The graph.
            expected: The ``acl_version`` the caller read.

        Raises:
            GraphServiceError: ``VERSION_CONFLICT``.
        """
        if expected != rec.acl_version:
            raise GraphServiceError.of(
                graph_enums_pb2.VERSION_CONFLICT,
                f"expected acl_version {expected}, current is {rec.acl_version}",
                expected_version=expected,
                actual_version=rec.acl_version,
            )

    def _bump_acl(self, rec: GraphRecord) -> None:
        """Record an ACL change: new version, author and date.

        Args:
            rec: The graph.
        """
        rec.acl_version += 1
        rec.acl_updated_by = self.user_id
        rec.acl_updated_at = dt.datetime.now(dt.UTC)

    async def get_graph_acl(self, request: graph_dto_pb2.GetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Read the ACL of a graph (VIEW).

        Args:
            request: The request.

        Returns:
            The ACL.
        """
        return await self._offload(self._get_graph_acl, self.prepare(request))

    def _get_graph_acl(self, request: graph_dto_pb2.GetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Read the ACL of a graph (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The ACL.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.VIEW)
        return self._acl(rec)

    @staticmethod
    def _check_acl_visibility(
        rec: GraphRecord, request: graph_dto_pb2.SetGraphAclRequest, new_vis: common_enums_pb2.Visibility
    ) -> None:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Refuse the visibility and entries a scope does not allow.

        Args:
            rec: The graph.
            request: The ACL replacement.
            new_vis: The visibility the graph ends with.

        Raises:
            GraphServiceError: ``ACL_SUBJECT_REJECTED``.
        """
        rejected = graph_enums_pb2.ACL_SUBJECT_REJECTED
        if rec.scope == graph_enums_pb2.SETUP_VERSIONS and (request.entries or request.visibility):
            raise GraphServiceError.of(rejected, "a setup graph has no ACL entries and follows its setup's visibility")
        if rec.scope == graph_enums_pb2.ORGANIZATIONS and new_vis != common_enums_pb2.INTERNAL:
            raise GraphServiceError.of(rejected, "an organization graph is always INTERNAL")
        if rec.scope == graph_enums_pb2.USERS:
            if new_vis == common_enums_pb2.PUBLIC:
                raise GraphServiceError.of(rejected, "a personal graph is never PUBLIC")
            if new_vis == common_enums_pb2.PRIVATE and request.entries:
                raise GraphServiceError.of(rejected, "a PRIVATE graph has no ACL entries")

    @staticmethod
    def _desired_entries(
        rec: GraphRecord,
        request: graph_dto_pb2.SetGraphAclRequest,
        current: common_enums_pb2.Visibility,
        new_vis: common_enums_pb2.Visibility,
    ) -> dict[tuple[str, Any, int], graph_messages_pb2.AclEntry]:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Validate the requested entries and key them by subject and action.

        Args:
            rec: The graph.
            request: The ACL replacement.
            current: The visibility before the change.
            new_vis: The visibility the graph ends with.

        Returns:
            The entries to keep active (the organization ``VIEW`` entry added when a personal graph turns ``INTERNAL``).

        Raises:
            GraphServiceError: ``ACL_SUBJECT_REJECTED``.
        """
        rejected = graph_enums_pb2.ACL_SUBJECT_REJECTED
        allowed = (
            {graph_enums_pb2.VIEW}
            if rec.scope == graph_enums_pb2.USERS
            else {graph_enums_pb2.VIEW, graph_enums_pb2.EDIT}
        )
        desired: dict[tuple[str, Any, int], graph_messages_pb2.AclEntry] = {}
        for entry in request.entries:
            kind = entry.WhichOneof("subject")
            if entry.action not in allowed:
                action = graph_enums_pb2.GraphAction.Name(entry.action)
                raise GraphServiceError.of(rejected, f"an entry grants {sorted(allowed)} at most: {action} is refused")
            if kind == "user_id" and (rec.scope == graph_enums_pb2.USERS or not entry.user_id.startswith("users:")):
                raise GraphServiceError.of(
                    rejected, "this scope takes roles or the whole organization, not this person"
                )
            if kind == "org_id" and entry.org_id != rec.organization_id:
                raise GraphServiceError.of(rejected, "an entry never names another organization")
            if kind == "org_id" and rec.scope == graph_enums_pb2.ORGANIZATIONS:
                raise GraphServiceError.of(rejected, "an organization graph takes role or person entries")
            if kind is None:
                raise GraphServiceError.of(rejected, "an entry needs a subject")
            desired[kind, entry.user_id or entry.org_id or entry.role, entry.action] = entry
        if (
            rec.scope == graph_enums_pb2.USERS
            and new_vis == common_enums_pb2.INTERNAL
            and current != common_enums_pb2.INTERNAL
            and not request.entries
        ):
            desired["org_id", rec.organization_id, graph_enums_pb2.VIEW] = graph_messages_pb2.AclEntry(
                org_id=rec.organization_id, action=graph_enums_pb2.VIEW
            )
        return desired

    def _revoke_missing(
        self,
        rec: GraphRecord,
        desired: dict[tuple[str, Any, int], graph_messages_pb2.AclEntry],
        now: Timestamp,
    ) -> bool:
        """Mark the active entries absent from the desired set as revoked (kept, never deleted).

        Args:
            rec: The graph.
            desired: The entries to keep active.
            now: The revocation time.

        Returns:
            True when at least one entry was revoked.
        """
        revoked = False
        for entry in rec.entries:
            key = (entry.WhichOneof("subject"), entry.user_id or entry.org_id or entry.role, entry.action)
            if entry.state == graph_enums_pb2.ENTRY_ACTIVE and key not in desired:
                entry.state = graph_enums_pb2.ENTRY_REVOKED  # type: ignore[misc]  # protobuf stub: __slots__
                entry.revoked_by = self.user_id  # type: ignore[misc]  # protobuf stub: __slots__
                entry.revoked_at.CopyFrom(now)
                revoked = True
        return revoked

    async def set_graph_acl(self, request: graph_dto_pb2.SetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Replace the active entries (GRANT); removed entries become ``ENTRY_REVOKED`` and are kept.

        Args:
            request: The request.

        Returns:
            The ACL after the change.
        """
        return await self._offload(self._set_graph_acl, self.prepare(request))

    def _set_graph_acl(self, request: graph_dto_pb2.SetGraphAclRequest) -> graph_messages_pb2.GraphAcl:
        """Replace the active entries (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The ACL after the change.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.GRANT)
        replay = self._replay("SetGraphAcl", request)
        if replay is not None:
            return replay
        current = self._visibility(rec)
        new_vis = request.visibility or current
        self._check_acl_visibility(rec, request, new_vis)
        desired = self._desired_entries(rec, request, current, new_vis)
        self._acl_cas(rec, request.expected_acl_version)
        changed = new_vis != current
        if changed:
            rec.visibility = new_vis
        now = self._ts(None)
        changed = self._revoke_missing(rec, desired, now) or changed
        kept = {
            (e.WhichOneof("subject"), e.user_id or e.org_id or e.role, e.action)
            for e in rec.entries
            if e.state == graph_enums_pb2.ENTRY_ACTIVE
        }
        fresh = [(k, e) for k, e in desired.items() if k not in kept]
        changed = changed or bool(fresh)
        if changed:
            self._bump_acl(rec)
            if request.visibility and new_vis != current:
                self._event(rec, visibility_change=new_vis)
            for entry in rec.entries:
                if entry.state == graph_enums_pb2.ENTRY_REVOKED and entry.revoked_at == now:
                    self._event(rec, entry=entry)
            for _, entry in fresh:
                subject = {entry.WhichOneof("subject"): entry.user_id or entry.org_id or entry.role}
                self._grant(rec, action=entry.action, **subject)
        result = self._acl(rec)
        self._remember("SetGraphAcl", request, result)
        return result

    async def set_graph_responsible(
        self, request: graph_dto_pb2.SetGraphResponsibleRequest
    ) -> graph_messages_pb2.GraphAcl:
        """Change the single responsible user (GRANT; refused for a ``USERS`` graph).

        Args:
            request: The request.

        Returns:
            The ACL after the change.
        """
        return await self._offload(self._set_graph_responsible, self.prepare(request))

    def _set_graph_responsible(self, request: graph_dto_pb2.SetGraphResponsibleRequest) -> graph_messages_pb2.GraphAcl:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Change the single responsible user (worker thread).

        Args:
            request: The prepared request.

        Returns:
            The ACL after the change.
        """
        rec = self._get(request.ref)
        if rec.scope == graph_enums_pb2.USERS:
            raise GraphServiceError.of(
                graph_enums_pb2.ACTION_DENIED, "a personal graph's responsible is always its user"
            )
        self._require(rec, graph_enums_pb2.GRANT)
        replay = self._replay("SetGraphResponsible", request)
        if replay is not None:
            return replay
        self._acl_cas(rec, request.expected_acl_version)
        if request.responsible_user_id != rec.responsible:
            change = graph_messages_pb2.ResponsibleChange(
                previous_user_id=rec.responsible,
                responsible_user_id=request.responsible_user_id,
                reason=graph_enums_pb2.REASSIGNED,
                changed_by=self.user_id,
                changed_at=self._ts(None),
            )
            rec.responsible = request.responsible_user_id
            rec.responsible_history.append(change)
            self._bump_acl(rec)
            self._event(rec, responsible_change=change)
        result = self._acl(rec)
        self._remember("SetGraphResponsible", request, result)
        return result

    async def list_acl_history(self, request: graph_dto_pb2.ListAclHistoryRequest) -> graph_dto_pb2.AclHistoryPage:
        """Page through every ACL change, newest first (VIEW).

        Args:
            request: The request.

        Returns:
            One page of events.
        """
        return await self._offload(self._list_acl_history, self.prepare(request))

    def _list_acl_history(self, request: graph_dto_pb2.ListAclHistoryRequest) -> graph_dto_pb2.AclHistoryPage:
        """Page through every ACL change (worker thread).

        Args:
            request: The prepared request.

        Returns:
            One page of events.
        """
        rec = self._get(request.ref)
        self._require(rec, graph_enums_pb2.VIEW)
        page, info = self._page(list(reversed(rec.acl_history)), request.pagination, 50)
        return graph_dto_pb2.AclHistoryPage(events=page, pagination=info)
