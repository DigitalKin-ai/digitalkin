"""In-process state shared by the local graph strategies: what the graph back would hold."""

import asyncio
import datetime as dt
import secrets
import threading
import time
from collections import deque
from collections.abc import Callable
from collections.abc import Set as AbstractSet
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, ClassVar, cast

import pyoxigraph as ox
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.embedded.builtins import EmbeddedBuiltins
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.errors import GraphTransportError


@dataclass
class JournalEntry:
    """One committed version and its delta (the delta is dropped once the version leaves the retention window)."""

    info: graph_messages_pb2.VersionInfo
    added: AbstractSet[ox.Triple] = frozenset()
    removed: AbstractSet[ox.Triple] = frozenset()
    kept: bool = True


@dataclass
class GraphRecord:
    """A registered graph: metadata, ACL and journal. Its triples live in ``EmbeddedGraphDb.store``.

    ``epoch`` counts the mutations of the graph in the live store (every stage and every take-back): a reader that ran
    without the db lock compares it to know whether a write staged a delta while it started.
    """

    uid: str
    scope: graph_enums_pb2.GraphScope
    graph_id: str
    context_id: str
    organization_id: str
    responsible: str
    visibility: common_enums_pb2.Visibility
    schema_mode: graph_enums_pb2.SchemaMode
    created_by: str
    created_at: dt.datetime
    updated_by: str
    updated_at: dt.datetime
    ontology_sha: str | None = None
    gate_set_sha: str | None = None
    status: graph_enums_pb2.GraphStatus = graph_enums_pb2.ACTIVE
    triple_count: int = 0
    journal: list[JournalEntry] = field(default_factory=list)
    entries: list[graph_messages_pb2.AclEntry] = field(default_factory=list)
    acl_version: int = 1
    acl_updated_by: str = ""
    acl_updated_at: dt.datetime | None = None
    responsible_history: list[graph_messages_pb2.ResponsibleChange] = field(default_factory=list)
    acl_history: list[graph_messages_pb2.AclHistoryEvent] = field(default_factory=list)
    epoch: int = 0
    stats: tuple[int, graph_messages_pb2.GraphStats] | None = None

    @property
    def iri(self) -> str:
        """The server-minted graph IRI."""
        return "urn:dk:graph:" + self.uid.removeprefix("graph:")

    @property
    def version(self) -> int:
        """The head version (0 before the first commit)."""
        return self.journal[-1].info.version if self.journal else 0


@dataclass
class EmbeddedSetup:
    """A setup as the local strategy knows it: owner, organization, current version and sharing."""

    owner_id: str
    organization_id: str
    current_version_id: str
    public: bool = False
    shared_with: set[str] = field(default_factory=set)
    versions: set[str] = field(default_factory=set)


@dataclass(eq=False)
class EngineSlot:
    """One query's place in the engine admission: queued, running (holding a slot), possibly held past its deadline.

    Attributes:
        org: The organization of the caller (the engine shares its places per organization).
        loop: The event loop of a queued query (woken thread-safely when a slot frees).
        granted: Resolved when a queued query is handed a slot.
        counted: The query occupies one of ``engine_slots``.
        started: The worker thread began the body.
        done: The worker thread returned.
        abandoned: The caller left before the body started: the thread must not run it.
        hold_until: ``db.clock`` time after which the slot counts as free although the thread may still run.
    """

    org: str = ""
    loop: asyncio.AbstractEventLoop | None = None
    granted: "asyncio.Future[None] | None" = None
    counted: bool = False
    started: bool = False
    done: bool = False
    abandoned: bool = False
    hold_until: float | None = None

    def grant(self) -> None:
        """Resolve ``granted`` unless the query already left (event loop thread)."""
        if self.granted is not None and not self.granted.done():
            self.granted.set_result(None)


@dataclass
class EmbeddedGraphDb:
    """Everything the local strategies of one process share (one store, like one back).

    Writes and metadata reads run in a worker thread holding ``lock``. A query takes ``lock`` only to resolve its
    dataset, then evaluates and reads its rows without it (pyoxigraph answers each query from a consistent snapshot),
    on threads of its own. Admission mirrors one shard of the graph back: ``engine_slots`` queries run, up to
    ``engine_queue`` wait in arrival order, and the next one is refused (``UNAVAILABLE`` / ``SHARD_UNAVAILABLE``,
    retryable). The places are shared per organization: while one is free an organization takes it, whoever else is
    there; once every slot is taken, an organization already holding ``org_places`` (running, queued or held) is
    refused at once and the others queue. An evaluation cannot be interrupted: a query whose deadline passed keeps its
    slot until its thread returns or ``overdue_hold_s`` elapsed, whichever is first; after that the slot counts as
    free while the thread may still be running (those threads are not bounded). A db is built once per process or
    server (``ServicesConfig`` does it) and handed to every ``DefaultGraph``.

    Attributes:
        lock: Serializes the work of every strategy sharing the db.
        secret: Signs the page tokens of this db (a token never validates against another db).
        clock: Monotonic seconds, read for gate budgets and query deadlines (inject one in tests).
        now: Wall clock (UTC), the ``evaluated_at`` of a gate report and the value of ``NOW()`` in a gate.
        org_triples: Triples held per organization.
        scope_graphs: Live graphs per ``(context_id, organization_id)``.
        query_ontologies: The ontology a registered query set was registered against, by set (absent = none).
        setup_by_version: The setup owning each setup version id.
        engine_slots: How many evaluations may run without the lock at once.
        engine_queue: How many queries may wait for a slot.
        overdue_hold_s: Seconds a slot stays taken by a query past its deadline whose thread has not returned.
        org_places: Places (running, queued or held) an organization keeps once every slot is taken.
        measure_gates: Measure each gate at registration on a graph of about 100 000 triples (the back does); a gate
            over its budget is then refused ``GATE_DEFINITION_INVALID``. Off by default: building that graph is slow.
        engine: The threads evaluating queries without the lock.
        running: Slots taken (running queries and the overdue ones still held).
        places: Slots taken per organization.
        waiters: Queries waiting for a slot, oldest first.
        held: Queries past their deadline still holding a slot.
        gauge: Guards the admission state and the state of each ``EngineSlot``.
    """

    IDEMPOTENCY_ENTRIES: ClassVar[int] = 50_000

    store: ox.Store = field(default_factory=ox.Store)
    graphs: dict[tuple[str, str, str], GraphRecord] = field(default_factory=dict)
    by_uid: dict[str, GraphRecord] = field(default_factory=dict)
    setups: dict[str, EmbeddedSetup] = field(default_factory=dict)
    ontologies: dict[tuple[str, str], graph_messages_pb2.OntologyRef] = field(default_factory=dict)
    gate_sets: dict[tuple[str, str], list[graph_messages_pb2.GateDefinition]] = field(default_factory=dict)
    builtins: dict[tuple[str, str], EmbeddedBuiltins] = field(default_factory=dict)
    query_sets: dict[tuple[str, str], list[graph_messages_pb2.NamedQuery]] = field(default_factory=dict)
    query_ontologies: dict[tuple[str, str], str] = field(default_factory=dict)
    idempotency: dict[tuple[str, str, str, str], tuple[str, Any]] = field(default_factory=dict)
    lock: Any = field(default_factory=threading.RLock)
    secret: bytes = field(default_factory=lambda: secrets.token_bytes(32))
    clock: Callable[[], float] = time.perf_counter
    now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC)
    org_triples: dict[str, int] = field(default_factory=dict)
    scope_graphs: dict[tuple[str, str], int] = field(default_factory=dict)
    setup_by_version: dict[str, EmbeddedSetup] = field(default_factory=dict)
    engine_slots: int = EmbeddedLimits.engine_slots
    engine_queue: int = EmbeddedLimits.engine_queue
    overdue_hold_s: float = EmbeddedLimits.overdue_hold_s
    org_places: int = EmbeddedLimits.org_places
    measure_gates: bool = False
    engine: ThreadPoolExecutor = field(init=False)
    running: int = 0
    places: dict[str, int] = field(default_factory=dict)
    waiters: deque[EngineSlot] = field(default_factory=deque)
    held: list[EngineSlot] = field(default_factory=list)
    gauge: Any = field(default_factory=threading.Lock)

    def __post_init__(self) -> None:
        """Build the engine threads (a thread only exists once a query needs it)."""
        self.engine = ThreadPoolExecutor(self.engine_slots + self.engine_queue, thread_name_prefix="dk-graph-engine")

    @property
    def overdue(self) -> int:
        """Queries past their deadline still holding a slot."""
        return len(self.held)

    def admit(self, slot: EngineSlot) -> bool:
        """Take a slot, queue for one, or refuse.

        Args:
            slot: The query's admission state.

        Returns:
            ``True`` when the slot is taken, ``False`` when the query is queued (await ``slot.granted``).

        Raises:
            GraphTransportError: ``UNAVAILABLE`` / ``SHARD_UNAVAILABLE`` (retryable) when running and waiting are full,
                or every slot is taken and the organization already holds ``org_places`` places.
        """
        with self.gauge:
            self._reap()
            if self.running < self.engine_slots and not self.waiters:
                self.running += 1
                self.places[slot.org] = self.places.get(slot.org, 0) + 1
                slot.counted = True
                return True
            held = self.places.get(slot.org, 0) + sum(1 for w in self.waiters if w.org == slot.org)
            if len(self.waiters) >= self.engine_queue or held >= self.org_places:
                # TODO(validate): GRAPH-QUERY-SLOTS-ORG every slot taken: an organization holding 3 places is refused
                logger.warning(
                    "[VALIDATE GRAPH-QUERY-SLOTS-ORG] query of %s refused: %d running, %d waiting, %d held by it",
                    slot.org,
                    self.running,
                    len(self.waiters),
                    held,
                )
                code = "UNAVAILABLE"
                msg = "the local graph engine is saturated (no slot or queue place is left for this organization)"
                raise GraphTransportError(code, msg, reason="SHARD_UNAVAILABLE", retryable=True)
            slot.loop = asyncio.get_running_loop()
            slot.granted = slot.loop.create_future()
            self.waiters.append(slot)
            return False

    def abort(self, slot: EngineSlot) -> None:
        """Leave the queue (deadline or cancellation), giving back a slot granted at the same instant.

        Args:
            slot: The queued query.
        """
        with self.gauge:
            if slot in self.waiters:
                self.waiters.remove(slot)
            else:
                self._free(slot)

    def hold(self, slot: EngineSlot) -> None:
        """Keep the slot of a query whose caller left while its thread runs, for ``overdue_hold_s``.

        A body that has not started is abandoned and its slot freed at once.

        Args:
            slot: The running query.
        """
        with self.gauge:
            if slot.done or not slot.counted:
                return
            if not slot.started:
                slot.abandoned = True
                self._free(slot)
                return
            # TODO(validate): GRAPH-QUERY-SLOTS a query past its deadline keeps its slot until it returns or 5 min
            logger.info("[VALIDATE GRAPH-QUERY-SLOTS] slot held past the deadline for %.0f s", self.overdue_hold_s)
            slot.hold_until = self.clock() + self.overdue_hold_s
            self.held.append(slot)
            if slot.loop is None:
                slot.loop = asyncio.get_running_loop()
            slot.loop.call_later(self.overdue_hold_s + 0.1, self.reap)

    def release(self, slot: EngineSlot) -> None:
        """The thread returned: free the slot unless the hold already did.

        Args:
            slot: The finished query.
        """
        with self.gauge:
            slot.done = True
            self._free(slot)

    def reap(self) -> None:
        """Free the slots whose hold elapsed (called by a timer and before every admission)."""
        with self.gauge:
            self._reap()

    def _reap(self) -> None:
        now = self.clock()
        for slot in [s for s in self.held if s.hold_until is not None and s.hold_until <= now]:
            self._free(slot)

    def _free(self, slot: EngineSlot) -> None:
        """Give a slot back and hand it to the oldest waiter (``gauge`` held)."""
        if slot in self.held:
            self.held.remove(slot)
        if not slot.counted:
            return
        slot.counted = False
        self.running -= 1
        if self.places[slot.org] == 1:
            del self.places[slot.org]
        else:
            self.places[slot.org] -= 1
        while self.waiters and self.running < self.engine_slots:
            waiter = self.waiters.popleft()
            try:
                cast("asyncio.AbstractEventLoop", waiter.loop).call_soon_threadsafe(waiter.grant)
            except RuntimeError:  # the loop of the waiter is gone
                continue
            waiter.counted = True
            self.running += 1
            self.places[waiter.org] = self.places.get(waiter.org, 0) + 1

    def setup_of(self, version_id: str) -> EmbeddedSetup | None:
        """The setup that owns a setup version.

        Args:
            version_id: The ``setup_versions:...`` id.

        Returns:
            The first setup that lists it, or ``None``.
        """
        setup = self.setup_by_version.get(version_id)
        if setup is None:
            setup = next((s for s in self.setups.values() if version_id in s.versions), None)
            if setup is not None:
                self.setup_by_version[version_id] = setup
        return setup

    def register(self, rec: GraphRecord) -> None:
        """Make a new graph reachable by name and uid.

        Args:
            rec: The record, at its first commit.
        """
        self.graphs[rec.context_id, rec.organization_id, rec.graph_id] = rec
        self.by_uid[rec.uid] = rec
        key = (rec.context_id, rec.organization_id)
        self.scope_graphs[key] = self.scope_graphs.get(key, 0) + 1
