"""Identity, limits and the worker thread every local RPC runs on."""

import asyncio
import datetime as dt
from collections.abc import Callable
from typing import Any, TypeVar, cast

from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from google.protobuf.descriptor import Descriptor
from google.protobuf.message import Message
from google.protobuf.timestamp_pb2 import Timestamp

from digitalkin.logger import logger
from digitalkin.services.graph.embedded.db import EmbeddedGraphDb, EmbeddedSetup, EngineSlot
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.errors import (
    GraphInvalidRequestError,
    GraphServiceError,
    GraphTransportError,
    KnowledgeGraphError,
)
from digitalkin.services.graph.graph_strategy import GraphStrategy

_R = TypeVar("_R")
_M = TypeVar("_M", bound=Message)


class EmbeddedBase(GraphStrategy):  # RPCs are added by the mixins
    """The caller's identity, the limits in force and the way work reaches the shared state.

    Every RPC prepares its request on the event loop, then runs the real work in a worker thread under the
    ``EmbeddedGraphDb`` lock (``_offload``): the loop never blocks on pyoxigraph and the unsynchronized state is only
    ever touched by one thread. A query runs its evaluation in a second step without the lock (``engine=True``).
    """

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        user_id: str = "users:local",
        organization_id: str = "organizations:local",
        org_role: common_enums_pb2.OrgRole = common_enums_pb2.ORG_MEMBER,
        db: EmbeddedGraphDb | None = None,
        limits: graph_messages_pb2.GraphLimits | None = None,
    ) -> None:
        """Initialize the strategy with the identity the services provider would resolve.

        Args:
            mission_id: The ID of the mission this strategy is associated with
            setup_id: The ID of the setup (``setups:...``), owned by ``user_id`` when first seen
            setup_version_id: The current version of the setup (``setup_versions:...``)
            user_id: The calling user (``users:...``)
            organization_id: The organization of the calling task (``organizations:...``)
            org_role: The caller's ``OrgRole`` (``ORG_ROLE_UNSPECIFIED`` counts as member)
            db: The state to use; several instances sharing one db with different identities simulate several
                users (``ServicesConfig`` builds one per process or server). A private one when omitted.
            limits: Limits overriding the defaults field by field (0 keeps the default)
        """
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id)
        self.db = db if db is not None else EmbeddedGraphDb()
        self._version_types: dict[str, bool] = {}
        self.user_id = user_id
        self.organization_id = organization_id
        self.role = org_role or common_enums_pb2.ORG_MEMBER
        self.limits = EmbeddedLimits().graph_limits()
        if limits is not None:
            self.limits.MergeFrom(limits)
        # the size limit is the strategy's: a lower configured max_request_bytes is enforced by prepare()
        self.max_request_bytes = self.limits.max_request_bytes
        if setup_id and setup_version_id:
            with self.db.lock:
                setup = self.db.setups.get(setup_id)
                if setup is None:
                    setup = self.db.setups[setup_id] = EmbeddedSetup(user_id, organization_id, setup_version_id)
                if setup.organization_id == organization_id:
                    setup.current_version_id = setup_version_id
                setup.versions.add(setup_version_id)
                self.db.setup_by_version.setdefault(setup_version_id, setup)

    def prepare(self, request: _M) -> _M:
        """Validate a copy of a request like the server would (see ``GraphStrategy.prepare``), logging a refusal.

        Args:
            request: The request message.

        Returns:
            The prepared copy.

        Raises:
            GraphInvalidRequestError: The request breaks a proto validation rule.
        """
        try:
            prepared = super().prepare(request)
        except GraphInvalidRequestError:
            # TODO(validate): GRAPH-EMBEDDED-PREPARE every local RPC validates with the proto rules, as the server does
            logger.info("[VALIDATE GRAPH-EMBEDDED-PREPARE] %s refused by the proto rules", type(request).__name__)
            raise
        self._check_versions(prepared)
        return prepared

    def _holds_version(self, desc: Descriptor) -> bool:
        """Tell whether a message type holds a version field, itself or nested (memoized by type).

        Args:
            desc: The message descriptor.

        Returns:
            ``True`` when a request of that type must be walked by ``_check_versions``.
        """
        known = self._version_types.get(desc.full_name)
        if known is None:
            self._version_types[desc.full_name] = False
            known = self._version_types[desc.full_name] = any(
                (f.type == f.TYPE_INT64 and "version" in f.name)
                or (
                    f.message_type is not None
                    and not f.message_type.GetOptions().map_entry
                    and self._holds_version(f.message_type)
                )
                for f in desc.fields
            )
        return known

    def _check_versions(self, message: Message) -> None:
        """Refuse a version field past ``Number.MAX_SAFE_INTEGER`` anywhere in a request.

        Args:
            message: The request, or one of its nested messages.

        Raises:
            GraphInvalidRequestError: A version field is above ``2**53 - 1`` (the service answers ``INVALID_ARGUMENT``).
        """
        if not self._holds_version(cast("Descriptor", message.DESCRIPTOR)):
            return
        for field, value in message.ListFields():
            if field.type == field.TYPE_MESSAGE:
                for item in value if field.is_repeated else (value,):
                    self._check_versions(item)
            elif field.type == field.TYPE_INT64 and "version" in field.name and value > 2**53 - 1:
                msg = f"{field.name} {value} is outside 0..2**53 - 1 (JS safe integers)"
                # TODO(validate): GRAPH-VERSION-MAX-SAFE-RAW a raw version past 2**53 - 1 is INVALID_ARGUMENT locally
                logger.info("[VALIDATE GRAPH-VERSION-MAX-SAFE-RAW] %s in %s", msg, message.DESCRIPTOR.name)
                raise GraphInvalidRequestError(msg)

    @staticmethod
    def _ts(moment: dt.datetime | None) -> Timestamp:
        """Convert a datetime.

        Args:
            moment: The instant (``None`` = now).

        Returns:
            The protobuf timestamp.
        """
        ts = Timestamp()
        ts.FromDatetime(moment or dt.datetime.now(dt.UTC))
        return ts

    @staticmethod
    def _page(
        items: list[Any], pagination: pagination_pb2.PaginationRequest, default_limit: int
    ) -> tuple[list[Any], pagination_pb2.PaginationResponse]:
        """Slice a list by offset and limit.

        Args:
            items: The ordered items.
            pagination: The request (absent = defaults).
            default_limit: Page size when ``limit`` is 0.

        Returns:
            The page and its ``PaginationResponse``.
        """
        limit = pagination.limit or default_limit
        total = len(items)
        return items[pagination.offset : pagination.offset + limit], pagination_pb2.PaginationResponse(
            total_count=total,
            page=pagination.offset // limit,
            per_page=limit,
            total_pages=-(-total // limit),
        )

    def _guarded(self, work: Callable[..., _R], args: tuple[Any, ...], job: EngineSlot | None) -> _R:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Run work (under the db lock unless it is an engine job), turning an unexpected failure into a typed one.

        Args:
            work: The synchronous body of an RPC.
            args: Its arguments.
            job: The engine job being run without the lock (``None`` = take the lock).

        Returns:
            What ``work`` returns.

        Raises:
            GraphTransportError: ``INTERNAL`` when ``work`` fails with something that is not a graph error.
        """
        if job is not None:
            with self.db.gauge:
                gone = job.abandoned
                job.started = not gone
            if gone:  # the caller left while the job waited for a thread: its slot is already free
                raise GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "the caller left before it started")
        # a graph error is re-raised as is
        try:
            if job is None:
                with self.db.lock:
                    return work(*args)
            return work(*args)
        except KnowledgeGraphError:
            raise
        except Exception as e:
            logger.exception("[embedded graph] %s failed", work.__name__)
            msg = "the local graph engine failed"
            msg_0 = "INTERNAL"
            raise GraphTransportError(msg_0, msg) from e
        finally:
            if job is not None:
                self.db.release(job)

    async def _offload(
        self, work: Callable[..., _R], *args: Any, within: float | None = None, engine: bool = False
    ) -> _R:
        # ruff: ignore[docstring-missing-exception]  # raised through the GraphServiceError factory
        """Run the synchronous body of an RPC in a worker thread, serialized with every other one.

        An ``engine`` body runs without the db lock on an engine thread once the db admits it (see ``EmbeddedGraphDb``):
        at once, after waiting for a slot, or refused. When ``within`` elapses (or the caller is cancelled) while it
        runs, its slot stays taken until it returns or the hold elapses; a deadline passing in the queue gives up the
        place.

        Args:
            work: The synchronous body.
            *args: Its arguments.
            within: Seconds after which the caller gets ``QUERY_TIMEOUT`` (the worker finishes on its own).
            engine: Run without the lock on an engine slot.

        Returns:
            What ``work`` returns.

        Raises:
            GraphServiceError: ``QUERY_TIMEOUT`` when ``within`` elapses first, queued or running.
            GraphTransportError: ``UNAVAILABLE`` / ``SHARD_UNAVAILABLE`` (retryable) when running and waiting are full.
        """
        # raised through the GraphServiceError factory
        if not engine:
            job = asyncio.ensure_future(asyncio.to_thread(self._guarded, work, args, None))
            # the outcome is read even when nobody awaits it any more (timeout, cancelled caller)
            job.add_done_callback(lambda f: f.cancelled() or f.exception())
            try:
                return await asyncio.wait_for(asyncio.shield(job), within)
            except TimeoutError:
                # TODO(validate): GRAPH-QUERY-DEADLINE the awaiting caller gets QUERY_TIMEOUT at timeout_ms
                logger.info("[VALIDATE GRAPH-QUERY-DEADLINE] %s exceeded its deadline", work.__name__)
                raise GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "the query exceeded its deadline") from None
        loop = asyncio.get_running_loop()
        stop = None if within is None else loop.time() + within
        slot = EngineSlot(org=self.organization_id)
        if not self.db.admit(slot):
            try:
                await asyncio.wait_for(cast("asyncio.Future[None]", slot.granted), within)
            except TimeoutError:
                self.db.abort(slot)
                raise GraphServiceError.of(
                    graph_enums_pb2.QUERY_TIMEOUT, "the query exceeded its deadline waiting for an engine slot"
                ) from None
            except asyncio.CancelledError:
                self.db.abort(slot)
                raise
        run = loop.run_in_executor(self.db.engine, self._guarded, work, args, slot)
        try:
            return await asyncio.wait_for(run, None if stop is None else max(stop - loop.time(), 0))
        except (TimeoutError, asyncio.CancelledError) as e:
            self.db.hold(slot)
            if isinstance(e, asyncio.CancelledError):
                raise
            # TODO(validate): GRAPH-QUERY-DEADLINE the awaiting caller gets QUERY_TIMEOUT at timeout_ms
            logger.info("[VALIDATE GRAPH-QUERY-DEADLINE] %s exceeded its deadline", work.__name__)
            raise GraphServiceError.of(graph_enums_pb2.QUERY_TIMEOUT, "the query exceeded its deadline") from None
