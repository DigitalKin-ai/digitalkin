"""In-process CostService backend for the cost tests (not a test module).

A real ``grpc.aio`` server on loopback: every request crosses the wire, is checked against its
``buf.validate`` rules as the services provider does, and is answered from a store of protobuf
messages. Nothing here imports the SDK cost code, so a test holds the client to the protocol and
not to itself.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import grpc
import grpc.aio
import protovalidate
from agentic_mesh_protocol.cost.v1 import cost_dto_pb2, cost_messages_pb2, cost_service_pb2_grpc
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2

from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import ControlFlow, GrpcCompression, SecurityMode

if TYPE_CHECKING:
    import asyncio

    from typing_extensions import Self


class CostBackend(cost_service_pb2_grpc.CostServiceServicer):
    """CostService speaking the published protocol over a real channel.

    Attributes:
        rows: ``mission_id`` to the results a listing serves, in insertion order. A test may append
            any ``CostResult`` (an error, an unspecified type) to play a backend row.
        configs: ``setup_version_id`` to the configuration results a listing serves.
        calls: ``(rpc name, request)`` of every call that reached the backend, in order.
        headers: Invocation metadata of every call, aligned with ``calls``.
        faults: ``rpc name`` to a queue consumed one entry per call: ``(status, details, applied)``
            fails the call, ``None`` lets it through. ``applied`` true fails a CreateCost after the
            cost was stored (a lost answer).
        gate: When set, a CreateCost waits for it before anything else (a backend that hangs).
        replays: ``(mission_id, x-idempotency-key)`` to the answer of the CreateCost that first used
            the key. Like the backend (horizon-back #463), a replayed key answers that cost and stores
            nothing; the key is scoped to the mission.
        answers: ``rpc name`` to a queue of scripted responses returned as is, storing nothing.
        report_total: When false the listings leave ``total_count`` at 0.
        honour_offset: When false every listing page starts at 0, whatever the request asks.
        page_cap: When set, a page holds at most this many rows, whatever ``limit`` the request asks.
        phantom_rows: Rows counted in ``total_count`` that no page serves (deleted after the count).
        live_tasks: When set, CreateCost and ListCosts authenticate the call's ``x-task-id`` like Horizon's
            ``withTaskAuth`` (``apps/services-provider/src/grpc/security/middleware.ts:69-85``): only a task whose run
            is still ``streaming`` passes; no task, or one whose run ended, is refused ``UNAUTHENTICATED``.
    """

    def __init__(self) -> None:
        self.rows: dict[str, list[cost_messages_pb2.CostResult]] = {}
        self.configs: dict[str, list[cost_messages_pb2.CostResult]] = {}
        self.calls: list[tuple[str, Any]] = []
        self.headers: list[dict[str, Any]] = []
        self.faults: dict[str, list[tuple[grpc.StatusCode, str, bool] | None]] = {}
        self.answers: dict[str, list[Any]] = {}
        self.report_total = True
        self.honour_offset = True
        self.page_cap = 0
        self.phantom_rows = 0
        self.port = 0
        self.replays: dict[tuple[str, str], cost_dto_pb2.CreateCostResponse] = {}
        self.gate: asyncio.Event | None = None
        self.live_tasks: set[str] | None = None
        self._server = grpc.aio.server()
        cost_service_pb2_grpc.add_CostServiceServicer_to_server(self, self._server)

    async def __aenter__(self) -> Self:
        """Bind a free loopback port and start serving."""
        self.port = self._server.add_insecure_port("127.0.0.1:0")
        await self._server.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        """Stop serving at once."""
        await self.stop()

    async def stop(self) -> None:
        """Stop serving at once; the port then refuses connections."""
        await self._server.stop(None)

    def config(self) -> ClientConfig:
        """Client configuration dialling this backend."""
        return ClientConfig(
            host="127.0.0.1",
            port=self.port,
            mode=ControlFlow.ASYNC,
            security=SecurityMode.INSECURE,
            compression=GrpcCompression.NONE,
        )

    def named(self, rpc: str) -> list[Any]:
        """Requests of one RPC, in arrival order."""
        return [request for name, request in self.calls if name == rpc]

    def costs(self, mission_id: str) -> list[cost_messages_pb2.Cost]:
        """Costs recorded for a mission, in insertion order."""
        return [row.cost for row in self.rows.get(mission_id, []) if row.WhichOneof("outcome") == "cost"]

    def seed(self, mission_id: str, **fields: Any) -> cost_messages_pb2.Cost:
        """Store a cost as the backend would after a CreateCost, without going through the client."""
        cost = cost_messages_pb2.Cost(mission_id=mission_id, **fields)
        self.rows.setdefault(mission_id, []).append(cost_messages_pb2.CostResult(identifier=cost.name, cost=cost))
        return cost

    async def _enter(self, rpc: str, request: Any, context: grpc.aio.ServicerContext) -> None:
        """Record the call and refuse a request breaking its ``buf.validate`` rules.

        The status details list every violation as ``field.path:rule_id``.
        """
        self.calls.append((rpc, request))
        self.headers.append(dict(context.invocation_metadata() or ()))
        if self.live_tasks is not None and rpc in {"CreateCost", "ListCosts"}:
            task_id = self.headers[-1].get("x-task-id")
            if not task_id:
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Missing x-task-id metadata")
            if task_id not in self.live_tasks:
                await context.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid or inactive task")
        try:
            protovalidate.validate(request)
        except protovalidate.ValidationError as error:
            await context.abort(
                grpc.StatusCode.INVALID_ARGUMENT,
                "; ".join(
                    f"{'.'.join(element.field_name for element in (violation.proto.field.elements if violation.proto.field else ()))}:"
                    f"{violation.proto.rule_id}"
                    for violation in error.violations
                ),
            )

    async def _fault(self, rpc: str, context: grpc.aio.ServicerContext, *, applied: bool) -> bool:
        """Consume the next scripted entry when it belongs to this stage of the call.

        Returns:
            True when the entry was a ``None``: the whole call passes.
        """
        queue = self.faults.get(rpc)
        if not queue:
            return False
        if queue[0] is None:
            queue.pop(0)
            return True
        if queue[0][2] is applied:
            code, details, _ = queue.pop(0)
            await context.abort(code, details)
        return False

    def _page(
        self, rows: list[cost_messages_pb2.CostResult], pagination: pagination_pb2.PaginationRequest
    ) -> tuple[list[cost_messages_pb2.CostResult], bulk_pb2.BulkResponse]:
        """Slice a listing to the requested page (server default page: 20 items, at most ``page_cap``)."""
        limit = min(pagination.limit or 20, self.page_cap or 100)
        offset = pagination.offset if self.honour_offset else 0
        page = rows[offset : offset + limit]
        return page, bulk_pb2.BulkResponse(
            total_processed=len(page),
            total_failed=sum(row.WhichOneof("outcome") == "error" for row in page),
            pagination=pagination_pb2.PaginationResponse(
                total_count=len(rows) + self.phantom_rows if self.report_total else 0,
                page=offset // limit,
                per_page=limit,
                total_pages=-(-len(rows) // limit),
            ),
        )

    async def CreateCost(
        self, request: cost_dto_pb2.CreateCostRequest, context: grpc.aio.ServicerContext
    ) -> cost_dto_pb2.CreateCostResponse:
        await self._enter("CreateCost", request, context)
        if self.gate is not None:
            await self.gate.wait()
        if self.answers.get("CreateCost"):
            return self.answers["CreateCost"].pop(0)
        passed = await self._fault("CreateCost", context, applied=False)
        key = (request.mission_id, self.headers[-1].get("x-idempotency-key", ""))
        if key in self.replays:
            return self.replays[key]
        cost = self.seed(
            request.mission_id,
            setup_version_id=request.setup_version_id,
            name=request.name,
            cost=request.cost,
            quantity=request.quantity,
            rate=request.rate,
            unit=request.unit,
            type=request.type,
        )
        response = cost_dto_pb2.CreateCostResponse(
            result=cost_messages_pb2.CostResult(identifier=request.name, cost=cost)
        )
        if key[1]:
            self.replays[key] = response
        if not passed:
            await self._fault("CreateCost", context, applied=True)
        return response

    async def ListCosts(
        self, request: cost_dto_pb2.ListCostsRequest, context: grpc.aio.ServicerContext
    ) -> cost_dto_pb2.ListCostsResponse:
        await self._enter("ListCosts", request, context)
        if self.answers.get("ListCosts"):
            return self.answers["ListCosts"].pop(0)
        await self._fault("ListCosts", context, applied=False)
        matching = [
            row
            for row in self.rows.get(request.mission_id, [])
            if row.WhichOneof("outcome") != "cost"
            or (
                (not request.filter.names or row.cost.name in request.filter.names)
                and (not request.filter.types or row.cost.type in request.filter.types)
            )
        ]
        page, bulk = self._page(matching, request.pagination)
        return cost_dto_pb2.ListCostsResponse(
            results=page,
            bulk=bulk,
            total_cost=sum(row.cost.cost for row in matching if row.WhichOneof("outcome") == "cost"),
        )

    async def ListCostConfigs(
        self, request: cost_dto_pb2.ListCostConfigsRequest, context: grpc.aio.ServicerContext
    ) -> cost_dto_pb2.ListCostConfigsResponse:
        await self._enter("ListCostConfigs", request, context)
        if self.answers.get("ListCostConfigs"):
            return self.answers["ListCostConfigs"].pop(0)
        await self._fault("ListCostConfigs", context, applied=False)
        page, bulk = self._page(self.configs.get(request.setup_version_id, []), request.pagination)
        return cost_dto_pb2.ListCostConfigsResponse(results=page, bulk=bulk)

    async def SetCostConfig(
        self, request: cost_dto_pb2.SetCostConfigRequest, context: grpc.aio.ServicerContext
    ) -> cost_dto_pb2.SetCostConfigResponse:
        await self._enter("SetCostConfig", request, context)
        if self.answers.get("SetCostConfig"):
            return self.answers["SetCostConfig"].pop(0)
        await self._fault("SetCostConfig", context, applied=False)
        self.configs[request.setup_version_id] = [
            cost_messages_pb2.CostResult(identifier=config.name, config=config) for config in request.configs
        ]
        return cost_dto_pb2.SetCostConfigResponse(
            results=self.configs[request.setup_version_id],
            bulk=bulk_pb2.BulkResponse(total_processed=len(request.configs)),
        )
