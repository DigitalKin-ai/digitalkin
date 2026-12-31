"""This module implements the gRPC Cost strategy."""

import asyncio
import json
import uuid
from typing import Literal

import grpc
from agentic_mesh_protocol.cost.v1 import cost_dto_pb2, cost_enums_pb2, cost_messages_pb2, cost_service_pb2_grpc
from agentic_mesh_protocol.pagination.v1 import pagination_pb2
from google.protobuf import json_format

from digitalkin.debug_value import DebugValue
from digitalkin.grpc_servers.exceptions import ServerError, TransientServerError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin
from digitalkin.logger import logger
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.services.cost import AmountLimit, CostType, QuantityLimit
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.cost.cost_strategy import (
    CostConfig,
    CostData,
    CostStrategy,
)
from digitalkin.services.cost.exceptions import CostServiceError


class GrpcCost(CostStrategy, GrpcClientWrapper, GrpcErrorHandlerMixin):
    """gRPC client implementation for the Cost service."""

    service_name: str = "CostService"

    def __init__(
        self,
        mission_id: str,
        setup_id: str,
        setup_version_id: str,
        config: dict[str, CostConfig],
        client_config: ClientConfig,
    ) -> None:
        """Initialize the cost."""
        super().__init__(mission_id=mission_id, setup_id=setup_id, setup_version_id=setup_version_id)
        self.config = config
        self._limits: dict[str, QuantityLimit | AmountLimit] = {}
        self._accumulated: dict[str, float] = {}
        # Costs no answer confirmed, each with the metadata of its first send (its key, then the task ids
        # bound then: a resend from shutdown, where none is bound, still names the task) and its config name.
        self._parked: list[tuple[tuple[tuple[str, str], ...], cost_dto_pb2.CreateCostRequest, str]] = []
        self._init_channel(client_config)
        self.stub = self._get_or_create_stub(cost_service_pb2_grpc.CostServiceStub)

    async def flush(self) -> None:
        """Resend the parked costs while the run is live: once it ends, the backend refuses its task.

        Bounded by ``CLIENT_COST_FLUSH_TIMEOUT`` (10 s) so an unresponsive cost service cannot hold
        back the run's ``stream.end``; a cost still parked is tried once more at ``close``.
        """
        if not self._parked:
            return
        logger.debug(
            "Resending %d parked costs before the stream ends", len(self._parked), extra={"mission_id": self.mission_id}
        )
        try:
            await asyncio.wait_for(self._resend_parked(), timeout=get_client_settings().cost_flush_timeout)
        except TimeoutError:  # not the builtin before Python 3.11
            logger.warning(
                "Resend of the parked costs stopped after %g s: %d still parked, tried again at close",
                get_client_settings().cost_flush_timeout,
                len(self._parked),
                extra={"mission_id": self.mission_id},
            )

    async def close(self) -> None:
        """Resend the parked costs, log each one still unconfirmed with its request, release the channel ref.

        The resend has the budget of ``flush``: a hanging cost service cannot hold the task's cleanup. ``close``
        runs after ``stream.end``, once Horizon closed the run: a resend lands only while Horizon still holds the
        task's authentication in its cache (2 minutes); a refused one is logged as unbillable.
        """
        try:
            await asyncio.wait_for(self._resend_parked(), timeout=get_client_settings().cost_flush_timeout)
        except TimeoutError:
            pass  # what is still parked is logged below
        finally:
            for metadata, request, cost_config_name in self._parked:
                if self.outbox is not None and await self.outbox.keep(
                    "cost", metadata[0][1], self._outbox_entry(metadata, request, cost_config_name)
                ):
                    # The next start bills it only while its task is still live, else it is unbillable.
                    logger.warning(
                        "Cost %s x%s still unconfirmed at close: left in the outbox for the next server start, key %s",
                        request.name,
                        request.quantity,
                        metadata[0][1],
                        extra=self._log_ids(metadata, request),
                    )
                    continue
                logger.error(
                    "Cost %s x%s lost: still unconfirmed at close, key %s",
                    request.name,
                    request.quantity,
                    metadata[0][1],
                    extra=self._log_ids(metadata, request),
                )
            self._parked.clear()
            await self.close_channel()

    async def recover(self) -> None:
        """Resend the costs a stopped process left in the outbox, under their own keys and task ids.

        Only the costs of a task still live are recovered: Horizon's ``CreateCost`` authenticates the task, and
        refuses it (``UNAUTHENTICATED``) once its run is no longer ``streaming``, after a 2-minute cache. A process
        that crashed leaves its run ``streaming`` until Horizon fails it after 10 minutes without output, so a
        restart within that window bills its costs. A cost refused because its task ended is logged as unbillable
        and kept in the dead letters for manual billing. A cost still unconfirmed stays in the outbox for the next
        start. A cost the backend refuses otherwise, or an entry that cannot be read, moves to the dead letters.
        """
        if self.outbox is None:
            return
        for key, entry in (await self.outbox.entries("cost")).items():
            try:
                data = json.loads(entry)
                self._parked.append((
                    tuple((name, value) for name, value in data["metadata"]),
                    json_format.ParseDict(data["request"], cost_dto_pb2.CreateCostRequest()),
                    data["config"],
                ))
            except (ValueError, KeyError, TypeError, json_format.ParseError) as error:
                logger.error(
                    "Cost under key %s lost: its outbox entry (%d characters) cannot be read: %s",
                    key,
                    len(entry),
                    type(error).__name__,
                )
                DebugValue.tell_failure(error)
                await self.outbox.bury("cost", key, entry, f"unreadable entry: {error!r}")
        if not self._parked:
            return
        logger.debug("Resending %d costs a stopped process left in the outbox", len(self._parked))
        try:
            await self._resend_parked()
            if self._parked:
                logger.warning(
                    "%d costs of a stopped process still unconfirmed: kept in Redis for the next start",
                    len(self._parked),
                )
        finally:
            self._parked.clear()

    @staticmethod
    def _log_ids(
        metadata: tuple[tuple[str, str], ...], request: cost_dto_pb2.CreateCostRequest
    ) -> dict[str, str | None]:
        """Name the task that spent a cost, for the ``extra`` of its log lines.

        Args:
            metadata: The metadata of its first send.
            request: The cost.

        Returns:
            The mission, setup version and task ids; the task id is None when no task was bound.
        """
        return {
            "mission_id": request.mission_id,
            "setup_version_id": request.setup_version_id,
            "task_id": dict(metadata).get("x-task-id"),
        }

    @staticmethod
    def _outbox_entry(
        metadata: tuple[tuple[str, str], ...], request: cost_dto_pb2.CreateCostRequest, cost_config_name: str
    ) -> str:
        """Serialize a parked cost for the outbox: readable, for a reconciliation done by hand.

        Args:
            metadata: Its ``x-idempotency-key`` first, then the task ids of its first send.
            request: The cost.
            cost_config_name: The config the cost was priced with.

        Returns:
            The JSON entry.
        """
        return json.dumps({
            "metadata": metadata,
            "request": json_format.MessageToDict(request, preserving_proto_field_name=True),
            "config": cost_config_name,
        })

    async def set_limits(self, limits: list[QuantityLimit | AmountLimit]) -> None:
        """Set the limits ``check_limit`` reads for this session.

        Nothing in the SDK calls ``check_limit``: no admission refuses work past a limit. A module that wants a limit
        enforced calls it before spending.

        Args:
            limits: The limits, one per cost config name; ``add`` never drops a cost past one.
        """
        self._limits = {limit.name: limit for limit in limits}
        self._accumulated = {}

    async def check_limit(self, cost_config_name: str, quantity: float) -> bool:
        """Check if adding this cost would exceed any limits.

        Args:
            cost_config_name: Name of the cost config.
            quantity: Quantity to add.

        Returns:
            True if within limits, False if would exceed.
        """
        limit = self._limits.get(cost_config_name)
        if limit is None:
            return True

        cost_config = self.config.get(cost_config_name)
        if cost_config is None:
            return True

        if limit.limit_type == "quantity":
            current = self._accumulated.get(f"{cost_config_name}_quantity", 0)
            return current + quantity <= limit.max_value

        current = self._accumulated.get(f"{cost_config_name}_amount", 0)
        projected = cost_config.rate * quantity
        return current + projected <= limit.max_value

    async def add(
        self,
        name: str,
        cost_config_name: str,
        quantity: float,
    ) -> None:
        """Record one cost exactly once, or park it to resend under the same key.

        Steps: check the cost locally, mint one idempotency key for it, send that key on every
        attempt, check the answer is this cost. When no answer confirms it (outage, open circuit),
        the cost is parked instead of raised: it is resent under its key after the next confirmed
        cost and at ``close``, and one still unconfirmed at ``close`` is logged with its content.
        A cost that is not recorded is logged with its key here, then raised: the caller need not name it again.

        Args:
            name: The name of the cost
            cost_config_name: The name of the cost config
            quantity: The quantity of the cost

        Raises:
            CostServiceError: The config is unknown, or the backend refused the cost or answered another one.
            ServerError: The backend answered a final error status.
        """
        # One key per cost, never per attempt nor per content: two identical costs stay two costs.
        metadata = (("x-idempotency-key", uuid.uuid4().hex), *RequestContext.as_metadata())
        try:  # ruff: ignore[too-many-statements-in-try-clause]
            async with self.handle_grpc_errors("CreateCost", CostServiceError, subject=None):
                cost_config = self.config.get(cost_config_name)
                if cost_config is None:
                    msg = f"Cost config {cost_config_name} not found in the configuration."
                    raise CostServiceError(msg)  # ruff: ignore[raise-within-try]
                valid_data = CostData.model_validate({
                    "name": name,
                    "cost": cost_config.rate * quantity,
                    "unit": cost_config.unit,
                    "cost_type": CostType[cost_config.cost_type],
                    "mission_id": self.mission_id,
                    "rate": cost_config.rate,
                    "quantity": quantity,
                    "setup_version_id": self.setup_version_id,
                })
                request = cost_dto_pb2.CreateCostRequest(
                    mission_id=valid_data.mission_id,
                    setup_version_id=valid_data.setup_version_id,
                    name=valid_data.name,
                    cost=valid_data.cost,
                    quantity=valid_data.quantity,
                    rate=valid_data.rate,
                    unit=valid_data.unit,
                    type=valid_data.cost_type.name,
                )
                try:
                    await self._create(request, metadata, cost_config_name)
                except TransientServerError:
                    self._parked.append((metadata, request, cost_config_name))
                    if self.outbox is not None:
                        await self.outbox.keep(
                            "cost", metadata[0][1], self._outbox_entry(metadata, request, cost_config_name)
                        )
                    logger.warning(
                        "Cost %s x%s not confirmed by the cost service: parked to be resent, key %s (%d parked)",
                        name,
                        quantity,
                        metadata[0][1],
                        len(self._parked),
                        extra=self._log_ids(metadata, request),
                    )
                    return
        except (CostServiceError, ServerError) as error:
            # Not at the top: digitalkin.modules imports the services.
            from digitalkin.modules.tool_error import ToolError

            logger.error(
                "Cost %s x%s (config %s) not recorded, key %s",
                name,
                quantity,
                cost_config_name,
                metadata[0][1],
                exc_info=ToolError.redact_exception(error),
                extra={
                    "mission_id": self.mission_id,
                    "setup_version_id": self.setup_version_id,
                    "task_id": dict(metadata).get("x-task-id"),
                },
            )
            raise
        if self._parked:
            # The backend just confirmed a cost: resend what an outage parked.
            await self._resend_parked()

    async def _create(
        self,
        request: cost_dto_pb2.CreateCostRequest,
        metadata: tuple[tuple[str, str], ...],
        cost_config_name: str,
    ) -> None:
        """Send one CreateCost; count it against the limits once the answer is this cost.

        Args:
            request: The cost to record.
            metadata: Its ``x-idempotency-key`` first, the same on every attempt and every resend, then the
                task ids of its first send.
            cost_config_name: The config the cost was priced with.

        Raises:
            TransientServerError: No answer confirmed the cost: a resend must reuse ``metadata``.
            ServerError: The backend answered a final error status.
            CostServiceError: The backend refused the cost or answered another one.
        """
        response: cost_dto_pb2.CreateCostResponse = await self.exec_grpc_query("CreateCost", request, metadata=metadata)
        self.raise_on_error(response.result, CostServiceError)
        if not response.result.HasField("cost"):
            msg = f"CreateCost answered neither a cost nor an error for {request.name}"
            raise CostServiceError(msg)
        stored = response.result.cost
        # A replayed key answers the cost it first recorded. Only the fields the SDK sets are compared:
        # the backend rebuilds the mission id from its record id.
        if (stored.name, stored.quantity) != (request.name, request.quantity):
            msg = (
                f"CreateCost under key {metadata[0][1]} answered cost {stored.name!r} x{stored.quantity}, "
                f"not {request.name!r} x{request.quantity}"
            )
            raise CostServiceError(msg)
        logger.debug(
            "Cost %s x%s confirmed under key %s",
            request.name,
            request.quantity,
            metadata[0][1],
            extra=self._log_ids(metadata, request),
        )
        limit = self._limits.get(cost_config_name)
        within = (
            limit is not None and self._accumulated.get(f"{cost_config_name}_{limit.limit_type}", 0) <= limit.max_value
        )
        # Recorded usage counts against the limits check_limit reads.
        self._accumulated[f"{cost_config_name}_quantity"] = (
            self._accumulated.get(f"{cost_config_name}_quantity", 0) + request.quantity
        )
        self._accumulated[f"{cost_config_name}_amount"] = (
            self._accumulated.get(f"{cost_config_name}_amount", 0) + request.cost
        )
        if (
            limit is not None
            and within
            and (reached := self._accumulated[f"{cost_config_name}_{limit.limit_type}"]) > limit.max_value
        ):
            # A cost already spent is recorded whatever its limit: dropping it would under-bill. The SDK enforces
            # no limit: a module that wants one calls check_limit before spending. Told once, by the cost passing it.
            logger.warning(
                "Cost %s recorded past the %s limit of %s: %s > %s",
                request.name,
                limit.limit_type,
                cost_config_name,
                reached,
                limit.max_value,
                extra=self._log_ids(metadata, request),
            )

    async def _resend_parked(self) -> None:
        """Resend the parked costs under their own keys, oldest first, until one is still unconfirmed.

        A cost the backend refuses is dropped and logged with its key, name and quantity: a resend would be
        refused the same way.
        An ``UNAUTHENTICATED`` refusal means its task is no longer live (the run ended, or no task was bound): Horizon
        bills a cost only through a live task, so the cost is logged as unbillable, its reason saying so in the
        dead letters, for manual billing.
        """
        parked, self._parked = self._parked, []
        index = 0
        try:
            while index < len(parked):
                metadata, request, cost_config_name = parked[index]
                try:
                    await self._create(request, metadata, cost_config_name)
                except TransientServerError:
                    return
                except (ServerError, CostServiceError) as error:
                    cause = error.__cause__
                    reason = str(error)
                    if isinstance(cause, grpc.RpcError) and cause.code() == grpc.StatusCode.UNAUTHENTICATED:
                        reason = f"task not live, unbillable: {error}"
                        logger.error(
                            "Cost %s x%s unbillable: refused on resend, its task is no longer live, key %s",
                            request.name,
                            request.quantity,
                            metadata[0][1],
                            extra=self._log_ids(metadata, request),
                        )
                    else:
                        # Not at the top: digitalkin.modules imports the services.
                        from digitalkin.modules.tool_error import ToolError

                        logger.error(
                            "Cost %s x%s lost: refused on resend, key %s: %s",
                            request.name,
                            request.quantity,
                            metadata[0][1],
                            ToolError.redact_exception(error),
                            extra=self._log_ids(metadata, request),
                        )
                    if self.outbox is not None:
                        await self.outbox.bury(
                            "cost", metadata[0][1], self._outbox_entry(metadata, request, cost_config_name), reason
                        )
                else:
                    if self.outbox is not None:
                        await self.outbox.release("cost", metadata[0][1])
                index += 1
        finally:
            # Unsent costs go back ahead of any parked meanwhile, so the order stays oldest first.
            self._parked[:0] = parked[index:]

    async def _list_all(
        self,
        operation: str,
        request: cost_dto_pb2.ListCostsRequest | cost_dto_pb2.ListCostConfigsRequest,
    ) -> list[cost_messages_pb2.CostResult]:
        """Collect the successful results of every page of a listing RPC.

        ``PaginationRequest.limit`` is capped at 100, so pages of 100 are read until
        ``bulk.pagination.total_count`` items were seen, or — when the backend leaves the
        total at 0 — until a short page. A page whose first result equals the previous page's
        is a backend ignoring the offset and ends the listing. A result whose cost type is
        ``UNSPECIFIED`` or unknown to the SDK has no ``CostType`` and is dropped, logged by its rank in the
        listing and its type number: its identifier is the name of a cost.

        Args:
            operation: Listing RPC name.
            request: Listing request; its ``pagination`` is overwritten.

        Returns:
            The results of every page holding an item, in order.
        """
        kept: list[cost_messages_pb2.CostResult] = []
        offset = 0
        previous_first = None
        while True:
            request.pagination.CopyFrom(pagination_pb2.PaginationRequest(limit=100, offset=offset))
            response = await self.exec_grpc_query(operation, request)
            # The whole first result, not its identifier: costs sharing one name share it.
            if response.results and response.results[0] == previous_first:
                logger.warning(
                    "%s stopped after %d results: the cost service answers the same page again", operation, offset
                )
                return kept
            for rank, result in enumerate(response.results, offset + 1):
                if result.WhichOneof("outcome") == "error":
                    logger.warning("Result #%d of %s dropped: [%s]", rank, operation, result.error.code)
                    continue
                kind = (result.cost if result.HasField("cost") else result.config).type
                if kind == cost_enums_pb2.COST_TYPE_UNSPECIFIED or kind not in cost_enums_pb2.CostType.values():
                    logger.warning(
                        "Result #%d of %s dropped: its cost type %d is not one the SDK knows",
                        rank,
                        operation,
                        kind,
                    )
                    continue
                kept.append(result)
            offset += len(response.results)
            total = response.bulk.pagination.total_count
            if not response.results:
                return kept
            if total and offset >= total:
                return kept
            if not total and len(response.results) < request.pagination.limit:
                return kept
            previous_first = response.results[0]

    async def get(self, name: str) -> list[CostData]:
        """Get the costs of the mission carrying a name.

        Args:
            name: The name of the cost

        Returns:
            list[CostData]: The cost data
        """
        return await self.get_filtered(names=[name])

    async def get_filtered(
        self,
        names: list[str] | None = None,
        cost_types: list[Literal["TOKEN_INPUT", "TOKEN_OUTPUT", "API_CALL", "STORAGE", "TIME", "OTHER"]] | None = None,
    ) -> list[CostData]:
        """Get the costs of the mission matching every given filter, across all pages.

        Args:
            names: The names of the costs
            cost_types: The types of the costs

        Returns:
            list[CostData]: The cost data
        """
        async with self.handle_grpc_errors("ListCosts", CostServiceError):
            request = cost_dto_pb2.ListCostsRequest(
                mission_id=self.mission_id,
                filter=cost_messages_pb2.CostFilter(names=names, types=cost_types),
            )
            costs = [
                CostData(
                    cost=result.cost.cost,
                    mission_id=result.cost.mission_id,
                    name=result.cost.name,
                    cost_type=CostType[cost_enums_pb2.CostType.Name(result.cost.type)],
                    unit=result.cost.unit,
                    rate=result.cost.rate,
                    setup_version_id=result.cost.setup_version_id,
                    quantity=result.cost.quantity,
                )
                for result in await self._list_all("ListCosts", request)
            ]
            logger.debug("%d costs read", len(costs), extra={"mission_id": self.mission_id})
            return costs

    async def get_cost_config(self) -> list[CostConfig]:
        """Get the cost configuration of the setup version, across all pages.

        Horizon answers ``ListCostConfigs`` with ``UNIMPLEMENTED``: there the call raises ``ServerError``. Costs are
        priced from the configuration the module declares (``services_config_params``).

        Returns:
            List of CostConfig objects from the database.
        """
        async with self.handle_grpc_errors("ListCostConfigs", CostServiceError):
            request = cost_dto_pb2.ListCostConfigsRequest(setup_version_id=self.setup_version_id)
            configs = [
                CostConfig.model_validate({
                    "cost_name": result.config.name,
                    "cost_type": cost_enums_pb2.CostType.Name(result.config.type),
                    # No presence on the wire: an empty description is the absent one.
                    "description": result.config.description or None,
                    "unit": result.config.unit,
                    "rate": result.config.rate,
                })
                for result in await self._list_all("ListCostConfigs", request)
            ]
            logger.debug("%d cost configs read", len(configs), extra={"setup_version_id": self.setup_version_id})
            return configs

    async def set_cost_config(self, configs: list[CostConfig]) -> bool:
        """Replace the cost configuration of the setup version.

        Horizon answers ``SetCostConfig`` with ``UNIMPLEMENTED``: there the call raises ``ServerError`` and the
        configuration pricing ``add`` stays the one the module declares.

        Args:
            configs: List of CostConfig objects to store.

        Returns:
            True when no configuration failed to store; the stored configuration then prices later costs.
        """
        async with self.handle_grpc_errors("SetCostConfig", CostServiceError):
            request = cost_dto_pb2.SetCostConfigRequest(
                setup_version_id=self.setup_version_id,
                configs=[
                    cost_messages_pb2.CostConfig(
                        name=config.cost_name,
                        type=config.cost_type,
                        description=config.description,
                        unit=config.unit,
                        rate=config.rate,
                    )
                    for config in configs
                ],
            )
            response: cost_dto_pb2.SetCostConfigResponse = await self.exec_grpc_query("SetCostConfig", request)
            kept = self.successful_results("SetCostConfig", response.results)
            if len(kept) != len(response.results) or response.bulk.total_failed:
                logger.debug(
                    "Costs keep their previous prices: %d of %d cost configs not stored",
                    response.bulk.total_failed or len(response.results) - len(kept),
                    len(configs),
                    extra={"setup_version_id": self.setup_version_id},
                )
                return False
            # Later costs are priced by what was stored, as DefaultCost does.
            self.config = {config.cost_name: config for config in configs}
            logger.debug(
                "Costs now priced by the %d stored configs: %s",
                len(self.config),
                ", ".join(self.config),
                extra={"setup_version_id": self.setup_version_id},
            )
            return True
