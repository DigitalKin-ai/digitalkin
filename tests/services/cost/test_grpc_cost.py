"""GrpcCost against a CostService that speaks the published protocol over a real channel.

The backend (``cost_backend.CostBackend``) validates every request with its ``buf.validate`` rules
and stores protobuf messages; it shares no code with the SDK. Each test states what the protocol
or the strategy docstring promises, then feeds the input that tells a correct client from a
plausible wrong one: awkward doubles, pages holding dropped rows, a backend that leaves
``total_count`` empty, repeats a page or loses an answer.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import grpc
import pytest
from agentic_mesh_protocol.cost.v1 import cost_dto_pb2, cost_enums_pb2, cost_messages_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from tests.core.redis.redis_harness import RedisHarness
from tests.mixins.agui_harness import Contexts
from tests.services.cost.cost_backend import CostBackend

from digitalkin.core.task_manager.redis.redis_outbox import RedisOutbox
from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.mixins.cost_mixin import CostMixin
from digitalkin.models.services.cost import CostType, CostTypeEnum, QuantityLimit
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.cost.cost_strategy import CostConfig, CostData
from digitalkin.services.cost.exceptions import CostServiceError
from digitalkin.services.cost.grpc_cost import GrpcCost

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(30)]


class World:
    """Ids and configurations shared by the tests; every id satisfies the protocol's own rules."""

    MISSION = "missions:alpha"
    OTHER_MISSION = "missions:beta"
    SETUP = "setups:alpha"
    VERSION = "setup_versions:alpha-2"
    OLDER_VERSION = "setup_versions:alpha-1"

    @staticmethod
    def configs() -> dict[str, CostConfig]:
        """One configuration per cost type, with rates that do not multiply to round numbers."""
        return {
            "llm_in": CostConfig(cost_name="llm_in", cost_type="TOKEN_INPUT", unit="tokens", rate=0.000003),
            "llm_out": CostConfig(cost_name="llm_out", cost_type="TOKEN_OUTPUT", unit="tokens", rate=0.000015),
            "search": CostConfig(cost_name="search", cost_type="API_CALL", unit="calls", rate=0.005),
            "blob": CostConfig(cost_name="blob", cost_type="STORAGE", unit="GB", rate=0.023),
            "gpu": CostConfig(cost_name="gpu", cost_type="TIME", unit="hours", rate=1.75),
            "misc": CostConfig(cost_name="misc", cost_type="OTHER", unit="units", rate=0.1),
        }

    @staticmethod
    def seed_run(backend: CostBackend, mission_id: str, count: int, prefix: str = "c") -> list[str]:
        """Store ``count`` costs named ``<prefix>000…`` whose quantity is their rank.

        Returns:
            The names, in insertion order.
        """
        names = [f"{prefix}{rank:03d}" for rank in range(count)]
        for rank, name in enumerate(names):
            backend.seed(
                mission_id,
                setup_version_id=World.VERSION,
                name=name,
                cost=0.5 * rank,
                quantity=float(rank),
                rate=0.5,
                unit="calls",
                type=cost_enums_pb2.API_CALL,
            )
        return names

    @staticmethod
    def windows(backend: CostBackend, rpc: str) -> list[tuple[int, int]]:
        """``(limit, offset)`` of every listing request the backend received."""
        return [(request.pagination.limit, request.pagination.offset) for request in backend.named(rpc)]


@pytest.fixture(autouse=True)
async def _fast_retries(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """Keep the documented retry policy (2 retries) but wait 1 ms between attempts."""
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
    get_client_settings.cache_clear()
    yield
    await GrpcClientWrapper.close_all_cached_channels()


@pytest.fixture
async def backend() -> AsyncIterator[CostBackend]:
    async with CostBackend() as running:
        yield running


@pytest.fixture
async def cost(backend: CostBackend) -> AsyncIterator[GrpcCost]:
    client = GrpcCost(World.MISSION, World.SETUP, World.VERSION, World.configs(), backend.config())
    yield client
    await client.close()


@pytest.mark.contract
class TestWriteContract:
    """``add`` records ``rate * quantity`` under the ids of the strategy; ``set_cost_config`` replaces the config."""

    @pytest.mark.parametrize(
        ("name", "config_name", "quantity", "type_number"),
        [
            ("prompt", "llm_in", 1234.0, cost_enums_pb2.TOKEN_INPUT),
            ("answer", "llm_out", 0.5, cost_enums_pb2.TOKEN_OUTPUT),
            ("tâche/été ✓ #1", "search", 3.0, cost_enums_pb2.API_CALL),
            ("upload", "blob", 7.25, cost_enums_pb2.STORAGE),
            ("train", "gpu", 1 / 3, cost_enums_pb2.TIME),
            ("x" * 255, "misc", 0.3, cost_enums_pb2.OTHER),
        ],
    )
    async def test_the_request_is_the_cost_computed_from_the_named_config(
        self, cost: GrpcCost, backend: CostBackend, name: str, config_name: str, quantity: float, type_number: int
    ) -> None:
        config = World.configs()[config_name]

        assert await cost.add(name, config_name, quantity) is None

        assert backend.named("CreateCost") == [
            cost_dto_pb2.CreateCostRequest(
                mission_id=World.MISSION,
                setup_version_id=World.VERSION,
                name=name,
                cost=config.rate * quantity,
                quantity=quantity,
                rate=config.rate,
                unit=config.unit,
                type=type_number,
            )
        ]
        assert [(recorded.name, recorded.cost, recorded.type) for recorded in backend.costs(World.MISSION)] == [
            (name, config.rate * quantity, type_number)
        ]

    @pytest.mark.parametrize("config_name", ["llm", "LLM_IN", "llm_in ", "", "ghost"])
    async def test_a_config_name_that_is_not_an_exact_key_is_refused_before_any_rpc(
        self, cost: GrpcCost, backend: CostBackend, config_name: str
    ) -> None:
        with pytest.raises(CostServiceError) as refusal:
            await cost.add("prompt", config_name, 10.0)

        assert str(refusal.value) == (
            f"CostServiceError in CreateCost: Cost config {config_name} not found in the configuration."
        )
        assert backend.calls == []

    async def test_an_operation_error_outcome_raises_with_identifier_code_and_message(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        backend.answers["CreateCost"] = [
            cost_dto_pb2.CreateCostResponse(
                result=cost_messages_pb2.CostResult(
                    identifier="costs:17",
                    error=bulk_pb2.OperationError(code="ALREADY_EXISTS", message="cost already recorded"),
                )
            )
        ]

        with pytest.raises(CostServiceError) as refusal:
            await cost.add("prompt", "llm_in", 10.0)

        assert str(refusal.value) == "CostServiceError in CreateCost: costs:17: ALREADY_EXISTS cost already recorded"

    async def test_a_result_without_outcome_is_not_reported_as_recorded(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """The protocol requires ``has(result.cost) || has(result.error)``; nothing says the cost exists."""
        backend.answers["CreateCost"] = [cost_dto_pb2.CreateCostResponse()]

        with pytest.raises(CostServiceError):
            await cost.add("prompt", "llm_in", 10.0)

    async def test_the_configuration_is_sent_whole_and_read_back_as_models(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        configs = [
            CostConfig(cost_name="gpu", cost_type="TIME", description="GPU hours", unit="hours", rate=1.75),
            CostConfig(cost_name="llm_in", cost_type="TOKEN_INPUT", description="Prompt", unit="tokens", rate=3e-6),
            CostConfig(cost_name="misc", cost_type="OTHER", description="Anything else", unit="units", rate=0.1),
        ]
        backend.configs[World.OLDER_VERSION] = [
            cost_messages_pb2.CostResult(
                identifier="retired",
                config=cost_messages_pb2.CostConfig(name="retired", type=cost_enums_pb2.STORAGE, unit="GB", rate=9.0),
            )
        ]

        assert await cost.set_cost_config(configs) is True

        assert backend.named("SetCostConfig") == [
            cost_dto_pb2.SetCostConfigRequest(
                setup_version_id=World.VERSION,
                configs=[
                    cost_messages_pb2.CostConfig(
                        name="gpu", type=cost_enums_pb2.TIME, description="GPU hours", unit="hours", rate=1.75
                    ),
                    cost_messages_pb2.CostConfig(
                        name="llm_in", type=cost_enums_pb2.TOKEN_INPUT, description="Prompt", unit="tokens", rate=3e-6
                    ),
                    cost_messages_pb2.CostConfig(
                        name="misc", type=cost_enums_pb2.OTHER, description="Anything else", unit="units", rate=0.1
                    ),
                ],
            )
        ]
        assert await cost.get_cost_config() == configs
        assert [request.setup_version_id for request in backend.named("ListCostConfigs")] == [World.VERSION]

    async def test_a_second_call_replaces_the_first_configuration(self, cost: GrpcCost, backend: CostBackend) -> None:
        first = [CostConfig(cost_name="gpu", cost_type="TIME", description="GPU", unit="hours", rate=1.75)]
        second = [CostConfig(cost_name="blob", cost_type="STORAGE", description="Blob", unit="GB", rate=0.023)]

        await cost.set_cost_config(first)
        await cost.set_cost_config(second)

        assert await cost.get_cost_config() == second

    async def test_a_configuration_that_failed_to_store_makes_the_call_false(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        backend.answers["SetCostConfig"] = [
            cost_dto_pb2.SetCostConfigResponse(
                results=[
                    cost_messages_pb2.CostResult(
                        identifier="gpu",
                        config=cost_messages_pb2.CostConfig(name="gpu", type=cost_enums_pb2.TIME, unit="h", rate=1.75),
                    ),
                    cost_messages_pb2.CostResult(
                        identifier="blob", error=bulk_pb2.OperationError(code="FAILED_PRECONDITION", message="locked")
                    ),
                ],
                bulk=bulk_pb2.BulkResponse(total_processed=2, total_failed=1),
            )
        ]

        with patch("digitalkin.grpc_servers.utils.grpc_error_handler.logger") as log:
            stored = await cost.set_cost_config(list(World.configs().values())[:2])

        assert stored is False
        assert [call.args for call in log.warning.call_args_list] == [
            ("Result %s of %s dropped: [%s]", "#2", "SetCostConfig", "FAILED_PRECONDITION")
        ]

    async def test_an_error_result_makes_the_call_false_even_when_the_bulk_summary_counts_none(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """Contract: "True when no configuration failed to store".

        The backend reports the failure in ``results`` (the SDK logs it as dropped) while its summary says 0 failed.
        """
        backend.answers["SetCostConfig"] = [
            cost_dto_pb2.SetCostConfigResponse(
                results=[
                    cost_messages_pb2.CostResult(
                        identifier="gpu", error=bulk_pb2.OperationError(code="FAILED_PRECONDITION", message="locked")
                    )
                ],
                bulk=bulk_pb2.BulkResponse(total_processed=1, total_failed=0),
            )
        ]

        assert await cost.set_cost_config([World.configs()["gpu"]]) is False


@pytest.mark.contract
class TestHorizonCostConfig:
    """Horizon answers ``ListCostConfigs`` and ``SetCostConfig`` with UNIMPLEMENTED (``cost/index.ts:128-142``)."""

    async def test_reading_or_storing_a_configuration_raises_and_add_keeps_the_declared_prices(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        backend.faults["ListCostConfigs"] = [(grpc.StatusCode.UNIMPLEMENTED, "ListCostConfigs not implemented", False)]
        backend.faults["SetCostConfig"] = [(grpc.StatusCode.UNIMPLEMENTED, "SetCostConfig not implemented", False)]
        repriced = CostConfig(cost_name="llm_in", cost_type="TOKEN_INPUT", unit="tokens", rate=1.0)

        with pytest.raises(ServerError, match=r"\[UNIMPLEMENTED\] ListCostConfigs not implemented"):
            await cost.get_cost_config()
        with pytest.raises(ServerError, match=r"\[UNIMPLEMENTED\] SetCostConfig not implemented"):
            await cost.set_cost_config([repriced])
        await cost.add("prompt", "llm_in", 10.0)

        assert [recorded.rate for recorded in backend.costs(World.MISSION)] == [World.configs()["llm_in"].rate]


@pytest.mark.validation
class TestRefusals:
    """What the CostService rules refuse surfaces as an error, once, and changes nothing."""

    @pytest.mark.parametrize(
        ("name", "quantity", "violations"),
        [
            ("refund", -0.5, {"cost:double.gte", "quantity:double.gte"}),
            ("not-a-number", math.nan, {"cost:double.finite", "quantity:double.finite"}),
            ("unbounded", math.inf, {"cost:double.finite", "quantity:double.finite"}),
            ("", 1.0, {"name:required"}),
            ("x" * 256, 1.0, {"name:string.max_len"}),
        ],
    )
    async def test_an_invalid_cost_is_refused_once_and_nothing_is_recorded(
        self, cost: GrpcCost, backend: CostBackend, name: str, quantity: float, violations: set[str]
    ) -> None:
        with pytest.raises(ServerError) as refusal:
            await cost.add(name, "search", quantity)

        assert type(refusal.value) is ServerError
        prefix = "gRPC CreateCost failed: [gRPC-client:CostService.CreateCost] [INVALID_ARGUMENT] "
        assert str(refusal.value).startswith(prefix)
        assert violations <= set(str(refusal.value).removeprefix(prefix).split("; "))
        assert len(backend.named("CreateCost")) == 1
        assert backend.costs(World.MISSION) == []

    @pytest.mark.parametrize("through_the_mixin", [False, True], ids=["strategy", "mixin"])
    @pytest.mark.parametrize("case", ["status", "in-band", "unknown-config"])
    async def test_a_cost_refused_on_its_first_send_is_named_once(
        self,
        cost: GrpcCost,
        backend: CostBackend,
        caplog: pytest.LogCaptureFixture,
        case: str,
        through_the_mixin: bool,
    ) -> None:
        config = "gone" if case == "unknown-config" else "search"
        if case == "status":
            backend.faults["CreateCost"] = [(grpc.StatusCode.INVALID_ARGUMENT, "bad cost", False)]
        elif case == "in-band":
            refusal = cost_messages_pb2.CostResult(
                identifier="lookup", error=bulk_pb2.OperationError(code="INTERNAL", message="pr1vate")
            )
            backend.answers["CreateCost"] = [cost_dto_pb2.CreateCostResponse(result=refusal)]
        token = RequestContext.bind(task_id="tasks:t-1", setup_id=World.SETUP, mission_id=World.MISSION)
        try:
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                if through_the_mixin:
                    context = Contexts.build()
                    context.cost = cost
                    await CostMixin.add_cost(context, "lookup", config, 3.0)
                else:
                    with pytest.raises((CostServiceError, ServerError)):
                        await cost.add("lookup", config, 3.0)
        finally:
            RequestContext.reset(token)

        (told,) = [r for r in caplog.records if r.levelno >= logging.WARNING and "gRPC call" not in r.getMessage()]
        assert told.levelno == logging.ERROR
        assert told.getMessage().startswith(f"Cost lookup x3.0 (config {config}) not recorded, key ")
        if case != "unknown-config":
            assert told.getMessage().endswith(backend.headers[0]["x-idempotency-key"])
        assert (told.task_id, told.mission_id, told.setup_version_id) == (  # type: ignore[attr-defined]
            "tasks:t-1",
            World.MISSION,
            World.VERSION,
        )
        assert "pr1vate" not in caplog.text

    async def test_a_zero_quantity_is_a_valid_free_usage(self, cost: GrpcCost, backend: CostBackend) -> None:
        await cost.add("warmup", "gpu", 0.0)

        assert [(recorded.name, recorded.quantity, recorded.cost) for recorded in backend.costs(World.MISSION)] == [
            ("warmup", 0.0, 0.0)
        ]

    async def test_ids_outside_the_protocol_namespaces_are_refused(self, backend: CostBackend) -> None:
        """A mission id without the ``missions:`` prefix works on ``DefaultCost`` and is refused here."""
        client = GrpcCost("m1", World.SETUP, "v1", World.configs(), backend.config())

        with pytest.raises(ServerError) as refusal:
            await client.add("prompt", "llm_in", 1.0)

        details = str(refusal.value).split("[INVALID_ARGUMENT] ")[1].split("; ")
        assert {"mission_id:string.prefix", "setup_version_id:string.prefix"} <= set(details)
        assert backend.rows == {}
        await client.close()

    @pytest.mark.parametrize(
        ("configs", "violation"),
        [
            ([CostConfig(cost_name="free", cost_type="OTHER", unit="u", rate=0.0)], "configs.rate:double.gt"),
            ([CostConfig(cost_name="a", cost_type="TIME", unit="", rate=1.0)], "configs.unit:required"),
            (
                [
                    CostConfig(cost_name="twin", cost_type="TIME", unit="h", rate=1.0),
                    CostConfig(cost_name="twin", cost_type="OTHER", unit="u", rate=2.0),
                ],
                ":set_cost_config_request.unique_names",
            ),
            (
                [CostConfig(cost_name=f"c{rank}", cost_type="TIME", unit="h", rate=1.0) for rank in range(101)],
                "configs:repeated.max_items",
            ),
        ],
    )
    async def test_a_refused_configuration_leaves_the_stored_one_untouched(
        self, cost: GrpcCost, backend: CostBackend, configs: list[CostConfig], violation: str
    ) -> None:
        kept = [CostConfig(cost_name="gpu", cost_type="TIME", description="GPU", unit="hours", rate=1.75)]
        await cost.set_cost_config(kept)

        with pytest.raises(ServerError) as refusal:
            await cost.set_cost_config(configs)

        assert "[INVALID_ARGUMENT]" in str(refusal.value)
        assert violation in str(refusal.value).split("[INVALID_ARGUMENT] ")[1].split("; ")
        assert len(backend.named("SetCostConfig")) == 2
        assert await cost.get_cost_config() == kept

    @pytest.mark.parametrize(
        ("names", "cost_types", "violation"),
        [
            ([""], None, "filter.names:string.min_len"),
            (["lookup", ""], None, "filter.names:string.min_len"),
            ([f"n{rank}" for rank in range(101)], None, "filter.names:repeated.max_items"),
            (None, ["TIME"] * 17, "filter.types:repeated.max_items"),
            (None, ["COST_TYPE_UNSPECIFIED"], "filter.types:enum.not_in"),
        ],
        ids=["empty-name", "one-empty-name", "101-names", "17-types", "unspecified-type"],
    )
    async def test_a_listing_filter_outside_the_protocol_bounds_raises_instead_of_reading_empty(
        self,
        cost: GrpcCost,
        backend: CostBackend,
        names: list[str] | None,
        cost_types: list[Any] | None,
        violation: str,
    ) -> None:
        """An empty list would tell the caller the mission spent nothing."""
        World.seed_run(backend, World.MISSION, 2)

        with pytest.raises(ServerError) as refusal:
            await cost.get_filtered(names=names, cost_types=cost_types)

        assert str(refusal.value) == (
            f"gRPC ListCosts failed: [gRPC-client:CostService.ListCosts] [INVALID_ARGUMENT] {violation}"
        )
        assert len(backend.named("ListCosts")) == 1

    async def test_get_with_an_empty_name_is_refused_like_any_empty_name_filter(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        World.seed_run(backend, World.MISSION, 2)

        with pytest.raises(ServerError, match=r"\[INVALID_ARGUMENT\] filter\.names:string\.min_len$"):
            await cost.get("")

    async def test_filters_at_the_protocol_bounds_are_accepted(self, cost: GrpcCost, backend: CostBackend) -> None:
        """100 names and 16 types are the largest filters ``CostFilter`` takes."""
        names = World.seed_run(backend, World.MISSION, 120)

        costs = await cost.get_filtered(names=names[10:110], cost_types=["API_CALL", "TIME"] * 8)

        assert [found.name for found in costs] == names[10:110]
        (request,) = backend.named("ListCosts")
        assert (len(request.filter.names), len(request.filter.types)) == (100, 16)

    @pytest.mark.parametrize("label", ["GPU_SECONDS", "time", "Time", ""])
    async def test_a_cost_type_label_the_protocol_does_not_define_is_refused_before_any_rpc(
        self, cost: GrpcCost, backend: CostBackend, label: str
    ) -> None:
        with pytest.raises(CostServiceError) as refusal:
            await cost.get_filtered(cost_types=[label])  # type: ignore[list-item]

        assert str(refusal.value) == f'Unexpected error in ListCosts: unknown enum label "{label}"'
        assert backend.calls == []


@pytest.mark.idempotency
class TestCreateCostIdempotency:
    """One ``add`` is one cost: one ``x-idempotency-key`` per cost, on every attempt and every resend.

    ``exec_grpc_query`` sends a CreateCost up to 3 times on UNAVAILABLE, INTERNAL and DEADLINE_EXCEEDED.
    ``CostBackend`` answers a replayed key with the cost it first recorded, scoped to the mission, as the
    backend does since horizon-back #463. A cost no answer confirms is parked, not raised, and resent under
    its key after the next confirmed cost and at ``close``.
    """

    @staticmethod
    def keys(backend: CostBackend) -> list[str]:
        """``x-idempotency-key`` of every CreateCost, in arrival order."""
        return [
            headers.get("x-idempotency-key", "")
            for (rpc, _), headers in zip(backend.calls, backend.headers, strict=True)
            if rpc == "CreateCost"
        ]

    async def test_an_outage_before_the_write_is_retried_into_exactly_one_cost_under_one_key(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 2

        await cost.add("prompt", "llm_in", 10.0)

        keys = self.keys(backend)
        assert len(keys) == 3
        assert len(set(keys)) == 1
        assert re.fullmatch(r"[0-9a-f]{32}", keys[0])
        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt"]

    async def test_an_answer_lost_after_the_write_does_not_record_the_cost_twice(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """The backend stores the cost, then the answer is lost: the retry carries the key and is answered the cost."""
        backend.faults["CreateCost"] = [(grpc.StatusCode.INTERNAL, "answer lost", True)]

        await cost.add("prompt", "llm_in", 10.0)

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt"]
        keys = self.keys(backend)
        assert len(keys) == 2
        assert keys[0] == keys[1]

    async def test_two_identical_costs_are_two_costs_under_two_keys(self, cost: GrpcCost, backend: CostBackend) -> None:
        """The key is minted per cost, not derived from its content: two equal LLM calls are billed twice."""
        await cost.add("prompt", "llm_in", 10.0)
        await cost.add("prompt", "llm_in", 10.0)

        assert [(recorded.name, recorded.quantity) for recorded in backend.costs(World.MISSION)] == [
            ("prompt", 10.0),
            ("prompt", 10.0),
        ]
        keys = self.keys(backend)
        assert len(keys) == 2
        assert keys[0] != keys[1]

    async def test_an_outage_outlasting_the_retries_parks_the_cost_and_the_next_confirmed_cost_resends_it(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3

        await cost.add("prompt", "llm_in", 10.0)

        assert backend.costs(World.MISSION) == []

        await cost.add("answer", "llm_out", 4.0)

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["answer", "prompt"]
        names = [request.name for request in backend.named("CreateCost")]
        keys = self.keys(backend)
        prompt_keys = {key for name, key in zip(names, keys, strict=True) if name == "prompt"}
        assert names == ["prompt"] * 3 + ["answer", "prompt"]
        assert len(prompt_keys) == 1

    async def test_a_resend_whose_answer_is_lost_still_records_the_cost_once(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        backend.faults["CreateCost"] = [
            *[(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3,
            None,
            (grpc.StatusCode.INTERNAL, "answer lost", True),
        ]

        await cost.add("prompt", "llm_in", 10.0)
        await cost.add("answer", "llm_out", 4.0)

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["answer", "prompt"]
        assert [request.name for request in backend.named("CreateCost")] == ["prompt"] * 3 + ["answer"] + ["prompt"] * 2

    async def test_parked_costs_are_resent_in_order_at_close(self, cost: GrpcCost, backend: CostBackend) -> None:
        backend.faults["CreateCost"] = [(grpc.StatusCode.DEADLINE_EXCEEDED, "slow", False)] * 6

        await cost.add("prompt", "llm_in", 10.0)
        await cost.add("answer", "llm_out", 4.0)
        await cost.close()

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt", "answer"]

    async def test_a_cost_still_unconfirmed_at_close_is_logged_with_its_key_name_and_quantity(
        self, cost: GrpcCost, backend: CostBackend, caplog: pytest.LogCaptureFixture
    ) -> None:
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 6

        await cost.add("prompt", "llm_in", 10.0)
        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            await cost.close()

        (lost,) = [record for record in caplog.records if record.getMessage().startswith("Cost ")]
        assert lost.levelno == logging.ERROR
        assert lost.getMessage() == (
            f"Cost prompt x10.0 lost: still unconfirmed at close, key {self.keys(backend)[0]}"
        )
        assert (lost.mission_id, lost.setup_version_id) == (World.MISSION, World.VERSION)  # type: ignore[attr-defined]
        assert backend.costs(World.MISSION) == []

    async def test_flush_resends_the_parked_costs_while_the_run_is_live(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """``BaseModule.stop`` flushes before ``stream.end``: after it the backend refuses the task's costs."""
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        await cost.add("prompt", "llm_in", 10.0)

        await cost.flush()

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt"]
        keys = self.keys(backend)
        assert len(set(keys)) == 1

    async def test_a_flush_without_parked_costs_sends_nothing(self, cost: GrpcCost, backend: CostBackend) -> None:
        await cost.flush()

        assert backend.calls == []

    async def test_a_flush_stops_at_its_budget_and_close_resends_under_the_same_key(
        self,
        monkeypatch: pytest.MonkeyPatch,
        cost: GrpcCost,
        backend: CostBackend,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A hanging cost service holds ``stream.end`` back by the budget at most; the cost stays parked."""
        monkeypatch.setenv("CLIENT_COST_FLUSH_TIMEOUT", "0.2")
        get_client_settings.cache_clear()
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        await cost.add("prompt", "llm_in", 10.0)
        backend.gate = asyncio.Event()
        loop = asyncio.get_running_loop()

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            started = loop.time()
            await cost.flush()
            elapsed = loop.time() - started

        assert elapsed < 1.0
        assert [message for message in caplog.messages if not message.startswith("gRPC call ")] == [
            "Resend of the parked costs stopped after 0.2 s: 1 still parked, tried again at close"
        ]
        backend.gate.set()
        await cost.close()

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt"]
        assert len(set(self.keys(backend))) == 1

    async def test_close_stops_at_the_budget_and_logs_what_is_still_parked(
        self,
        monkeypatch: pytest.MonkeyPatch,
        cost: GrpcCost,
        backend: CostBackend,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A hanging cost service cannot hold the task's cleanup: the cost is logged as lost instead."""
        monkeypatch.setenv("CLIENT_COST_FLUSH_TIMEOUT", "0.2")
        get_client_settings.cache_clear()
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        await cost.add("prompt", "llm_in", 10.0)
        backend.gate = asyncio.Event()
        loop = asyncio.get_running_loop()

        with caplog.at_level(logging.ERROR, logger="digitalkin"):
            started = loop.time()
            await cost.close()
            elapsed = loop.time() - started
        backend.gate.set()

        assert elapsed < 1.0
        assert [message for message in caplog.messages if not message.startswith("gRPC call ")] == [
            f"Cost prompt x10.0 lost: still unconfirmed at close, key {self.keys(backend)[0]}"
        ]

    async def test_a_resend_where_no_task_is_bound_names_the_task_of_the_first_send(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """A shutdown cleans sessions up outside their task: without its ids the backend refuses the cost."""
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        token = RequestContext.bind(task_id="tasks:t-1", setup_id="setups:s-1", mission_id=World.MISSION)
        try:
            await cost.add("prompt", "llm_in", 10.0)
        finally:
            RequestContext.reset(token)

        await cost.close()

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt"]
        sent = [
            (headers.get("x-idempotency-key"), headers.get("x-task-id"), headers.get("x-setup-id"))
            for (rpc, _), headers in zip(backend.calls, backend.headers, strict=True)
            if rpc == "CreateCost"
        ]
        assert len(sent) == 4
        assert len(set(sent)) == 1
        assert sent[0][1:] == ("tasks:t-1", "setups:s-1")

    async def test_a_final_refusal_raises_and_is_never_resent(self, cost: GrpcCost, backend: CostBackend) -> None:
        backend.faults["CreateCost"] = [(grpc.StatusCode.FAILED_PRECONDITION, "mission closed", False)]

        with pytest.raises(ServerError, match=r"\[FAILED_PRECONDITION\] mission closed"):
            await cost.add("prompt", "llm_in", 10.0)
        await cost.add("answer", "llm_out", 4.0)
        await cost.close()

        assert [request.name for request in backend.named("CreateCost")] == ["prompt", "answer"]
        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["answer"]

    async def test_an_answer_for_another_cost_is_refused_and_not_counted(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        backend.answers["CreateCost"] = [
            cost_dto_pb2.CreateCostResponse(
                result=cost_messages_pb2.CostResult(
                    identifier="other",
                    cost=cost_messages_pb2.Cost(
                        mission_id=World.MISSION,
                        setup_version_id=World.VERSION,
                        name="other",
                        quantity=10.0,
                        unit="tokens",
                        type=cost_enums_pb2.TOKEN_INPUT,
                    ),
                )
            )
        ]
        await cost.set_limits([QuantityLimit(name="llm_in", type=CostTypeEnum.TOKEN_INPUT, max_value=10.0)])

        with pytest.raises(CostServiceError, match=r"answered cost 'other' x10\.0, not 'prompt' x10\.0"):
            await cost.add("prompt", "llm_in", 10.0)

        assert await cost.check_limit("llm_in", 10.0)

    async def test_an_open_circuit_parks_the_cost_without_reaching_the_backend(
        self, monkeypatch: pytest.MonkeyPatch, backend: CostBackend
    ) -> None:
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "1")
        get_client_settings.cache_clear()
        CircuitBreaker.clear_all()
        client = GrpcCost(World.MISSION, World.SETUP, World.VERSION, World.configs(), backend.config())
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        try:
            await client.add("prompt", "llm_in", 10.0)
            await client.add("answer", "llm_out", 4.0)

            assert len(backend.named("CreateCost")) == 3
            assert backend.costs(World.MISSION) == []
        finally:
            await client.close()


@pytest.mark.wire
class TestListings:
    """What a backend answers to ``ListCosts`` and ``ListCostConfigs``, and how it reaches the caller."""

    async def test_every_field_of_a_backend_cost_reaches_cost_data_exactly(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        rows = [
            (World.VERSION, "prompt", 0.1 + 0.2, 1e-9, 3e8, "tokens", "TOKEN_INPUT"),
            (World.OLDER_VERSION, "answer", 123456789.12345679, 2.0**53, 1.37174211e-8, "tokens", "TOKEN_OUTPUT"),
            (World.VERSION, "lookup", 0.0, 0.0, 0.005, "calls", "API_CALL"),
            (World.VERSION, "upload", 5e-324, 1.7976931348623157e308, 0.0, "GB", "STORAGE"),
            (World.OLDER_VERSION, "train", 2.25, 1 / 3, 6.75, "hours", "TIME"),
            (World.VERSION, "misc item #7", 1.0, 1.0, 1.0, "units", "OTHER"),
        ]
        for version, name, amount, quantity, rate, unit, type_name in rows:
            backend.seed(
                World.MISSION,
                setup_version_id=version,
                name=name,
                cost=amount,
                quantity=quantity,
                rate=rate,
                unit=unit,
                type=type_name,
            )

        assert await cost.get_filtered() == [
            CostData(
                cost=amount,
                mission_id=World.MISSION,
                name=name,
                cost_type=CostType[type_name],
                unit=unit,
                rate=rate,
                setup_version_id=version,
                quantity=quantity,
            )
            for version, name, amount, quantity, rate, unit, type_name in rows
        ]

    @pytest.mark.parametrize(
        ("names", "cost_types", "sent_names", "sent_types", "returned"),
        [
            (None, None, [], [], ["a", "b", "c", "b", "d"]),
            ([], [], [], [], ["a", "b", "c", "b", "d"]),
            (["b", "zz"], None, ["b", "zz"], [], ["b", "b"]),
            (None, ["TIME", "API_CALL"], [], [cost_enums_pb2.TIME, cost_enums_pb2.API_CALL], ["b", "c", "b"]),
            (["d", "b", "a"], ["API_CALL", "OTHER"], ["d", "b", "a"], [3, 6], ["b", "d"]),
            (["a"], ["TOKEN_OUTPUT"], ["a"], [cost_enums_pb2.TOKEN_OUTPUT], []),
        ],
    )
    async def test_filters_travel_as_names_and_enum_numbers_and_combine_with_and(
        self,
        cost: GrpcCost,
        backend: CostBackend,
        names: list[str] | None,
        cost_types: list[Any] | None,
        sent_names: list[str],
        sent_types: list[int],
        returned: list[str],
    ) -> None:
        for name, type_name in [("a", "TOKEN_INPUT"), ("b", "API_CALL"), ("c", "TIME"), ("b", "TIME"), ("d", "OTHER")]:
            backend.seed(
                World.MISSION,
                setup_version_id=World.VERSION,
                name=name,
                cost=1.0,
                quantity=1.0,
                rate=1.0,
                unit="u",
                type=type_name,
            )

        costs = await cost.get_filtered(names=names, cost_types=cost_types)

        (request,) = backend.named("ListCosts")
        assert request.mission_id == World.MISSION
        assert (list(request.filter.names), list(request.filter.types)) == (sent_names, sent_types)
        assert list(request.filter.setup_version_ids) == []
        assert [found.name for found in costs] == returned

    async def test_get_returns_every_cost_carrying_the_name_in_backend_order(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        for name, quantity in [("other", 1.0), ("call", 7.0), ("other", 2.0), ("call", 3.0), ("caller", 9.0)]:
            backend.seed(
                World.MISSION,
                setup_version_id=World.VERSION,
                name=name,
                cost=quantity,
                quantity=quantity,
                rate=1.0,
                unit="u",
                type="API_CALL",
            )

        costs = await cost.get("call")

        assert [list(request.filter.names) for request in backend.named("ListCosts")] == [["call"]]
        assert [(found.name, found.quantity) for found in costs] == [("call", 7.0), ("call", 3.0)]

    async def test_only_the_mission_of_the_strategy_is_listed(self, cost: GrpcCost, backend: CostBackend) -> None:
        """Another mission holds costs of the same names: none of them is read."""
        for mission_id, quantity in [(World.OTHER_MISSION, 5.0), (World.MISSION, 1.0), (World.OTHER_MISSION, 6.0)]:
            backend.seed(
                mission_id,
                setup_version_id=World.VERSION,
                name="prompt",
                cost=quantity,
                quantity=quantity,
                rate=1.0,
                unit="u",
                type="TOKEN_INPUT",
            )

        costs = await cost.get("prompt")

        assert [(found.mission_id, found.quantity) for found in costs] == [(World.MISSION, 1.0)]
        assert [request.mission_id for request in backend.named("ListCosts")] == [World.MISSION]

    async def test_error_rows_are_dropped_with_their_content_logged_and_the_others_kept_in_order(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        World.seed_run(backend, World.MISSION, 3)
        backend.rows[World.MISSION].insert(
            1,
            cost_messages_pb2.CostResult(
                identifier="costs:broken", error=bulk_pb2.OperationError(code="DATA_LOSS", message="corrupted row")
            ),
        )

        with patch("digitalkin.services.cost.grpc_cost.logger") as log:
            costs = await cost.get_filtered()

        assert [found.name for found in costs] == ["c000", "c001", "c002"]
        assert [call.args for call in log.warning.call_args_list] == [
            ("Result #%d of %s dropped: [%s]", 2, "ListCosts", "DATA_LOSS")
        ]

    async def test_rows_without_a_cost_type_are_dropped_with_their_rank_logged(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """``COST_TYPE_UNSPECIFIED`` and a result with no outcome at all have no SDK ``CostType``."""
        World.seed_run(backend, World.MISSION, 2)
        untyped = cost_messages_pb2.CostResult(
            identifier="costs:untyped",
            cost=cost_messages_pb2.Cost(mission_id=World.MISSION, name="legacy", cost=4.0, quantity=4.0),
        )
        empty = cost_messages_pb2.CostResult(identifier="costs:empty")
        backend.rows[World.MISSION][1:1] = [untyped, empty]

        with patch("digitalkin.services.cost.grpc_cost.logger") as log:
            costs = await cost.get_filtered()

        assert [found.name for found in costs] == ["c000", "c001"]
        assert [call.args for call in log.warning.call_args_list] == [
            ("Result #%d of %s dropped: its cost type %d is not one the SDK knows", 2, "ListCosts", 0),
            ("Result #%d of %s dropped: its cost type %d is not one the SDK knows", 3, "ListCosts", 0),
        ]

    async def test_a_cost_type_added_by_a_newer_backend_does_not_fail_the_listing(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """Proto3 enums are open: number 7 arrives intact. Like UNSPECIFIED it has no SDK ``CostType``."""
        World.seed_run(backend, World.MISSION, 2)
        backend.seed(
            World.MISSION,
            setup_version_id=World.VERSION,
            name="carbon",
            cost=1.0,
            quantity=1.0,
            rate=1.0,
            unit="g",
            type=7,
        )

        costs = await cost.get_filtered()

        assert [found.name for found in costs] == ["c000", "c001"]

    async def test_unreadable_and_untyped_configurations_are_dropped_from_the_listing(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        untyped = cost_messages_pb2.CostResult(
            identifier="untyped", config=cost_messages_pb2.CostConfig(name="untyped", unit="u", rate=1.0)
        )
        backend.configs[World.VERSION] = [
            untyped,
            cost_messages_pb2.CostResult(
                identifier="legacy", error=bulk_pb2.OperationError(code="DATA_LOSS", message="unreadable config")
            ),
            cost_messages_pb2.CostResult(
                identifier="search",
                config=cost_messages_pb2.CostConfig(
                    name="search", type=cost_enums_pb2.API_CALL, unit="calls", rate=5e-3
                ),
            ),
        ]

        with patch("digitalkin.services.cost.grpc_cost.logger") as log:
            configs = await cost.get_cost_config()

        # No description on the wire reads as None, as DefaultCost gives it back (the field has no presence).
        assert configs == [
            CostConfig(cost_name="search", cost_type="API_CALL", description=None, unit="calls", rate=5e-3)
        ]
        assert [call.args for call in log.warning.call_args_list] == [
            ("Result #%d of %s dropped: its cost type %d is not one the SDK knows", 1, "ListCostConfigs", 0),
            ("Result #%d of %s dropped: [%s]", 2, "ListCostConfigs", "DATA_LOSS"),
        ]


@pytest.mark.edge_case
class TestPagination:
    """Pages of 100 until ``total_count`` items were seen, or until a short page when the total is 0."""

    @pytest.mark.parametrize(
        ("stored", "report_total", "offsets"),
        [
            (0, True, [0]),
            (0, False, [0]),
            (99, True, [0]),
            (99, False, [0]),
            (100, True, [0]),
            (100, False, [0, 100]),
            (101, True, [0, 100]),
            (101, False, [0, 100]),
            (200, True, [0, 100]),
            (200, False, [0, 100, 200]),
            (250, True, [0, 100, 200]),
            (250, False, [0, 100, 200]),
        ],
    )
    async def test_the_listing_is_complete_and_asks_for_no_page_it_does_not_need(
        self, cost: GrpcCost, backend: CostBackend, stored: int, report_total: bool, offsets: list[int]
    ) -> None:
        names = World.seed_run(backend, World.MISSION, stored)
        backend.report_total = report_total

        costs = await cost.get_filtered()

        assert [found.name for found in costs] == names
        assert World.windows(backend, "ListCosts") == [(100, offset) for offset in offsets]

    @pytest.mark.parametrize("report_total", [True, False])
    async def test_a_full_page_holding_dropped_rows_is_not_the_last_one(
        self, cost: GrpcCost, backend: CostBackend, report_total: bool
    ) -> None:
        """The offset advances by the rows the backend sent, not by the rows the client kept."""
        names = World.seed_run(backend, World.MISSION, 150)
        rows = backend.rows[World.MISSION]
        for rank in (10, 55):
            rows[rank] = cost_messages_pb2.CostResult(
                identifier=f"costs:{rank}", error=bulk_pb2.OperationError(code="DATA_LOSS", message="corrupted row")
            )
        rows[99].cost.type = cost_enums_pb2.COST_TYPE_UNSPECIFIED
        backend.report_total = report_total

        costs = await cost.get_filtered()

        assert [found.name for found in costs] == [name for rank, name in enumerate(names) if rank not in {10, 55, 99}]
        assert World.windows(backend, "ListCosts") == [(100, 0), (100, 100)]

    async def test_a_page_shorter_than_asked_is_not_the_last_while_the_total_says_more(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """A backend serving at most 60 rows a page: with a total, the total says where the listing ends."""
        names = World.seed_run(backend, World.MISSION, 150)
        backend.page_cap = 60

        costs = await cost.get_filtered()

        assert [found.name for found in costs] == names
        assert World.windows(backend, "ListCosts") == [(100, 0), (100, 60), (100, 120)]

    async def test_a_total_counting_rows_deleted_since_ends_on_the_first_empty_page(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        """The total counted 120 rows, 20 were deleted before the second page: the 100 left are the answer."""
        names = World.seed_run(backend, World.MISSION, 100)
        backend.phantom_rows = 20

        costs = await cost.get_filtered()

        assert [found.name for found in costs] == names
        assert World.windows(backend, "ListCosts") == [(100, 0), (100, 100)]

    @pytest.mark.parametrize(("stored", "report_total"), [(100, False), (250, True), (250, False)])
    async def test_a_backend_repeating_the_same_page_ends_the_listing_without_duplicates(
        self, cost: GrpcCost, backend: CostBackend, stored: int, report_total: bool
    ) -> None:
        """Without the guard the listing never ends; ``asyncio.timeout`` turns that into a failure.

        pytest-timeout cannot: its SIGALRM exception lands in an event-loop callback and is swallowed.
        """
        names = World.seed_run(backend, World.MISSION, stored)
        backend.report_total = report_total
        backend.honour_offset = False

        with patch("digitalkin.services.cost.grpc_cost.logger") as log:
            costs = await asyncio.wait_for(cost.get_filtered(), 10)

        assert [found.name for found in costs] == names[:100]
        assert World.windows(backend, "ListCosts") == [(100, 0), (100, 100)]
        assert [call.args for call in log.warning.call_args_list] == [
            ("%s stopped after %d results: the cost service answers the same page again", "ListCosts", 100)
        ]

    async def test_costs_sharing_one_name_are_all_read_across_pages(self, cost: GrpcCost, backend: CostBackend) -> None:
        """A module records every model call under one name.

        Premise, not documented by the protocol: the backend keeps several costs of one name (``get`` returns a
        list) and, ``Cost`` having no id of its own, sends the name as the result identifier.
        """
        for rank in range(150):
            backend.seed(
                World.MISSION,
                setup_version_id=World.VERSION,
                name="model_call",
                cost=0.5 * rank,
                quantity=float(rank),
                rate=0.5,
                unit="calls",
                type="API_CALL",
            )

        costs = await cost.get("model_call")

        assert [found.quantity for found in costs] == [float(rank) for rank in range(150)]

    async def test_configurations_are_paged_like_costs(self, cost: GrpcCost, backend: CostBackend) -> None:
        backend.configs[World.VERSION] = [
            cost_messages_pb2.CostResult(
                identifier=f"cfg{rank:03d}",
                config=cost_messages_pb2.CostConfig(
                    name=f"cfg{rank:03d}", type=cost_enums_pb2.TIME, unit="s", rate=rank + 0.5
                ),
            )
            for rank in range(130)
        ]

        configs = await cost.get_cost_config()

        assert [(config.cost_name, config.rate) for config in configs] == [
            (f"cfg{rank:03d}", rank + 0.5) for rank in range(130)
        ]
        assert World.windows(backend, "ListCostConfigs") == [(100, 0), (100, 100)]


@pytest.mark.security
class TestPermissionDenied:
    """A PERMISSION_DENIED status is never masked as a cost error, an empty listing or a retryable failure."""

    @pytest.mark.parametrize(
        ("rpc", "operation"),
        [
            ("CreateCost", "add"),
            ("ListCosts", "get_filtered"),
            ("ListCosts", "get"),
            ("ListCostConfigs", "get_cost_config"),
            ("SetCostConfig", "set_cost_config"),
        ],
    )
    async def test_the_refusal_surfaces_as_permission_denied_error_after_one_call(
        self, cost: GrpcCost, backend: CostBackend, rpc: str, operation: str
    ) -> None:
        World.seed_run(backend, World.MISSION, 2)
        backend.faults[rpc] = [(grpc.StatusCode.PERMISSION_DENIED, "mission not owned", False)]
        calls = {
            "add": lambda: cost.add("prompt", "llm_in", 1.0),
            "get_filtered": cost.get_filtered,
            "get": lambda: cost.get("c000"),
            "get_cost_config": cost.get_cost_config,
            "set_cost_config": lambda: cost.set_cost_config([World.configs()["gpu"]]),
        }

        with pytest.raises(PermissionDeniedError) as refusal:
            await calls[operation]()

        assert str(refusal.value) == f"[/agentic_mesh_protocol.cost.v1.CostService/{rpc}] mission not owned"
        assert len(backend.named(rpc)) == 1
        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["c000", "c001"]


@pytest.mark.chaos
class TestBackendOutage:
    """A listing that cannot be completed raises: a partial or empty list is never returned as the answer."""

    async def test_a_refusal_on_the_second_page_fails_the_whole_listing(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        World.seed_run(backend, World.MISSION, 150)
        backend.faults["ListCosts"] = [None, (grpc.StatusCode.FAILED_PRECONDITION, "index rebuilding", False)]

        with pytest.raises(ServerError) as failure:
            await cost.get_filtered()

        assert str(failure.value) == (
            "gRPC ListCosts failed: [gRPC-client:CostService.ListCosts] [FAILED_PRECONDITION] index rebuilding"
        )
        assert World.windows(backend, "ListCosts") == [(100, 0), (100, 100)]

    async def test_a_transient_failure_on_the_second_page_is_retried_at_the_same_offset(
        self, cost: GrpcCost, backend: CostBackend
    ) -> None:
        names = World.seed_run(backend, World.MISSION, 150)
        backend.faults["ListCosts"] = [None, (grpc.StatusCode.UNAVAILABLE, "restarting", False)]

        costs = await cost.get_filtered()

        assert [found.name for found in costs] == names
        assert World.windows(backend, "ListCosts") == [(100, 0), (100, 100), (100, 100)]

    async def test_a_stopped_backend_is_retried_then_raises(self, cost: GrpcCost, backend: CostBackend) -> None:
        World.seed_run(backend, World.MISSION, 2)
        assert len(await cost.get_filtered()) == 2
        await backend.stop()

        with pytest.raises(
            ServerError, match=r"(?s)^gRPC ListCosts failed: .*\[UNAVAILABLE\] .* \(after 3 attempts\)$"
        ):
            await cost.get_filtered()


@pytest.mark.lifecycle
class TestChannelLifecycle:
    """``close`` releases this instance's ref on the pooled channel; the channel closes with its last holder."""

    async def test_closing_one_strategy_twice_leaves_the_other_holder_working(self, backend: CostBackend) -> None:
        World.seed_run(backend, World.OTHER_MISSION, 3)
        first = GrpcCost(World.MISSION, World.SETUP, World.VERSION, World.configs(), backend.config())
        second = GrpcCost(World.OTHER_MISSION, World.SETUP, World.VERSION, World.configs(), backend.config())
        key = GrpcClientWrapper.channel_cache_key(backend.config())
        assert first._channel is second._channel

        await first.close()
        await first.close()

        assert [found.name for found in await second.get_filtered()] == ["c000", "c001", "c002"]
        assert key in GrpcClientWrapper._channel_cache

        await second.close()

        assert key not in GrpcClientWrapper._channel_cache
        assert key not in GrpcClientWrapper._ref_counts


@pytest.mark.idempotency
class TestCostOutbox:
    """A parked cost has a durable copy in Redis: a crashed process's costs are resent by the next start.

    Two ``GrpcCost`` on one outbox stand for two processes: the first parks and stops without closing
    (a crash), the second runs ``recover`` as ``SingleJobManager.start`` does.
    """

    @pytest.fixture
    async def outbox(self) -> AsyncIterator[RedisOutbox]:
        client = RedisHarness.client()
        yield RedisOutbox(client)
        await client.close()

    @staticmethod
    def process(backend: CostBackend, outbox: RedisOutbox) -> GrpcCost:
        client = GrpcCost(World.MISSION, World.SETUP, World.VERSION, World.configs(), backend.config())
        client.outbox = outbox
        return client

    @staticmethod
    def sent(backend: CostBackend) -> list[tuple[str | None, str | None]]:
        return [
            (headers.get("x-idempotency-key"), headers.get("x-task-id"))
            for (rpc, _), headers in zip(backend.calls, backend.headers, strict=True)
            if rpc == "CreateCost"
        ]

    async def test_a_parked_cost_is_kept_until_a_resend_confirms_it(
        self, backend: CostBackend, outbox: RedisOutbox
    ) -> None:
        cost = self.process(backend, outbox)
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        await cost.add("prompt", "llm_in", 10.0)
        kept = await outbox.entries("cost")

        await cost.add("answer", "llm_out", 5.0)

        assert list(kept) == [self.sent(backend)[0][0]]
        assert await outbox.entries("cost") == {}
        await cost.close()

    async def test_a_crashed_process_s_cost_is_resent_by_the_next_start_under_its_key_and_task(
        self, backend: CostBackend, outbox: RedisOutbox
    ) -> None:
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        token = RequestContext.bind(task_id="tasks:t-1", setup_id=World.SETUP, mission_id=World.MISSION)
        try:
            await self.process(backend, outbox).add("prompt", "llm_in", 10.0)
        finally:
            RequestContext.reset(token)

        restarted = self.process(backend, outbox)
        await restarted.recover()
        await restarted.close()

        assert [(recorded.name, recorded.quantity) for recorded in backend.costs(World.MISSION)] == [("prompt", 10.0)]
        sent = self.sent(backend)
        assert len(sent) == 4
        assert len(set(sent)) == 1
        assert sent[0][1] == "tasks:t-1"
        assert await outbox.entries("cost") == {}

    async def test_a_cost_applied_before_the_crash_is_recorded_once_by_the_recovery(
        self, backend: CostBackend, outbox: RedisOutbox
    ) -> None:
        """The backend applied the first send and its answer was lost: the recovery gets the recorded cost back."""
        backend.faults["CreateCost"] = [
            (grpc.StatusCode.UNAVAILABLE, "answer lost", True),
            (grpc.StatusCode.UNAVAILABLE, "restarting", False),
            (grpc.StatusCode.UNAVAILABLE, "restarting", False),
        ]
        await self.process(backend, outbox).add("prompt", "llm_in", 10.0)

        restarted = self.process(backend, outbox)
        await restarted.recover()
        await restarted.close()

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt"]
        assert await outbox.entries("cost") == {}

    async def test_a_cost_refused_at_recovery_moves_to_the_dead_letters_with_the_refusal(
        self, backend: CostBackend, outbox: RedisOutbox
    ) -> None:
        """The run ended with the crash: the backend refuses its task, the cost is kept for reconciliation."""
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        await self.process(backend, outbox).add("prompt", "llm_in", 10.0)
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAUTHENTICATED, "Invalid or inactive task", False)]

        restarted = self.process(backend, outbox)
        await restarted.recover()
        await restarted.close()

        assert backend.costs(World.MISSION) == []
        assert await outbox.entries("cost") == {}
        dead = await outbox._redis.hgetall("outbox:dead:cost")
        letter = json.loads(next(iter(dead.values())))
        assert "Invalid or inactive task" in letter["reason"]
        assert json.loads(letter["entry"])["request"]["name"] == "prompt"

    async def test_a_crashed_process_s_cost_is_billed_while_its_task_is_still_live(
        self, backend: CostBackend, outbox: RedisOutbox
    ) -> None:
        """Horizon keeps a crashed module's run ``streaming`` until its 10-minute inactivity sweep."""
        backend.live_tasks = {"tasks:t-1"}
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        token = RequestContext.bind(task_id="tasks:t-1", setup_id=World.SETUP, mission_id=World.MISSION)
        try:
            await self.process(backend, outbox).add("prompt", "llm_in", 10.0)
        finally:
            RequestContext.reset(token)

        restarted = self.process(backend, outbox)
        await restarted.recover()
        await restarted.close()

        assert [(recorded.name, recorded.quantity) for recorded in backend.costs(World.MISSION)] == [("prompt", 10.0)]
        assert await outbox.entries("cost") == {}
        assert await outbox._redis.hgetall("outbox:dead:cost") == {}

    async def test_a_cost_replayed_after_its_task_ended_is_logged_unbillable_and_kept_for_manual_billing(
        self, backend: CostBackend, outbox: RedisOutbox, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Horizon authenticates ``CreateCost`` by a task whose run is ``streaming``: an ended task is refused."""
        backend.live_tasks = {"tasks:t-1"}
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        token = RequestContext.bind(task_id="tasks:t-1", setup_id=World.SETUP, mission_id=World.MISSION)
        try:
            await self.process(backend, outbox).add("prompt", "llm_in", 10.0)
        finally:
            RequestContext.reset(token)
        backend.live_tasks.clear()

        restarted = self.process(backend, outbox)
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await restarted.recover()
        await restarted.close()

        assert backend.costs(World.MISSION) == []
        assert await outbox.entries("cost") == {}
        dead = await outbox._redis.hgetall("outbox:dead:cost")
        letter = json.loads(next(iter(dead.values())))
        assert letter["reason"].startswith("task not live, unbillable: ")
        assert "[UNAUTHENTICATED] Invalid or inactive task" in letter["reason"]
        entry = json.loads(letter["entry"])
        assert (entry["request"]["name"], entry["request"]["quantity"]) == ("prompt", 10.0)
        assert ["x-task-id", "tasks:t-1"] in entry["metadata"]
        assert await outbox._redis._client.ttl("outbox:dead:cost") > 0
        # One visible line for the cost, whoever moves it to the dead letters.
        (key,) = [key.decode() for key in dead]
        (unbillable,) = [record for record in caplog.records if key in record.getMessage()]
        assert unbillable.levelno == logging.ERROR
        assert unbillable.getMessage() == (
            f"Cost prompt x10.0 unbillable: refused on resend, its task is no longer live, key {key}"
        )
        assert (unbillable.task_id, unbillable.mission_id) == ("tasks:t-1", World.MISSION)  # type: ignore[attr-defined]

    async def test_an_unreadable_entry_moves_to_the_dead_letters_and_the_others_are_resent(
        self, backend: CostBackend, outbox: RedisOutbox, caplog: pytest.LogCaptureFixture
    ) -> None:
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
        await self.process(backend, outbox).add("prompt", "llm_in", 10.0)
        await outbox.keep("cost", "garbled", "{not json")

        restarted = self.process(backend, outbox)
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await restarted.recover()
        assert [(r.levelno, r.getMessage()) for r in caplog.records if "garbled" in r.getMessage()] == [
            (
                logging.ERROR,
                "Cost under key garbled lost: its outbox entry (9 characters) cannot be read: JSONDecodeError",
            )
        ]
        await restarted.close()

        assert [recorded.name for recorded in backend.costs(World.MISSION)] == ["prompt"]
        assert await outbox.entries("cost") == {}
        assert list(await outbox._redis.hgetall("outbox:dead:cost")) == [b"garbled"]

    async def test_costs_still_unconfirmed_after_the_recovery_are_counted_in_one_warning(
        self, backend: CostBackend, outbox: RedisOutbox, caplog: pytest.LogCaptureFixture
    ) -> None:
        crashed = self.process(backend, outbox)
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 30
        await crashed.add("prompt", "llm_in", 10.0)
        await crashed.add("answer", "llm_out", 5.0)

        restarted = self.process(backend, outbox)
        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            caplog.clear()
            await restarted.recover()
        await restarted.close()

        assert [(r.levelno, r.getMessage()) for r in caplog.records if "osts" in r.getMessage()] == [
            (logging.WARNING, "2 costs of a stopped process still unconfirmed: kept in Redis for the next start")
        ]
        assert len(await outbox.entries("cost")) == 2

    async def test_a_cost_unconfirmed_at_close_is_handed_off_not_lost(
        self, backend: CostBackend, outbox: RedisOutbox, caplog: pytest.LogCaptureFixture
    ) -> None:
        cost = self.process(backend, outbox)
        backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 6
        await cost.add("prompt", "llm_in", 10.0)

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await cost.close()

        (key,) = await outbox.entries("cost")
        assert [(r.levelno, r.getMessage()) for r in caplog.records if r.getMessage().startswith("Cost ")] == [
            (
                logging.WARNING,
                "Cost prompt x10.0 still unconfirmed at close: left in the outbox for the next server start, "
                f"key {key}",
            )
        ]
        assert len(await outbox.entries("cost")) == 1
