"""Book the cost of every LLM call routed through the LiteLLM proxy.

A single :class:`CostTrackingLogger` on ``litellm.callbacks`` sees every completed call exactly once
(agents, team members, workflow steps, agno's session summaries; a stream fires once with the
aggregated usage), which per-agent post-hooks cannot guarantee. The callback is process-wide while a
server runs several missions, so each request carries its mission id in the LiteLLM ``metadata``
(:attr:`CostTrackingLogger.MISSION_METADATA_KEY`, set by ``SafeLiteLLM.from_spec``) and the callback
resolves the mission's cost service and price multiplier through :class:`CostRegistry`.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, ClassVar

import litellm
from ag_ui.core.events import TokenUsage
from litellm.integrations.custom_logger import CustomLogger
from litellm.types.utils import ModelResponseBase
from pydantic import BaseModel

from digitalkin.community.litellm.registry import LiteLLMRegistry
from digitalkin.grpc_servers.exceptions import ServerError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.logger import logger
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.cost.cost_strategy import CostConfig
from digitalkin.services.cost.exceptions import CostServiceError

if TYPE_CHECKING:
    from digitalkin.community.litellm.model_specs import ModelSpec
    from digitalkin.services.cost.cost_strategy import CostStrategy


# Every LLM token category is billed at 1.3.
LLM_COST_CONFIG: dict[str, CostConfig] = {  # dk-allow-global (cost config fragment)
    "chatbot_input": CostConfig(
        cost_name="chatbot_input",
        cost_type="TOKEN_INPUT",
        description="input token from the chatbot",
        unit="tokens",
        rate=1.3,
    ),
    "chatbot_cached_input": CostConfig(
        cost_name="chatbot_cached_input",
        cost_type="TOKEN_INPUT",
        description="Cached input token from the chatbot",
        unit="tokens",
        rate=1.3,
    ),
    "chatbot_output": CostConfig(
        cost_name="chatbot_output",
        cost_type="TOKEN_OUTPUT",
        description="output token from the chatbot",
        unit="tokens",
        rate=1.3,
    ),
    "chatbot_reasoning": CostConfig(
        cost_name="chatbot_reasoning",
        cost_type="TOKEN_OUTPUT",
        description="Reasoning token from the chatbot",
        unit="tokens",
        rate=1.3,
    ),
    "chatbot_cache_creation_input": CostConfig(
        cost_name="chatbot_cache_creation_input",
        cost_type="TOKEN_INPUT",
        description="Cache creation input token from the chatbot",
        unit="tokens",
        rate=1.3,
    ),
}


class CostRegistry:
    """Process-wide map from mission id to the cost services of its running turns.

    Each turn registers its own entry and removes only that one: two turns can run on one mission
    (a HITL resume and a new message), and the first to end must not stop the other's billing.
    """

    _entries: ClassVar[dict[str, list[tuple[CostStrategy, Decimal]]]] = {}

    @classmethod
    def register(cls, mission_id: str, cost: CostStrategy, price_multiplier: Decimal | float) -> None:
        """Register a turn's cost context on its mission.

        Args:
            mission_id: Mission id used as the routing key.
            cost: The turn's cost service; pass the same object to :meth:`unregister`.
            price_multiplier: Coefficient applied to every token cost; clamped to >= 1.0.
        """
        multiplier = price_multiplier if isinstance(price_multiplier, Decimal) else Decimal(str(price_multiplier))
        if multiplier < 1:
            logger.warning(
                "Price multiplier %s of the mission is below 1: its LLM costs are billed with 1",
                multiplier,
                extra={"mission_id": mission_id},
            )
            multiplier = Decimal("1.0")
        cls._entries.setdefault(mission_id, []).append((cost, multiplier))

    @classmethod
    def unregister(cls, mission_id: str, cost: CostStrategy) -> None:
        """Drop the cost context one turn registered, leaving the mission's other turns billed.

        Args:
            mission_id: Mission id the turn registered on.
            cost: The cost service the turn registered.
        """
        entries = [entry for entry in cls._entries.get(mission_id, []) if entry[0] is not cost]
        if entries:
            cls._entries[mission_id] = entries
        else:
            cls._entries.pop(mission_id, None)

    @classmethod
    def get(cls, mission_id: str) -> tuple[CostStrategy, Decimal] | None:
        """Resolve the cost service and multiplier of a mission's latest running turn.

        Args:
            mission_id: Mission id to look up.

        Returns:
            ``(cost, multiplier)``, or None if no turn of the mission is registered.
        """
        entries = cls._entries.get(mission_id)
        return entries[-1] if entries else None


class CostTrackingLogger(CustomLogger):
    """LiteLLM success callback booking per-category token costs to the mission's cost service."""

    MISSION_METADATA_KEY: ClassVar[str] = "dk_mission_id"

    @classmethod
    def register(cls) -> None:
        """Append one instance to ``litellm.callbacks`` unless one is already there."""
        callbacks = litellm.callbacks or []
        if not any(isinstance(callback, CostTrackingLogger) for callback in callbacks):
            litellm.callbacks = [*callbacks, cls()]

    @staticmethod
    def token_to_dk_credit(tokens: int, price: Decimal, price_multiplier: Decimal = Decimal("1.0")) -> float:
        """Convert tokens to DK$ credits (1 DK$ = 0.02 EUR).

        Args:
            tokens: Number of tokens.
            price: Price in dollars per million tokens.
            price_multiplier: Coefficient applied to the cost.

        Returns:
            The cost in DK$.
        """
        return float(Decimal(tokens) * (price / Decimal(20_000)) * price_multiplier)

    async def async_log_success_event(
        self,
        kwargs: dict[str, Any],
        response_obj: Any,
        start_time: Any,
        end_time: Any,  # ruff: ignore[unused-method-argument]
    ) -> None:
        """Book the token cost of one completed call; never raises.

        Args:
            kwargs: LiteLLM call details (model, litellm_params, metadata, ...).
            response_obj: The completed response (aggregated usage for streamed calls).
            start_time: Call start time (``datetime``), to tell a late report from a call made after the run.
            end_time: Call end time (unused).
        """
        mission_id: str | None = None
        standard = kwargs.get("standard_logging_object")
        for container in (kwargs.get("litellm_params"), kwargs, standard):
            metadata = container.get("metadata") if isinstance(container, dict) else None
            if isinstance(metadata, dict) and metadata.get(self.MISSION_METADATA_KEY):
                mission_id = str(metadata[self.MISSION_METADATA_KEY])
                break
        if mission_id is None:
            return
        try:
            await self._track(kwargs, response_obj, start_time, mission_id)
        except Exception as error:
            logger.error(
                "Cost tracking of an LLM call to model %s stopped on an unexpected error: its cost may not be booked",
                kwargs.get("model"),
                exc_info=ToolError.bare_exception(error),
                extra={"mission_id": mission_id},
            )

    async def _track(self, kwargs: dict[str, Any], response_obj: Any, start_time: Any, mission_id: str) -> None:
        """Resolve the call's model, then book its usage and count it toward the task's run.

        Args:
            kwargs: LiteLLM call details.
            response_obj: The completed response carrying ``usage``.
            start_time: Call start time.
            mission_id: The mission that made the call.
        """
        try:
            usage = response_obj.usage
        except AttributeError:  # No answer, or one LiteLLM built without the field.
            usage = None
        if usage is None:
            logger.warning(
                "LLM call to model %s not billed: its answer carries no token usage",
                kwargs.get("model"),
                extra={"mission_id": mission_id},
            )
            return
        model = kwargs.get("model")
        requested = model.removeprefix("litellm_proxy/") if isinstance(model, str) else None
        registry = LiteLLMRegistry.shared()
        served, deployment = registry.served_route(response_obj)
        spec = registry.try_get(served) if served else None
        if spec is None:
            spec = registry.try_get(requested) if requested else None
        self.count_toward_run(usage, served or requested, spec, start_time)
        entry = CostRegistry.get(mission_id)
        if entry is None:
            logger.warning(
                "LLM call to model %s not billed, mission %s has no cost service registered (its run already ended, or "
                "its module registers none): "
                "%d prompt and %d completion tokens",
                served or requested,
                mission_id,
                usage.prompt_tokens or 0,
                usage.completion_tokens or 0,
                extra={"mission_id": mission_id},
            )
            return
        # ``_hidden_params``, not the ``hidden_params`` property: litellm before 1.10x has no property.
        hidden = response_obj._hidden_params if isinstance(response_obj, ModelResponseBase) else None  # ruff: ignore[private-member-access]
        headers = hidden.get("additional_headers") if isinstance(hidden, dict) else None
        headers = headers if isinstance(headers, dict) else {}
        cache_key = headers.get("llm_provider-x-litellm-cache-key")
        if cache_key:
            logger.debug(
                "LLM call to model %s not billed, the proxy replayed a cached answer: "
                "%d prompt and %d completion tokens",
                served or requested,
                usage.prompt_tokens or 0,
                usage.completion_tokens or 0,
                extra={"mission_id": mission_id},
            )
            return
        if spec is None:
            logger.warning(
                "LLM call to model %s (requested %s) not billed, no price is known for it: "
                "%d prompt and %d completion tokens",
                served or requested,
                requested,
                usage.prompt_tokens or 0,
                usage.completion_tokens or 0,
                extra={"mission_id": mission_id},
            )
            return
        await self._book(
            usage,
            spec,
            entry[0],
            entry[1],
            mission_id,
            deployment,
            headers.get("llm_provider-x-litellm-response-cost"),
            requested=requested,
            served=served,
        )

    @classmethod
    def count_toward_run(cls, usage: Any, model: str | None, spec: ModelSpec | None, start_time: Any) -> None:
        """Count one call toward the AG-UI run of the task that made it; never raises, so billing goes on.

        The callback task inherits the calling task's context, so the ambient task id is the caller's.

        Args:
            usage: LiteLLM ``Usage`` of the response.
            model: The model that answered.
            spec: Its spec, for the provider label.
            start_time: Call start time (``datetime``), to tell a late report from a call made after the run.
        """
        task_id = RequestContext.current().get("task_id")
        if not task_id:
            return
        try:
            AgUiRunState.record_usage(
                task_id,
                cls.token_usage(usage, model, spec),
                start_time.timestamp() if isinstance(start_time, datetime) else time.time(),
            )
        except Exception as error:
            logger.error(
                "Token usage of a call to model %s not counted in its AG-UI run",
                model,
                exc_info=ToolError.bare_exception(error),
                extra={"task_id": task_id},
            )

    @staticmethod
    def token_usage(usage: Any, model: str | None, spec: ModelSpec | None) -> TokenUsage:
        """Convert a LiteLLM ``Usage`` to the AG-UI ``TokenUsage`` of one call.

        LiteLLM's ``prompt_tokens`` already counts cache reads and writes and ``completion_tokens``
        reasoning, which is AG-UI's accounting: the detail counts are parts of the totals.

        Args:
            usage: LiteLLM ``Usage`` of the response.
            model: The model that answered (the requested one when the route is unknown).
            spec: Its spec, for the provider label; None leaves the provider out.

        Returns:
            The call's token counts.
        """
        prompt_details = CostTrackingLogger._as_dict(usage.prompt_tokens_details)
        completion_details = CostTrackingLogger._as_dict(usage.completion_tokens_details)
        input_tokens = usage.prompt_tokens or 0
        output_tokens = usage.completion_tokens or 0
        return TokenUsage(
            provider=spec.provider.value if spec is not None else None,
            model=model,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=input_tokens + output_tokens,
            reasoning_tokens=completion_details.get("reasoning_tokens") or None,
            cached_input_tokens=prompt_details.get("cached_tokens") or None,
            cache_write_input_tokens=prompt_details.get("cache_creation_tokens") or None,
        )

    @staticmethod
    def _as_dict(details: Any) -> dict[str, Any]:
        """Normalize a usage-detail object (pydantic model, dict or None) to a dict.

        Fields some LiteLLM versions omit are then simply absent instead of raising.

        Args:
            details: The usage-detail value.

        Returns:
            The detail fields.
        """
        if details is None:
            return {}
        if isinstance(details, dict):
            return details
        return details.model_dump() if isinstance(details, BaseModel) else {}

    @staticmethod
    async def _book(  # ruff: ignore[too-many-locals]
        usage: Any,
        spec: ModelSpec,
        cost: CostStrategy,
        multiplier: Decimal,
        mission_id: str,
        deployment: str | None = None,
        header_cost: str | None = None,
        *,
        requested: str | None = None,
        served: str | None = None,
    ) -> None:
        """Split usage into cost categories and add each to the cost service.

        ``prompt_tokens`` includes cache reads and cache writes, and ``completion_tokens`` includes
        reasoning (litellm's own cost calculator subtracts them the same way), so each part is
        subtracted from its total and every category is priced once: a cache write at its own rate
        (1.25x input for Anthropic's 5-minute cache), a read at its own (0.1x or less).

        Args:
            usage: LiteLLM ``Usage`` of the response.
            spec: Model spec carrying the prices.
            cost: The mission's cost service.
            multiplier: Price multiplier.
            mission_id: Mission id, for logging.
            deployment: Proxy deployment that answered (``x-litellm-model-id``), for logging.
            header_cost: The proxy's price of a non-streamed call (``x-litellm-response-cost``); a stream
                carries it in ``usage.cost``. Checked against the computed price, never booked.
            requested: The model the call asked for, for logging.
            served: The model that answered, when the response names it, for logging.

        Raises:
            CancelledError: LiteLLM or the server interrupted the booking.
        """
        prompt_details = CostTrackingLogger._as_dict(usage.prompt_tokens_details)
        completion_details = CostTrackingLogger._as_dict(usage.completion_tokens_details)
        cached_read = prompt_details.get("cached_tokens") or 0
        cache_creation = prompt_details.get("cache_creation_tokens") or 0
        reasoning = completion_details.get("reasoning_tokens") or 0
        non_cached_input = max((usage.prompt_tokens or 0) - cached_read - cache_creation, 0)
        non_reasoning_output = max((usage.completion_tokens or 0) - reasoning, 0)

        costs = spec.costs
        categories = (
            ("llm_input_tokens", "chatbot_input", non_cached_input, costs.input_cost_per_token),
            ("llm_output_tokens", "chatbot_output", non_reasoning_output, costs.output_cost_per_token),
            ("llm_reasoning_tokens", "chatbot_reasoning", reasoning, costs.output_cost_per_token),
            (
                "llm_cached_tokens",
                "chatbot_cached_input",
                cached_read,
                costs.cache_read_input_token_cost or costs.input_cost_per_token,
            ),
            (
                "llm_cache_creation_tokens",
                "chatbot_cache_creation_input",
                cache_creation,
                costs.cache_creation_input_token_cost or costs.input_cost_per_token,
            ),
        )
        tokens = (non_cached_input, non_reasoning_output, reasoning, cached_read, cache_creation)
        words = ("input", "output", "reasoning", "cache read", "cache write")
        counts = ", ".join(f"{count} {word}" for count, word in zip(tokens, words, strict=True) if count) + " tokens"
        for name, config_name, count, price in categories:
            if not count:
                continue
            try:
                await cost.add(name, config_name, CostTrackingLogger.token_to_dk_credit(count, price, multiplier))
            except asyncio.CancelledError:
                # LiteLLM cancels a success callback that lasts too long.
                logger.error(
                    "LLM cost of model %s not fully booked, interrupted: category %s may not be booked and the ones "
                    "after it were not sent: %s",
                    spec.name,
                    name,
                    counts,
                    extra={"mission_id": mission_id},
                )
                raise
            except Exception as error:
                # The cost service tells its own errors, with their frames.
                told = isinstance(error, (CostServiceError, ServerError))
                logger.error(
                    "LLM cost of model %s not fully booked, category %s failed on %s and the ones after it were not "
                    "sent: %s",
                    spec.name,
                    name,
                    type(error).__name__,
                    counts,
                    exc_info=None if told else ToolError.bare_exception(error),
                    extra={"mission_id": mission_id},
                )
                return
        computed = sum((count * price for _, _, count, price in categories), Decimal(0)) / Decimal(1_000_000)
        # The proxy prices the call too; a gap means a price this computation does not know (litellm
        # deletes an unset ``usage.cost``, hence the dict).
        proxy_cost, gap = None, False
        # Without the zeros the arithmetic leaves at the end; the multiplier matters only when it changes the price.
        amount = f"${computed.normalize():f}" + ("" if multiplier == 1 else f" times {multiplier}")
        try:
            stated = Decimal(str(CostTrackingLogger._as_dict(usage).get("cost") or header_cost))
            if stated.is_finite():
                gap = abs(computed - stated) > stated / 100
                proxy_cost = stated
        except ArithmeticError:
            pass  # No price, or not a number: unknown.
        logger.debug(
            "Price of the call to model %s: $%s times %s, deployment %s",
            spec.name,
            computed,
            multiplier,
            deployment,
            extra={"mission_id": mission_id},
        )
        if not any(tokens):
            # LiteLLM replaces a usage the provider did not send by zeros.
            logger.warning(
                "LLM call to model %s not billed: its answer carries no token usage, the proxy's price is %s",
                served or requested or spec.name,
                "unknown" if proxy_cost is None else "$" + str(proxy_cost),
                extra={"mission_id": mission_id},
            )
        elif served is not None and served != spec.name:
            logger.warning(
                "LLM cost of model %s estimated at the price of model %s, its own is not known: %s, "
                "the proxy's price is %s, "
                "%s",
                served,
                spec.name,
                amount,
                "unknown" if proxy_cost is None else "$" + str(proxy_cost),
                counts,
                extra={"mission_id": mission_id},
            )
        elif gap:
            logger.warning(
                "LLM cost of model %s (requested %s) differs from the proxy's by more than 1%%, $%s against $%s: "
                "billed %s, "
                "%s",
                spec.name,
                requested or spec.name,
                computed,
                proxy_cost,
                amount,
                counts,
                extra={"mission_id": mission_id},
            )
        else:
            logger.info(
                "LLM cost of model %s (requested %s) handed to the cost service: %s, %s",
                spec.name,
                requested or spec.name,
                amount,
                counts,
                extra={"mission_id": mission_id},
            )
