"""Agno LiteLLM model carrying the request-shaping fixes neither agno nor the LiteLLM proxy applies.

- Empty content: agno serializes a tool-call-only assistant message with ``content: ""``, which
  litellm (before 1.111) rewrote to a ``[System: Empty message content
  sanitised ...]`` placeholder that leaks into the conversation. Empty content never reaches litellm.
- Parameters: the Claude 5 family rejects ``temperature``; Claude Opus/Fable 5 thinking is requested
  summarized (else it streams empty); ``cache_control`` breakpoints mark the last tool definition,
  the system prompt and the newest turn (Claude; Gemini 3 keeps the first two).
- Bounds: a tool result is cut to ``max_tool_result_chars``, then the oldest turns (a message and
  the tool results after it) are dropped whole until the request fits 95% of the model's input
  window, and the kept turns open with a user note. litellm's ``trim_messages`` is not used: it
  cuts between a call and its results, and on a call without text it fails and sends the request
  untrimmed.
- History: with a ``compactor`` the replayed history is folded at its token threshold and a request
  rejected as too long is folded and resent once. A history window opening mid-exchange is prefixed
  with a note, giving Claude the user-first transcript it expects.
- Recovery: an empty reply is retried once with a continuation prompt, then replaced by a notice; a
  400 blaming the request's images is retried once without them and later requests drop images; a
  transient failure (connection error, 429, 5xx) is resent once, a timeout, a spent budget or a
  denied permission never (litellm resends nothing itself: a request the proxy cut at 120 s would
  take as long again). An SSE error frame sent after a keepalive ping is classified by its ``code``
  the same way, an overflow frame folded like an overflow answer.
- Diagnosis: a streamed call that fails, or lasts a minute or more, logs what it received
  (first chunk, longest silence, text, reasoning and tool-call argument sizes).
- Cancellation: no request starts once ``cancel_event`` is set.
- Output: a provider refusal (``finish_reason: content_filter``) raises ``OutputCheckError`` instead
  of completing empty; ``url_citation`` annotations (http/https only) become agno citations, which
  the stream adapter forwards as ``source_citation`` events.
"""

from __future__ import annotations

import asyncio
import re
from contextvars import ContextVar
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn
from urllib.parse import urlsplit

import litellm
import openai
from agno.exceptions import CheckTrigger, OutputCheckError, RunCancelledException
from agno.models.litellm import LiteLLM
from agno.models.message import Citations, Message, UrlCitation
from agno.models.response import ModelResponse
from litellm.exceptions import ContextWindowExceededError, MidStreamFallbackError
from openai import APIConnectionError, APIError, APIStatusError, APITimeoutError, BadRequestError
from pydantic import BaseModel

from digitalkin.community.agno.stream_progress import StreamProgress
from digitalkin.community.litellm.cost import CostTrackingLogger
from digitalkin.community.litellm.registry import LiteLLMRegistry
from digitalkin.community.litellm.settings import get_litellm_settings
from digitalkin.exceptions import DigitalKinError
from digitalkin.logger import logger
from digitalkin.models.events import ModelInfo, RunErrorCode

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from agno.metrics import MessageMetrics
    from agno.run.agent import RunOutput

    from digitalkin.community.agno.compaction import HistoryCompactor
    from digitalkin.community.litellm.model_specs import ModelSpec


class ModelCallError(DigitalKinError):
    """A provider failure classified into a :class:`RunErrorCode`.

    agno's ``error_type_of`` reads ``type``, so the code reaches ``RUN_ERROR`` as the event's
    ``error_type``.
    """

    def __init__(self, code: RunErrorCode, message: str) -> None:
        """Keep the code next to the provider's message.

        Args:
            code: The classified failure.
            message: Technical text, naming the model and carrying the provider's message.
        """
        super().__init__(message)
        self.code = code
        self.type = code.value


class ContentFilteredError(DigitalKinError, OutputCheckError):
    """A response the provider's content filter stopped; never retried, like any output check."""

    def __init__(self, message: str) -> None:
        """Tag the output check with ``MODEL_CONTENT_FILTERED``.

        Args:
            message: Technical text naming the model.
        """
        super().__init__(message, check_trigger=CheckTrigger.OUTPUT_NOT_ALLOWED)
        self.type = RunErrorCode.MODEL_CONTENT_FILTERED.value


@dataclass
class SafeLiteLLM(LiteLLM):
    """Agno LiteLLM model carrying every request-shaping fix of the module docstring.

    Attributes:
        send_temperature: Send ``temperature``; False for models that reject it.
        enable_prompt_caching: Place ``cache_control`` breakpoints.
        cancel_event: Once set, no further request starts.
        max_tool_result_chars: Cap on one tool result (~37k tokens: a long page fits, six parallel
            results still leave most of a 1M window).
        empty_response_notice: Shown when the continuation retry is empty too; None keeps the empty reply.
        drop_images: Latched when the provider rejects the images: every later request of this
            instance (models are built per task) is sent without images.
        drop_image_urls: Latched when the provider cannot fetch an image URL: later requests of this
            instance keep inline images and drop only the ones sent by URL.
        compactor: Folds the replayed history at its threshold. Head models only.
        cache_control: The Anthropic cache marker, with ``ttl`` when ``LITELLM_PROMPT_CACHE_TTL`` is set.
        input_tokens: Input budget: the context window minus the output reserved by ``max_tokens``.
            The last-resort trim fits the request into it; None falls back to litellm's own
            window for the model id, unknown for most proxy model groups.
    """

    send_temperature: bool = True
    enable_prompt_caching: bool = False
    cancel_event: asyncio.Event | None = None
    max_tool_result_chars: int = 150_000
    empty_response_notice: str | None = (
        "I could not generate a response to your last message. Please send it again or rephrase it."
    )
    drop_images: bool = False
    drop_image_urls: bool = False
    compactor: HistoryCompactor | None = None
    cache_control: dict[str, str] = field(default_factory=lambda: {"type": "ephemeral"})
    input_tokens: int | None = None

    # Image parts of the request the current asyncio task is sending. One model can serve two calls
    # at once (parallel delegations to the same member); each task keeps its own count between
    # formatting the request and receiving its rejection.
    _request_image_parts: ClassVar[ContextVar[tuple[int, int]]] = ContextVar(
        "safe_litellm_request_image_parts", default=(0, 0)
    )
    # Id of the streamed response whose served model this task already reported. The proxy repeats
    # its headers on every chunk; the model is reported once per LLM call.
    _model_reported_for: ClassVar[ContextVar[str | None]] = ContextVar("safe_litellm_model_reported_for", default=None)
    # A refusal seen mid-stream, raised once the stream has ended so litellm closes its response.
    _stream_refusal: ClassVar[ContextVar[OutputCheckError | None]] = ContextVar(
        "safe_litellm_stream_refusal", default=None
    )

    @classmethod
    def from_spec(
        cls,
        model_spec: ModelSpec,
        *,
        extra_headers: dict[str, str] | None = None,
        session_id: str | None = None,
        temperature: float | None = None,
        mission_id: str | None = None,
        cancel_event: asyncio.Event | None = None,
        compactor: HistoryCompactor | None = None,
        prompt_caching: bool = True,
    ) -> SafeLiteLLM:
        """Build a model routed through the LiteLLM proxy of ``LiteLLMRegistry.shared()``.

        Also routes every litellm call through the proxy (``litellm.use_litellm_proxy``) and
        registers :class:`CostTrackingLogger` once per process.

        Args:
            model_spec: Spec of the proxy model group.
            extra_headers: Proxy headers (e.g. Langfuse trace linking).
            session_id: LiteLLM session id grouping the requests (typically the mission id).
            temperature: Sampling temperature; 0.7 when None.
            mission_id: Stamped into the request ``metadata`` so the cost callback books the call to
                the mission's cost service.
            cancel_event: Once set, the model refuses further requests.
            compactor: Folds the replayed history at its threshold. Head models only.
            prompt_caching: Place cache breakpoints on a model that takes them. False for a
                one-shot call, whose cache would be written and never read back. Defaults to True.

        Returns:
            The configured model.
        """
        litellm.use_litellm_proxy = True
        CostTrackingLogger.register()

        # Forwarded as top-level ``litellm.acompletion`` kwargs: ``metadata`` reaches the success
        # callback. ``num_retries`` becomes the OpenAI client's ``max_retries``, which resends a request
        # the proxy cut at its timeout (504) unchanged; it is 0 and ``_resend`` decides instead.
        request_params: dict[str, Any] = {"drop_params": True, "num_retries": 0}
        if mission_id:
            request_params["metadata"] = {CostTrackingLogger.MISSION_METADATA_KEY: mission_id}
        # Anthropic only accepts the default temperature alongside thinking.
        summarized_thinking = cls.wants_summarized_thinking(model_spec.name)
        if summarized_thinking:
            request_params["thinking"] = {"type": "adaptive", "display": "summarized"}
        send_temperature = cls.supports_temperature(model_spec.name) and not summarized_thinking
        enable_prompt_caching = prompt_caching and cls.uses_cache_markers(model_spec.name)
        if enable_prompt_caching and model_spec.name.startswith("gemini-"):
            # TODO(validate): GEMINI-CACHE-MARKERS a Gemini 3 run reads its system prompt and tools from the cache
            logger.info("[VALIDATE GEMINI-CACHE-MARKERS] model=%s: cache breakpoints sent", model_spec.name)
        logger.info(
            "model=%s send_temperature=%s enable_prompt_caching=%s summarized_thinking=%s",
            model_spec.name,
            send_temperature,
            enable_prompt_caching,
            summarized_thinking,
        )
        config = LiteLLMRegistry.shared().config
        capacity = model_spec.capacity
        cache_ttl = get_litellm_settings().prompt_cache_ttl
        headers = dict(extra_headers or {})
        if session_id:
            # The proxy's session affinity reads the header only, never the body field.
            headers["x-litellm-session-id"] = session_id
        return cls(
            id=model_spec.name,
            api_base=config.base_url,
            api_key=config.bearer_token,
            max_tokens=capacity.max_output,
            temperature=temperature if temperature is not None else 0.7,
            top_p=None,  # type: ignore[arg-type]  # Bedrock rejects temperature + top_p; agno drops None
            send_temperature=send_temperature,
            enable_prompt_caching=enable_prompt_caching,
            cancel_event=cancel_event,
            compactor=compactor,
            cache_control={"type": "ephemeral", "ttl": cache_ttl} if cache_ttl else {"type": "ephemeral"},
            input_tokens=capacity.input_budget or None,
            extra_headers=headers,
            extra_body={"litellm_session_id": session_id} if session_id else None,
            request_params=request_params,
        )

    @staticmethod
    def supports_temperature(model_id: str) -> bool:
        """Report whether a model group accepts ``temperature``.

        Args:
            model_id: LiteLLM model group name.

        Returns:
            False for the Claude 5 family (rejected on Vertex), True otherwise.
        """
        return re.match(r"^claude-(opus|sonnet|haiku)-5(?![0-9])", model_id) is None

    @staticmethod
    def uses_cache_markers(model_id: str) -> bool:
        """Report whether a model group honours ``cache_control`` markers.

        Claude reads every marker. For Gemini 3, LiteLLM turns the leading marked block (system prompt and tools) into
        a Vertex ``cachedContent`` and ignores the newest message's marker. Gemini 4 refuses explicit caching (400).

        Args:
            model_id: LiteLLM model group name.

        Returns:
            True for Claude and Gemini 3 groups.
        """
        return model_id.startswith(("claude-", "gemini-3"))

    @staticmethod
    def wants_summarized_thinking(model_id: str) -> bool:
        """Report whether a model group must request its native thinking summarized.

        Args:
            model_id: LiteLLM model group name.

        Returns:
            True for Claude Opus 5 and Claude Fable 5, whose thinking otherwise arrives empty.
        """
        return re.match(r"^claude-(opus|fable)-5(?![0-9])", model_id) is not None

    def _raise_if_cancelled(self) -> None:
        """Refuse to start a request once the task is cancelled.

        Raises:
            RunCancelledException: If ``cancel_event`` is set; agno's run loop handles it cleanly,
                unlike ``asyncio.CancelledError``.
        """
        if self.cancel_event is not None and self.cancel_event.is_set():
            logger.warning("Model request refused after task cancellation (model=%s)", self.id)
            msg = "task cancelled before model request"
            raise RunCancelledException(msg)

    def _raise_on_refusal(self, response: Any) -> None:
        """Raise when a response or chunk ends on a provider refusal.

        Args:
            response: A litellm response or streaming chunk.

        Raises:
            ContentFilteredError: If the first choice finished with ``content_filter``: a Claude
                refusal, a Gemini safety or recitation stop, a Bedrock guardrail or Azure
                moderation. agno does not retry it and ends the run on a ``RunErrorEvent``.
        """
        choices = response.choices
        if choices and choices[0].finish_reason == "content_filter":
            msg = f"The provider's content filter stopped the response (model={self.id})."
            raise ContentFilteredError(msg)

    @staticmethod
    def error_code(exc: Exception) -> RunErrorCode | None:  # ruff: ignore[complex-structure, too-many-return-statements, too-many-branches] - one ordered case per code
        """Classify a provider failure; subclasses are matched before their parents.

        litellm erases a 529 into a 500 ``InternalServerError``, so an overload is recognised by
        its text. litellm has no class for a proxy's 402 or 403: they arrive as a bare ``APIError``
        carrying the status. A spent proxy budget is recognised by its ``budget_exceeded`` type,
        whatever status the proxy answers it with (400, 422 or 429).

        Args:
            exc: The exception a request raised.

        Returns:
            The code, or None when ``exc`` is not a provider failure.
        """
        match exc:
            case litellm.exceptions.ContentPolicyViolationError():
                return RunErrorCode.MODEL_CONTENT_FILTERED
            case litellm.exceptions.ContextWindowExceededError():
                return RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED
            case (
                litellm.exceptions.PaymentRequiredError()
                | litellm.exceptions.BudgetExceededError()
                | litellm.exceptions.APIError(status_code=HTTPStatus.PAYMENT_REQUIRED)
                | openai.APIError(body={"type": "budget_exceeded"})
            ):
                return RunErrorCode.MODEL_BUDGET_EXCEEDED
            case openai.BadRequestError() if SafeLiteLLM._is_overflow(exc):
                return RunErrorCode.MODEL_CONTEXT_LENGTH_EXCEEDED
            case openai.BadRequestError() | openai.UnprocessableEntityError():
                return RunErrorCode.MODEL_REQUEST_INVALID
            case openai.AuthenticationError():
                return RunErrorCode.MODEL_AUTHENTICATION_FAILED
            case openai.PermissionDeniedError() | litellm.exceptions.APIError(status_code=HTTPStatus.FORBIDDEN):
                return RunErrorCode.MODEL_PERMISSION_DENIED
            case openai.NotFoundError():
                return RunErrorCode.MODEL_NOT_FOUND
            case openai.RateLimitError():
                return RunErrorCode.MODEL_RATE_LIMITED
            case openai.APITimeoutError():
                return RunErrorCode.MODEL_TIMEOUT
            case MidStreamFallbackError():
                return RunErrorCode.MODEL_STREAM_INTERRUPTED
            case openai.APIError() if "overloaded" in str(exc).lower():
                return RunErrorCode.MODEL_OVERLOADED
            case openai.APIError():
                return RunErrorCode.MODEL_UNAVAILABLE
            case _:
                return None

    @staticmethod
    def _is_overflow(exc: Exception) -> bool:
        """Report whether a 400 means the prompt exceeded the context window.

        Through the proxy an overflow can arrive as a plain 400, so known provider wordings count too.

        Args:
            exc: A 400 the request raised, or the SSE error frame coded 400 that ended its stream.

        Returns:
            True for a ``ContextWindowExceededError`` or a 400 worded as an overflow.
        """
        if isinstance(exc, ContextWindowExceededError):
            return True
        text = str(exc).lower()
        return any(
            marker in text
            for marker in (
                "prompt is too long",
                "context window",
                "context_length_exceeded",
                "maximum context length",
                "input is too long",
                "too many tokens",
                "exceed context limit",
                "exceeds the maximum number of tokens",  # Gemini
                "token count exceeds",  # Gemini
            )
        )

    def _raise_classified(self, exc: Exception) -> NoReturn:
        """Re-raise a provider failure as a :class:`ModelCallError`, anything else unchanged.

        Args:
            exc: The exception a request raised.

        Raises:
            ModelCallError: When :meth:`error_code` classifies ``exc``.
            Exception: ``exc`` itself otherwise.
        """
        code = self.error_code(exc)
        if code is None:
            raise exc
        # TODO(validate): RUN-ERROR-CODE-MODEL provider failures reach RUN_ERROR as MODEL_* codes
        logger.warning(
            "[VALIDATE RUN-ERROR-CODE-MODEL] %s -> %s (model=%s): %s", type(exc).__name__, code.value, self.id, exc
        )
        raise ModelCallError(code, f"{self.id}: {exc}") from exc

    def _parse_provider_response(self, response: Any, **kwargs: Any) -> ModelResponse:
        """Parse a completion, raising on a refusal and keeping the URL citations.

        Args:
            response: The litellm completion.
            **kwargs: Forwarded to agno's parser.

        Returns:
            The parsed response.
        """
        self._raise_on_refusal(response)
        model_response = super()._parse_provider_response(response, **kwargs)
        self._report_served_model(model_response, response, streamed=False)
        citations = self._url_citations(response.choices[0].message.get("annotations"))
        if citations is not None:
            model_response.citations = citations
        return model_response

    def _parse_provider_response_delta(self, response_delta: Any) -> ModelResponse:
        """Parse a streamed chunk, noting a refusal and keeping the URL citations.

        A refusal is raised once the stream has ended (``_ainvoke_stream_once``), not here: raised
        mid-stream it left litellm's response open ("Unclosed client session").

        Args:
            response_delta: One litellm streaming chunk.

        Returns:
            The parsed delta.
        """
        try:
            self._raise_on_refusal(response_delta)
        except OutputCheckError as refusal:
            self._stream_refusal.set(refusal)
        model_response = super()._parse_provider_response_delta(response_delta)
        self._report_served_model(model_response, response_delta, streamed=True)
        if response_delta.choices:
            citations = self._url_citations(response_delta.choices[0].delta.get("annotations"))
            if citations is not None:
                model_response.citations = citations
        return model_response

    def _served_model(self, response: Any) -> ModelInfo | None:
        """Read which model group of the LiteLLM proxy answered, from its response headers or stream body.

        The proxy stamps ``x-litellm-model-group`` with the group that served the call (the
        fallback group after a fallback), read by :meth:`LiteLLMRegistry.served_route`, which falls
        back to the group the proxy's stream hook writes in the first delta when a keepalive ping
        sent the headers first. The body's ``model`` cannot be trusted: on a stream the proxy
        restamps every chunk with the requested model, fallback or not. A fallback is a served group
        other than the requested one (``self.id``).

        Args:
            response: A litellm completion or streaming chunk.

        Returns:
            The served model, or None when the response names no served group.
        """
        group, _ = LiteLLMRegistry.shared().served_route(response)
        if not group:
            return None
        return ModelInfo(name=group, requested_name=self.id if group != self.id else None)

    def _report_served_model(self, model_response: ModelResponse, response: Any, *, streamed: bool) -> None:
        """Put the served model in ``provider_data``, once per LLM call.

        agno forwards ``provider_data`` on ``RunContentEvent.model_provider_data`` (even on a
        delta with no text, so a call that only requests tools still reports its model), and the
        stream adapter labels the messages and tool calls that follow with it.

        Args:
            model_response: The parsed response or delta, updated in place.
            response: The raw litellm completion or chunk.
            streamed: Whether ``response`` is one chunk of a stream.
        """
        response_id = getattr(response, "id", None) if streamed else None
        if response_id is not None and self._model_reported_for.get() == response_id:
            return
        served = self._served_model(response)
        if served is None:
            return
        if response_id is not None:
            self._model_reported_for.set(response_id)
        model_response.provider_data = {
            **(model_response.provider_data or {}),
            ModelInfo.PROVIDER_DATA_KEY: served.model_dump(),
        }

    @staticmethod
    def _url_citations(annotations: Any) -> Citations | None:
        """Convert litellm's ``url_citation`` annotations into agno citations.

        Only absolute ``http``/``https`` URLs are kept: the front renders them as links and the
        annotations echo web content.

        Args:
            annotations: Message or delta ``annotations``, as dicts or pydantic objects.

        Returns:
            Citations with at least one URL, or None.
        """
        if not annotations:
            return None
        urls: list[UrlCitation] = []
        for annotation in annotations:
            raw = annotation.model_dump() if isinstance(annotation, BaseModel) else annotation
            url_citation = raw.get("url_citation") if isinstance(raw, dict) else None
            url = url_citation.get("url") if isinstance(url_citation, dict) else None
            if not isinstance(url, str):
                continue
            parts = urlsplit(url.strip())
            if parts.scheme.lower() in {"http", "https"} and parts.netloc:
                urls.append(UrlCitation(url=url, title=url_citation.get("title")))  # type: ignore[union-attr]
        return Citations(raw=list(annotations), urls=urls) if urls else None

    async def ainvoke(
        self,
        messages: list[Message],
        assistant_message: Message,
        response_format: dict | type[BaseModel] | None = None,
        tools: list[dict[str, Any]] | None = None,
        tool_choice: str | dict[str, Any] | None = None,
        run_response: RunOutput | None = None,
        compress_tool_results: bool = False,  # ruff: ignore[boolean-type-hint-positional-argument, boolean-default-value-positional-argument]
    ) -> ModelResponse:
        """Send one completion request, recovering an empty reply.

        Args:
            messages: Agno messages to send.
            assistant_message: The message agno fills with the reply and metrics.
            response_format: Structured-output schema.
            tools: OpenAI-format tool definitions.
            tool_choice: Forwarded to agno.
            run_response: Forwarded to agno.
            compress_tool_results: Forwarded to agno.

        Returns:
            The parsed response; for an empty reply, the continuation retry's response, or the
            empty-response notice when that is empty too.
        """
        kwargs: dict[str, Any] = {
            "response_format": response_format,
            "tools": tools,
            "tool_choice": tool_choice,
            "run_response": run_response,
            "compress_tool_results": compress_tool_results,
        }
        try:
            first = await self._ainvoke_fitting(messages, assistant_message, kwargs)
            if not self._is_empty_reply(first.content, first.tool_calls):
                return first

            logger.warning("Empty model reply, retrying with a continuation prompt (model=%s)", self.id)
            sent = await self._compacted(messages, kwargs)
            retry = await self._ainvoke_once(self._with_continuation(sent), assistant_message, kwargs)
        except Exception as exc:
            self._raise_classified(exc)
        if first.response_usage is not None:
            retry.response_usage = (
                first.response_usage if retry.response_usage is None else first.response_usage + retry.response_usage
            )
        if not self._is_empty_reply(retry.content, retry.tool_calls):
            return retry

        logger.error("Model reply still empty after continuation retry (model=%s)", self.id)
        if self._should_notify_empty(response_format):
            retry.content = self.empty_response_notice
        return retry

    async def ainvoke_stream(
        self,
        messages: list[Message],
        assistant_message: Message,
        response_format: dict | type[BaseModel] | None = None,
        tools: list[dict[str, Any]] | None = None,
        tool_choice: str | dict[str, Any] | None = None,
        run_response: RunOutput | None = None,
        compress_tool_results: bool = False,  # ruff: ignore[boolean-type-hint-positional-argument, boolean-default-value-positional-argument]
    ) -> AsyncIterator[ModelResponse]:
        """Stream one completion request, recovering an empty stream.

        Args:
            messages: Agno messages to send.
            assistant_message: The message agno fills with the reply and metrics.
            response_format: Structured-output schema.
            tools: OpenAI-format tool definitions.
            tool_choice: Forwarded to agno.
            run_response: Forwarded to agno.
            compress_tool_results: Forwarded to agno.

        Yields:
            Streamed responses. An empty stream (nothing visible reached the client) is followed by
            the continuation retry's stream, then by the empty-response notice when that is empty too.
        """
        kwargs: dict[str, Any] = {
            "response_format": response_format,
            "tools": tools,
            "tool_choice": tool_choice,
            "run_response": run_response,
            "compress_tool_results": compress_tool_results,
        }
        try:  # ruff: ignore[too-many-statements-in-try-clause] - both attempts' failures are classified
            for attempt in range(2):
                if attempt:
                    logger.warning("Empty model reply, retrying with a continuation prompt (model=%s)", self.id)
                    stream = self._ainvoke_stream_once(
                        self._with_continuation(await self._compacted(messages, kwargs)), assistant_message, kwargs
                    )
                else:
                    stream = self._ainvoke_stream_fitting(messages, assistant_message, kwargs)
                text: list[str] = []
                has_tool_calls = False
                async for chunk in stream:
                    if isinstance(chunk.content, str):
                        text.append(chunk.content)
                    has_tool_calls = has_tool_calls or bool(chunk.tool_calls)
                    yield chunk
                if not self._is_empty_reply("".join(text), has_tool_calls):
                    return
        except Exception as exc:
            self._raise_classified(exc)

        logger.error("Model reply still empty after continuation retry (model=%s)", self.id)
        if self._should_notify_empty(response_format):
            yield ModelResponse(role="assistant", content=self.empty_response_notice)

    async def _compacted(self, messages: list[Message], kwargs: dict[str, Any]) -> list[Message]:
        """Return the request's messages with the replayed history compacted, when a compactor is set.

        Args:
            messages: Agno's messages for this call; never modified.
            kwargs: The remaining ``ainvoke`` arguments.

        Returns:
            The messages to send.
        """
        if self.compactor is None:
            return messages
        return await self.compactor.view(messages, kwargs.get("tools"), kwargs.get("run_response"))

    async def _refit_after_overflow(
        self, exc: BadRequestError, messages: list[Message], kwargs: dict[str, Any]
    ) -> list[Message] | None:
        """Fold the history after the provider rejected the request as too long.

        Args:
            exc: The provider's 400.
            messages: Agno's messages for this call.
            kwargs: The remaining ``ainvoke`` arguments.

        Returns:
            The messages to resend, or None when the rejection is not an overflow or nothing folds.
        """
        if self.compactor is None or not self._is_overflow(exc):
            return None
        logger.warning("Request exceeded the context window, compacting the history and retrying (model=%s)", self.id)
        return await self.compactor.force_fold(messages, kwargs.get("tools"), kwargs.get("run_response"))

    async def _ainvoke_fitting(
        self, messages: list[Message], assistant_message: Message, kwargs: dict[str, Any]
    ) -> ModelResponse:
        """Send the compacted request, folding and resending it once if it overflows.

        Args:
            messages: Agno's messages for this call.
            assistant_message: The message agno fills with the reply and metrics.
            kwargs: The remaining ``ainvoke`` arguments.

        Returns:
            The parsed response.

        Raises:
            BadRequestError: When the rejection is not an overflow, or folding cannot help.
        """
        sent = await self._compacted(messages, kwargs)
        try:
            response = await self._ainvoke_once(sent, assistant_message, kwargs)
        except BadRequestError as exc:
            refit = await self._refit_after_overflow(exc, messages, kwargs)
            if refit is None:
                raise
            sent = refit
            response = await self._ainvoke_once(sent, assistant_message, kwargs)
        await self._observe(sent, kwargs, response.response_usage, response.provider_data)
        return response

    async def _ainvoke_stream_fitting(
        self, messages: list[Message], assistant_message: Message, kwargs: dict[str, Any]
    ) -> AsyncIterator[ModelResponse]:
        """Stream the compacted request, folding and resending it once if it overflows before output.

        Args:
            messages: Agno's messages for this call.
            assistant_message: The message agno fills with the reply and metrics.
            kwargs: The remaining ``ainvoke_stream`` arguments.

        Yields:
            Streamed responses.

        Raises:
            BadRequestError: When the rejection is not an overflow, output was already streamed, or
                folding cannot help.
        """
        sent = await self._compacted(messages, kwargs)
        usage: MessageMetrics | None = None
        provider_data: dict[str, Any] | None = None
        streamed = False
        try:
            async for chunk in self._ainvoke_stream_once(sent, assistant_message, kwargs):
                streamed = True
                usage = chunk.response_usage or usage
                provider_data = chunk.provider_data or provider_data
                yield chunk
        except BadRequestError as exc:
            refit = None if streamed else await self._refit_after_overflow(exc, messages, kwargs)
            if refit is None:
                raise
            sent = refit
            async for chunk in self._ainvoke_stream_once(sent, assistant_message, kwargs):
                usage = chunk.response_usage or usage
                provider_data = chunk.provider_data or provider_data
                yield chunk
        await self._observe(sent, kwargs, usage, provider_data)

    async def _observe(
        self,
        sent: list[Message],
        kwargs: dict[str, Any],
        usage: MessageMetrics | None,
        provider_data: dict[str, Any] | None,
    ) -> None:
        """Hand the provider's prompt size of a request to the compactor.

        Args:
            sent: The messages as sent.
            kwargs: The remaining ``ainvoke`` arguments.
            usage: The response usage; LiteLLM's ``prompt_tokens`` already counts cached tokens.
            provider_data: The response's provider data, naming the served model; a fallback's count
                is not calibrated on.
        """
        if self.compactor is None or usage is None or not usage.input_tokens:
            return
        served = (provider_data or {}).get(ModelInfo.PROVIDER_DATA_KEY)
        fallback = isinstance(served, dict) and served.get("requested_name") is not None
        await self.compactor.observe(sent, kwargs.get("tools"), usage.input_tokens, calibrate=not fallback)

    async def _ainvoke_once(
        self, messages: list[Message], assistant_message: Message, kwargs: dict[str, Any]
    ) -> ModelResponse:
        """Send one request, resending it once when :meth:`_resend` allows it.

        Args:
            messages: Agno messages to send.
            assistant_message: The message agno fills with the reply and metrics.
            kwargs: The remaining ``ainvoke`` arguments.

        Returns:
            The parsed response.

        Raises:
            APIConnectionError: When the failure is not resent (a timeout), or recurs.
            APIStatusError: Likewise, for a rejection or a server error.
            APIError: Likewise, for a status litellm has no class for (402, 403, 520).
        """
        self._raise_if_cancelled()
        try:
            return await super().ainvoke(messages, assistant_message, **kwargs)
        except (APIConnectionError, APIStatusError, litellm.exceptions.APIError) as exc:
            if not await self._resend(exc):
                raise
        self._raise_if_cancelled()
        return await super().ainvoke(messages, assistant_message, **kwargs)

    async def _ainvoke_stream_once(  # ruff: ignore[complex-structure, too-many-branches] - both attempts and the frame classification
        self, messages: list[Message], assistant_message: Message, kwargs: dict[str, Any]
    ) -> AsyncIterator[ModelResponse]:
        """Stream one request, resending it once if it fails before any output.

        Resent unchanged when the connection to the proxy drops before the first chunk, or when
        :meth:`_resend` allows it. Once the proxy has sent a keepalive ping, a failure arrives as an SSE
        error frame under a 200 and litellm reports it as such a drop; the frame's ``code`` then decides
        like an HTTP status: a timeout (408, 504) or a rejection (4xx but 429) is not resent, except a
        rejection blaming the images, resent without them; a 400 worded as an overflow is raised as a
        ``ContextWindowExceededError``, which the caller folds; a 429 or 5xx is resent after
        ``delay_between_retries``. A call that fails, or ends after a minute, logs
        what it received (:class:`StreamProgress`): the proxy cuts a call silent for 120 s, and the log
        tells whether it was silent from the start or writing text, reasoning or tool-call arguments.

        Args:
            messages: Agno messages to send.
            assistant_message: The message agno fills with the reply and metrics.
            kwargs: The remaining ``ainvoke_stream`` arguments.

        Yields:
            Streamed responses.

        Raises:
            APIConnectionError: When the failure is not resent (a timeout), output was already
                streamed, or the failure recurs.
            APIStatusError: Likewise, for a rejection or a server error.
            APIError: Likewise, for a status litellm has no class for (402, 403, 520).
            ContextWindowExceededError: When the stream ends on an overflow error frame before output.
            MidStreamFallbackError: When the stream drops after output, drops again, or ends on a
                timeout or rejection error frame.
        """
        self._raise_if_cancelled()
        progress = StreamProgress()
        self._stream_refusal.set(None)
        try:  # ruff: ignore[too-many-statements-in-try-clause] - both attempts' failures are diagnosed
            resend = False
            try:
                async for chunk in super().ainvoke_stream(messages, assistant_message, **kwargs):
                    progress.see(chunk)
                    yield chunk
            except MidStreamFallbackError as exc:
                if progress.chunks or not exc.is_pre_first_chunk:
                    raise
                # The frame's code sits on the first APIError of the chain that is not another drop wrapper:
                # litellm may wrap the drop twice, and a wrapper carries no code.
                frame = exc.__context__
                while frame is not None and (
                    not isinstance(frame, APIError) or isinstance(frame, MidStreamFallbackError)
                ):
                    frame = frame.__context__
                status = int(frame.code) if isinstance(frame, APIError) and frame.code and frame.code.isdigit() else 0
                if status in {HTTPStatus.REQUEST_TIMEOUT, HTTPStatus.GATEWAY_TIMEOUT} or (
                    HTTPStatus.BAD_REQUEST <= status < HTTPStatus.INTERNAL_SERVER_ERROR
                    and status != HTTPStatus.TOO_MANY_REQUESTS
                    and not self._should_retry_without_images(exc)
                ):
                    if isinstance(frame, APIError) and status == HTTPStatus.BAD_REQUEST and self._is_overflow(frame):
                        # TODO(validate): STREAM-OVERFLOW-FRAME an overflow frame after a keepalive is folded and resent
                        logger.warning(
                            "[VALIDATE STREAM-OVERFLOW-FRAME] Overflow frame after a keepalive, raised as an overflow "
                            "(model=%s): %s",
                            self.id,
                            frame,
                        )
                        raise ContextWindowExceededError(str(frame), exc.model, exc.llm_provider) from exc
                    # TODO(validate): STREAM-ERROR-FRAME a timeout or rejection frame after a keepalive fails once
                    logger.warning(
                        "[VALIDATE STREAM-ERROR-FRAME] Error frame %d after a keepalive, not resent (model=%s): %s",
                        status,
                        self.id,
                        exc,
                    )
                    raise
                # TODO(validate): STREAM-DROP-RETRY a stream dropped before its first chunk is resent once
                logger.warning(
                    "[VALIDATE STREAM-DROP-RETRY] Stream dropped before its first chunk, resending once (model=%s): %s",
                    self.id,
                    exc,
                )
                if status == HTTPStatus.TOO_MANY_REQUESTS or status >= HTTPStatus.INTERNAL_SERVER_ERROR:
                    # TODO(validate): STREAM-FRAME-BACKOFF a 429/5xx frame is resent after delay_between_retries
                    logger.info(
                        "[VALIDATE STREAM-FRAME-BACKOFF] Error frame %d, resending in %ss (model=%s)",
                        status,
                        self.delay_between_retries,
                        self.id,
                    )
                    await asyncio.sleep(self.delay_between_retries)
                resend = True
            except (APIConnectionError, APIStatusError, litellm.exceptions.APIError) as exc:
                if progress.chunks or not await self._resend(exc):
                    raise
                resend = True
            if resend:
                self._raise_if_cancelled()
                async for chunk in super().ainvoke_stream(messages, assistant_message, **kwargs):
                    progress.see(chunk)
                    yield chunk
        except Exception:
            logger.warning(
                "Model stream failed (model=%s, %d messages, %d characters sent): %s",
                self.id,
                len(messages),
                sum(len(str(message.content or "")) for message in messages),
                progress.summary(),
            )
            raise
        refusal = self._stream_refusal.get()
        if refusal is not None:
            self._stream_refusal.set(None)
            # TODO(validate): STREAM-REFUSAL-CLOSED a refused stream is read to its end: no "Unclosed client session"
            logger.warning("[VALIDATE STREAM-REFUSAL-CLOSED] Refused stream read to its end (model=%s)", self.id)
            raise refusal
        if progress.elapsed() >= 60:  # ruff: ignore[magic-value-comparison] - a near miss of the proxy's 120 s
            logger.info(
                "Slow model stream (model=%s, %d messages, %d characters sent): %s",
                self.id,
                len(messages),
                sum(len(str(message.content or "")) for message in messages),
                progress.summary(),
            )

    async def _resend(self, exc: APIConnectionError | APIStatusError | litellm.exceptions.APIError) -> bool:
        """Decide whether a failed request is resent once, pausing first when the failure is transient.

        A timeout (the proxy's 504 at 120 s) is never resent: the same request takes as long again.
        A rejection blaming the images is resent without them. A spent budget or a denied permission
        is not resent, whatever its status. A transient failure (connection error, 429, 5xx, including
        a 5xx litellm has no class for) is resent unchanged after ``delay_between_retries``.

        Args:
            exc: The failure of the request.

        Returns:
            True when the request is to be sent once more.
        """
        if isinstance(exc, APITimeoutError):
            # TODO(validate): NO-TIMEOUT-RESEND a request cut by the proxy timeout fails once, not 3 times in 6 min
            logger.warning(
                "[VALIDATE NO-TIMEOUT-RESEND] Request cut by the timeout, not resent (model=%s): %s", self.id, exc
            )
            return False
        if self._should_retry_without_images(exc):
            return True
        code = self.error_code(exc)
        if code in {RunErrorCode.MODEL_BUDGET_EXCEEDED, RunErrorCode.MODEL_PERMISSION_DENIED}:
            # TODO(validate): PROXY-REFUSAL-CODE a proxy 402/403 or spent budget (even a 429) is sent once, as its code
            logger.warning("[VALIDATE PROXY-REFUSAL-CODE] %s, not resent (model=%s): %s", code.value, self.id, exc)
            return False
        if (
            not isinstance(exc, APIConnectionError)
            and exc.status_code != HTTPStatus.TOO_MANY_REQUESTS
            and exc.status_code < HTTPStatus.INTERNAL_SERVER_ERROR
        ):
            return False
        if isinstance(exc, litellm.exceptions.APIError):
            # TODO(validate): UNCLASSED-5XX-RESEND a 5xx litellm has no class for (520) is resent once like a 500
            logger.warning(
                "[VALIDATE UNCLASSED-5XX-RESEND] Status %d without a litellm class, resent like a 5xx (model=%s)",
                exc.status_code,
                self.id,
            )
        logger.warning(
            "Transient model failure, resending once in %ss (model=%s): %s", self.delay_between_retries, self.id, exc
        )
        await asyncio.sleep(self.delay_between_retries)
        return True

    def _should_retry_without_images(self, exc: Exception) -> bool:
        """Decide whether a rejected request is worth resending without images, latching if so.

        A provider that cannot fetch an image URL (through the proxy this can be a 500) costs only
        the URL images; any other image rejection costs them all.

        Args:
            exc: The provider's rejection.

        Returns:
            True when the request carried image parts and the error text blames an image;
            ``drop_image_urls`` or ``drop_images`` is then set.
        """
        image_parts, url_parts = self._request_image_parts.get()
        text = str(exc).lower()
        if not image_parts or ("image" not in text and "blocked address" not in text):
            return False
        unfetchable = url_parts and any(marker in text for marker in ("fetch", "blocked address", "download"))
        logger.warning(
            "Provider rejected the request's images, retrying without %s (images=%d, by url=%d, model=%s): %s",
            "the URL images" if unfetchable else "them",
            image_parts,
            url_parts,
            self.id,
            exc,
        )
        if unfetchable:
            self.drop_image_urls = True
        else:
            self.drop_images = True
        return True

    @staticmethod
    def _is_empty_reply(content: Any, tool_calls: Any) -> bool:
        """Report whether a reply carries neither text nor a tool call.

        Args:
            content: The reply content (reasoning excluded).
            tool_calls: The reply's tool calls, or a truthy flag for a stream.

        Returns:
            True when there is nothing to show and nothing to execute.
        """
        if tool_calls:
            return False
        if isinstance(content, str):
            return not content.strip()
        return content is None

    @staticmethod
    def _with_continuation(messages: list[Message]) -> list[Message]:
        """Return the request's messages followed by Anthropic's remedy for an empty ``end_turn``.

        Agno's own list, which the run persists, is left untouched.

        Args:
            messages: The messages of the empty request.

        Returns:
            A new list ending with a continuation user message.
        """
        return [*messages, Message(role="user", content="Please continue.")]

    def _should_notify_empty(self, response_format: dict | type[BaseModel] | None) -> bool:
        """Report whether an empty reply is replaced by the notice.

        Structured-output calls (session summaries) are excluded: the notice would fail parsing.

        Args:
            response_format: The request's structured-output schema.

        Returns:
            True when a notice is configured and the call expects free text.
        """
        return self.empty_response_notice is not None and response_format is None

    @staticmethod
    def _portable_schema(node: Any, tool: str | None) -> Any:
        """Rewrite a tool's JSON schema into the subset every provider accepts.

        ``oneOf`` becomes ``anyOf`` (Kimi on Bedrock rejects ``oneOf``) and the OpenAPI ``discriminator``
        is dropped. For a discriminated union both accept the same arguments; agno still validates the
        call against the tool's own model. A ``oneOf`` beside an ``anyOf`` joins the node's ``allOf``
        as an ``anyOf`` of its own, so both unions still constrain the value. Property and definition
        names, and data values such as ``default`` or ``enum``, are kept as written.

        Args:
            node: Schema node.
            tool: Tool name, for the log of dropped keys.

        Returns:
            The rewritten copy.
        """
        if isinstance(node, list):
            return [SafeLiteLLM._portable_schema(item, tool) for item in node]
        if not isinstance(node, dict):
            return node
        out: dict[str, Any] = {}
        for key, value in node.items():
            if key == "discriminator":
                logger.debug("[VALIDATE TOOL-SCHEMA-PORTABLE] Tool %s: dropped discriminator=%r", tool, value)
            elif key in {"properties", "patternProperties", "$defs", "definitions"} and isinstance(value, dict):
                out[key] = {name: SafeLiteLLM._portable_schema(sub, tool) for name, sub in value.items()}
            elif key in {"default", "const", "enum", "examples"}:
                out[key] = value
            elif key == "oneOf" and "anyOf" in node:
                # TODO(validate): TOOL-SCHEMA-ONEOF-ALLOF a oneOf beside an anyOf reaches Kimi as an allOf member
                logger.debug(
                    "[VALIDATE TOOL-SCHEMA-ONEOF-ALLOF] Tool %s: oneOf beside an anyOf sent in allOf: %r", tool, value
                )
                out.setdefault("allOf", []).append({"anyOf": SafeLiteLLM._portable_schema(value, tool)})
            elif key == "allOf":
                # A third-party schema may hold one member without its list: the oneOf above needs the list.
                members = value if isinstance(value, list) else [value]
                out.setdefault("allOf", []).extend(SafeLiteLLM._portable_schema(members, tool))
            else:
                out["anyOf" if key == "oneOf" else key] = SafeLiteLLM._portable_schema(value, tool)
        return out

    @staticmethod
    def _gemini_schema(node: Any, tool: str | None) -> Any:  # ruff: ignore[complex-structure, too-many-branches]
        """Rewrite a portable subschema so that Gemini receives the fields it describes.

        LiteLLM sends Gemini no nested ``allOf``, and only the ``anyOf`` of a node that has one: the ``properties``
        or ``type`` beside it are lost. The members of an ``allOf`` are merged into their node, whose own keys win.
        An ``anyOf`` beside ``properties``, or beside a ``type`` when no branch has ``properties``, is dropped:
        Gemini ignores such a union. A ``required`` name with no property is dropped too, Gemini refuses it (400).

        Args:
            node: Schema node returned by ``_portable_schema``.
            tool: Tool name, for the log of dropped keys.

        Returns:
            The rewritten copy.
        """
        if isinstance(node, list):
            return [SafeLiteLLM._gemini_schema(item, tool) for item in node]
        if not isinstance(node, dict):
            return node
        # TODO(validate): TOOL-SCHEMA-GEMINI a Gemini kin fills the fields of a tool with a nested union or allOf
        dropped: list[str] = []
        merged = {key: value for key, value in node.items() if key != "allOf"}
        members = list(node.get("allOf", ()))
        for member in members:
            if not isinstance(member, dict):
                continue
            for key, value in member.items():
                kept = merged.get(key)
                if key == "allOf":
                    members.extend(value)
                elif key == "properties" and isinstance(value, dict) and isinstance(kept, dict):
                    merged[key] = {**value, **kept}
                elif key == "required" and isinstance(value, list) and isinstance(kept, list):
                    merged[key] = [*kept, *(name for name in value if name not in kept)]
                elif key not in merged:
                    merged[key] = value
                elif kept != value:
                    dropped.append(f"allOf {key}")
        properties = merged.get("properties")
        if members and properties and "$ref" in merged:
            # LiteLLM replaces a node by the target of its $ref: the merged properties would be lost.
            del merged["$ref"]
            dropped.append("allOf $ref")
        union = merged.get("anyOf")
        if "anyOf" in merged and (
            not isinstance(union, list)
            or properties
            or ("type" in merged and not any(isinstance(branch, dict) and branch.get("properties") for branch in union))
        ):
            del merged["anyOf"]
            dropped.append("anyOf")
        required = merged.get("required")
        if "required" in merged and not isinstance(required, list):
            del merged["required"]
            dropped.append("required")
        elif isinstance(required, list) and "$ref" not in merged:
            names = properties if isinstance(properties, dict) else {}
            known = [name for name in required if isinstance(name, str) and name in names]
            if len(known) < len(required):
                dropped.append(f"required {[name for name in required if name not in known]}")
                merged["required"] = known
            if not known:
                del merged["required"]
        if dropped:
            logger.debug("[VALIDATE TOOL-SCHEMA-GEMINI] Tool %s: dropped %s", tool, dropped)
        return {
            key: {name: SafeLiteLLM._gemini_schema(sub, tool) for name, sub in value.items()}
            if key in {"properties", "patternProperties", "$defs", "definitions"} and isinstance(value, dict)
            else value
            if key in {"default", "const", "enum", "examples", "required"}
            else SafeLiteLLM._gemini_schema(value, tool)
            for key, value in merged.items()
        }

    @staticmethod
    def _gemini_parameters(schema: dict[str, Any], tool: str | None) -> dict[str, Any]:
        """Rewrite a tool's whole parameters for Gemini, which refuses (400) a union at their root.

        A root union of complete objects becomes one object: the properties of every branch, and as required the
        names every branch requires. A property the branches define differently accepts each definition.

        Args:
            schema: Parameters returned by ``_portable_schema``.
            tool: Tool name, for the log of dropped keys.

        Returns:
            The parameters, as an object without a union at its root.
        """
        root = SafeLiteLLM._gemini_schema(schema, tool)
        branches = [branch for branch in root.pop("anyOf", ()) if isinstance(branch, dict)]
        root["type"] = "object"
        if not branches:
            return root
        variants: dict[str, list[Any]] = {}
        for branch in branches:
            properties = branch.get("properties")
            for name, value in properties.items() if isinstance(properties, dict) else ():
                known = variants.setdefault(name, [])
                if value not in known:
                    known.append(value)
        root["properties"] = {
            name: known[0] if len(known) == 1 else {"anyOf": known} for name, known in variants.items()
        }
        root["required"] = [name for name in variants if all(name in branch.get("required", ()) for branch in branches)]
        logger.debug("[VALIDATE TOOL-SCHEMA-GEMINI] Tool %s: %d root branches merged", tool, len(branches))
        return root

    def get_request_params(
        self,
        tools: list[dict[str, Any]] | None = None,
        response_format: dict | type[BaseModel] | None = None,
    ) -> dict[str, Any]:
        """Build the litellm kwargs, minus the parameters this model rejects.

        Args:
            tools: OpenAI-format tool definitions.
            response_format: Structured-output schema, forwarded to agno.

        Returns:
            agno's kwargs without ``temperature`` when disabled, tool definitions every provider
            accepts, and a cache marker on the last tool definition when caching is enabled.
        """
        if tools:
            portable: list[dict[str, Any]] = []
            for tool in tools:
                function = tool.get("function")
                if tool.get("type") != "function" or not isinstance(function, dict):
                    portable.append(tool)
                    continue
                # TODO(validate): TOOL-SCHEMA-PORTABLE Mistral and Kimi kins answer themselves, not via a fallback
                kept: dict[str, Any] = {}
                for key, value in function.items():
                    if key == "parameters":
                        kept[key] = self._portable_schema(value, function.get("name"))
                        if self.id.startswith("gemini-") and isinstance(kept[key], dict):
                            kept[key] = self._gemini_parameters(kept[key], function.get("name"))
                    elif key in {"name", "description", "strict"}:
                        kept[key] = value
                    else:
                        logger.debug(
                            "[VALIDATE TOOL-SCHEMA-PORTABLE] Tool %s: dropped %s=%r from the model request",
                            function.get("name"),
                            key,
                            value,
                        )
                portable.append({**tool, "function": kept})
            tools = portable
        params = super().get_request_params(tools=tools, response_format=response_format)
        if not self.send_temperature:
            params.pop("temperature", None)
        if self.enable_prompt_caching and tools:
            params["tools"] = [*tools[:-1], {**tools[-1], "cache_control": self.cache_control}]
        return params

    def _format_messages(
        self,
        messages: list[Message],
        compress_tool_results: bool = False,  # ruff: ignore[boolean-type-hint-positional-argument, boolean-default-value-positional-argument]
    ) -> list[dict[str, Any]]:
        """Format messages for LiteLLM, then apply the history, image, empty-content and size fixes.

        Args:
            messages: Agno messages; never modified.
            compress_tool_results: Forwarded to agno.

        Returns:
            Formatted messages: history opened by a note when it starts mid-exchange (agno's media
            follow-up answers a tool call, it is not a user turn), image parts replaced by a note once
            ``drop_images`` (or, for URL images, ``drop_image_urls``) is set, no empty content, tool
            results capped, the request trimmed to the input window with no tool result left without
            its call, and cache breakpoints placed when caching is enabled.
        """
        start = next((index for index, msg in enumerate(messages) if msg.from_history), None)
        if start is not None and (
            messages[start].role != "user"
            or messages[start].content == "The tool call above generated the attached media."
        ):
            note = "[Earlier messages of this conversation were omitted; the history below starts mid-exchange.]"
            lead = start
            while lead < len(messages) and messages[lead].role == "tool":
                # TODO(validate): HISTORY-ORPHAN-RESULT a history opening on tool results is sent without them
                logger.warning(
                    "[VALIDATE HISTORY-ORPHAN-RESULT] History tool result dropped, its call is not in the request: "
                    "tool_call_id=%s chars=%d (model=%s)",
                    messages[lead].tool_call_id,
                    len(str(messages[lead].content or "")),
                    self.id,
                )
                lead += 1
            messages = [*messages[:start], Message(role="user", content=note), *messages[lead:]]
        formatted = super()._format_messages(messages, compress_tool_results=compress_tool_results)
        sent = [part for msg in formatted for part in self._image_parts(msg) if not self._dropped(part)]
        self._request_image_parts.set((len(sent), sum(1 for part in sent if self._image_url(part) is not None)))

        bounded: list[dict[str, Any]] = []
        for msg in formatted:
            removed = sum(1 for part in self._image_parts(msg) if self._dropped(part))
            kept = (
                {
                    **msg,
                    "content": [
                        *(part for part in msg["content"] if not self._dropped(part)),
                        {
                            "type": "text",
                            "text": f"[{removed} image(s) removed from this message: "
                            "the model provider could not process them.]",
                        },
                    ],
                }
                if removed
                else msg
            )
            cleaned = self._strip_empty_content(kept)
            if cleaned is None:
                logger.info(
                    "Empty %s message dropped from the request (model=%s): %.100r", kept.get("role"), self.id, kept
                )
                continue
            content = cleaned.get("content")
            cap = self.max_tool_result_chars
            if cleaned.get("role") == "tool" and isinstance(content, str) and len(content) > cap:
                # Applies to history too, so a mission whose stored run holds an oversized result recovers.
                logger.warning(
                    "Tool result truncated to %d of %d characters (tool_call_id=%s, model=%s)",
                    cap,
                    len(content),
                    cleaned.get("tool_call_id"),
                    self.id,
                )
                cleaned = {
                    **cleaned,
                    "content": f"{content[:cap]}\n\n[Tool result truncated: the first {cap} of {len(content)} "
                    "characters are shown. Ask the tool for a narrower result instead of repeating the same call.]",
                }
            bounded.append(cleaned)

        # Kept above the compaction threshold so it only catches what a fold could not. Without an
        # input budget it relies on litellm's window for the model id: a no-op for an unknown one.
        spec = litellm.model_cost.get(self.id, {})
        budget = self.input_tokens or spec.get("max_input_tokens") or spec.get("max_tokens")
        if budget:
            bounded = self._fit(bounded, int(budget * 0.95))
        return self._mark_cache_breakpoints(bounded) if self.enable_prompt_caching else bounded

    def _fit(self, messages: list[dict[str, Any]], budget: int) -> list[dict[str, Any]]:
        """Drop the oldest turns until the request fits ``budget`` tokens.

        A turn is a message and the tool results after it, with agno's media follow-up: a call leaves with
        its results, which Gemini (400 "number of function response parts") and Claude require. The
        leading system messages and the newest turn are always kept, and no message is shortened.

        Args:
            messages: The formatted request.
            budget: The token budget.

        Returns:
            The request when it fits or holds one turn, else its newest turns opened by a user note.
        """
        head = next(
            (index for index, message in enumerate(messages) if message.get("role") not in {"system", "developer"}),
            len(messages),
        )
        turns: list[list[dict[str, Any]]] = []
        for message in messages[head:]:
            if turns and (
                message.get("role") == "tool" or (message.get("role") == "user" and turns[-1][-1].get("role") == "tool")
            ):
                turns[-1].append(message)
            else:
                turns.append([message])
        # One count per turn: the sum runs a few tokens high, so what is kept fits.
        sizes = [litellm.token_counter(model=self.id, messages=turn) for turn in turns]
        total = litellm.token_counter(model=self.id, messages=messages[:head]) + sum(sizes) if head else sum(sizes)
        if total <= budget:
            return messages
        note = {"role": "user", "content": "[Earlier messages were omitted to fit the context window.]"}
        spare = litellm.token_counter(model=self.id, messages=[note])
        cut = 0
        while cut < len(turns) - 1 and total + (spare if cut and turns[cut][0].get("role") != "user" else 0) > budget:
            total -= sizes[cut]
            cut += 1
        if not cut:
            return messages
        for turn in turns[:cut]:
            for message in turn:
                logger.warning(
                    "Message dropped to fit the context window (model=%s): %s call_ids=%s chars=%d",
                    self.id,
                    message.get("role"),
                    message.get("tool_call_id") or [call["id"] for call in message.get("tool_calls") or []],
                    len(str(message.get("content") or "")),
                )
        kept = [message for turn in turns[cut:] for message in turn]
        if kept[0].get("role") != "user":
            kept.insert(0, note)
            total += spare
        # TODO(validate): TRIM-WHOLE-TURNS an over-window request drops whole turns: no tool result without its call
        logger.warning(
            "[VALIDATE TRIM-WHOLE-TURNS] Context window trim applied: %d -> %d messages, %d oldest turns dropped, "
            "about %d of %d tokens (model=%s)",
            len(messages),
            head + len(kept),
            cut,
            total,
            budget,
            self.id,
        )
        return [*messages[:head], *kept]

    @staticmethod
    def _image_parts(msg: dict[str, Any]) -> list[dict[str, Any]]:
        """The ``image_url`` parts of a formatted message.

        Args:
            msg: A formatted message.

        Returns:
            Its image parts; none for string content.
        """
        content = msg.get("content")
        if not isinstance(content, list):
            return []
        return [part for part in content if isinstance(part, dict) and part.get("type") == "image_url"]

    @staticmethod
    def _image_url(part: Any) -> str | None:
        """The remote URL an image part points to.

        Args:
            part: A content part.

        Returns:
            The URL, or None for an inline (``data:``) image or any other part.
        """
        if not isinstance(part, dict) or part.get("type") != "image_url":
            return None
        image = part.get("image_url")
        url = image.get("url") if isinstance(image, dict) else image
        return url if isinstance(url, str) and not url.startswith("data:") else None

    def _dropped(self, part: Any) -> bool:
        """Whether a content part is an image this instance no longer sends.

        Args:
            part: A content part.

        Returns:
            True for any image once ``drop_images`` is set, for a URL image once ``drop_image_urls`` is.
        """
        if not isinstance(part, dict) or part.get("type") != "image_url":
            return False
        return self.drop_images or (self.drop_image_urls and self._image_url(part) is not None)

    @staticmethod
    def _strip_empty_content(msg: dict[str, Any]) -> dict[str, Any] | None:
        """Strip empty content from a formatted message, or drop the message.

        Tool messages are kept as is (a tool result may be empty). Empty text blocks are removed from
        list content; an emptied list counts as empty string content, which is removed when the
        message carries tool calls and drops the message otherwise.

        Args:
            msg: A formatted message.

        Returns:
            The (possibly copied) message, or None if it must be dropped.
        """
        if msg.get("role") == "tool":
            return msg
        content = msg.get("content")
        if isinstance(content, list):
            blocks = [
                block
                for block in content
                if not (
                    isinstance(block, dict)
                    and block.get("type") == "text"
                    and (not isinstance(block.get("text"), str) or not block["text"].strip())
                )
            ]
            if blocks:
                return {**msg, "content": blocks} if len(blocks) != len(content) else msg
            content = ""
        if isinstance(content, str) and not content.strip():
            if msg.get("tool_calls"):
                return {key: value for key, value in msg.items() if key != "content"}
            return None
        return msg

    def _mark_cache_breakpoints(self, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Place a cache marker on the system prompt and on the newest user or tool message.

        With the last tool definition's marker, three of Anthropic's four breakpoints: the whole
        prefix up to the latest turn is served from cache.

        Args:
            messages: Formatted messages.

        Returns:
            A new list; marked messages are copies.
        """
        marked = list(messages)
        for index, msg in enumerate(marked):
            if msg.get("role") == "system":
                marked[index] = {**msg, "content": self._as_cached_blocks(msg.get("content"))}
                break
        if marked:
            last = marked[-1]
            if last.get("role") == "tool":
                marked[-1] = {**last, "cache_control": self.cache_control}
            elif last.get("role") == "user":
                marked[-1] = {**last, "content": self._as_cached_blocks(last.get("content"))}
        return marked

    def _as_cached_blocks(self, content: Any) -> list[dict[str, Any]]:
        """Turn message content into blocks whose last text block carries the cache marker.

        Args:
            content: A string or a list of OpenAI-style content parts.

        Returns:
            Content blocks.
        """
        blocks: list[dict[str, Any]] = (
            [{"type": "text", "text": content}] if isinstance(content, str) else [dict(b) for b in content or []]
        )
        for block in reversed(blocks):
            if block.get("type") == "text":
                block["cache_control"] = self.cache_control
                break
        return blocks
