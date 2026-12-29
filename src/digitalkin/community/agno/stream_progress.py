"""What one streamed model call received, to tell why a call was slow or cut by the proxy."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from agno.models.message import Message
    from agno.models.response import ModelResponse


@dataclass
class StreamProgress:
    """Counts what a streamed call received and when, for a one-line diagnosis.

    The proxy cuts a call that sends nothing for 120 s: whether the call was silent from the start (a
    long prompt to read, unstreamed reasoning) or was writing text, reasoning or tool-call arguments
    tells which lever fixes it.

    Attributes:
        started: Monotonic time the call started.
        first: Seconds from the start to the first chunk; None while nothing arrived.
        last: Monotonic time of the latest chunk (the start before any).
        silence: Longest gap between two chunks seen so far.
        chunks: Chunks received.
        text: Characters of text received.
        reasoning: Characters of reasoning received.
        tools: Per tool-call index, its function name and the characters of arguments received.
        request: The messages last sent.
        received: The chunks themselves, kept for the debug log only; None when debug is off.
    """

    started: float = field(init=False)
    first: float | None = None
    last: float | None = None
    silence: float = 0.0
    chunks: int = 0
    text: int = 0
    reasoning: int = 0
    tools: dict[int, list[str | int]] = field(default_factory=dict)
    request: list[Message] = field(default_factory=list, repr=False)
    received: list[ModelResponse] | None = field(default=None, repr=False)

    def __post_init__(self) -> None:
        """Start the clock."""
        self.started = time.monotonic()

    def see(self, chunk: ModelResponse) -> None:
        """Count one received chunk.

        Args:
            chunk: The parsed chunk.
        """
        if self.received is not None:
            self.received.append(chunk)
        now = time.monotonic()
        self.silence = max(self.silence, now - (self.started if self.last is None else self.last))
        self.last = now
        if self.first is None:
            self.first = now - self.started
        self.chunks += 1
        if isinstance(chunk.content, str):
            self.text += len(chunk.content)
        if isinstance(chunk.reasoning_content, str):
            self.reasoning += len(chunk.reasoning_content)
        for call in chunk.tool_calls or []:
            function = call.get("function") or {}
            entry = self.tools.setdefault(call.get("index", 0), ["?", 0])
            if function.get("name"):
                entry[0] = function["name"]
            entry[1] = int(entry[1]) + len(function.get("arguments") or "")

    @staticmethod
    def answer(chunks: list[ModelResponse]) -> dict[str, Any]:
        """Assemble what a model answered, for the debug log.

        Args:
            chunks: The chunks of a stream, or one whole response.

        Returns:
            The text, the reasoning, the tool calls, the usage and the served model; what is absent is left out.
        """
        calls: dict[int, dict[str, str]] = {}
        answer: dict[str, Any] = {
            "text": "".join(chunk.content for chunk in chunks if isinstance(chunk.content, str)),
            "reasoning": "".join(chunk.reasoning_content or "" for chunk in chunks),
        }
        for chunk in chunks:
            for rank, call in enumerate(chunk.tool_calls or []):
                function = call.get("function") or {}
                entry = calls.setdefault(call.get("index", rank), {"name": "", "arguments": ""})
                entry["name"] = function.get("name") or entry["name"]
                entry["arguments"] += function.get("arguments") or ""
            if chunk.response_usage is not None:
                answer["usage"] = {
                    "input_tokens": chunk.response_usage.input_tokens,
                    "output_tokens": chunk.response_usage.output_tokens,
                }
            answer.update(chunk.provider_data or {})
        return {name: held for name, held in {**answer, "tool_calls": list(calls.values())}.items() if held}

    def summary(self) -> str:
        """Describe what the call received.

        Returns:
            Elapsed time, first chunk, longest silence (the current one included), and what arrived.
        """
        now = time.monotonic()
        silence = max(self.silence, now - (self.started if self.last is None else self.last))
        calls = ", ".join(f"{name} ({size} chars of arguments)" for name, size in self.tools.values())
        return (
            f"{now - self.started:.2f} s, first chunk "
            + ("never" if self.first is None else f"at {self.first:.2f} s")
            + f", longest silence {silence:.2f} s, {self.chunks} chunks, text {self.text} chars, "
            f"reasoning {self.reasoning} chars, tool calls {calls or 'none'}"
        )
