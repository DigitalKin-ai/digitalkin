"""Framework-agnostic agent run event models.

These models define a common interface for agent execution events that can be
used across different AI frameworks (Agno, LangChain, custom agents, etc.).
"""

from __future__ import annotations

from enum import Enum, StrEnum
from typing import Any, ClassVar, Literal

from pydantic import BaseModel, Field, HttpUrl

from digitalkin.models.events.run_error_code import RunErrorCode


class AgentRunEvent(StrEnum):
    """Agent run event types."""

    RUN_STARTED = "run_started"
    RUN_CONTENT = "run_content"
    RUN_COMPLETED = "run_completed"
    RUN_ERROR = "run_error"

    SUBAGENT_STARTED = "subagent_started"
    SUBAGENT_FINISHED = "subagent_finished"
    SUBAGENT_ERROR = "subagent_error"

    REASONING_STARTED = "reasoning_started"
    REASONING_CONTENT_DELTA = "reasoning_content_delta"
    REASONING_STEP = "reasoning_step"
    REASONING_COMPLETED = "reasoning_completed"

    TEXT_MESSAGE_STARTED = "text_message_started"
    TEXT_MESSAGE_COMPLETED = "text_message_completed"

    TOOL_CALL_STARTED = "tool_call_started"
    TOOL_CALL_COMPLETED = "tool_call_completed"
    TOOL_CALL_ERROR = "tool_call_error"

    CUSTOM = "custom"


class BaseAgentRunEvent(BaseModel):
    """Base class for all agent run events."""

    event: AgentRunEvent = Field(..., description="Type of the event")
    timestamp: float | None = Field(default=None, description="Event timestamp (Unix time)")
    metadata: dict[str, Any] | None = Field(default=None, description="Additional event metadata")
    subagent_run_id: str | None = Field(
        default=None,
        description="Delegated run that produced this event; None means it belongs to the top-level agent",
    )

    class Config:
        """Pydantic configuration."""

        use_enum_values = True


class RunStartedEvent(BaseAgentRunEvent):
    """Event emitted when an agent run starts."""

    event: AgentRunEvent = Field(default=AgentRunEvent.RUN_STARTED, description="Event type")
    run_id: str | None = Field(default=None, description="Unique identifier for this run")
    thread_id: str | None = Field(default=None, description="Thread/conversation identifier")


class ModelInfo(BaseModel):
    """The LLM that produced a message, reasoning phase or tool call.

    ``name`` is the model that actually answered. Behind the LiteLLM proxy a model group can fall
    back to another one; ``requested_name`` is then the model that was asked for, and stays None
    when the requested model answered itself.
    """

    # Key under which a model reports itself in agno's ``ModelResponse.provider_data``; agno
    # forwards it on ``RunContentEvent.model_provider_data`` to the stream adapter.
    PROVIDER_DATA_KEY: ClassVar[str] = "digitalkin_model"

    name: str = Field(..., description="Model that answered")
    requested_name: str | None = Field(
        default=None, description="Model that was requested, set only when a fallback replaced it"
    )


class TextMessageStartedEvent(BaseAgentRunEvent):
    """Event emitted when a new text message sequence begins."""

    event: AgentRunEvent = Field(default=AgentRunEvent.TEXT_MESSAGE_STARTED, description="Event type")
    message_id: str = Field(..., description="Unique ID for this text message")
    name: str | None = Field(default=None, description="Author label — the sub-agent that owns this message")
    model: ModelInfo | None = Field(default=None, description="Model that wrote this message")


class TextMessageCompletedEvent(BaseAgentRunEvent):
    """Event emitted when a text message sequence ends."""

    event: AgentRunEvent = Field(default=AgentRunEvent.TEXT_MESSAGE_COMPLETED, description="Event type")
    message_id: str = Field(..., description="ID of the text message being closed")


class RunContentEvent(BaseAgentRunEvent):
    """Event emitted when the agent produces content (text, reasoning, etc.)."""

    event: AgentRunEvent = Field(default=AgentRunEvent.RUN_CONTENT, description="Event type")
    content: str | None = Field(default=None, description="Text content produced by the agent")
    reasoning_content: str | None = Field(default=None, description="Reasoning content (if extended thinking on)")
    content_type: str | None = Field(default=None, description="Type of content (text, json, etc.)")
    message_id: str | None = Field(default=None, description="ID of the parent text message")


class RunCompletedEvent(BaseAgentRunEvent):
    """Event emitted when an agent run completes successfully."""

    event: AgentRunEvent = Field(default=AgentRunEvent.RUN_COMPLETED, description="Event type")
    run_id: str | None = Field(default=None, description="Unique identifier for this run")
    final_content: str | None = Field(default=None, description="Final accumulated content")
    usage: dict[str, Any] | None = Field(default=None, description="Token usage statistics")
    message_id: str | None = Field(default=None, description="ID of the text message to close, if any")


class RunErrorEvent(BaseAgentRunEvent):
    """Event emitted when an agent run encounters an error."""

    event: AgentRunEvent = Field(default=AgentRunEvent.RUN_ERROR, description="Event type")
    error_type: RunErrorCode = Field(
        default=RunErrorCode.UNKNOWN, validate_default=True, description="Why the run failed"
    )
    content: str | None = Field(default=None, description="Error message")
    error_details: dict[str, Any] | None = Field(default=None, description="Additional error details")


class SubagentStartedEvent(BaseAgentRunEvent):
    """Event emitted when the agent delegates work to a child agent.

    ``subagent_run_id`` identifies the delegation; every event the child produces repeats it,
    which is what lets a client attribute output to its author. The name is a display label
    only and need not be unique.
    """

    event: AgentRunEvent = Field(default=AgentRunEvent.SUBAGENT_STARTED, description="Event type")
    name: str = Field(..., description="Display name of the child agent")
    parent_subagent_run_id: str | None = Field(
        default=None, description="Owning delegation when this one is itself nested"
    )
    parent_tool_call_id: str | None = Field(
        default=None, description="Tool call that spawned the child, for the agents-as-tools pattern"
    )


class SubagentFinishedEvent(BaseAgentRunEvent):
    """Event emitted when a delegated run completes."""

    event: AgentRunEvent = Field(default=AgentRunEvent.SUBAGENT_FINISHED, description="Event type")
    result: str | None = Field(default=None, description="The child agent's final content")
    outcome: Literal["suspended"] | None = Field(
        default=None, description="None means success; suspended means paused awaiting outside input (HITL)"
    )


class SubagentErrorEvent(BaseAgentRunEvent):
    """Event emitted when a delegated run fails.

    Distinct from :class:`RunErrorEvent`: one child failing does not end the parent's run.
    """

    event: AgentRunEvent = Field(default=AgentRunEvent.SUBAGENT_ERROR, description="Event type")
    message: str = Field(..., description="Error message from the child agent")
    code: RunErrorCode = Field(
        default=RunErrorCode.UNKNOWN, validate_default=True, description="Why the delegated run failed"
    )


class ReasoningStartedEvent(BaseAgentRunEvent):
    """Event emitted when a reasoning phase starts."""

    event: AgentRunEvent = Field(default=AgentRunEvent.REASONING_STARTED, description="Event type")
    reasoning_id: str | None = Field(default=None, description="Unique ID for this reasoning phase")
    model: ModelInfo | None = Field(default=None, description="Model doing the reasoning")


class ReasoningContentDeltaEvent(BaseAgentRunEvent):
    """Event emitted during extended thinking/reasoning phases."""

    event: AgentRunEvent = Field(default=AgentRunEvent.REASONING_CONTENT_DELTA, description="Event type")
    delta: str = Field(..., description="Delta of reasoning content")
    reasoning_id: str | None = Field(default=None, description="ID of the parent reasoning phase")


class ReasoningStepEvent(BaseAgentRunEvent):
    """Event emitted for intermediate reasoning steps."""

    event: AgentRunEvent = Field(default=AgentRunEvent.REASONING_STEP, description="Event type")
    delta: str = Field(..., description="Reasoning step content")
    reasoning_id: str | None = Field(default=None, description="ID of the parent reasoning phase")


class ReasoningCompletedEvent(BaseAgentRunEvent):
    """Event emitted when a reasoning phase completes."""

    event: AgentRunEvent = Field(default=AgentRunEvent.REASONING_COMPLETED, description="Event type")
    reasoning_id: str | None = Field(default=None, description="ID of the reasoning phase being closed")


class ToolInfo(BaseModel):
    """Information about a tool call.

    ``tool_name`` stays technical (LLM function name); the two ``*_display_name`` fields are the
    user-facing labels of the tool and of the called function.
    """

    tool_call_id: str | None = Field(default=None, description="Unique identifier for this tool call")
    tool_name: str | None = Field(default=None, description="Name of the tool being called")
    tool_args: dict[str, Any] | str | None = Field(default=None, description="Arguments passed to the tool")
    result: str | None = Field(default=None, description="Result returned by the tool")
    tool_display_name: str | None = Field(default=None, description="User-facing label of the tool")
    function_display_name: str | None = Field(default=None, description="User-facing label of the called function")

    @staticmethod
    def humanize(name: str) -> str:
        """Turn a technical tool or function name into a readable label.

        Args:
            name: Technical name, e.g. ``rag__search`` or ``ask_form``.

        Returns:
            The part after the last ``__``, underscores as spaces, first letter capitalized.
        """
        label = name.strip("_").rpartition("__")[2].replace("_", " ")
        return label[:1].upper() + label[1:]


class ToolCallStartedEvent(BaseAgentRunEvent):
    """Event emitted when a tool call starts."""

    event: AgentRunEvent = Field(default=AgentRunEvent.TOOL_CALL_STARTED, description="Event type")
    tool: ToolInfo | None = Field(default=None, description="Tool information")
    model: ModelInfo | None = Field(default=None, description="Model that decided the call")


class ToolCallCompletedEvent(BaseAgentRunEvent):
    """Event emitted when a tool call completes successfully."""

    event: AgentRunEvent = Field(default=AgentRunEvent.TOOL_CALL_COMPLETED, description="Event type")
    tool: ToolInfo | None = Field(default=None, description="Tool information including result")
    content: str | None = Field(default=None, description="Tool execution result content")


class ToolCallErrorEvent(BaseAgentRunEvent):
    """Event emitted when a tool call encounters an error."""

    event: AgentRunEvent = Field(default=AgentRunEvent.TOOL_CALL_ERROR, description="Event type")
    tool: ToolInfo | None = Field(default=None, description="Tool information")
    error_message: str | None = Field(default=None, description="Error message")


class CustomEvent(BaseAgentRunEvent):
    """Event emitted for application-defined custom events.

    Carries an application-specific ``name`` that discriminates the custom
    event subtype and a free-form ``value`` payload for metadata transfer.
    """

    event: AgentRunEvent = Field(default=AgentRunEvent.CUSTOM, description="Event type")
    name: str = Field(..., description="Application-defined event name (discriminator)")
    value: Any = Field(..., description="Application-defined payload")


class SourceCitation(BaseModel):
    """A source the agent used to answer; ``url``/``title`` mirror agno's ``UrlCitation``.

    ``url`` is http or https; a run keeps at most 300 characters of ``title`` and 1000 of
    ``description`` (``DIGITALKIN_AGUI_MAX_SOURCE_TITLE_CHARS`` / ``_DESCRIPTION_CHARS``).
    """

    url: HttpUrl = Field(..., description="Link to the source")
    title: str | None = Field(default=None, description="Short label of the source")
    description: str | None = Field(default=None, description="What the source supports in the answer")


class SourceCitationEvent(CustomEvent):
    """Custom event citing one source the agent used."""

    name: Literal["source_citation"] = Field(default="source_citation", description="Event name (discriminator)")
    value: SourceCitation = Field(..., description="The cited source")


class MissionTitle(BaseModel):
    """Title proposed for the current mission; an empty string is refused (``ValidationError``)."""

    title: str | None = Field(
        ..., min_length=1, description="Mission title, null when every attempt found too little context"
    )


class MissionTitleEvent(CustomEvent):
    """Custom event proposing a title for the current mission."""

    name: Literal["mission_title"] = Field(default="mission_title", description="Event name (discriminator)")
    value: MissionTitle = Field(..., description="The proposed title")
