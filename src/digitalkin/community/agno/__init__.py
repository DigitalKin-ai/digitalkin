"""Agno framework integration for DigitalKin.

Adapters, converters, and HITL helpers for building DigitalKin modules
on top of the Agno agent framework. Exports:

- :class:`AgnoStreamAdapter` — Agno streaming events → DigitalKin events.
- :class:`AguiTools` — register AG-UI client-side (frontend) tools as Agno
  external Functions.
- :class:`AgnoHitlRunner`, :class:`PausedRunStore`, :class:`PauseInfo`,
  :class:`PausedRunRecord`, :data:`HITL_STORAGE_CONFIG`,
  :class:`HitlEvents` — human-in-the-loop (HITL) runner that persists a
  paused Agno agent or team run via the module's
  :class:`~digitalkin.services.storage.StorageStrategy` and resumes it
  when the front replies with a ``ToolMessage``.
- :class:`AgUiStreamInput` — AG-UI 1.0 run input trigger; upgrades legacy
  ``binary`` attachments to 1.0 media parts.
- :class:`ToolCallMetadata`, :class:`ToolOutputMetadata` — metadata models
  for module tool calls made through the toolkit.

The package requires the optional ``agno`` dependency at import time. The modules
below are NOT exported here; import them directly::

    from digitalkin.community.agno.module_toolkit import ModuleToolkit
    from digitalkin.community.agno.agui_content import AgUiContent
    from digitalkin.community.agno.cancel_guard import CancelGuard
    from digitalkin.community.agno.db import (
        AGNO_STORAGE_CONFIG,
        AgnoCompaction,
        AgnoSession,
        StorageDb,
    )
    from digitalkin.community.agno.compaction import (
        ContextSize,
        DkCompaction,
        HistoryCompactor,
        TokenCalibration,
    )
    from digitalkin.community.agno.safe_litellm import SafeLiteLLM

- ``ModuleToolkit`` — Agno Toolkit wrapping a module's remote tools.
- ``AgUiContent`` — AG-UI user content to an Agno prompt and images, attachments included.
- ``CancelGuard`` — tool hook refusing tool calls once the task is cancelled.
- ``StorageDb`` (+ ``AgnoSession``, ``AgnoCompaction``, ``AGNO_STORAGE_CONFIG``) — Agno
  session storage over the module's StorageStrategy.
- ``HistoryCompactor``, ``DkCompaction``, ``TokenCalibration``, ``ContextSize`` — chat history compaction.
- ``SafeLiteLLM`` — Agno LiteLLM model routed through the LiteLLM proxy.

Default agent toolkits (``ChatHistoryTools``, ``UserProfileTools``, the registry
managers, ``LoadManager``, ``DefaultToolkits``, ``ModuleToolkits``, ``MediaViewerTools``)
live in :mod:`digitalkin.community.agno.toolkits`, imported separately.
"""

from digitalkin.community.agno.agno_adapter import AgnoStreamAdapter
from digitalkin.community.agno.agui_tools import AguiTools
from digitalkin.community.agno.hitl import (
    HITL_STORAGE_CONFIG,
    AgnoHitlRunner,
    HitlEvents,
    PausedRunRecord,
    PausedRunStore,
)
from digitalkin.community.agno.log_filter import ReportedToolFailureFilter
from digitalkin.community.agno.models import (
    AgUiRunInput,
    AgUiStreamInput,
    PauseInfo,
    ToolCallMetadata,
    ToolOutputMetadata,
)
from digitalkin.logger import LoggerFactory

# agno installs its handlers when it is imported (above) and only changes levels afterwards.
# ruff: disable[non-empty-init-module]
LoggerFactory.adopt_library("agno")
LoggerFactory.adopt_library("agno-team")
LoggerFactory.adopt_library("agno-workflow")
ReportedToolFailureFilter.install()
# ruff: enable[non-empty-init-module]

__all__ = [
    "HITL_STORAGE_CONFIG",
    "AgUiRunInput",
    "AgUiStreamInput",
    "AgnoHitlRunner",
    "AgnoStreamAdapter",
    "AguiTools",
    "HitlEvents",
    "PauseInfo",
    "PausedRunRecord",
    "PausedRunStore",
    "ToolCallMetadata",
    "ToolOutputMetadata",
]
