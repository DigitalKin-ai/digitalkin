"""``load_manager`` — external-execution tool that loads discovered objects into the agent.

Unlike the CRUD managers (``tools_manager``/``services_manager``/``kins_manager``, which run
in-process), ``load_manager`` is an **external-execution** tool: Agno pauses when the model
calls it, and the bound :class:`~digitalkin.community.agno.hitl.AgnoHitlRunner` runs the load
(:meth:`LoadManager.run_paused`) and auto-continues — so the loaded object is callable in the
same turn. ``tool`` loads a tool discovered via ``tools_manager`` (search / get); ``connection``
loads the allowed tools of a connection listed in the ``connection_tools`` context, restored at each later turn by
:meth:`LoadManager.restore_connections` while the run still offers it; ``unload_connection`` drops one.

Every result — the loaded confirmation, a failure, or the "unavailable"/invalid-payload guards —
goes through the same ``{output|error, metadata: {success, tool}}`` envelope as the CRUD
managers, so a caller reads ``metadata.success`` instead of pattern-matching the message text.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

from pydantic import TypeAdapter, ValidationError

from digitalkin.community.agno.toolkits.base import DkToolkit
from digitalkin.community.agno.toolkits.connection import ConnectionToolkit
from digitalkin.community.agno.toolkits.registry.loader.action import LoadActionCtx, LoadActions
from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.logger import logger
from digitalkin.models.settings.knowledge import get_knowledge_settings
from digitalkin.services.knowledge.exceptions import KnowledgeServiceError

if TYPE_CHECKING:
    from agno.agent import Agent
    from agno.run.requirement import RunRequirement
    from agno.team import Team

    from digitalkin.community.agno.toolkits.connection import ConnectionEntry
    from digitalkin.models.module import ModuleContext


class LoadManager(DkToolkit):
    """Expose ``load_manager`` — an external-execution tool that loads objects into the agent.

    The tool itself never executes: it is registered as external-execution so the run pauses
    when the model calls it. The bound :class:`AgnoHitlRunner` then invokes :meth:`run_paused`,
    which validates the paused action and runs its :meth:`LoadAction.execute`.
    """

    def __init__(self, context: ModuleContext | None = None) -> None:
        """Register the ``load_manager`` external-execution tool.

        Args:
            context: Module context; supplies ``resolve_tool`` and AG-UI notifications.
        """
        super().__init__(
            name="load_manager",
            tools=[self.load_manager],
            context=context,
            external_execution_required_tools=[self.load_manager.__name__],
            display_name="Load Manager",
        )
        # The live list the agent's tools factory splats; bound by DefaultToolkits.build.
        self._base_tools: list[Any] | None = None
        # Providers of two or more connections offered to the current run; set by offer_connections.
        self._shared_providers: frozenset[str] = frozenset()

    def display_labels(self, function_name: str, tool_args: dict[str, Any] | str | None) -> tuple[str, str | None]:  # ruff: ignore[unused-method-argument]
        """Label the loader and the load action this call selects.

        Args:
            function_name: Technical name of the called function (``load_manager``).
            tool_args: Call arguments carrying the ``action`` discriminator.

        Returns:
            ``(loader label, action label)``.
        """
        return self.display_name, self.action_label(tool_args, LoadActions)

    @property
    def tool_name(self) -> str:
        """The external tool name the runner pauses on and routes to :meth:`run_paused`."""
        return self.load_manager.__name__

    def offer_connections(self, entries: list[ConnectionEntry]) -> None:
        """List the connections this run may load in the loader's instructions, which agno reads on every run.

        Args:
            entries: The run's ``connection_tools`` entries; empty clears what an earlier run offered.
        """
        providers = [entry.provider for entry in entries]
        self._shared_providers = frozenset(provider for provider in providers if providers.count(provider) > 1)
        self.add_instructions = True
        self.instructions = (
            'Connected tools you can load for this conversation. Call load_manager with action "connection" and'
            " the connection_id before using one: its <provider>__ functions then stay loaded at later turns while"
            " the user keeps the connection on in this conversation. A connection the user switches off leaves this"
            " list and its functions disappear. Unload a connection you no longer need with action"
            ' "unload_connection".\n'
            + "\n".join(
                f"- {entry.title} ({entry.provider}, connection_id {entry.connection_id}): {entry.tool_count} tools,"
                f" e.g. {', '.join(entry.tools[:5])}"
                for entry in entries
            )
            if entries
            else None
        )

    async def restore_connections(self, entries: list[ConnectionEntry]) -> None:  # ruff: ignore[complex-structure]
        """Rebuild the connections loaded at earlier turns of this conversation, with this turn's allowed tools.

        Silent — no history message, no notification — so the tool list the model reads stays the same from turn
        to turn, and its prompt cache with it. Only a connection the run still offers comes back; one that cannot
        is skipped for this turn and kept on the mission. One the run no longer offers (switched off in the
        conversation, not ready, disconnected) is named in the loader's instructions, so the model does not look
        for its functions. A service that does not answer within ``search_timeout_s`` costs the turn its connections,
        never the message.

        Args:
            entries: The run's ``connection_tools`` entries.
        """
        if self._ctx is None or self._base_tools is None:
            return
        offered = {entry.connection_id for entry in entries}
        loaded = {tool.connection_id for tool in self._base_tools if isinstance(tool, ConnectionToolkit)}
        ids = []
        withdrawn = []
        for connection_id in await self._ctx.loaded_connection_ids():
            if connection_id in loaded:
                continue
            if connection_id in offered:
                ids.append(connection_id)
            else:
                withdrawn.append(connection_id)
                # TODO(validate): CONNECTION-WITHDRAWN-TOLD the model reads which loaded connection is gone
                logger.info(
                    "[VALIDATE CONNECTION-WITHDRAWN-TOLD] restore_connections: %s is not offered to this run, not"
                    " restored",
                    connection_id,
                )
        if withdrawn:
            # Alone when no connection is offered: the user switched off the only one.
            self.add_instructions = True
            listed = f"{self.instructions}\n" if self.instructions else ""
            self.instructions = (
                f"{listed}Loaded earlier but not available this turn (switched off by the user in this"
                f" conversation, or not ready), their functions are gone: connection_id {', '.join(withdrawn)}."
            )
        # Concurrent: one GetConnectionTools each (the stored toolset, no MCP call), on the path of every message.
        # Bounded, retries included: nothing of the run has reached the user yet.
        timeout = get_knowledge_settings().search_timeout_s
        answers = await asyncio.gather(
            *(
                asyncio.wait_for(self._ctx.knowledge.get_connection_tools(connection_id), timeout)
                for connection_id in ids
            ),
            return_exceptions=True,
        )
        for connection_id, answer in zip(ids, answers, strict=True):
            if isinstance(answer, TimeoutError):
                # TODO(validate): CONNECTION-RESTORE-BOUNDED a silent ContextService delays a message by 10 s at most
                logger.warning(
                    "[VALIDATE CONNECTION-RESTORE-BOUNDED] restore_connections: %s not restored this turn: no answer"
                    " within %s s",
                    connection_id,
                    timeout,
                )
            elif isinstance(answer, (KnowledgeServiceError, PermissionDeniedError, ValueError)):
                logger.warning("restore_connections: %s not restored this turn: %s", connection_id, answer)
            elif isinstance(answer, BaseException):
                raise answer
            elif not answer.tools:
                logger.warning("restore_connections: %s not restored this turn: no tool is allowed", connection_id)
            else:
                self._base_tools.append(
                    ConnectionToolkit(
                        answer,
                        self._ctx.knowledge,
                        ConnectionToolkit.names_in(self._base_tools),
                        shared=answer.provider in self._shared_providers,
                    )
                )

    def bind_tools(self, base_tools: list[Any]) -> None:
        """Bind the live tool list that a load appends newly-loaded tools to.

        Args:
            base_tools: The exact list the agent's ``make_tools_factory`` closes over, so an
                appended toolkit is visible on the next run.
        """
        self._base_tools = base_tools

    def bind_to(self, agent: Agent | Team) -> None:
        """Bind to the tool list the constructed agent's runs read.

        ``Agent`` copies a plain tools list, so a loader bound before construction would append
        loaded tools to a list no run sees. A tools factory keeps the binding to the list it
        closes over, so this is a no-op then.

        Args:
            agent: The constructed Agent or Team carrying this loader among its tools.
        """
        if isinstance(agent.tools, list):
            self._base_tools = agent.tools

    @staticmethod
    def find(tools: Any) -> LoadManager | None:
        """Locate the LoadManager in an agent's tools.

        Args:
            tools: ``agent.tools`` — a tools list, or a ``make_tools_factory`` callable.

        Returns:
            The first LoadManager found, or ``None`` when no loader is wired.
        """
        if callable(tools) and not isinstance(tools, list):
            tools = tools(None)
        if not isinstance(tools, list):
            return None
        return next((tool for tool in tools if isinstance(tool, LoadManager)), None)

    async def resolve_requirement(self, requirement: RunRequirement) -> bool:
        """Run a paused ``load_manager`` requirement with this loader and record its result.

        Used for sub-agents (team members, workflow step agents), whose pause Agno lifts onto the
        parent run as a requirement.

        Args:
            requirement: One requirement of the paused run.

        Returns:
            ``True`` when the requirement was a pending ``load_manager`` call and is now resolved.
        """
        tool = requirement.tool_execution
        if tool is None or not requirement.needs_external_execution or tool.tool_name != self.tool_name:
            return False
        requirement.set_external_execution_result(await self.run_paused(tool.tool_args or {}))
        return True

    async def load_manager(self, action: LoadActions) -> str:  # ruff: ignore[unused-method-argument] — schema-only stub, never run
        """Load a discovered object into the agent so it becomes usable right now.

        ``tool``: first DISCOVER a tool with ``tools_manager`` (``search``/``get``) to obtain its
        ``setup_id``, then load it here — the ONLY way to make a discovered tool callable, since the
        managers administer setups and never run them.

        ``connection``: the ``connection_tools`` context lists the user's connected apps (Linear,
        Notion…) with their tools; load one by its ``connection_id`` when the request needs it, and
        its tools become callable functions named ``<provider>__<tool>``, kept at later turns while the user keeps
        the connection on in this conversation; one switched off disappears, and loading it says so.

        ``unload_connection``: drop a loaded connection whose tools you no longer need.

        You do NOT need to ask the user, and you can call what you loaded in your very next step.

        Args:
            action: The load action — ``tool`` with a ``setup_id`` from a ``tools_manager`` search or
                get result, ``connection`` with a ``connection_id`` from the ``connection_tools`` context, or
                ``unload_connection`` with a loaded ``connection_id``.

        Returns:
            The canonical envelope; on success ``output`` names the now-callable functions, on
            failure ``error`` carries a distinct message. Check ``metadata.success``.
        """
        # Never executed: registered as external-execution, so the run pauses here and
        # AgnoHitlRunner calls run_paused() instead. Kept for a correct LLM-facing schema.
        return self._ok({"status": "pending"}, tool="load_manager")

    async def run_paused(self, tool_args: dict[str, Any]) -> str:
        """Validate a paused ``load_manager`` call and run the load (runner entry point).

        Generic over the action union: it validates the payload into a concrete
        :class:`LoadAction`, runs its :meth:`~LoadAction.execute`, and wraps the resulting
        :class:`LoadOutcome` in the canonical envelope — so a new loader is just a new
        action, no change here.

        Args:
            tool_args: The raw tool arguments from the paused call (``{"action": {...}}``, the
                flattened ``{"action": "tool", "setup_id": ...}`` or the action object as a JSON
                string, both of which some models send instead).

        Returns:
            The canonical ``{output|error, metadata}`` envelope the runner writes back as the
            tool result.
        """
        if self._ctx is None or self._base_tools is None:
            return self._fail("tool loading is unavailable in this context", tool="load")
        payload = self._nest_action(tool_args.get("action"), {k: v for k, v in tool_args.items() if k != "action"})
        try:
            if isinstance(payload, str):
                # _nest_action passes a JSON-string action through untouched: parse it as JSON,
                # like the CRUD managers, instead of refusing it as a non-object.
                # TODO(validate): LOAD-JSON-STRING-ACTION a load_manager action sent as a JSON string loads the tool
                logger.info("[VALIDATE LOAD-JSON-STRING-ACTION] load_manager action sent as a JSON string: %s", payload)
                action = TypeAdapter(LoadActions).validate_json(payload)
            else:
                action = TypeAdapter(LoadActions).validate_python(payload)
        except ValidationError:
            # Name the accepted action tags (like the CRUD managers do) so a caller that sent an
            # out-of-union action — e.g. 'service' — can self-correct, instead of getting an opaque
            # "invalid" with no enumeration.
            accepted = sorted(str(member.model_fields["action"].default) for member in self.action_members(LoadActions))
            return self._fail(f"invalid load action; accepted actions: {', '.join(accepted)}", tool="load")
        ctx = LoadActionCtx(
            context=self._ctx, base_tools=self._base_tools, notify=self._notify, shared_providers=self._shared_providers
        )
        try:
            outcome = await action.execute(ctx)
        except Exception as error:
            # execute is written never to raise, but a backend surprise (a gRPC error the action
            # didn't anticipate) must still not crash the module — the exception would otherwise
            # propagate through the HITL runner into the module run lifecycle. Fail-safe envelope.
            logger.exception("LoadManager: load failed unexpectedly")
            return self._fail(f"could not load: {type(error).__name__}: {error}", tool="load")
        if not outcome.ok:
            return self._fail(outcome.message, tool=action.action)
        return self._ok(
            {
                "status": outcome.status,
                "tool_name": outcome.tool_name,
                "loaded_functions": outcome.loaded_functions,
                "message": outcome.message,
            },
            tool=action.action,
        )
