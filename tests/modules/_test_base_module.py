"""Real ``BaseModule`` harness shared by the module lifecycle tests.

Not collected (no ``test_`` prefix, no test inside). It builds real module classes with real
trigger handlers, a real ``ModuleDiscoverer`` and the real ``Default*`` services of a LOCAL
``ServicesConfig``; the only fakes a test adds are the output sink (the gateway side of
``callbacks.send_message``) and the behaviour scripted inside a hook.
"""

import inspect
import json
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar, Literal

import pytest
from google.protobuf import json_format, struct_pb2
from pydantic import BaseModel, Field

from digitalkin.core.task_manager.task_executor import TaskExecutor
from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.models.module.module import ModuleCodeModel
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.module_types import DataModel, DataTrigger, SetupModel
from digitalkin.models.module.tool_reference import ToolReference
from digitalkin.models.services.registry import ModuleInfo, RegistryModuleStatus, RegistryModuleType, SetupInfo
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.tool_module import ToolModule
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.communication import DefaultCommunication
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.services_config import ServicesConfig, ServicesStrategy
from digitalkin.utils.package_discover import ModuleDiscoverer

if TYPE_CHECKING:
    import asyncio


# Not collected; tagged like the files it serves so a marker audit of the slice finds no untagged module.
pytestmark = [pytest.mark.comp_modules]


class LcAlphaInput(DataTrigger):
    """Echo a message."""

    display_name = "Echo"
    protocol: Literal["lc_alpha"] = "lc_alpha"
    message: str = ""


class LcBetaInput(DataTrigger):
    """Double a number."""

    display_name = "Double"
    protocol: Literal["lc_beta"] = "lc_beta"
    count: int = 0


class LcInput(DataModel[LcAlphaInput | LcBetaInput]):
    """Two triggers, so a dispatch has a wrong handler to pick."""

    root: LcAlphaInput | LcBetaInput = Field(discriminator="protocol")


class LcAlphaOutput(DataTrigger):
    """Answer of ``lc_alpha``."""

    protocol: Literal["lc_alpha"] = "lc_alpha"
    result: str = ""


class LcBetaOutput(DataTrigger):
    """Answer of ``lc_beta``."""

    protocol: Literal["lc_beta"] = "lc_beta"
    total: int = 0


class LcOutput(DataModel[LcAlphaOutput | LcBetaOutput]):
    """Two outputs."""

    root: LcAlphaOutput | LcBetaOutput = Field(discriminator="protocol")


class LcSetup(SetupModel):
    """One plain, one config-only and one hidden runtime field."""

    name: str = Field(default="plain")
    timeout: int = Field(default=30, json_schema_extra={"config": True})
    internal: str = Field(default="", json_schema_extra={"ui:widget": "hidden"})


class LcToolSetup(LcSetup):
    """A setup that selects tools, as an archetype's does."""

    search: ToolReference = Field(default_factory=ToolReference)


class LcSecret(BaseModel):
    """One secret with a UI hint."""

    api_key: str = Field(default="", json_schema_extra={"ui:widget": "password"})


class LcSink:
    """Stands for the gateway side of ``send_message``: keeps every frame, in order."""

    def __init__(self, journal: list[str] | None = None, refuse: type | str | None = None) -> None:
        """Keep frames in ``sent``; ``journal`` interleaves them with the module's own events.

        Args:
            journal: Shared event list (``LcHarness.module_cls(...).journal``) to log ``send:<label>`` into.
            refuse: Frame type, or frame label, whose delivery raises, as a failing Redis write would.
        """
        self.sent: list[Any] = []
        self.refused: list[str] = []
        self.journal = journal
        self.refuse = refuse

    @classmethod
    def label(cls, frame: Any) -> str:
        """Name a frame: the code of a failure frame, the class of a setup, else the protocol.

        Returns:
            The label.
        """
        if isinstance(frame, ModuleCodeModel):
            return frame.code
        if isinstance(frame, SetupModel):
            return "setup"
        return cls.payload(frame).protocol

    @staticmethod
    def payload(frame: Any) -> Any:
        """The trigger of a frame: its ``root``, or the frame itself when it was sent without envelope.

        Returns:
            The trigger model.
        """
        return frame.root if "root" in type(frame).model_fields else frame

    async def __call__(self, frame: Any) -> None:
        """Receive one frame.

        Raises:
            ConnectionError: When the frame is of the refused type or label.
        """
        if self.refuse is not None and (
            self.label(frame) == self.refuse if isinstance(self.refuse, str) else isinstance(frame, self.refuse)
        ):
            self.refused.append(self.label(frame))
            msg = "sink refused the frame"
            raise ConnectionError(msg)
        self.sent.append(frame)
        if self.journal is not None:
            self.journal.append(f"send:{self.label(frame)}")

    def labels(self) -> list[str]:
        """Labels of every frame received, in order.

        Returns:
            The labels.
        """
        return [self.label(frame) for frame in self.sent]


class LcHarness:
    """Builds real module classes and instances."""

    ids: ClassVar[dict[str, str]] = {
        "job_id": "tasks:lc-1",
        "mission_id": "missions:lc-1",
        "setup_id": "setups:lc-1",
        "setup_version_id": "setup_versions:lc-1",
    }

    @staticmethod
    async def call(hook: Callable[..., Any], *args: Any) -> Any:
        """Run a scripted hook, plain or async.

        Returns:
            What the hook returned.
        """
        result = hook(*args)
        return await result if inspect.isawaitable(result) else result

    @staticmethod
    async def alpha(
        _handler: TriggerHandler, input_data: LcAlphaInput, _setup_data: Any, context: ModuleContext
    ) -> None:
        """Default ``lc_alpha`` behaviour: answer the message in upper case."""
        await context.callbacks.send_message(LcOutput(root=LcAlphaOutput(result=input_data.message.upper())))

    @staticmethod
    async def beta(_handler: TriggerHandler, input_data: LcBetaInput, _setup_data: Any, context: ModuleContext) -> None:
        """Default ``lc_beta`` behaviour: answer twice the count."""
        await context.callbacks.send_message(LcOutput(root=LcBetaOutput(total=input_data.count * 2)))

    @staticmethod
    def handler_cls(
        protocol_name: str,
        trigger: type[DataTrigger],
        text: str,
        body: Callable[..., Any],
        journal: list[str],
        flush: Callable[..., Any] | None,
    ) -> type[TriggerHandler]:
        """Build one real trigger handler that journals its calls.

        Returns:
            The handler class.
        """

        class LcHandler(TriggerHandler):
            protocol = protocol_name
            description = text
            input_format = trigger
            seen: ClassVar[list[tuple[Any, Any, Any]]] = []

            async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
                journal.append(f"handle:{protocol_name}")
                self.seen.append((input_data, setup_data, context))
                await LcHarness.call(body, self, input_data, setup_data, context)

            async def flush_file_history(self, context: ModuleContext) -> None:
                journal.append(f"flush:{protocol_name}")
                if flush is not None:
                    await LcHarness.call(flush, self)
                await super().flush_file_history(context)

        return LcHandler

    @classmethod
    def module_cls(
        cls,
        base: type[BaseModule] = BaseModule,
        *,
        handlers: dict[str, Callable[..., Any]] | None = None,
        initialize: Callable[..., Any] | None = None,
        cleanup: Callable[..., Any] | None = None,
        flush: Callable[..., Any] | None = None,
        discover: bool = True,
        setup: type[SetupModel] = LcSetup,
        strategies: dict[str, ServicesStrategy] | None = None,
        params: dict[str, Any] | None = None,
    ) -> type[BaseModule]:
        """Build a fresh module class with its own discoverer, handlers and LOCAL services.

        ``lc_beta`` is registered before ``lc_alpha`` and has no description, so order- and
        first-element-dependent code is exposed.

        Args:
            base: ``BaseModule``, ``ToolModule`` or ``ArchetypeModule``.
            handlers: Body per protocol, called as ``body(handler, input_data, setup_data, context)``.
            initialize: Called as ``initialize(module, setup_data)`` from ``initialize()``.
            cleanup: Called as ``cleanup(module)`` from ``cleanup()``.
            flush: Called as ``flush(handler)`` from every handler's ``flush_file_history()``.
            discover: Run ``discover()`` (built-in healthchecks, extended input model).
            setup: The module's ``setup_format``.
            strategies: ``services_config_strategies`` overrides, the way a module injects its own service.
            params: ``services_config_params`` entries added to the default (an empty cost config).

        Returns:
            The module class; ``journal`` lists its events, ``handler_classes`` its handlers by protocol.
        """
        events: list[str] = []
        bodies = {"lc_alpha": cls.alpha, "lc_beta": cls.beta, **(handlers or {})}
        own_discoverer = ModuleDiscoverer(["digitalkin.modules.triggers"])
        # The registry is a ClassVar shared by every discoverer: give this one its own.
        own_discoverer._trigger_handlers_cls = {}

        class LcModule(base[LcInput, LcOutput, setup, LcSecret]):  # type: ignore[valid-type, misc]
            name = "lifecycle_module"
            description = "Runs the lifecycle test triggers."
            setup_format = setup
            input_format = LcInput
            output_format = LcOutput
            secret_format = LcSecret
            metadata: ClassVar[dict[str, Any]] = {"module_id": "modules:lc-metadata"}
            triggers_discoverer = own_discoverer
            services_config_params: ClassVar[dict[str, Any]] = {"cost": {"config": {}}, **(params or {})}
            journal: ClassVar[list[str]] = events
            handler_classes: ClassVar[dict[str, type[TriggerHandler]]] = {}

            async def initialize(self, context: ModuleContext, setup_data: Any) -> None:
                events.append("initialize")
                if initialize is not None:
                    await LcHarness.call(initialize, self, setup_data)

            async def cleanup(self) -> None:
                events.append("cleanup")
                if cleanup is not None:
                    await LcHarness.call(cleanup, self)

        for protocol_name, trigger, text in (
            ("lc_beta", LcBetaInput, ""),
            ("lc_alpha", LcAlphaInput, "Echo a message."),
        ):
            handler = cls.handler_cls(protocol_name, trigger, text, bodies[protocol_name], events, flush)
            LcModule.handler_classes[protocol_name] = LcModule.register(handler)
        # Declared only when asked for: a module without overrides relies on ``__init_subclass__`` for its dict.
        if strategies:
            LcModule.services_config_strategies = dict(strategies)
        LcModule.services_config = ServicesConfig(LcModule.services_config_strategies, LcModule.services_config_params)
        if discover:
            LcModule.discover()
        return LcModule

    @classmethod
    def peer_communication(cls) -> ServicesStrategy:
        """A communication service whose peer is a real tool module of this process.

        ``get_module_schemas`` answers what that module publishes (``get_input_format`` /
        ``get_cost_format``) after a protobuf ``Struct`` round trip, the way ``GetModuleInput`` carries
        it; the answered class keeps every request in ``calls``.

        Returns:
            The strategy to pass as ``strategies={"communication": ...}``.
        """
        peer = cls.module_cls(ToolModule)

        class LcPeerCommunication(DefaultCommunication):
            calls: ClassVar[list[tuple[str, int, str, bool]]] = []

            async def get_module_schemas(
                self, module_address: str, module_port: int, *, module_id: str, llm_format: bool = False
            ) -> dict[str, dict]:
                self.calls.append((module_address, module_port, module_id, llm_format))
                schemas: dict[str, dict] = {}
                for key, text in (
                    ("input", await peer.get_input_format(llm_format=llm_format)),
                    ("cost", await peer.get_cost_format(llm_format=False)),
                ):
                    message = struct_pb2.Struct()
                    message.update(json.loads(text))
                    schemas[key] = json_format.MessageToDict(struct_pb2.Struct.FromString(message.SerializeToString()))
                return schemas

        return ServicesStrategy(local=LcPeerCommunication, remote=LcPeerCommunication)

    @staticmethod
    async def publish(registry: DefaultRegistry, *setup_ids: str) -> None:
        """Provision the peer tool module and one setup of it per id in a LOCAL registry."""
        registry.add_module(
            ModuleInfo(
                module_id="modules:lc-tool",
                module_type=RegistryModuleType.TOOL_MODULE,
                address="10.0.0.5",
                port=50055,
                version="2.0.0",
                module_name="modules:lc-tool",
                documentation="Peer tool.",
                status=RegistryModuleStatus.ACTIVE,
            )
        )
        for setup_id in setup_ids:
            registry.add_setup(SetupInfo(setup_id=setup_id, name=f"Tool {setup_id}", module_id="modules:lc-tool"))

    @classmethod
    def instance(cls, module_cls: type[BaseModule], **overrides: Any) -> BaseModule:
        """Instantiate ``module_cls`` the way the job manager does.

        Returns:
            The module instance.
        """
        return module_cls(**{**cls.ids, **overrides})

    @classmethod
    async def launch(
        cls, module: BaseModule, sink: LcSink, payload: dict[str, Any], setup: SetupModel | None = None
    ) -> tuple[TaskSession, "asyncio.Task[None]"]:
        """Run ``module.start`` the way the task manager does: real session, real executor, session cleanup last.

        Returns:
            The task session and the running task.
        """
        session = TaskSession(cls.ids["job_id"], cls.ids["mission_id"], module)
        task = await TaskExecutor().execute_task(
            cls.ids["job_id"],
            cls.ids["mission_id"],
            module.start(type(module).create_input_model({"root": payload}), setup or LcSetup(), sink),
            session,
            on_finalize=session.cleanup,
        )
        return session, task
