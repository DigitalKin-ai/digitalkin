"""BaseModule lifecycle on a real module: construction, model creation, dispatch, start, cancel, stop, config setup.

Every test drives a real ``BaseModule`` subclass with real trigger handlers and LOCAL ``Default*`` services
(``tests/modules/_test_base_module.py``). Only the output sink, standing for the gateway's Redis writer, is a fake.
"""

import asyncio
import gc
import logging
import weakref
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from pydantic import ValidationError
from tests.modules._test_base_module import (
    LcAlphaInput,
    LcBetaInput,
    LcHarness,
    LcSetup,
    LcSink,
    LcToolSetup,
)

from digitalkin.core.task_manager.task_session import TaskSession
from digitalkin.grpc_servers.exceptions import OperationRefusedError, PermissionDeniedError
from digitalkin.models.core.task_monitor import CancellationReason
from digitalkin.models.module.module import ModuleCodeModel, ModuleStatus
from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.module.tool_cache import ToolModuleInfo
from digitalkin.models.module.utility import HealthcheckPingInput, HealthcheckPingOutput
from digitalkin.models.services.cost import AmountLimit, QuantityLimit
from digitalkin.modules import ToolError
from digitalkin.modules._base_module import BaseModule
from digitalkin.modules.archetype_module import ArchetypeModule
from digitalkin.modules.tool_module import ToolModule
from digitalkin.modules.trigger_handler import TriggerHandler
from digitalkin.services.cost import DefaultCost
from digitalkin.services.cost.cost_strategy import CostConfig
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.storage import DefaultStorage
from digitalkin.services.storage.exceptions import StorageServiceError

pytestmark = [pytest.mark.comp_modules, pytest.mark.timeout(20)]


@pytest.fixture(autouse=True)
def _isolated_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` reads and writes ``<mission>_local_storage.json`` in the working directory."""
    monkeypatch.chdir(tmp_path)


class LcFrames:
    """Reads frames kept by a sink."""

    @staticmethod
    def wire(frame: Any) -> dict[str, Any]:
        """JSON form of a frame without its timestamp.

        Returns:
            The dumped frame.
        """
        return frame.model_dump(mode="json", exclude={"root": {"created_at"}})


@pytest.mark.unit
class TestModuleIdentity:
    """``get_module_id``: the environment wins, then the metadata, then ``unknown``."""

    @pytest.mark.parametrize(
        ("env_id", "metadata", "expected"),
        [
            ("modules:from-env", {"module_id": "modules:from-metadata"}, "modules:from-env"),
            (None, {"module_id": "modules:from-metadata"}, "modules:from-metadata"),
            ("", {"module_id": "modules:from-metadata"}, "modules:from-metadata"),
            ("modules:from-env", {}, "modules:from-env"),
            (None, {"description": "no id here"}, "unknown"),
        ],
    )
    def test_precedence(
        self, monkeypatch: pytest.MonkeyPatch, env_id: str | None, metadata: dict[str, str], expected: str
    ) -> None:
        module_cls = LcHarness.module_cls()
        module_cls.metadata = metadata
        if env_id is None:
            monkeypatch.delenv("DIGITALKIN_MODULE_ID", raising=False)
        else:
            monkeypatch.setenv("DIGITALKIN_MODULE_ID", env_id)

        assert module_cls.get_module_id() == expected


@pytest.mark.unit
class TestConstruction:
    """What ``__init__`` and ``__init_subclass__`` hand to an instance."""

    def test_context_carries_the_four_ids_and_real_local_services(self) -> None:
        module = LcHarness.instance(LcHarness.module_cls(), request_metadata={"x-task-id": "tasks:lc-1"})

        assert module.context.session.current_ids() == LcHarness.ids
        assert type(module.context.storage) is DefaultStorage
        assert type(module.context.cost) is DefaultCost
        assert type(module.context.registry) is DefaultRegistry
        assert (module.context.storage.mission_id, module.context.storage.setup_version_id) == (
            "missions:lc-1",
            "setup_versions:lc-1",
        )
        assert module.context.request_metadata.get("x-task-id") == "tasks:lc-1"
        assert module.status == ModuleStatus.CREATED
        assert module.task_session is None

    def test_stateless_services_are_shared_and_per_request_ones_are_not(self) -> None:
        """Registry and communication hold no request id: one instance per class; the rest is built per module."""
        module_cls = LcHarness.module_cls()
        first = LcHarness.instance(module_cls)
        second = LcHarness.instance(module_cls, mission_id="missions:lc-2")

        assert first.context.registry is second.context.registry
        assert first.context.communication is second.context.communication
        assert first.context.storage is not second.context.storage
        assert first.context.cost is not second.context.cost
        assert (first.context.storage.mission_id, second.context.storage.mission_id) == (
            "missions:lc-1",
            "missions:lc-2",
        )

    @pytest.mark.parametrize("base", [BaseModule, ToolModule, ArchetypeModule])
    def test_a_subclass_owns_its_service_overrides(self, base: type[BaseModule]) -> None:
        """A child inherits the parent's overrides as a copy: adding one to a child reaches no relative.

        A module that declares no strategy override gets its own empty dict, on each public base.
        """
        parent = LcHarness.module_cls(base)
        assert vars(parent)["services_config_strategies"] == {}
        assert vars(parent)["services_config_strategies"] is not vars(base).get("services_config_strategies")
        parent.services_config_strategies["storage"] = None

        class Child(parent):  # type: ignore[valid-type, misc]
            pass

        class Sibling(parent):  # type: ignore[valid-type, misc]
            pass

        Child.services_config_params["filesystem"] = {"marker": 1}
        Child.services_config_strategies["cost"] = None

        assert Child.services_config_params == {"cost": {"config": {}}, "filesystem": {"marker": 1}}
        assert parent.services_config_params == {"cost": {"config": {}}}
        assert Sibling.services_config_params == {"cost": {"config": {}}}
        assert Child.services_config_strategies == {"storage": None, "cost": None}
        assert parent.services_config_strategies == {"storage": None}
        assert Sibling.services_config_strategies == {"storage": None}

    def test_clear_shared_gives_new_instances_a_fresh_cache_and_leaves_running_ones_theirs(self) -> None:
        module_cls = LcHarness.module_cls()
        module_cls.clear_shared()
        running = LcHarness.instance(module_cls)
        peer = LcHarness.instance(module_cls)
        running.context.shared["warm"] = "client"

        assert peer.context.shared is running.context.shared

        module_cls.clear_shared()
        later = LcHarness.instance(module_cls)

        assert running.context.shared == {"warm": "client"}
        assert later.context.shared == {}
        later.context.shared["cold"] = 1
        assert "cold" not in running.context.shared

    async def test_handlers_belong_to_the_instance(self) -> None:
        """Two modules of one class get their own handler objects, and stopping one flushes only its own."""
        module_cls = LcHarness.module_cls()
        first, second = LcHarness.instance(module_cls), LcHarness.instance(module_cls)
        assert first.trigger_handlers == {}

        await asyncio.gather(first.prepare(LcSetup(), LcSink()), second.prepare(LcSetup(), LcSink()))

        assert set(first.trigger_handlers) == {
            "lc_beta",
            "lc_alpha",
            "healthcheck_ping",
            "healthcheck_services",
            "healthcheck_status",
        }
        for protocol, handler_cls in module_cls.handler_classes.items():
            (own,), (other,) = first.trigger_handlers[protocol], second.trigger_handlers[protocol]
            assert type(own) is handler_cls
            assert type(other) is handler_cls
            assert own is not other
        module_cls.journal.clear()
        await first.stop()
        assert module_cls.journal == ["cleanup", "flush:lc_beta", "flush:lc_alpha"]
        assert second.status == ModuleStatus.CREATED


@pytest.mark.validation
class TestCreateModels:
    """``create_*_model`` validate caller data against the module's declared formats."""

    @pytest.mark.parametrize(
        ("payload", "trigger", "field", "value"),
        [
            ({"protocol": "lc_beta", "count": 2**53 + 1}, LcBetaInput, "count", 2**53 + 1),
            ({"protocol": "lc_alpha", "message": "hi"}, LcAlphaInput, "message", "hi"),
        ],
    )
    def test_input_model_picks_the_trigger_named_by_the_protocol(
        self, payload: dict[str, Any], trigger: type, field: str, value: Any
    ) -> None:
        model = LcHarness.module_cls().create_input_model({"root": payload, "annotations": {"role": "user"}})

        assert type(model.root) is trigger
        assert model.root.model_dump()[field] == value
        assert model.annotations == {"role": "user"}

    def test_utility_protocols_are_accepted_only_once_discovered(self) -> None:
        """``discover()`` extends the input format with the SDK protocols; before it they are not the module's."""
        undiscovered = LcHarness.module_cls(discover=False)
        with pytest.raises(ValidationError, match="healthcheck_ping"):
            undiscovered.create_input_model({"root": {"protocol": "healthcheck_ping"}})

        model = LcHarness.module_cls().create_input_model({"root": {"protocol": "healthcheck_ping"}})
        assert type(model.root) is HealthcheckPingInput

    @pytest.mark.parametrize(
        "payload",
        [
            {"protocol": "lc_gamma"},
            {"protocol": "stream.end"},
            {"protocol": "lc_beta", "count": "many"},
            {"message": "no protocol"},
        ],
    )
    def test_input_model_refuses_what_no_trigger_declares(self, payload: dict[str, Any]) -> None:
        with pytest.raises(ValidationError):
            LcHarness.module_cls().create_input_model({"root": payload})

    def test_cost_limits_are_parsed_into_their_limit_types(self) -> None:
        model = LcHarness.module_cls().create_input_model({
            "root": {"protocol": "lc_alpha"},
            "cost_limits": [
                {"limit_type": "amount", "name": "llm", "type": "token_input", "max_value": 0.25},
                {"limit_type": "quantity", "name": "calls", "type": "api_call", "max_value": 3},
            ],
        })

        assert [type(limit) for limit in model.cost_limits] == [AmountLimit, QuantityLimit]
        assert [(limit.name, limit.max_value) for limit in model.cost_limits] == [("llm", 0.25), ("calls", 3)]

    async def test_runtime_setup_model_hides_config_fields_and_the_config_one_shows_them(self) -> None:
        """Both stay ``LcSetup`` instances; a config-only field is left out of the runtime dump, not rejected."""
        module_cls = LcHarness.module_cls()
        payload = {"name": "n", "timeout": 99, "internal": "state"}

        runtime = await module_cls.create_setup_model(payload)
        config = await module_cls.create_setup_model(payload, config_fields=True)

        assert isinstance(runtime, LcSetup)
        assert isinstance(config, LcSetup)
        assert runtime.model_dump() == {"name": "n", "internal": "state"}
        assert config.model_dump() == {"name": "n", "timeout": 99, "internal": "state"}

    @pytest.mark.parametrize(
        ("factory", "payload"),
        [
            ("create_config_setup_model", {"timeout": "soon"}),
            ("create_secret_model", {"api_key": ["not", "a", "string"]}),
            ("create_output_model", {"root": {"protocol": "lc_alpha", "total": 1, "result": 3}}),
            ("create_output_model", {"root": {"protocol": "healthcheck_ping"}}),
        ],
    )
    def test_other_factories_refuse_data_outside_their_format(self, factory: str, payload: dict[str, Any]) -> None:
        module_cls = LcHarness.module_cls()
        factories = {
            "create_config_setup_model": module_cls.create_config_setup_model,
            "create_secret_model": module_cls.create_secret_model,
            "create_output_model": module_cls.create_output_model,
        }

        with pytest.raises(ValidationError):
            factories[factory](payload)

    def test_other_factories_build_the_declared_models(self) -> None:
        module_cls = LcHarness.module_cls()

        assert module_cls.create_config_setup_model({"timeout": 60}).model_dump() == {
            "name": "plain",
            "timeout": 60,
            "internal": "",
        }
        assert module_cls.create_secret_model({"api_key": "k"}).model_dump() == {"api_key": "k"}
        assert module_cls.create_output_model({"root": {"protocol": "lc_beta", "total": 4}}).root.total == 4


@pytest.mark.contract
class TestRunDispatch:
    """``run`` validates the input and hands it to the one handler of its protocol."""

    @pytest.mark.parametrize(
        ("payload", "label", "answer"),
        [
            ({"protocol": "lc_alpha", "message": "hi"}, "lc_alpha", {"protocol": "lc_alpha", "result": "HI"}),
            ({"protocol": "lc_beta", "count": 21}, "lc_beta", {"protocol": "lc_beta", "total": 42}),
        ],
    )
    async def test_the_handler_of_the_protocol_runs_once_then_flushes(
        self, payload: dict[str, Any], label: str, answer: dict[str, Any]
    ) -> None:
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        setup = LcSetup(name="given")
        await module.prepare(setup, sink)
        module_cls.journal.clear()

        await module.run(module_cls.create_input_model({"root": payload}), setup)

        assert module_cls.journal == [f"handle:{label}", f"send:{label}", f"flush:{label}"]
        assert [LcFrames.wire(frame)["root"] for frame in sink.sent] == [answer]
        ((seen_input, seen_setup, seen_context),) = module_cls.handler_classes[label].seen
        assert seen_input.model_dump(exclude={"created_at"}) == payload
        assert seen_setup is setup
        assert seen_context is module.context
        other = "lc_beta" if label == "lc_alpha" else "lc_alpha"
        assert module_cls.handler_classes[other].seen == []

    async def test_a_plain_dict_input_is_validated_like_a_model(self) -> None:
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)
        sink = LcSink()
        await module.prepare(LcSetup(), sink)

        await module.run({"root": {"protocol": "lc_beta", "count": 4}}, LcSetup())  # type: ignore[arg-type]

        assert [LcFrames.wire(frame)["root"] for frame in sink.sent] == [{"protocol": "lc_beta", "total": 8}]

    async def test_a_utility_protocol_reaches_its_built_in_handler(self) -> None:
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)
        sink = LcSink()
        await module.prepare(LcSetup(), sink)
        module_cls.journal.clear()

        await module.run(module_cls.create_input_model({"root": {"protocol": "healthcheck_ping"}}), LcSetup())

        assert [type(LcSink.payload(frame)) for frame in sink.sent] == [HealthcheckPingOutput]
        assert module_cls.journal == []

    async def test_an_input_outside_the_format_is_refused_before_any_handler(self) -> None:
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)
        await module.prepare(LcSetup(), LcSink())
        module_cls.journal.clear()

        with pytest.raises(ValidationError):
            await module.run({"root": {"protocol": "lc_gamma"}}, LcSetup())  # type: ignore[arg-type]

        assert module_cls.journal == []

    async def test_a_protocol_without_handler_is_a_value_error(self) -> None:
        """A module that was never prepared holds no handler: the error names the protocol asked for."""
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)

        with pytest.raises(ValueError, match=r"^No handler for protocol 'lc_beta'$"):
            await module.run(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup())

    @staticmethod
    def misdeclared(calls: list[Any]) -> type[TriggerHandler]:
        """A handler registered under ``lc_alpha`` whose ``input_format`` is another trigger's.

        Returns:
            The handler class; it appends what it is handed to ``calls``.
        """

        class Misdeclared(TriggerHandler):
            protocol = "lc_alpha"
            input_format = LcBetaInput

            async def handle(self, input_data: Any, setup_data: Any, context: ModuleContext) -> None:
                calls.append(input_data)

        return Misdeclared

    async def test_a_handler_is_never_handed_an_input_its_format_does_not_declare(self) -> None:
        """The protocol matches but the handler declared another trigger: the run fails, the handler stays idle."""
        calls: list[Any] = []
        module_cls = LcHarness.module_cls()
        module_cls.triggers_discoverer._trigger_handlers_cls["lc_alpha"] = []
        module_cls.register(self.misdeclared(calls))
        module = LcHarness.instance(module_cls)
        sink = LcSink()

        await module.start(
            module_cls.create_input_model({"root": {"protocol": "lc_alpha", "message": "hi"}}), LcSetup(), sink
        )

        assert calls == []
        assert sink.labels() == ["MODULE_FAILED", "stream.end"]
        assert sink.sent[0].message.startswith("ValueError: No handler for input format ")
        assert "LcAlphaInput" in sink.sent[0].message
        assert module.status == ModuleStatus.FAILED

    async def test_among_two_handlers_of_a_protocol_the_one_declaring_the_input_runs(self) -> None:
        """Dispatch is by the input's type among the protocol's handlers, not by registration position."""
        calls: list[Any] = []
        module_cls = LcHarness.module_cls()
        module_cls.register(self.misdeclared(calls))
        module = LcHarness.instance(module_cls)
        sink = LcSink()

        await module.start(
            module_cls.create_input_model({"root": {"protocol": "lc_alpha", "message": "hi"}}), LcSetup(), sink
        )

        assert calls == []
        assert sink.labels() == ["lc_alpha", "stream.end"]
        assert sink.sent[0].root.result == "HI"
        assert len(module.trigger_handlers["lc_alpha"]) == 2

    async def test_an_input_carrying_cost_limits_runs_its_handler_under_them(self) -> None:
        """``cost_limits`` is an advertised input field: the invocation runs, and under the limits it carries.

        A quantity limit of 3 calls and an amount limit of 1.0 at 0.5 a call: the cost service the handler
        reads must already refuse a fourth call and a third paid one. Running alone is not enough, since an
        implementation that drops the limits runs too.
        """
        seen: list[tuple[bool, bool, bool, bool]] = []

        async def checks(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            cost = context.cost
            seen.append((
                await cost.check_limit("calls", 3),
                await cost.check_limit("calls", 4),
                await cost.check_limit("paid", 2),
                await cost.check_limit("paid", 3),
            ))
            await LcHarness.beta(handler, input_data, setup_data, context)

        costs = {
            "calls": CostConfig(cost_name="calls", cost_type="API_CALL", unit="call", rate=0.0),
            "paid": CostConfig(cost_name="paid", cost_type="API_CALL", unit="call", rate=0.5),
        }
        module_cls = LcHarness.module_cls(handlers={"lc_beta": checks}, params={"cost": {"config": costs}})
        module = LcHarness.instance(module_cls)
        sink = LcSink()
        model = module_cls.create_input_model({
            "root": {"protocol": "lc_beta", "count": 1},
            "cost_limits": [
                {"limit_type": "quantity", "name": "calls", "type": "api_call", "max_value": 3},
                {"limit_type": "amount", "name": "paid", "type": "api_call", "max_value": 1.0},
            ],
        })

        await module.start(model, LcSetup(), sink)

        assert seen == [(True, False, True, False)]
        assert sink.labels() == ["lc_beta", "stream.end"]
        assert module.status == ModuleStatus.STOPPED


@pytest.mark.lifecycle
class TestStartOutcomes:
    """``start`` from input to the last frame: what the consumer reads and what the task reads."""

    async def test_success_orders_initialize_handle_flush_cleanup_then_one_stream_end(self) -> None:
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)

        await module.start(
            module_cls.create_input_model({"root": {"protocol": "lc_alpha", "message": "hi"}}), LcSetup(), sink
        )

        assert module_cls.journal == [
            "initialize",
            "handle:lc_alpha",
            "send:lc_alpha",
            "flush:lc_alpha",
            "cleanup",
            "flush:lc_beta",
            "flush:lc_alpha",
            "send:stream.end",
        ]
        assert LcFrames.wire(sink.sent[-1]) == {"root": {"protocol": "stream.end"}, "annotations": {"role": "system"}}
        assert module.status == ModuleStatus.STOPPED

    @pytest.mark.parametrize(
        ("error", "frame"),
        [
            (
                RuntimeError("Client error '401' for url 'https://api.x/search?q=a&api_key=SECRET'"),
                ModuleCodeModel(
                    code="MODULE_FAILED",
                    short_description="Module execution failed",
                    message="RuntimeError: Client error '401' for url 'https://api.x/search?<redacted>'",
                ),
            ),
            (
                KeyError(),
                ModuleCodeModel(code="MODULE_FAILED", short_description="Module execution failed", message="KeyError"),
            ),
            (
                ToolError("quota hit at https://api.x/v1?api_key=SECRET, retry in 30 s", retryable=True),
                ModuleCodeModel(
                    code="MODULE_FAILED",
                    short_description="Module execution failed",
                    message="quota hit at https://api.x/v1?<redacted> retry in 30 s",
                    retryable=True,
                ),
            ),
            (
                ToolError("unknown document id 'doc-9'", retryable=False),
                ModuleCodeModel(
                    code="MODULE_FAILED",
                    short_description="Module execution failed",
                    message="unknown document id 'doc-9'",
                    retryable=False,
                ),
            ),
            (
                ToolError("upstream said nothing"),
                ModuleCodeModel(
                    code="MODULE_FAILED", short_description="Module execution failed", message="upstream said nothing"
                ),
            ),
            (
                PermissionDeniedError("mission missions:lc-1 may not read setups:other"),
                ModuleCodeModel(
                    code="PERMISSION_DENIED",
                    short_description="Permission denied",
                    message="mission missions:lc-1 may not read setups:other",
                ),
            ),
        ],
    )
    async def test_a_failing_handler_ends_on_its_failure_frame_then_stream_end(
        self, error: Exception, frame: ModuleCodeModel
    ) -> None:
        """The output sent before the failure is kept, the failure frame is exact, the module ends FAILED."""

        async def fails_after_one_output(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            await LcHarness.alpha(handler, input_data, setup_data, context)
            raise error

        module_cls = LcHarness.module_cls(handlers={"lc_alpha": fails_after_one_output})
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)

        await module.start(module_cls.create_input_model({"root": {"protocol": "lc_alpha"}}), LcSetup(), sink)

        assert sink.labels() == ["lc_alpha", frame.code, "stream.end"]
        assert sink.sent[1] == frame
        assert module_cls.journal.count("cleanup") == 1
        assert module_cls.journal.index("cleanup") > module_cls.journal.index(f"send:{frame.code}")
        assert module.status == ModuleStatus.FAILED

    @pytest.mark.security
    async def test_a_tool_error_is_logged_once_without_its_message_nor_a_traceback(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        def fails(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            msg = "quota hit, token=SECRET"
            raise ToolError(msg, retryable=True)

        module_cls = LcHarness.module_cls(handlers={"lc_beta": fails})
        module = LcHarness.instance(module_cls)

        with caplog.at_level("INFO", logger="digitalkin"):
            await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), LcSink())

        assert "SECRET" not in caplog.text
        failures = [record for record in caplog.records if record.getMessage().startswith("Module lifecycle_module")]
        assert [record.getMessage() for record in failures if record.levelname == "WARNING"] == [
            f"Module lifecycle_module failed: ToolError raised at {__file__}:{fails.__code__.co_firstlineno + 2} "
            f"in {fails.__qualname__} (retryable True)"
        ]
        assert all(record.exc_info is None for record in caplog.records)

    @pytest.mark.security
    async def test_an_unexpected_error_is_logged_with_its_frames_and_the_redacted_text_only(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The operator gets the traceback's frames; its text is the redacted one the client gets."""

        def fails(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            msg = "Client error '401' for url 'https://api.x/search?api_key=SECRET'"
            raise RuntimeError(msg)

        module_cls = LcHarness.module_cls(handlers={"lc_beta": fails})
        module = LcHarness.instance(module_cls)

        with caplog.at_level("WARNING", logger="digitalkin"):
            await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), LcSink())

        (record,) = [record for record in caplog.records if record.exc_info is not None]
        assert record.levelname == "ERROR"
        assert record.getMessage() == "Module lifecycle_module failed on an unexpected error"
        assert str(record.exc_info[1]) == "RuntimeError: Client error '401' for url 'https://api.x/search?<redacted>'"
        assert ", in fails\n" in caplog.text
        assert "SECRET" not in caplog.text

    @pytest.mark.security
    @pytest.mark.parametrize("chained", ["cause", "context"])
    async def test_the_logged_traceback_keeps_the_cause_chain_redacted(
        self, caplog: pytest.LogCaptureFixture, chained: str
    ) -> None:
        """``raise … from cause`` and a raise inside ``except`` both keep the root's type, text and frames."""

        def connect() -> None:
            msg = "db refused, password=SECRET"
            raise ConnectionError(msg)

        def fails(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            msg = "could not load the mission state"
            try:
                connect()
            except ConnectionError as cause:
                if chained == "cause":
                    raise RuntimeError(msg) from cause
                raise RuntimeError(msg)

        module_cls = LcHarness.module_cls(handlers={"lc_beta": fails})
        module = LcHarness.instance(module_cls)

        with caplog.at_level("WARNING", logger="digitalkin"):
            await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), LcSink())

        (record,) = [record for record in caplog.records if record.exc_info is not None]
        logged = record.exc_info[1]
        root = logged.__cause__ if chained == "cause" else logged.__context__
        assert str(logged) == "RuntimeError: could not load the mission state"
        assert str(root) == "ConnectionError: db refused, password=<redacted>"
        assert logged.__suppress_context__ is (chained == "cause")
        assert ", in connect\n" in caplog.text
        assert ("direct cause" if chained == "cause" else "During handling") in caplog.text
        assert "SECRET" not in caplog.text

    @pytest.mark.parametrize("path", ["run", "initialize"])
    async def test_the_logged_copy_keeps_no_frame_alive_once_start_returns(self, path: str) -> None:
        """The redacted copy carries the failure's frames: no cycle may keep them (and the task's objects) alive.

        Measured with the collector off: only reference counting frees them, as between two runs of the collector.
        Logging is off, as in the soak test: pytest's capture keeps every record, and with it the frames.
        """

        class Held:
            """An object only the failing frame refers to, like the task's session."""

        held: list[weakref.ref[Held]] = []

        def fails(*_: Any) -> None:
            marker = Held()
            held.append(weakref.ref(marker))
            msg = "boom"
            raise RuntimeError(msg)

        module_cls = (
            LcHarness.module_cls(handlers={"lc_beta": fails})
            if path == "run"
            else LcHarness.module_cls(initialize=fails)
        )
        module = LcHarness.instance(module_cls)
        logging.disable(logging.CRITICAL)
        gc.disable()
        try:
            await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), LcSink())
            assert held[0]() is None
        finally:
            gc.enable()
            logging.disable(logging.NOTSET)

    async def test_a_failure_frame_the_sink_refuses_still_ends_the_stream(self) -> None:
        """The write of ``MODULE_FAILED`` failing must not raise out of ``start`` nor skip ``stream.end``."""

        def fails(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            msg = "boom"
            raise RuntimeError(msg)

        module_cls = LcHarness.module_cls(handlers={"lc_beta": fails})
        module = LcHarness.instance(module_cls)
        sink = LcSink(refuse=ModuleCodeModel)

        await module.start(module_cls.create_input_model({"root": {"protocol": "lc_beta"}}), LcSetup(), sink)

        assert sink.labels() == ["stream.end"]
        assert module.status == ModuleStatus.FAILED


@pytest.mark.lifecycle
class TestInitFailure:
    """``initialize`` (or any ``prepare`` step) failing: one failure frame, the done callback, then the end."""

    @pytest.mark.parametrize(
        ("error", "frame"),
        [
            (
                RuntimeError("connect failed: postgres://app:SECRET@db/x?sslkey=K, client_secret=SECRET"),
                ModuleCodeModel(
                    code="MODULE_INIT_FAILED",
                    short_description="Error initializing module",
                    message="RuntimeError: connect failed: postgres://<redacted>@db/x?<redacted> "
                    "client_secret=<redacted>",
                ),
            ),
            (
                ToolError("index offline at https://api.x/v1?api_key=SECRET, retry in 30 s", retryable=True),
                ModuleCodeModel(
                    code="MODULE_INIT_FAILED",
                    short_description="Error initializing module",
                    message="index offline at https://api.x/v1?<redacted> retry in 30 s",
                    retryable=True,
                ),
            ),
            (
                PermissionDeniedError("setup setups:lc-1 is not yours"),
                ModuleCodeModel(
                    code="PERMISSION_DENIED",
                    short_description="Permission denied",
                    message="setup setups:lc-1 is not yours",
                ),
            ),
        ],
    )
    async def test_frame_then_done_callback_then_cleanup_then_stream_end(
        self, error: Exception, frame: ModuleCodeModel, caplog: pytest.LogCaptureFixture
    ) -> None:
        def refuses(module: Any, setup_data: Any) -> None:
            raise error

        module_cls = LcHarness.module_cls(initialize=refuses)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        done_args: list[Any] = []

        async def done(result: Any) -> None:
            module_cls.journal.append("done")
            done_args.append(result)
            await asyncio.sleep(0)

        with caplog.at_level("DEBUG", logger="digitalkin"):
            await module.start(
                module_cls.create_input_model({"root": {"protocol": "lc_alpha"}}), LcSetup(), sink, done_callback=done
            )

        assert module_cls.journal == ["initialize", f"send:{frame.code}", "done", "cleanup", "send:stream.end"]
        assert sink.sent[0] == frame
        assert done_args == [None]
        assert module.status == ModuleStatus.FAILED
        assert module.trigger_handlers == {}
        # One visible line per failure, never the raw exception.
        (record,) = [record for record in caplog.records if record.levelno >= logging.WARNING]
        assert "SECRET" not in caplog.text
        if isinstance(error, ToolError):
            # Written for the agent: the warning tells where it was raised, not its message, without a traceback.
            assert record.getMessage().startswith(
                f"Initialization of module lifecycle_module failed: ToolError raised at {__file__}:"
            )
            assert record.getMessage().endswith(f" in {refuses.__qualname__} (retryable True)")
            assert record.levelname == "WARNING"
            assert record.exc_info is None
        elif isinstance(error, PermissionDeniedError):
            assert record.getMessage() == (
                f"Module lifecycle_module was denied access during its initialization: PermissionDeniedError: {frame.message}"
            )
            assert record.levelname == "WARNING"
        else:
            # Unexpected: the operator gets the traceback's frames, as for a handler that raises, with the redacted
            # text.
            assert record.getMessage() == "Initialization of module lifecycle_module failed on an unexpected error"
            assert record.levelname == "ERROR"
            assert record.exc_info is not None
            assert str(record.exc_info[1]) == frame.message
            assert record.exc_info[2] is error.__traceback__

    async def test_the_agent_reads_a_refusal_whole_and_the_log_its_code(self, caplog: pytest.LogCaptureFixture) -> None:
        said = "r1: INTERNAL pr1vate is locked"

        def refuses(module: Any, setup_data: Any) -> None:
            msg = f"GetRecord failed for notes:r1: {said}"
            raise StorageServiceError(msg) from OperationRefusedError("INTERNAL", said)

        module_cls = LcHarness.module_cls(initialize=refuses)
        sink = LcSink()

        await LcHarness.instance(module_cls).start(
            module_cls.create_input_model({"root": {"protocol": "lc_alpha"}}), LcSetup(), sink
        )

        assert sink.sent[0].message == f"StorageServiceError: GetRecord failed for notes:r1: {said}"
        assert "StorageServiceError: GetRecord failed for notes:r1: [INTERNAL]" in caplog.text
        assert "pr1vate" not in caplog.text

    async def test_no_done_callback_is_needed(self) -> None:
        def refuses(module: Any, setup_data: Any) -> None:
            msg = "no index"
            raise LookupError(msg)

        module_cls = LcHarness.module_cls(initialize=refuses)
        module = LcHarness.instance(module_cls)
        sink = LcSink()

        await module.start(module_cls.create_input_model({"root": {"protocol": "lc_alpha"}}), LcSetup(), sink)

        assert sink.labels() == ["MODULE_INIT_FAILED", "stream.end"]
        assert sink.sent[0].message == "LookupError: no index"

    async def test_a_permission_frame_the_sink_refuses_still_calls_back_and_ends_the_stream(self) -> None:
        """The failure frame cannot be written (Redis down): the done callback and ``stream.end`` still come."""

        def refuses(module: Any, setup_data: Any) -> None:
            msg = "setup setups:lc-1 is not yours"
            raise PermissionDeniedError(msg)

        module_cls = LcHarness.module_cls(initialize=refuses)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal, refuse="PERMISSION_DENIED")

        async def done(result: Any) -> None:
            module_cls.journal.append("done")
            await asyncio.sleep(0)

        await module.start(
            module_cls.create_input_model({"root": {"protocol": "lc_alpha"}}), LcSetup(), sink, done_callback=done
        )

        assert sink.refused == ["PERMISSION_DENIED"]
        assert module_cls.journal == ["initialize", "done", "cleanup", "send:stream.end"]
        assert module.status == ModuleStatus.FAILED

    async def test_an_init_failure_frame_the_sink_refuses_still_ends_the_stream_of_its_task(self) -> None:
        """``start`` gives up on the write; the task's own cleanup stops the module, so the stream still ends."""

        def refuses(module: Any, setup_data: Any) -> None:
            msg = "no index"
            raise LookupError(msg)

        module_cls = LcHarness.module_cls(initialize=refuses)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal, refuse="MODULE_INIT_FAILED")

        session, task = await LcHarness.launch(module, sink, {"protocol": "lc_alpha"})
        await asyncio.wait([task])

        assert sink.refused == ["MODULE_INIT_FAILED"]
        assert module_cls.journal == ["initialize", "cleanup", "send:stream.end"]
        assert (session.status, module.status) == ("failed", ModuleStatus.FAILED)


@pytest.mark.lifecycle
@pytest.mark.concurrency
class TestCancellation:
    """A cancel delivered by the real ``TaskExecutor`` / ``TaskSession`` at each point of the run."""

    @staticmethod
    async def parked_module(
        base: type[BaseModule] = BaseModule, **hooks: Any
    ) -> tuple[Any, LcSink, Any, asyncio.Task[None]]:
        """Start a module whose handler sends one output then waits forever.

        Args:
            base: The module base class.
            **hooks: ``LcHarness.module_cls`` hooks (``cleanup``, ``flush``).

        Returns:
            The module, its sink, its session and its task, with the handler parked.
        """
        parked = asyncio.Event()

        async def waits(handler: Any, input_data: Any, setup_data: Any, context: Any) -> None:
            await LcHarness.alpha(handler, input_data, setup_data, context)
            parked.set()
            await asyncio.Event().wait()

        module_cls = LcHarness.module_cls(base, handlers={"lc_alpha": waits}, **hooks)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        session, task = await LcHarness.launch(module, sink, {"protocol": "lc_alpha", "message": "go"})
        await parked.wait()
        return module, sink, session, task

    @pytest.mark.parametrize(
        ("action", "manager_reason", "reason"),
        [
            ("cancel", None, "signal_service_cancel"),
            ("stop", None, "signal_service_stop"),
            ("", CancellationReason.SHUTDOWN, "shutdown"),
            ("", CancellationReason.TIMEOUT, "timeout"),
            ("cancel", CancellationReason.TIMEOUT, "timeout"),
            ("stop", CancellationReason.SHUTDOWN, "signal_service_stop"),
        ],
    )
    async def test_cancel_during_the_handler_ends_on_stream_cancelled_with_its_cause_then_stream_end(
        self, action: str, manager_reason: CancellationReason | None, reason: str
    ) -> None:
        module, sink, session, task = await self.parked_module()
        session.pending_signal_action = action
        if manager_reason is not None:
            session.cancellation_reason = manager_reason

        task.cancel()
        await asyncio.wait([task])

        assert sink.labels() == ["lc_alpha", "stream.cancelled", "stream.end"]
        assert LcFrames.wire(sink.sent[1]) == {
            "root": {"protocol": "stream.cancelled", "reason": reason},
            "annotations": {"role": "system"},
        }
        assert type(module).journal.count("cleanup") == 1
        assert type(module).journal.index("cleanup") < type(module).journal.index("send:stream.cancelled")
        assert module.status == ModuleStatus.STOPPED
        assert (session.status, session.cancellation_reason.value) == ("cancelled", reason)

    async def test_a_cancel_without_any_recorded_cause_reports_unknown(self) -> None:
        """Nothing told the session why: the module says ``unknown`` rather than inventing a user cancel."""
        _module, sink, _session, task = await self.parked_module()

        task.cancel()
        await asyncio.wait([task])

        assert sink.labels() == ["lc_alpha", "stream.cancelled", "stream.end"]
        assert sink.sent[1].root.reason == "unknown"

    async def test_cancel_before_the_first_step_of_a_prepared_module_still_closes_the_stream(self) -> None:
        """The task is cancelled before ``start`` runs: no handler, yet the consumer reads why and the end."""
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        await module.prepare(LcSetup(), sink)
        session, task = await LcHarness.launch(module, sink, {"protocol": "lc_alpha"})

        session.pending_signal_action = "cancel"
        task.cancel()
        await asyncio.wait([task])
        # The executor finalizes a never-started task from a done-callback: wait for its session cleanup.
        for _ in range(500):
            if session.module is None:
                break
            await asyncio.sleep(0.002)

        assert module_cls.journal == [
            "initialize",
            "cleanup",
            "flush:lc_beta",
            "flush:lc_alpha",
            "send:stream.cancelled",
            "send:stream.end",
        ]
        assert sink.sent[0].root.reason == "signal_service_cancel"
        assert module.status == ModuleStatus.STOPPED

    async def test_cancel_during_initialize_ends_the_stream_without_an_init_failure(self) -> None:
        """A cancel is not an initialization error: the consumer reads why the task stopped, then the end."""
        initializing = asyncio.Event()

        async def slow_initialize(module: Any, setup_data: Any) -> None:
            initializing.set()
            await asyncio.Event().wait()

        module_cls = LcHarness.module_cls(initialize=slow_initialize)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        session, task = await LcHarness.launch(module, sink, {"protocol": "lc_alpha", "message": "go"})
        await initializing.wait()

        session.pending_signal_action = "stop"
        task.cancel()
        await asyncio.wait([task])

        assert module_cls.journal == ["initialize", "cleanup", "send:stream.cancelled", "send:stream.end"]
        assert LcFrames.wire(sink.sent[0])["root"] == {"protocol": "stream.cancelled", "reason": "signal_service_stop"}
        assert module.trigger_handlers == {}
        assert module.status == ModuleStatus.STOPPED
        assert (session.status, session.cancellation_reason.value) == ("cancelled", "signal_service_stop")

    async def test_cleanup_of_a_cancelled_run_sees_the_module_stopping(self) -> None:
        """``cleanup()`` reads ``status`` to tell a stop from a run: it is STOPPING there, no longer CANCELLED."""
        seen: list[ModuleStatus] = []
        module, _sink, session, task = await self.parked_module(cleanup=lambda module: seen.append(module.status))
        assert module.status == ModuleStatus.CREATED

        session.pending_signal_action = "cancel"
        task.cancel()
        await asyncio.wait([task])

        assert seen == [ModuleStatus.STOPPING]
        assert module.status == ModuleStatus.STOPPED

    async def test_a_second_cancel_adds_nothing(self) -> None:
        module, sink, session, task = await self.parked_module()
        session.pending_signal_action = "cancel"
        task.cancel()
        await asyncio.wait([task])

        await module.stop("shutdown")

        assert sink.labels() == ["lc_alpha", "stream.cancelled", "stream.end"]
        assert sink.sent[1].root.reason == "signal_service_cancel"
        assert type(module).journal.count("cleanup") == 1

    async def test_cancel_landing_while_stop_runs_still_ends_the_stream(self) -> None:
        """The handler finished; the cancel arrives while ``cleanup()`` awaits: the stream must still end."""
        cleaning = asyncio.Event()

        async def slow_cleanup(module: Any) -> None:
            cleaning.set()
            await asyncio.Event().wait()

        module_cls = LcHarness.module_cls(cleanup=slow_cleanup)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        session, task = await LcHarness.launch(module, sink, {"protocol": "lc_alpha", "message": "go"})
        await cleaning.wait()

        session.pending_signal_action = "cancel"
        task.cancel()
        await asyncio.wait([task])

        assert sink.labels() == ["lc_alpha", "stream.cancelled", "stream.end"]
        assert sink.sent[1].root.reason == "signal_service_cancel"


@pytest.mark.idempotency
class TestStop:
    """``stop`` called directly: runs once, picks the cancel cause, never loses the terminator."""

    @staticmethod
    async def prepared(**hooks: Any) -> tuple[Any, LcSink]:
        """Build a prepared module with an empty journal.

        Returns:
            The module and its sink.
        """
        module_cls = LcHarness.module_cls(**hooks)
        module = LcHarness.instance(module_cls)
        sink = LcSink(module_cls.journal)
        await module.prepare(LcSetup(), sink)
        module_cls.journal.clear()
        return module, sink

    async def test_second_stop_runs_nothing_whatever_its_reason(self) -> None:
        module, _sink = await self.prepared()

        await module.stop()
        first = list(type(module).journal)
        await module.stop("shutdown")
        await module.stop()

        assert first == ["cleanup", "flush:lc_beta", "flush:lc_alpha", "send:stream.end"]
        assert type(module).journal == first
        assert module.status == ModuleStatus.STOPPED

    async def test_parked_costs_are_flushed_before_stream_end(self) -> None:
        """Once ``stream.end`` lets the backend close the run, it refuses every cost of the task."""
        module, _sink = await self.prepared()
        journal = type(module).journal
        flush = module.context.cost.flush

        async def journaled_flush() -> None:
            journal.append("cost:flush")
            await flush()

        module.context.cost.flush = journaled_flush  # type: ignore[method-assign]

        await module.stop()

        assert journal == ["cleanup", "flush:lc_beta", "flush:lc_alpha", "cost:flush", "send:stream.end"]

    async def test_a_cost_flush_that_raises_still_ends_the_stream(self) -> None:
        module, sink = await self.prepared()

        async def failing_flush() -> None:  # ruff: ignore[unused-async] - replaces the async flush
            msg = "cost service gone"
            raise RuntimeError(msg)

        module.context.cost.flush = failing_flush  # type: ignore[method-assign]

        await module.stop()

        assert sink.labels() == ["stream.end"]
        assert module.status == ModuleStatus.STOPPED

    async def test_concurrent_stops_run_cleanup_once_and_end_once(self) -> None:
        """Two callers race (the task's ``finally`` and the session cleanup): one cleanup, one ``stream.end``."""

        async def yielding_cleanup(module: Any) -> None:
            await asyncio.sleep(0)

        module, sink = await self.prepared(cleanup=yielding_cleanup)

        await asyncio.gather(module.stop(), module.stop("shutdown"))

        assert type(module).journal.count("cleanup") == 1
        assert sink.labels() == ["stream.end"]

    @pytest.mark.parametrize(
        ("status", "pending", "argument", "labels", "reason"),
        [
            (ModuleStatus.CREATED, "", None, ["stream.end"], None),
            (ModuleStatus.STOPPING, "cancel", None, ["stream.end"], None),
            (
                ModuleStatus.CREATED,
                "",
                "signal_service_cancel",
                ["stream.cancelled", "stream.end"],
                "signal_service_cancel",
            ),
            (ModuleStatus.CANCELLED, "stop", None, ["stream.cancelled", "stream.end"], "signal_service_stop"),
            (ModuleStatus.CANCELLED, "stop", "shutdown", ["stream.cancelled", "stream.end"], "shutdown"),
            (ModuleStatus.CANCELLED, "", None, ["stream.cancelled", "stream.end"], "unknown"),
        ],
    )
    async def test_cancel_cause_comes_from_the_argument_then_the_session_and_only_for_a_cancelled_module(
        self, status: ModuleStatus, pending: str, argument: str | None, labels: list[str], reason: str | None
    ) -> None:
        module, sink = await self.prepared()
        session = TaskSession("tasks:lc-1", "missions:lc-1", module)
        session.pending_signal_action = pending
        module._status = status

        await module.stop(argument)

        assert sink.labels() == labels
        if reason is not None:
            assert sink.sent[0].root.reason == reason
        assert module.status == ModuleStatus.STOPPED

    async def test_a_cancelled_module_without_session_reports_unknown(self) -> None:
        module, sink = await self.prepared()
        module._status = ModuleStatus.CANCELLED

        await module.stop()

        assert [LcFrames.wire(frame)["root"] for frame in sink.sent] == [
            {"protocol": "stream.cancelled", "reason": "unknown"},
            {"protocol": "stream.end"},
        ]

    async def test_a_module_that_was_never_prepared_cleans_up_and_emits_nothing(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Config-setup path: no output callback was installed, so there is no stream to end, and no error."""
        module_cls = LcHarness.module_cls()
        module = LcHarness.instance(module_cls)

        with caplog.at_level("INFO", logger="digitalkin"):
            await module.stop("shutdown")

        assert module_cls.journal == ["cleanup"]
        assert module.status == ModuleStatus.STOPPED
        assert [record.getMessage() for record in caplog.records if record.levelname in {"WARNING", "ERROR"}] == []

    async def test_a_failed_module_stays_failed_and_still_ends_its_stream(self) -> None:
        module, sink = await self.prepared()
        module._status = ModuleStatus.FAILED

        await module.stop()

        assert sink.labels() == ["stream.end"]
        assert module.status == ModuleStatus.FAILED

    async def test_a_flush_that_raises_does_not_cost_the_terminator(self) -> None:
        def broken_flush(handler: Any) -> None:
            msg = "storage down"
            raise ConnectionError(msg)

        module, sink = await self.prepared(flush=broken_flush)

        await module.stop()

        # Whether the other handler still flushes is not part of the contract; the terminator is.
        journal = type(module).journal
        assert journal[:2] == ["cleanup", "flush:lc_beta"]
        assert set(journal[2:-1]) <= {"flush:lc_alpha"}
        assert journal[-1] == "send:stream.end"
        assert sink.labels() == ["stream.end"]
        assert module.status == ModuleStatus.STOPPED

    @pytest.mark.parametrize(
        ("before", "after"),
        [(ModuleStatus.STOPPING, ModuleStatus.STOPPED), (ModuleStatus.FAILED, ModuleStatus.FAILED)],
    )
    async def test_a_cleanup_that_raises_keeps_the_run_outcome(
        self, before: ModuleStatus, after: ModuleStatus, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The status is what the task reads: a delivered run stays a success, a failed one stays failed."""

        def broken_cleanup(module: Any) -> None:
            msg = "pool already closed"
            raise RuntimeError(msg)

        module, _sink = await self.prepared(cleanup=broken_cleanup)
        module._status = before

        with caplog.at_level("INFO", logger="digitalkin"):
            await module.stop()

        assert module.status == after
        # The hook's error reaches the operator with its traceback, whichever path logs it.
        logged = [record for record in caplog.records if record.exc_info is not None]
        assert [(record.levelname, str(record.exc_info[1])) for record in logged] == [("ERROR", "RuntimeError: pool already closed")]

    @pytest.mark.parametrize("cancel_reason", [None, "signal_service_cancel"])
    async def test_a_cleanup_that_raises_still_ends_the_stream(self, cancel_reason: str | None) -> None:
        """``stream.end`` is the last entry of every stream, no exceptions: a module's own hook cannot remove it."""

        def broken_cleanup(module: Any) -> None:
            msg = "pool already closed"
            raise RuntimeError(msg)

        module, sink = await self.prepared(cleanup=broken_cleanup)

        await module.stop(cancel_reason)

        assert sink.labels()[-1:] == ["stream.end"]
        assert ("stream.cancelled" in sink.labels()) is (cancel_reason is not None)

    @pytest.mark.parametrize(("elapsed_ns", "warned"), [(1_000_000_000, False), (1_000_000_001, True)])
    async def test_a_cleanup_longer_than_one_second_names_the_module(
        self, elapsed_ns: int, warned: bool, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A blocking cleanup stalls the loop and the damage lands elsewhere: the culprit is named, past 1000 ms."""
        module, sink = await self.prepared()

        with (
            patch("digitalkin.modules._base_module.time") as clock,
            caplog.at_level("WARNING", logger="digitalkin"),
        ):
            clock.perf_counter_ns.side_effect = [5_000, 5_000 + elapsed_ns]
            await module.stop()

        messages = [record.getMessage() for record in caplog.records if "Cleanup of module" in record.getMessage()]
        assert len(messages) == int(warned)
        if warned:
            assert messages[0].startswith("Cleanup of module lifecycle_module took 1000 ms")
            assert "asyncio.to_thread" in messages[0]
        assert sink.labels() == ["stream.end"]


@pytest.mark.lifecycle
class TestConfigSetup:
    """``start_config_setup``: resolve tools, run the module's hook, answer the runtime setup or one failure."""

    @staticmethod
    def with_hook(base: type[BaseModule], hook: Any, **harness: Any) -> type[BaseModule]:
        """Subclass a harness module with a ``run_config_setup`` override.

        Args:
            base: The module base class.
            hook: Called as ``hook(module, context, config_setup_data)``.
            **harness: ``LcHarness.module_cls`` options (``setup``, ``strategies``).

        Returns:
            The module class.
        """

        class Configured(LcHarness.module_cls(base, **harness)):  # type: ignore[misc]
            async def run_config_setup(self, context: Any, config_setup_data: Any) -> Any:
                return await LcHarness.call(hook, self, context, config_setup_data)

        return Configured

    @staticmethod
    def stale_tool() -> ToolModuleInfo:
        """A resolved tool left by an earlier setup version.

        Returns:
            The tool info.
        """
        return ToolModuleInfo(module_id="modules:old", setup_id="setups:stale", tool_name="Old tool")

    async def test_answers_the_runtime_setup_built_from_the_hook_result(self) -> None:
        """The reply is the runtime model (config-only field hidden) of what the hook returned, sent once."""

        def hook(module: Any, context: Any, data: LcSetup) -> LcSetup:
            assert context is module.context
            assert module.status == ModuleStatus.RUNNING
            return data.model_copy(update={"internal": f"indexed:{data.name}:{data.timeout}"})

        module = LcHarness.instance(self.with_hook(BaseModule, hook))
        sink = LcSink()

        await module.start_config_setup(LcSetup(name="docs", timeout=7), sink)

        (reply,) = sink.sent
        assert isinstance(reply, LcSetup)
        assert reply.model_dump() == {"name": "docs", "internal": "indexed:docs:7"}
        assert module.context.callbacks.set_config_setup is sink
        assert module.status == ModuleStatus.STOPPING
        assert "send_message" not in vars(module.context.callbacks)

    @pytest.mark.parametrize(
        ("base", "kept"),
        [(ArchetypeModule, False), (ToolModule, True), (BaseModule, True)],
    )
    async def test_only_a_tool_composing_module_drops_inherited_resolved_tools_before_the_hook(
        self, base: type[BaseModule], kept: bool
    ) -> None:
        """A new setup version of an archetype re-resolves its tools: the hook never sees the stale ones."""
        seen: list[list[str]] = []

        def hook(module: Any, context: Any, data: LcSetup) -> LcSetup:
            seen.append(sorted(data.resolved_tools))
            return data

        module = LcHarness.instance(self.with_hook(base, hook))
        sink = LcSink()

        await module.start_config_setup(LcSetup(resolved_tools={"setups:stale": self.stale_tool()}), sink)

        assert seen == [["setups:stale"] if kept else []]
        assert sink.labels() == ["setup"]

    async def test_an_archetype_hook_finds_its_selected_tool_resolved_in_the_context(self) -> None:
        """Tools are resolved before the hook, from the live peer: stale entries are gone, the cache is installed.

        The registry and the peer's published schema (through a ``Struct``) are real; the selection enables
        one trigger, yet the cache keeps the peer's whole catalogue for agents sharing the setup.
        """
        seen: dict[str, Any] = {}

        def hook(module: Any, context: Any, data: LcToolSetup) -> LcToolSetup:
            seen["cache"] = {
                setup_id: sorted(tool.name for tool in info.tools)
                for setup_id, info in context.tool_cache.entries.items()
            }
            seen["labels"] = sorted(tool.display_name for tool in context.tool_cache.entries["setups:search"].tools)
            seen["resolved"] = sorted(data.resolved_tools)
            return data

        module = LcHarness.instance(
            self.with_hook(
                ArchetypeModule,
                hook,
                setup=LcToolSetup,
                strategies={"communication": LcHarness.peer_communication()},
            )
        )
        await LcHarness.publish(module.context.registry, "setups:search", "setups:unselected")
        before = module.context.tool_cache
        sink = LcSink()

        await module.start_config_setup(
            LcToolSetup(
                search=[{"setup_id": "setups:search", "triggers": {"lc_alpha": True}}],
                resolved_tools={"setups:stale": self.stale_tool()},
            ),
            sink,
        )

        assert seen == {
            "cache": {"setups:search": ["lc_alpha", "lc_beta"]},
            "labels": ["Double", "Echo"],
            "resolved": ["setups:search"],
        }
        assert module.context.tool_cache is not before
        assert sorted(module.context.tool_cache.entries) == ["setups:search"]
        assert type(module.context.communication).calls == [("10.0.0.5", 50055, "modules:lc-tool", True)]
        assert sink.labels() == ["setup"]
        assert module.status == ModuleStatus.STOPPING

    async def test_stopping_after_config_setup_sends_nothing_to_the_config_callback(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """No output stream was opened: ``stop`` runs the cleanup and neither ends a stream nor logs an error."""
        module = LcHarness.instance(self.with_hook(BaseModule, lambda _module, _context, data: data))
        sink = LcSink(type(module).journal)
        await module.start_config_setup(LcSetup(), sink)

        with caplog.at_level("INFO", logger="digitalkin"):
            await module.stop()

        assert type(module).journal == ["send:setup", "cleanup"]
        assert module.status == ModuleStatus.STOPPED
        assert [record.getMessage() for record in caplog.records if record.levelname in {"WARNING", "ERROR"}] == []

    async def test_a_failing_hook_answers_one_internal_frame(self) -> None:
        """Without a reply the servicer would wait out the whole config-setup timeout."""

        def hook(module: Any, context: Any, data: LcSetup) -> LcSetup:
            msg = "bucket missing"
            raise FileNotFoundError(msg)

        module = LcHarness.instance(self.with_hook(BaseModule, hook))
        sink = LcSink()

        await module.start_config_setup(LcSetup(), sink)

        assert sink.sent == [ModuleCodeModel(code="INTERNAL", message="config setup failed: bucket missing")]
        assert module.status == ModuleStatus.FAILED

    async def test_a_hook_result_that_is_not_a_valid_setup_is_a_failure_too(self) -> None:
        def hook(module: Any, context: Any, data: LcSetup) -> Any:
            return LcSetup.model_construct(name=["not", "a", "name"])

        module = LcHarness.instance(self.with_hook(BaseModule, hook))
        sink = LcSink()

        await module.start_config_setup(LcSetup(), sink)

        assert sink.labels() == ["INTERNAL"]
        assert sink.sent[0].message.startswith("config setup failed: 1 validation error for LcSetup")
        assert module.status == ModuleStatus.FAILED

    @pytest.mark.security
    async def test_the_failure_message_is_redacted(self, caplog: pytest.LogCaptureFixture) -> None:
        """Any exception's message is redacted before it leaves the module or reaches the log (frames kept)."""

        def hook(module: Any, context: Any, data: LcSetup) -> LcSetup:
            msg = "Client error '401' for url 'https://api.x/files?api_key=SECRET', Authorization: Bearer abc.def"
            raise RuntimeError(msg)

        module = LcHarness.instance(self.with_hook(BaseModule, hook))
        sink = LcSink()

        with caplog.at_level("WARNING", logger="digitalkin"):
            await module.start_config_setup(LcSetup(), sink)

        (reply,) = sink.sent
        assert "SECRET" not in reply.message
        assert "abc.def" not in reply.message
        assert reply.message.startswith("config setup failed: ")
        assert "https://api.x/files?<redacted>" in reply.message
        (record,) = [record for record in caplog.records if record.exc_info is not None]
        assert str(record.exc_info[1]) == "RuntimeError: " + reply.message.removeprefix("config setup failed: ")
        assert ", in hook\n" in caplog.text
        assert "SECRET" not in caplog.text
        assert "abc.def" not in caplog.text
