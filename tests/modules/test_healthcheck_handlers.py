"""Built-in healthcheck triggers, run through a real module: input model, dispatch, handler, output frame.

``discover()`` registers the three handlers and extends the input format with their protocols; a
healthcheck is then an ordinary invocation. The module, its context and its LOCAL services are real
(``tests/modules/_test_base_module.py``); only the clocks and the output sink are controlled.
"""

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import patch

import psutil
import pytest
from tests.modules._test_base_module import LcHarness, LcSetup, LcSink

from digitalkin.grpc_servers.utils.utility_schema_extender import UtilitySchemaExtender
from digitalkin.models.module.module import ModuleStatus
from digitalkin.models.module.utility import (
    HealthcheckPingOutput,
    HealthcheckServicesOutput,
    HealthcheckStatusOutput,
    UtilityProtocol,
    UtilityRegistry,
)
from digitalkin.models.settings.module import get_module_settings
from digitalkin.modules.triggers.healthcheck_ping_trigger import HealthcheckPingTrigger
from digitalkin.modules.triggers.healthcheck_services_trigger import HealthcheckServicesTrigger
from digitalkin.modules.triggers.healthcheck_status_trigger import HealthcheckStatusTrigger
from digitalkin.services.services_config import ServicesConfig

pytestmark = [pytest.mark.comp_modules, pytest.mark.timeout(15)]


@pytest.fixture(autouse=True)
def _isolated_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``DefaultStorage`` reads and writes ``<mission>_local_storage.json`` in the working directory."""
    monkeypatch.chdir(tmp_path)


class LcHealth:
    """Runs one healthcheck through a real module."""

    @staticmethod
    async def call(protocol: str, module: Any = None) -> tuple[Any, LcSink]:
        """Send ``protocol`` to a module (a fresh one by default) and run it to its end.

        Returns:
            The module and the sink holding its frames.
        """
        if module is None:
            module = LcHarness.instance(LcHarness.module_cls())
        sink = LcSink()
        await module.start(type(module).create_input_model({"root": {"protocol": protocol}}), LcSetup(), sink)
        return module, sink


@pytest.mark.contract
class TestBuiltinRegistration:
    """Every utility input a module advertises has a handler, and none shows up as a module trigger."""

    def test_the_built_in_triggers_are_exactly_the_three_healthchecks(self) -> None:
        assert UtilityRegistry.get_builtin_triggers() == (
            HealthcheckPingTrigger,
            HealthcheckServicesTrigger,
            HealthcheckStatusTrigger,
        )

    def test_each_advertised_utility_input_has_the_handler_of_its_protocol(self) -> None:
        """The input schema extender and the trigger registry are two lists: they must name the same protocols."""
        handled = {trigger.protocol: trigger.input_format for trigger in UtilityRegistry.get_builtin_triggers()}
        advertised = {model.model_fields["protocol"].default: model for model in UtilitySchemaExtender._input_protocols}

        assert handled == advertised
        assert all(issubclass(model, UtilityProtocol) for model in advertised.values())

    @pytest.mark.parametrize(
        ("protocol", "output"),
        [
            ("healthcheck_ping", HealthcheckPingOutput),
            ("healthcheck_services", HealthcheckServicesOutput),
            ("healthcheck_status", HealthcheckStatusOutput),
        ],
    )
    async def test_a_healthcheck_is_one_output_of_its_protocol_then_stream_end(
        self, protocol: str, output: type
    ) -> None:
        """No module handler runs, the module's own output format is not involved, the run is a success."""
        module, sink = await LcHealth.call(protocol)

        assert [type(LcSink.payload(frame)) for frame in sink.sent[:-1]] == [output]
        assert sink.labels() == [protocol, "stream.end"]
        assert [event for event in type(module).journal if event.startswith("handle:")] == []
        assert module.status == ModuleStatus.STOPPED

    @pytest.mark.parametrize("protocol", ["healthcheck_ping", "healthcheck_services", "healthcheck_status"])
    async def test_a_healthcheck_frame_validates_against_the_published_output_schema(self, protocol: str) -> None:
        """What the consumer reads is ``{"root": {"protocol": ...}}``: the format ``get_output_format`` publishes."""
        module, sink = await LcHealth.call(protocol)
        published = UtilitySchemaExtender.create_extended_output_model(type(module).output_format)

        frame = sink.sent[0].model_dump(mode="json")

        assert frame["root"]["protocol"] == protocol
        assert published.model_validate(frame).root.protocol == protocol

    def test_healthchecks_are_hidden_from_the_module_s_own_trigger_list(self) -> None:
        module_cls = LcHarness.module_cls()
        discoverer = module_cls.triggers_discoverer

        assert discoverer.get_registered_protocols_with_info(exclude_utility=True) == {
            "lc_beta": "lc_beta",
            "lc_alpha": "Echo a message.",
        }
        assert set(discoverer.get_registered_protocols_with_info()) == {
            "lc_beta",
            "lc_alpha",
            "healthcheck_ping",
            "healthcheck_services",
            "healthcheck_status",
        }


@pytest.mark.unit
class TestPing:
    """``healthcheck_ping`` answers ``pong`` with the time elapsed since its handler was built."""

    @staticmethod
    async def pong_after(
        monkeypatch: pytest.MonkeyPatch, built_at: datetime, elapsed: timedelta
    ) -> HealthcheckPingOutput:
        """Build the ping handler at ``built_at`` and run it ``elapsed`` later, on a module deployed in Paris.

        The patched ``datetime.now`` behaves as the wall clock does: each call reads the next instant and
        tells it in the zone it is asked for, so a reading across a daylight-saving change is the real one.

        Returns:
            The ping output sent.
        """
        monkeypatch.setenv("DIGITALKIN_MODULE_TIMEZONE", "Europe/Paris")
        get_module_settings.cache_clear()
        module = LcHarness.instance(LcHarness.module_cls())
        sink = LcSink()
        instants = iter([built_at, built_at + elapsed])

        with patch("digitalkin.modules.triggers.healthcheck_ping_trigger.datetime") as clock:
            clock.now.side_effect = lambda tz=None: next(instants).astimezone(tz)
            await module.prepare(LcSetup(), sink)
            await module.run(type(module).create_input_model({"root": {"protocol": "healthcheck_ping"}}), LcSetup())

        (pong,) = sink.sent
        return LcSink.payload(pong)

    async def test_latency_is_the_whole_elapsed_time_in_milliseconds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """One minute, two seconds and a half: a reading of ``.seconds`` or ``.microseconds`` alone is wrong."""
        pong = await self.pong_after(
            monkeypatch,
            datetime(2026, 6, 15, 10, 59, 30, tzinfo=timezone.utc),
            timedelta(minutes=1, seconds=2, milliseconds=500),
        )

        assert pong.model_dump(exclude={"created_at"}) == {
            "protocol": "healthcheck_ping",
            "status": "pong",
            "latency_ms": 62500.0,
        }

    @pytest.mark.edge_case
    @pytest.mark.parametrize(
        "built_at",
        [
            pytest.param(datetime(2026, 3, 29, 0, 59, 30, tzinfo=timezone.utc), id="clocks-go-forward"),
            pytest.param(datetime(2026, 10, 25, 0, 59, 30, tzinfo=timezone.utc), id="clocks-go-back"),
        ],
    )
    async def test_latency_across_a_daylight_saving_change_is_the_elapsed_time(
        self, monkeypatch: pytest.MonkeyPatch, built_at: datetime
    ) -> None:
        """``latency_ms`` is a duration ("Round-trip latency in milliseconds"): local time jumping changes nothing."""
        pong = await self.pong_after(monkeypatch, built_at, timedelta(minutes=1, seconds=2, milliseconds=500))

        assert pong.latency_ms == pytest.approx(62500.0)

    async def test_real_clock_latency_is_small_and_not_negative(self) -> None:
        _module, sink = await LcHealth.call("healthcheck_ping")

        assert 0 <= LcSink.payload(sink.sent[0]).latency_ms < 5_000


@pytest.mark.edge_case
class TestServices:
    """``healthcheck_services`` reports each configured service and grades the whole."""

    names = ("storage", "cost", "filesystem", "registry", "user_profile")

    @pytest.mark.parametrize(
        ("missing", "overall"),
        [
            ((), "healthy"),
            (("user_profile",), "degraded"),
            (("storage", "cost", "filesystem", "registry"), "degraded"),
            (tuple(sorted(ServicesConfig.valid_strategy_names())), "unhealthy"),
        ],
    )
    async def test_each_service_is_reported_and_the_overall_status_follows(
        self, missing: tuple[str, ...], overall: str
    ) -> None:
        """One service left, or one service lost, is ``degraded``: only all or none change the grade.

        The five services checked keep their relative order; whether others are listed is the next test's.
        """
        module = LcHarness.instance(LcHarness.module_cls())
        for name in missing:
            if name == "graph":
                module.context.graph.port = None  # type: ignore[assignment]
            else:
                vars(module.context)[name] = None

        _module, sink = await LcHealth.call("healthcheck_services", module)

        report = LcSink.payload(sink.sent[0]).model_dump(exclude={"created_at"})
        assert report["protocol"] == "healthcheck_services"
        assert [service for service in report["services"] if service["name"] in self.names] == [
            {"name": name, "status": "unknown", "message": "Not configured"}
            if name in missing
            else {"name": name, "status": "healthy", "message": None}
            for name in self.names
        ]
        assert report["overall_status"] == overall

    async def test_every_configured_service_is_listed_and_graded(self) -> None:
        """``HealthcheckServicesOutput`` reports "all configured services", graded "based on all services"."""
        module = LcHarness.instance(LcHarness.module_cls())
        vars(module.context)["secret"] = None

        _module, sink = await LcHealth.call("healthcheck_services", module)

        report = LcSink.payload(sink.sent[0])
        assert sorted(service.name for service in report.services) == sorted(ServicesConfig.valid_strategy_names())
        assert report.overall_status == "degraded"


@pytest.mark.unit
class TestStatus:
    """``healthcheck_status`` reports the task's ids and the process uptime."""

    async def test_uptime_is_measured_from_process_start_and_metadata_carries_the_task_ids(self) -> None:
        started = HealthcheckStatusTrigger._start_time
        module = LcHarness.instance(
            LcHarness.module_cls(),
            job_id="tasks:hc-9",
            mission_id="missions:hc-9",
            setup_version_id="setup_versions:hc-9",
        )

        with patch("digitalkin.modules.triggers.healthcheck_status_trigger.time") as clock:
            clock.time.return_value = started + 3725.5
            _module, sink = await LcHealth.call("healthcheck_status", module)

        status = LcSink.payload(sink.sent[0])
        assert status.uptime_seconds == pytest.approx(3725.5)
        assert status.metadata == {
            "job_id": "tasks:hc-9",
            "mission_id": "missions:hc-9",
            "setup_version_id": "setup_versions:hc-9",
        }
        assert status.active_jobs == 1

    async def test_a_module_that_answers_reports_itself_running_in_the_module_status_vocabulary(self) -> None:
        """A monitor reads ``module_status`` as a ``ModuleStatus`` name; the task answering is the one counted."""
        _module, sink = await LcHealth.call("healthcheck_status")

        status = LcSink.payload(sink.sent[0])
        assert status.module_status == ModuleStatus.RUNNING.name
        assert (status.active_jobs, status.uptime_seconds >= 0) == (1, True)

    async def test_real_uptime_is_bounded_by_the_life_of_this_process(self) -> None:
        """Uptime is a duration since the process started, not a clock reading nor a reset per task."""
        lived = time.time() - psutil.Process().create_time()

        _module, sink = await LcHealth.call("healthcheck_status")

        assert 0 <= LcSink.payload(sink.sent[0]).uptime_seconds <= lived + 1

    async def test_module_name_is_the_module_s_name_not_its_setup_id(self) -> None:
        module = LcHarness.instance(LcHarness.module_cls(), setup_id="setups:hc-name")

        _module, sink = await LcHealth.call("healthcheck_status", module)

        assert (type(module).name, module.context.metadata.name) == ("lifecycle_module", "lifecycle_module")
        assert LcSink.payload(sink.sent[0]).module_name == "lifecycle_module"
