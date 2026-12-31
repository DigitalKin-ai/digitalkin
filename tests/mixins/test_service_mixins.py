"""``CostMixin``, ``StorageMixin`` and ``LoggerMixin``: the thin service wrappers a trigger inherits.

Cost tracking is best effort (``Cost failures are non-critical and never crash tasks``), storage
wrappers let the strategy's errors out, and every log line carries the session ids. The cost strategy
is the real local ``DefaultCost``, the storage a backend-shaped ``StructStorage``.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any, ClassVar

import pytest

from digitalkin.mixins import AgUiMixin, BaseMixin, CostMixin, FilesystemMixin, LoggerMixin, StorageMixin
from digitalkin.mixins.agui_mixin import AgUiRunState
from digitalkin.models.module.loaded_tools import LoadedToolRecord, LoadedToolStore
from digitalkin.models.services.cost import CostType
from digitalkin.models.services.filesystem import FileMetadata
from digitalkin.models.services.storage import DataType, MissionRecord
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.cost import DefaultCost
from digitalkin.services.cost.cost_strategy import CostConfig, CostData
from digitalkin.services.cost.exceptions import CostServiceError
from digitalkin.services.filesystem.filesystem_strategy import FileFilter
from tests.mixins.agui_harness import Contexts

if TYPE_CHECKING:
    from collections.abc import Callable

    from digitalkin.models.module.module_context import ModuleContext

pytestmark = [pytest.mark.comp_mixins]


class _Costs(DefaultCost):
    """The local cost strategy with two priced units; its reads can be taken down."""

    def __init__(self) -> None:
        super().__init__(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv1",
            {
                "gpt_input": CostConfig(cost_name="gpt_input", cost_type="TOKEN_INPUT", unit="token", rate=0.25),
                "search": CostConfig(cost_name="search", cost_type="API_CALL", unit="call", rate=2.0),
            },
        )
        self.down = False

    async def get_filtered(self, names: Any = None, cost_types: Any = None) -> list[CostData]:
        if self.down:
            msg = "ListCosts failed: UNAVAILABLE"
            raise CostServiceError(msg)
        return await super().get_filtered(names, cost_types)


@pytest.fixture
def costs() -> _Costs:
    return _Costs()


@pytest.fixture
def ctx(costs: _Costs) -> ModuleContext:
    """A real context whose cost strategy is ``costs``."""
    context = Contexts.build()
    context.cost = costs
    return context


@pytest.mark.contract
class TestCostMixin:
    """Costs are recorded at their configured rate and read back by name or type."""

    async def test_a_cost_is_priced_from_its_config_and_read_back(self, ctx: ModuleContext) -> None:
        await CostMixin.add_cost(ctx, "call-1", "search", 3)
        await CostMixin.add_cost(ctx, "prompt-1", "gpt_input", 1001)
        await CostMixin.add_cost(ctx, "call-2", "search", 0.5)

        assert await CostMixin.get_cost(ctx, "prompt-1") == [
            CostData(
                cost=250.25,
                mission_id="missions:m1",
                name="prompt-1",
                cost_type=CostType.TOKEN_INPUT,
                unit="token",
                rate=0.25,
                setup_version_id="setup_versions:sv1",
                quantity=1001,
            )
        ]
        assert [(c.name, c.cost) for c in await CostMixin.get_costs(ctx, cost_types=["API_CALL"])] == [
            ("call-1", 6.0),
            ("call-2", 1.0),
        ]
        assert [c.name for c in await CostMixin.get_costs(ctx, names=["call-2", "prompt-1"])] == ["prompt-1", "call-2"]
        assert [c.name for c in await CostMixin.get_costs(ctx)] == ["call-1", "prompt-1", "call-2"]
        assert await CostMixin.get_cost(ctx, "never-added") == []

    @pytest.mark.parametrize(
        ("name", "config"),
        [("call-1", "search"), ("new-name", "config-that-does-not-exist")],
        ids=["duplicate-name", "unknown-config"],
    )
    async def test_a_cost_the_service_refuses_is_logged_and_does_not_raise(
        self, ctx: ModuleContext, costs: _Costs, sdk_log: Any, name: str, config: str
    ) -> None:
        await CostMixin.add_cost(ctx, "call-1", "search", 3)

        await CostMixin.add_cost(ctx, name, config, 9)

        assert [(c.name, c.quantity) for c in costs.db["missions:m1"]] == [("call-1", 3)]
        # Told once, by the strategy: the mixin adds no visible line.
        (told,) = sdk_log.messages(logging.WARNING)
        assert told.startswith(f"Cost {name} x9 (config {config}) not recorded: ")

    async def test_an_outage_reads_as_no_cost_and_is_logged(
        self, ctx: ModuleContext, costs: _Costs, sdk_log: Any
    ) -> None:
        await CostMixin.add_cost(ctx, "call-1", "search", 3)
        costs.down = True

        assert await CostMixin.get_cost(ctx, "call-1") == []
        assert await CostMixin.get_costs(ctx, cost_types=["API_CALL"]) == []
        assert sdk_log.messages(logging.WARNING)[-2:] == [
            "Cost 'call-1' could not be read, an empty list is returned",
            "Costs could not be read (names None, types ['API_CALL']), an empty list is returned",
        ]


@pytest.mark.security
class TestServiceAnswers:
    """What a service answered, or the error behind its failure, stays out of the log of every wrapper."""

    @pytest.mark.parametrize(
        ("call", "line"),
        [
            (lambda ctx: CostMixin.add_cost(ctx, "c", "search", 1), "Cost 'c' (config 'search'"),
            (lambda ctx: CostMixin.get_cost(ctx, "c"), "Cost 'c' could not be read"),
            (CostMixin.get_costs, "Costs could not be read"),
            (lambda ctx: FilesystemMixin.get_files(ctx, FileFilter()), "Files could not be listed"),
            (lambda ctx: FilesystemMixin.delete_file(ctx, "files:1"), "File files:1 could not be deleted"),
            (
                lambda ctx: FilesystemMixin.resolve_files(ctx, [FileMetadata(id="files:1")]),
                "File files:1 could not be read",
            ),
            (lambda ctx: AgUiRunState().title(ctx, AgUiMixin().mission_title), "Titling the mission failed"),
            (lambda ctx: LoadedToolStore(ctx.storage).save("setups:t"), "could not be saved"),
            (lambda ctx: LoadedToolStore(ctx.storage).list_setup_ids(), "could not be listed"),
            (lambda ctx: LoadedToolStore(ctx.storage).forget("setups:t"), "could not be removed"),
        ],
        ids=["cost", "cost-read", "costs", "files", "delete", "resolve", "title", "load", "loads", "unload"],
    )
    async def test_a_failure(
        self, ctx: ModuleContext, caplog: pytest.LogCaptureFixture, call: Callable[[ModuleContext], Any], line: str
    ) -> None:
        class Down:
            """A service whose every call fails."""

            config: ClassVar[dict[str, Any]] = {"loaded_tools": LoadedToolRecord}

            async def _fails(self, *_: Any, **__: Any) -> Any:
                error = ToolError("Server says: pr1vate")
                msg = "service down"
                raise RuntimeError(msg) from error

            add = get = get_filtered = get_files = get_file = delete_files = _fails
            read = upsert = store = update = remove = list_page = _fails

        ctx.cost = ctx.filesystem = ctx.storage = Down()  # type: ignore[assignment]

        with caplog.at_level("INFO", logger="digitalkin"):
            await call(ctx)

        assert line in caplog.text
        assert "RuntimeError: service down" in caplog.text
        assert "pr1vate" not in caplog.text


@pytest.mark.contract
class TestStorageMixin:
    """The storage wrappers map the data type by name and add nothing else."""

    @pytest.mark.parametrize("name", ["OUTPUT", "VIEW", "LOGS", "OTHER"])
    async def test_the_data_type_name_selects_the_enum_member_on_create(self, ctx: ModuleContext, name: str) -> None:
        stored = await StorageMixin.store_storage(ctx, "mission", None, {"title": "T"}, name)  # type: ignore[arg-type]
        upserted = await StorageMixin.upsert_storage(ctx, "mission", "second", {"title": "U"}, name)  # type: ignore[arg-type]

        assert (stored.data_type, upserted.data_type) == (DataType[name], DataType[name])
        assert len(stored.record_id) == 32
        assert int(stored.record_id, 16) >= 0
        assert (await StorageMixin.read_storage(ctx, "mission", stored.record_id)).data == MissionRecord(title="T")  # type: ignore[union-attr]

    async def test_the_default_data_type_is_output(self, ctx: ModuleContext) -> None:
        stored = await StorageMixin.store_storage(ctx, "mission", "one", {"title": "T"})

        assert stored.data_type is DataType.OUTPUT

    @pytest.mark.parametrize("name", ["logs", "Output", "", "FILE"])
    async def test_a_name_that_is_not_a_member_fails_before_any_call(self, ctx: ModuleContext, name: str) -> None:
        with pytest.raises(KeyError):
            await StorageMixin.store_storage(ctx, "mission", "one", {"title": "T"}, name)  # type: ignore[arg-type]
        with pytest.raises(KeyError):
            await StorageMixin.upsert_storage(ctx, "mission", "one", {"title": "T"}, name)  # type: ignore[arg-type]

        assert ctx.storage.calls == []

    async def test_update_never_creates_and_upsert_does_both(self, ctx: ModuleContext) -> None:
        assert await StorageMixin.read_storage(ctx, "mission", "one") is None
        assert await StorageMixin.update_storage(ctx, "mission", "one", {"title": "ignored"}) is None
        assert ctx.storage.rows == {}

        created = await StorageMixin.upsert_storage(ctx, "mission", "one", {"title": "A", "title_attempts": 1})
        updated = await StorageMixin.upsert_storage(ctx, "mission", "one", {"title": "B", "title_attempts": 2})
        replaced = await StorageMixin.update_storage(ctx, "mission", "one", {"title": "C"})

        assert (created.data, updated.data) == (
            MissionRecord(title="A", title_attempts=1),
            MissionRecord(title="B", title_attempts=2),
        )
        assert replaced is not None
        assert replaced.data == MissionRecord(title="C", title_attempts=0)
        assert ctx.storage.stored("mission", "one") == MissionRecord(title="C", title_attempts=0)

    async def test_strategy_errors_reach_the_caller(self, ctx: ModuleContext) -> None:
        await StorageMixin.store_storage(ctx, "mission", "one", {"title": "T"})

        with pytest.raises(ValueError, match="No schema registered for collection 'unknown'"):
            await StorageMixin.store_storage(ctx, "unknown", "one", {"a": 1})
        with pytest.raises(ValueError, match="Validation failed for 'mission'"):
            await StorageMixin.update_storage(ctx, "mission", "one", {"title_attempts": -1})

        assert ctx.storage.stored("mission", "one") == MissionRecord(title="T")


@pytest.mark.unit
class TestLoggerMixin:
    """Each helper logs at its level, formats lazily, and tags the record with the session ids."""

    @pytest.mark.parametrize(
        ("log", "level"),
        [
            (LoggerMixin.log_debug, logging.DEBUG),
            (LoggerMixin.log_info, logging.INFO),
            (LoggerMixin.log_warning, logging.WARNING),
            (LoggerMixin.log_error, logging.ERROR),
        ],
        ids=["debug", "info", "warning", "error"],
    )
    def test_the_record_has_the_level_the_text_and_the_ids(self, ctx: ModuleContext, log: Any, level: int) -> None:
        records: list[logging.LogRecord] = []
        handler = logging.Handler(level=logging.DEBUG)
        handler.emit = records.append  # type: ignore[method-assign]
        ctx.callbacks.logger = logging.getLogger(f"tests.mixins.logger_mixin.{level}")
        ctx.callbacks.logger.setLevel(logging.DEBUG)
        ctx.callbacks.logger.propagate = False
        ctx.callbacks.logger.addHandler(handler)

        log(ctx, "uploaded %s of %d%%", "a.pdf", 50)
        ctx.callbacks.logger.removeHandler(handler)

        (record,) = records
        assert (record.levelno, record.getMessage()) == (level, "uploaded a.pdf of 50%")
        assert (record.msg, record.args) == ("uploaded %s of %d%%", ("a.pdf", 50))
        assert {key: record.__dict__[key] for key in ("job_id", "mission_id", "setup_id", "setup_version_id")} == {
            "job_id": "task-1",
            "mission_id": "missions:m1",
            "setup_id": "setups:s1",
            "setup_version_id": "setup_versions:sv1",
        }

    def test_a_trigger_base_gets_every_helper(self) -> None:
        """``BaseMixin`` is what ``TriggerHandler`` inherits: cost, AG-UI, file history, storage and logging."""
        inherited = {name for base in BaseMixin.__mro__ for name in vars(base)}

        assert {"add_cost", "send_message", "append_files_history", "upsert_storage", "log_info"} <= inherited
