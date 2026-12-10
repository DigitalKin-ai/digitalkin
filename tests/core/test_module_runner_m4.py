"""What ``ModuleRunner._on_output`` leaves in Redis for one task (M4: ``seq`` + ``maxlen`` on every entry).

Contract (``docs/gateway_protocol.md``): outputs are persisted to ``task:{id}:stream`` with a monotonic
``seq`` from 1, a sliding TTL of ``redis_stream_initial_ttl`` re-armed on every output, cut to
``redis_stream_ttl`` after ``stream.end``; every stream ends with exactly one ``stream.end``.

The whole stack is real (``ModuleServicer``, ``SingleJobManager``, a ``BaseModule`` subclass and its
trigger); only the Redis server is fakeredis, and the assertions read what actually sits in it.
"""

from __future__ import annotations

import asyncio
import re
from typing import TYPE_CHECKING, Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from digitalkin.models.module.base_types import DataModel
from digitalkin.models.module.module import ModuleCodeModel, ModuleStatus
from digitalkin.models.module.tool_cache import ToolCache
from digitalkin.models.module.utility import EndOfStreamOutput
from tests.core.runner_harness import RunnerStack

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_core, pytest.mark.timeout(30)]

# Distinct on purpose: a runner that arms the idem key with the stream TTL (or the reverse) is caught.
_TTL_ENV = {
    "DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL": "611",
    "DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_TTL": "127",
    "DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_MAXLEN": "37",
    "DIGITALKIN_REDIS_IDEM_TTL": "977",
}


@pytest.fixture
async def stack(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[RunnerStack]:
    async with RunnerStack.open(monkeypatch, env=_TTL_ENV) as opened:
        yield opened


def _strip_created_at(frame: dict[str, Any]) -> dict[str, Any]:
    root = {k: v for k, v in frame["root"].items() if k != "created_at"}
    return {**frame, "root": root}


@pytest.mark.contract
class TestStreamEntries:
    """The entries a reader finds, in order, with their fields."""

    async def test_data_failure_and_data_frames_share_one_contiguous_seq(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "first")
            await context.callbacks.send_message(ModuleCodeModel(code="TOOL_WARNING", message="half way"))
            await stack.emit(context, "third")

        stack.script = script
        await stack.run("t-seq", setup.id)
        await stack.wait_task("t-seq")

        entries = await stack.redis.entries("t-seq")
        assert [e.get("seq") for e in entries] == [1, 2, 3, None]
        assert _strip_created_at(entries[0]["frame"]) == {
            "root": {"protocol": "script_out", "value": "first"},
            "annotations": {},
        }
        # A failure frame has no ``root``: it still takes the next seq, not a seq of its own series.
        assert entries[1]["frame"]["code"] == "TOOL_WARNING"
        assert entries[1]["frame"]["message"] == "half way"
        assert "root" not in entries[1]["frame"]
        assert _strip_created_at(entries[2]["frame"])["root"] == {"protocol": "script_out", "value": "third"}
        # The terminator is the bare marker: no payload a reader could take for a frame, no seq to resume from.
        assert entries[3] == {"eos": True, "fields": ["eos"]}
        assert stack.fatals == []

    async def test_payload_survives_the_struct_round_trip_value_for_value(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        payload = {
            "text": 'héllo ☃ "quoted"',
            "ratio": 0.1,
            "negative": -2.5,
            "flag": False,
            "nothing": None,
            "nested": {"list": [1.5, "two", None, {"deep": [True]}], "empty": {}},
            "empty_list": [],
        }

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, payload)

        stack.script = script
        await stack.run("t-payload", setup.id)
        await stack.wait_task("t-payload")

        frame = (await stack.redis.entries("t-payload"))[0]["frame"]
        assert frame["root"]["value"] == payload
        assert frame["root"]["value"]["nothing"] is None
        assert frame["root"]["value"]["flag"] is False
        assert set(frame) == {"root", "annotations"}

    async def test_each_output_is_one_bounded_round_trip_and_eos_is_never_trimmed(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        await stack.seed_claim("t-trips")

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, 1)
            await stack.emit(context, 2)

        stack.script = script
        await stack.run("t-trips", setup.id)
        await stack.wait_task("t-trips")

        kinds = [kind for kind, _ in stack.redis.round_trips]
        assert kinds == ["pipeline", "pipeline", "xadd", "expire", "expire"]
        for seq, (_, queued) in enumerate(stack.redis.round_trips[:2], start=1):
            xadd, expire_stream, expire_idem = queued
            assert xadd[:2] == ("xadd", "task:t-trips:stream")
            assert set(xadd[2]) == {"pb", "seq"}
            assert xadd[2]["seq"] == str(seq)
            assert isinstance(xadd[2]["pb"], bytes)
            assert xadd[3:] == (37, True), "data entries are bounded by redis_stream_maxlen, approximately"
            assert expire_stream == ("expire", "task:t-trips:stream", 611)
            assert expire_idem == ("expire", "idem:t-trips", 977)
        assert stack.redis.round_trips[2] == ("xadd", ("task:t-trips:stream", {"eos": b"true"}, None))
        assert stack.redis.round_trips[3:] == [
            ("expire", ("task:t-trips:stream", 127)),
            ("expire", ("idem:t-trips", 127)),
        ]

    async def test_two_tasks_keep_separate_streams_and_seq_counters(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        release = asyncio.Event()

        async def script(input_data: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, f"{input_data.text}-1")
            await release.wait()
            await stack.emit(context, f"{input_data.text}-2")

        stack.script = script
        await stack.run("t-a", setup.id, {"root": {"protocol": "script", "text": "a"}})
        await stack.run("t-b", setup.id, {"root": {"protocol": "script", "text": "b"}})
        release.set()
        await stack.wait_task("t-a")
        await stack.wait_task("t-b")

        for task_id, tag in (("t-a", "a"), ("t-b", "b")):
            entries = await stack.redis.entries(task_id)
            assert [e.get("seq") for e in entries] == [1, 2, None]
            assert [e["frame"]["root"]["value"] for e in entries[:2]] == [f"{tag}-1", f"{tag}-2"]


@pytest.mark.lifecycle
class TestSlidingTtl:
    """TTLs as Redis holds them, while the task runs and once it ended."""

    async def test_running_task_holds_initial_ttls_then_eos_cuts_both(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        await stack.seed_claim("t-ttl", ttl=86_400)
        during: dict[str, int] = {}

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, 1)
            during["stream"] = await stack.redis.raw.ttl("task:t-ttl:stream")
            during["idem"] = await stack.redis.raw.ttl("idem:t-ttl")

        stack.script = script
        await stack.run("t-ttl", setup.id)
        await stack.wait_task("t-ttl")

        assert during == {"stream": 611, "idem": 977}
        assert await stack.redis.raw.ttl("task:t-ttl:stream") == 127
        assert await stack.redis.raw.ttl("idem:t-ttl") == 127

    async def test_runner_never_creates_a_claim_it_was_not_given(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, 1)

        stack.script = script
        await stack.run("t-noclaim", setup.id)
        await stack.wait_task("t-noclaim")

        assert await stack.redis.raw.exists("idem:t-noclaim") == 0
        assert await stack.redis.raw.keys("*") == [b"task:t-noclaim:stream"]

    async def test_output_after_stream_end_does_not_stretch_the_ttls_back(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        await stack.seed_claim("t-late")

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "before")
            await context.callbacks.send_message(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))
            await stack.emit(context, "late")

        stack.script = script
        await stack.run("t-late", setup.id)
        await stack.wait_task("t-late")

        assert await stack.redis.raw.ttl("task:t-late:stream") == 127
        assert await stack.redis.raw.ttl("idem:t-late") == 127
        eos_at = stack.redis.round_trips.index(("xadd", ("task:t-late:stream", {"eos": b"true"}, None)))
        after_eos = [op for kind, ops in stack.redis.round_trips[eos_at + 1 :] if kind == "pipeline" for op in ops]
        assert [op for op in after_eos if op[0] == "expire"] == [], "a late output must not re-arm a TTL"

    async def test_output_after_stream_end_is_not_appended_after_the_terminator(
        self, stack: RunnerStack, caplog: pytest.LogCaptureFixture
    ) -> None:
        """``docs/gateway_protocol.md``: ``stream.end`` is the "**Last** entry on every stream"."""
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, "before")
            await context.callbacks.send_message(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))
            await stack.emit(context, "late reply to the user")

        stack.script = script
        with caplog.at_level("WARNING"):
            await stack.run("t-after-end", setup.id)
            await stack.wait_task("t-after-end")

        assert await stack.redis.protocols("t-after-end") == ["script_out", "<eos>"]
        # The dropped output is logged by type and size: it is module content.
        dropped = [r.getMessage() for r in caplog.records if "[VALIDATE OUTPUT-AFTER-EOS-DROPPED]" in r.getMessage()]
        assert len(dropped) == 1
        assert re.fullmatch(r".* output after stream\.end dropped: ScriptOutput bytes=\d+", dropped[0]), dropped
        assert "late reply" not in caplog.text

    @pytest.mark.parametrize(("initial_ttl", "expected_marks"), [("0", 1), ("611", 0)])
    async def test_eos_past_the_initial_ttl_is_logged_once(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        initial_ttl: str,
        expected_marks: int,
    ) -> None:
        env = {**_TTL_ENV, "DIGITALKIN_GATEWAY_STREAM_REDIS_STREAM_INITIAL_TTL": initial_ttl}
        async with RunnerStack.open(monkeypatch, env=env) as stack:
            setup = await stack.create_setup("s", {})

            async def script(_input: Any, _setup: Any, context: Any) -> None:
                await stack.emit(context, 1)
                await asyncio.sleep(0.01)

            stack.script = script
            with caplog.at_level("INFO"):
                await stack.run("t-long", setup.id)
                await stack.wait_task("t-long")

        marks = [r.getMessage() for r in caplog.records if "EOS written after" in r.getMessage()]
        assert len(marks) == expected_marks
        if marks:
            assert marks[0].endswith("(> initial TTL 0s); stream + idem kept")


@pytest.mark.idempotency
class TestSingleEndOfStream:
    """Invariant: every stream ends with exactly one ``stream.end``."""

    async def test_module_that_ends_its_own_stream_gets_no_second_eos_from_stop(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        async def script(_input: Any, _setup: Any, context: Any) -> None:
            await stack.emit(context, 1)
            await context.callbacks.send_message(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))
            await context.callbacks.send_message(DataModel[EndOfStreamOutput](root=EndOfStreamOutput()))

        stack.script = script
        await stack.run("t-dup", setup.id)
        await stack.wait_task("t-dup")

        assert await stack.redis.protocols("t-dup") == ["script_out", "<eos>"]
        eos_trips = [t for t in stack.redis.round_trips if t[0] == "xadd"]
        assert eos_trips == [("xadd", ("task:t-dup:stream", {"eos": b"true"}, None))]
        # The TTL cut is paid once too: three stream.end outputs, one pair of EXPIRE.
        assert [t for t in stack.redis.round_trips if t[0] == "expire"] == [
            ("expire", ("task:t-dup:stream", 127)),
            ("expire", ("idem:t-dup", 127)),
        ]


@pytest.mark.property
class TestSeqProperty:
    """For any interleaving of outputs and ``stream.end`` a module can produce."""

    @settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(ops=st.lists(st.sampled_from(["data", "code", "end"]), max_size=12))
    def test_seq_is_gapless_from_one_and_eos_is_written_once(self, ops: list[str]) -> None:
        async def scenario() -> tuple[list[dict[str, Any]], list[tuple[Any, ...]]]:
            with pytest.MonkeyPatch.context() as patch:
                async with RunnerStack.open(patch, env=_TTL_ENV) as stack:
                    setup = await stack.create_setup("s", {})

                    async def script(_input: Any, _setup: Any, context: Any) -> None:
                        for index, op in enumerate(ops):
                            if op == "data":
                                await stack.emit(context, index)
                            elif op == "code":
                                await context.callbacks.send_message(ModuleCodeModel(code="X", message=str(index)))
                            else:
                                await context.callbacks.send_message(
                                    DataModel[EndOfStreamOutput](root=EndOfStreamOutput())
                                )

                    stack.script = script
                    await stack.run("t-prop", setup.id)
                    await stack.wait_task("t-prop")
                    return await stack.redis.entries("t-prop"), list(stack.redis.round_trips)

        entries, round_trips = asyncio.run(scenario())

        # What a reader gets: everything up to the single terminator. Outputs produced after the first
        # stream.end are left out of the claim (``test_output_after_stream_end_is_not_appended_after_the_terminator``).
        before_first_end = ops[: ops.index("end")] if "end" in ops else ops
        assert sum(1 for e in entries if e.get("eos")) == 1
        eos_at = entries.index({"eos": True, "fields": ["eos"]})
        read = entries[:eos_at]
        assert [e["seq"] for e in read] == list(range(1, len(before_first_end) + 1))
        assert ["root" in e["frame"] for e in read] == [op == "data" for op in before_first_end]
        assert [e["frame"]["root"]["value"] if "root" in e["frame"] else e["frame"]["message"] for e in read] == [
            index if op == "data" else str(index) for index, op in enumerate(before_first_end)
        ]
        # One bounded round trip per frame before the terminator, no more.
        assert sum(1 for kind, _ in round_trips if kind == "pipeline") >= len(before_first_end)


@pytest.mark.lifecycle
class TestPreloadWiring:
    """What the module instance is handed before ``initialize()`` builds its toolkits."""

    async def test_initialize_sees_the_borrowed_setup_service_ids_and_callback(self, stack: RunnerStack) -> None:
        await stack.create_setup("decoy", {"label": "decoy", "retries": 9})
        target = await stack.create_setup("target", {"label": "target", "retries": 4})
        seen: dict[str, Any] = {}

        async def on_initialize(module: Any, context: Any, setup_data: Any) -> None:
            seen["setup_service"] = context.setup
            seen["invalidate"] = vars(context.callbacks).get("invalidate_setup")
            seen["task_manager"] = context.task_manager
            seen["ids"] = context.session.current_ids()
            seen["x-task-id"] = context.request_metadata.get("x-task-id")
            seen["setup_data"] = setup_data.model_dump(exclude={"resolved_tools"})
            seen["status"] = module.status
            await stack.emit(context, "from initialize")

        stack.on_initialize = on_initialize  # type: ignore[method-assign]
        await stack.run("t-wire", target.id, mission_id="missions:wire")
        await stack.wait_task("t-wire")

        assert seen["setup_service"] is stack.servicer.setup
        assert seen["invalidate"] == stack.servicer.invalidate_setup_cache
        assert seen["task_manager"] is stack.job_manager._redis_task_manager
        assert seen["ids"] == {
            "job_id": "t-wire",
            "mission_id": "missions:wire",
            "setup_id": target.id,
            "setup_version_id": target.current_setup_version.id,
        }
        assert seen["x-task-id"] == "t-wire"
        assert seen["setup_data"] == {"label": "target", "retries": 4, "credentials": None}
        assert seen["status"] == ModuleStatus.CREATED
        # The output callback is installed before initialize(): what it emits there is the stream's first entry.
        entries = await stack.redis.entries("t-wire")
        assert [e.get("seq") for e in entries] == [1, None]
        assert entries[0]["frame"]["root"]["value"] == "from initialize"

    async def test_task_session_is_registered_under_the_runs_mission(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})
        seen: list[tuple[str, str]] = []

        async def script(_input: Any, _setup: Any, context: Any) -> None:  # ruff: ignore[unused-async]
            session = stack.job_manager.tasks_sessions[context.session.job_id]
            seen.append((session.task_id, session.mission_id))

        stack.script = script
        await stack.run("t-ma", setup.id, mission_id="missions:a")
        await stack.run("t-mb", setup.id, mission_id="missions:b")
        await stack.wait_task("t-ma")
        await stack.wait_task("t-mb")

        assert seen == [("t-ma", "missions:a"), ("t-mb", "missions:b")]

    async def test_task_end_releases_the_instance_but_not_the_shared_setup_service(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {"label": "kept"})
        closed: list[str] = []

        async def close() -> None:  # ruff: ignore[unused-async]
            closed.append("setup")

        stack.servicer.setup.close = close  # type: ignore[attr-defined]
        await stack.run("t-borrow", setup.id)
        await stack.wait_task("t-borrow")

        assert stack.events == ["initialize", "handle", "cleanup", "context_cleanup"]
        assert closed == []
        assert stack.modules[0].status == ModuleStatus.STOPPED
        assert stack.slots() == (500, 5500, 0)
        # Still usable by the next task of the same process.
        again = await stack.servicer.resolve_setup(setup.id, "missions:m1")
        assert again.content == {"label": "kept"}


class _RemoteService:
    """Stand-in for the registry / communication gRPC clients: a setup without tool fields never calls them."""

    def __getattr__(self, name: str) -> Any:
        msg = f"remote service called: {name}"
        raise AssertionError(msg)


@pytest.mark.unit
class TestToolCacheHandOff:
    """The servicer's per-setup tool cache reaches the instance of a run of that setup, built at most once."""

    async def test_cached_tool_cache_goes_to_the_instance_of_its_own_setup_only(self, stack: RunnerStack) -> None:
        a = await stack.create_setup("a", {})
        b = await stack.create_setup("b", {})
        cache_a, cache_b = ToolCache(), ToolCache()
        stack.servicer.set_tool_cache(a.id, cache_a)
        stack.servicer.set_tool_cache(b.id, cache_b)

        await stack.run("t-tb", b.id)
        await stack.run("t-ta", a.id)
        await stack.wait_task("t-tb")
        await stack.wait_task("t-ta")

        handed = [module._prebuilt_tool_cache for module in stack.modules]
        assert handed[0] is cache_b
        assert handed[1] is cache_a

    async def test_miss_without_a_registry_hands_no_cache_and_caches_nothing(self, stack: RunnerStack) -> None:
        setup = await stack.create_setup("s", {})

        await stack.run("t-nocache", setup.id)
        await stack.wait_task("t-nocache")

        assert stack.modules[0]._prebuilt_tool_cache is None
        assert stack.servicer.get_tool_cache(setup.id) is None
        assert await stack.redis.protocols("t-nocache") == ["<eos>"]

    async def test_miss_with_a_registry_builds_once_per_setup_and_the_next_run_reuses_it(
        self, stack: RunnerStack
    ) -> None:
        a = await stack.create_setup("a", {})
        b = await stack.create_setup("b", {})
        stack.servicer._registry_cache = _RemoteService()  # type: ignore[assignment]
        stack.servicer._communication_cache = _RemoteService()

        for task_id, setup_id in (("t-a1", a.id), ("t-a2", a.id), ("t-b1", b.id)):
            await stack.run(task_id, setup_id)
            await stack.wait_task(task_id)

        built_a = stack.servicer.get_tool_cache(a.id)
        built_b = stack.servicer.get_tool_cache(b.id)
        assert isinstance(built_a, ToolCache)
        assert isinstance(built_b, ToolCache)
        assert built_a is not built_b
        handed = [module._prebuilt_tool_cache for module in stack.modules]
        assert handed[0] is built_a
        assert handed[1] is built_a, "the second run of a setup reuses the cache the first one built"
        assert handed[2] is built_b
        assert stack.fatals == []
