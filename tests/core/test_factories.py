"""ModuleFactory and QueueFactory: the two creation points every job goes through.

``ModuleFactory`` is judged on a real ``BaseModule`` subclass: what reaches the module context, not what a
mock constructor was called with. ``QueueFactory`` is judged on where its size comes from.
"""

from __future__ import annotations

import asyncio
from typing import ClassVar

import pytest

from digitalkin.core.common import ModuleFactory, QueueFactory
from digitalkin.models.module.tool_cache import ToolCache
from tests.core.task_manager_harness import ProbeModule

pytestmark = [pytest.mark.timeout(30), pytest.mark.comp_core]


class CountingModule(ProbeModule):
    """Counts constructions: a refused call must not build a module at all."""

    built: ClassVar[int] = 0

    def __init__(self, *args: object, **kwargs: object) -> None:
        type(self).built += 1
        super().__init__(*args, **kwargs)  # type: ignore[arg-type]


class RefusingModule(ProbeModule):
    """A module whose own constructor fails."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        msg = "licence check failed for setups:beta"
        raise PermissionError(msg)


@pytest.mark.contract
class TestModuleFactory:
    """``create_module_instance`` forwards its six arguments, each to its own place."""

    async def test_every_argument_reaches_the_module_it_was_given_for(self) -> None:
        cache = ToolCache()
        headers = {"authorization": "Bearer tok-b", "x-task-id": "job-b", "grpc-timeout": "5S"}

        first = ModuleFactory.create_module_instance(ProbeModule, "job-a", "missions:a", "setups:a", "sv:a-1")
        second = ModuleFactory.create_module_instance(
            ProbeModule,
            "job-b",
            "missions:b",
            "setups:b",
            "sv:b-2",
            request_metadata=headers,
            tool_cache=cache,
        )

        assert type(second) is ProbeModule
        assert second is not first
        assert second.context is not first.context
        assert second.context.session.current_ids() == {
            "job_id": "job-b",
            "mission_id": "missions:b",
            "setup_id": "setups:b",
            "setup_version_id": "sv:b-2",
        }
        assert first.context.session.current_ids() == {
            "job_id": "job-a",
            "mission_id": "missions:a",
            "setup_id": "setups:a",
            "setup_version_id": "sv:a-1",
        }
        assert second.context.request_metadata.bearer_token == "tok-b"
        assert second.context.request_metadata.get("x-task-id") == "job-b"
        assert second.context.request_metadata.get("grpc-timeout") is None
        assert first.context.request_metadata.authorization is None
        assert second._prebuilt_tool_cache is cache
        assert first._prebuilt_tool_cache is None

    async def test_a_module_constructor_error_reaches_the_caller_unchanged(self) -> None:
        with pytest.raises(PermissionError, match=r"^licence check failed for setups:beta$"):
            ModuleFactory.create_module_instance(RefusingModule, "job", "missions:a", "setups:beta", "sv:1")


@pytest.mark.validation
class TestModuleFactoryValidation:
    """Only ``job_id`` and ``mission_id`` are required; the check comes before any construction."""

    @pytest.mark.parametrize(
        ("job_id", "mission_id", "message"),
        [
            ("", "missions:a", "job_id cannot be empty"),
            ("job", "", "mission_id cannot be empty"),
            ("", "", "job_id cannot be empty"),
        ],
    )
    async def test_an_empty_job_or_mission_id_is_refused_before_the_module_is_built(
        self, job_id: str, mission_id: str, message: str
    ) -> None:
        CountingModule.built = 0

        with pytest.raises(ValueError, match=rf"^{message}$"):
            ModuleFactory.create_module_instance(CountingModule, job_id, mission_id, "setups:a", "sv:1")

        assert CountingModule.built == 0

    async def test_an_empty_setup_id_is_left_to_the_module_context_to_refuse(self) -> None:
        """The factory checks two ids only; the session model owns the rest and its error is not masked."""
        CountingModule.built = 0

        with pytest.raises(ValueError, match=r"^setup_id is mandatory$"):
            ModuleFactory.create_module_instance(CountingModule, "job", "missions:a", "", "sv:1")

        assert CountingModule.built == 1


@pytest.mark.unit
class TestQueueFactory:
    """``create_bounded_queue``: ``None`` reads ``QueueSettings.max_size``, 0 is unlimited, below 0 is refused."""

    @pytest.mark.parametrize(
        ("env", "asked", "expected"),
        [
            (None, None, 1000),
            ("7", None, 7),
            ("0", None, 0),
            ("7", 3, 3),
            ("7", 0, 0),
            (None, 500, 500),
        ],
    )
    def test_an_explicit_size_wins_over_the_setting_and_zero_is_a_size(
        self, monkeypatch: pytest.MonkeyPatch, env: str | None, asked: int | None, expected: int
    ) -> None:
        if env is not None:
            monkeypatch.setenv("DIGITALKIN_QUEUE_MAX_SIZE", env)

        queue = QueueFactory.create_bounded_queue() if asked is None else QueueFactory.create_bounded_queue(asked)

        assert type(queue) is asyncio.Queue
        assert queue.maxsize == expected
        assert queue.empty()
        assert queue is not QueueFactory.create_bounded_queue(asked)

    @pytest.mark.parametrize(("env", "asked"), [(None, -1), ("7", -500), ("-1", None)])
    def test_a_negative_size_is_refused_whether_asked_or_configured(
        self, monkeypatch: pytest.MonkeyPatch, env: str | None, asked: int | None
    ) -> None:
        if env is not None:
            monkeypatch.setenv("DIGITALKIN_QUEUE_MAX_SIZE", env)

        with pytest.raises(ValueError, match=r"^maxsize must be >= 0$"):
            QueueFactory.create_bounded_queue(asked)

    async def test_the_bound_is_the_one_asked_for(self) -> None:
        """The size is passed as ``maxsize``: the queue is full at exactly that many items."""
        queue = QueueFactory.create_bounded_queue(maxsize=2)

        queue.put_nowait("a")
        assert not queue.full()
        queue.put_nowait("b")
        assert queue.full()
        with pytest.raises(asyncio.QueueFull):
            queue.put_nowait("c")
