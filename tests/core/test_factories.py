"""ModuleFactory: the creation point every job goes through.

``ModuleFactory`` is judged on a real ``BaseModule`` subclass: what reaches the module context, not what a
mock constructor was called with.
"""

from __future__ import annotations

from typing import ClassVar

import pytest

from digitalkin.core.common import ModuleFactory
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
