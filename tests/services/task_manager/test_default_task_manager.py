"""DefaultTaskManager: the in-memory signal store of single-process deployments.

It keeps the latest signal of each task, bounded to 10 000 tasks with the least recently signalled
one evicted first. The store has no read API, so the tests read ``_signals`` directly.
"""

from __future__ import annotations

import pytest

from digitalkin.services.task_manager.default_task_manager import DefaultTaskManager
from digitalkin.services.task_manager.task_manager_strategy import TaskManagerStrategy

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(20)]


@pytest.mark.unit
class TestSignalStore:
    """``send_signal`` upserts the record of one task and hands it back."""

    async def test_the_latest_signal_of_a_task_replaces_the_previous_one_only_for_that_task(self) -> None:
        manager = DefaultTaskManager()
        await manager.send_signal("tasks:a", {"action": "start", "payload": {"step": 1}})
        await manager.send_signal("tasks:b", {"action": "start"})
        await manager.send_signal("tasks:a:child", {"action": "stop"})

        await manager.send_signal("tasks:a", {"action": "cancel"})

        assert dict(manager._signals) == {
            "tasks:b": {"action": "start"},
            "tasks:a:child": {"action": "stop"},
            "tasks:a": {"action": "cancel"},
        }

    async def test_the_record_handed_back_is_the_one_given_untouched(self) -> None:
        """Contract: "Returns: The upserted record"."""
        manager = DefaultTaskManager()
        record = {"action": "cancel", "task_id": "tasks:a", "payload": {"why": ["user", "timeout"]}}

        returned = await manager.send_signal("tasks:a", record)

        assert returned is record
        assert returned == {"action": "cancel", "task_id": "tasks:a", "payload": {"why": ["user", "timeout"]}}

    async def test_the_ids_given_by_init_strategy_are_accepted_and_change_nothing(self) -> None:
        """``init_strategy`` passes three ids to every strategy; this one has no use for them."""
        manager = DefaultTaskManager("missions:alpha", "setups:alpha", "setup_versions:alpha-1")

        await manager.send_signal("tasks:a", {"action": "stop"})

        assert isinstance(manager, TaskManagerStrategy)
        assert dict(manager._signals) == {"tasks:a": {"action": "stop"}}


@pytest.mark.edge_case
class TestEviction:
    """The store holds 10 000 tasks; one more evicts the task whose last signal is the oldest."""

    async def test_exactly_ten_thousand_tasks_are_all_kept(self) -> None:
        manager = DefaultTaskManager()

        for rank in range(10_000):
            await manager.send_signal(f"tasks:{rank}", {"rank": rank})

        assert len(manager._signals) == 10_000
        assert manager._signals["tasks:0"] == {"rank": 0}
        assert manager._signals["tasks:9999"] == {"rank": 9999}

    async def test_the_task_signalled_longest_ago_is_evicted_not_the_first_one_created(self) -> None:
        """``tasks:0`` is the oldest entry but was signalled again: ``tasks:1`` is the one to go."""
        manager = DefaultTaskManager()
        for rank in range(10_000):
            await manager.send_signal(f"tasks:{rank}", {"rank": rank})
        await manager.send_signal("tasks:0", {"rank": 0, "again": True})

        await manager.send_signal("tasks:new-1", {"rank": 10_000})
        await manager.send_signal("tasks:new-2", {"rank": 10_001})

        assert len(manager._signals) == 10_000
        assert [task_id in manager._signals for task_id in ("tasks:0", "tasks:1", "tasks:2", "tasks:3")] == [
            True,
            False,
            False,
            True,
        ]
        assert manager._signals["tasks:0"] == {"rank": 0, "again": True}
        assert list(manager._signals)[-3:] == ["tasks:0", "tasks:new-1", "tasks:new-2"]

    async def test_signalling_a_stored_task_at_capacity_evicts_nobody(self) -> None:
        manager = DefaultTaskManager()
        for rank in range(10_000):
            await manager.send_signal(f"tasks:{rank}", {"rank": rank})

        for _ in range(3):
            await manager.send_signal("tasks:5000", {"rank": 5000, "again": True})

        assert len(manager._signals) == 10_000
        assert "tasks:0" in manager._signals


@pytest.mark.lifecycle
class TestClose:
    """``close`` drops every record; the transport stays usable for the signals of a late shutdown."""

    async def test_close_forgets_every_task_and_can_be_repeated(self) -> None:
        manager = DefaultTaskManager()
        for rank in range(3):
            await manager.send_signal(f"tasks:{rank}", {"rank": rank})

        await manager.close()
        await manager.close()

        assert dict(manager._signals) == {}

    async def test_a_signal_sent_after_close_is_handed_back_without_reviving_the_old_ones(self) -> None:
        manager = DefaultTaskManager()
        await manager.send_signal("tasks:old", {"action": "start"})
        await manager.close()

        late = await manager.send_signal("tasks:late", {"action": "cancel"})

        assert late == {"action": "cancel"}
        assert "tasks:old" not in manager._signals
