"""StreamSession: a task's identity plus the stop event its readers wait on."""

from __future__ import annotations

import asyncio

import pytest

from digitalkin.grpc_servers.stream_session import StreamSession

pytestmark = [pytest.mark.comp_gateway, pytest.mark.timeout(10), pytest.mark.lifecycle]


@pytest.mark.lifecycle
class TestStopSignal:
    @pytest.mark.parametrize("how", ["stop", "teardown", "teardown-twice", "stop-then-teardown"])
    async def test_stopping_wakes_every_reader_of_that_session_and_of_no_other(self, how: str) -> None:
        session, neighbour = StreamSession(task_id="run:1"), StreamSession(task_id="run:10")
        readers = [asyncio.create_task(session._stop_event.wait()) for _ in range(3)]
        bystander = asyncio.create_task(neighbour._stop_event.wait())
        await asyncio.sleep(0)
        parked = [reader.done() for reader in readers]

        if how == "stop":
            session.stop()
        elif how == "stop-then-teardown":
            session.stop()
            await session.teardown()
        else:
            await session.teardown()
            if how == "teardown-twice":
                await session.teardown()
        woken = await asyncio.wait_for(asyncio.gather(*readers), timeout=1)

        assert parked == [False, False, False]
        assert woken == [True, True, True]
        assert (session.task_id, neighbour.task_id) == ("run:1", "run:10")
        assert neighbour._stop_event.is_set() is False
        assert bystander.done() is False
        bystander.cancel()
        await asyncio.gather(bystander, return_exceptions=True)
