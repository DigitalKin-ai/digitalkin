"""What the debug log tells of a gRPC call: what it sent and what came back, without the secrets."""

from __future__ import annotations

import logging

import grpc
import pytest
from pydantic import BaseModel

from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.circuit_breaker import CBState, CircuitBreaker
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.grpc_storage import GrpcStorage
from tests.services.storage.storage_backend import StorageBackend
from tests.written_log import WrittenLog

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.security]


class Note(BaseModel):
    """A stored record."""

    title: str = ""
    api_key: str = ""


class TestCallDebugLine:
    """The line of one call."""

    @staticmethod
    async def _store(level: int, *, fails: bool = False) -> WrittenLog:
        """Store a record on a backend.

        Returns:
            What was written.
        """
        note = {"title": "Where herons nest", "api_key": "sk-live-9f8e7d6c5b4a3210"}
        async with StorageBackend() as backend:
            storage = GrpcStorage("missions:m1", "setups:s1", "sv1", {"notes": Note}, backend.client_config())
            try:
                with WrittenLog(level) as log:
                    if fails:
                        backend.fail_next(grpc.StatusCode.INTERNAL, "disk full", times=10)
                        with pytest.raises(StorageServiceError):
                            await storage.store("notes", "r1", note)
                    else:
                        await storage.store("notes", "r1", note)
            finally:
                await storage.close()
        return log

    async def test_a_call_is_told_once_with_what_it_sent_and_received(self) -> None:
        log = await self._store(logging.DEBUG)

        lines = [text for _level, text in log.lines if text.startswith("DEBUG gRPC call StorageService.CreateRecord")]
        assert len(lines) == 1
        sent, received = lines[0].split(", received ")
        assert "Where herons nest" in sent
        assert "r1" in received
        assert "9f8e7d6c" not in log.text

    async def test_a_failed_call_tells_what_it_sent(self) -> None:
        log = await self._store(logging.DEBUG, fails=True)

        assert "DEBUG Request of the failed gRPC call StorageService.CreateRecord: " in log.debug
        assert "Where herons nest" in log.debug
        assert "Where herons nest" not in log.visible
        assert "9f8e7d6c" not in log.text

    async def test_an_open_circuit_is_told_once_per_method(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The next calls kept back are at debug, until the service answers and fails again."""
        monkeypatch.setattr(CircuitBreaker, "_instances", {})
        async with StorageBackend() as backend:
            storage = GrpcStorage("missions:m1", "setups:s1", "sv1", {"notes": Note}, backend.client_config())
            breaker = CircuitBreaker.get_or_create("StorageService")
            told = []
            try:
                for _ in range(2):
                    while breaker.state is not CBState.OPEN:
                        breaker.record_failure()
                    with WrittenLog() as log:
                        for _ in range(3):
                            with pytest.raises(StorageServiceError):
                                await storage.read("notes", "r1")
                        with pytest.raises(StorageServiceError):
                            await storage.store("notes", "r1", {"title": "x"})
                    told.append([level for level, text in log.lines if " not sent: Circuit open" in text])
                    breaker.record_success()
            finally:
                await storage.close()

        assert told == [[logging.WARNING, logging.DEBUG, logging.DEBUG, logging.WARNING]] * 2

    async def test_each_run_tells_the_call_an_open_circuit_kept_back(self) -> None:
        """One run's warning does not hide what another one lost."""
        breaker = CircuitBreaker("AnyService", 1, 30)
        told = []
        for task_id in ("tasks:t1", "tasks:t1", "tasks:t2"):
            token = RequestContext.bind(task_id=task_id)
            told.append(breaker.first_refusal("GetRecord"))
            RequestContext.reset(token)

        assert told == [True, False, True]

    async def test_each_setup_being_configured_tells_its_own(self) -> None:
        """Out of a run there is no task: the setup and the mission tell the callers apart."""
        breaker = CircuitBreaker("AnyService", 1, 30)
        told = []
        for setup_id, mission_id in (("setups:s1", ""), ("setups:s1", ""), ("setups:s2", ""), ("setups:s2", "missions:m")):
            token = RequestContext.bind(setup_id=setup_id, mission_id=mission_id)
            told.append(breaker.first_refusal("GetRecord"))
            RequestContext.reset(token)

        assert told == [True, False, True, True]

    async def test_nothing_is_told_at_info(self) -> None:
        log = await self._store(logging.INFO)

        assert not log.lines
