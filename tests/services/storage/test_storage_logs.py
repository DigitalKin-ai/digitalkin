"""What the storage strategies log: collections, ids and sizes, never the data of a record."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import grpc
import pytest
from agentic_mesh_protocol.storage.v1 import storage_dto_pb2
from pydantic import BaseModel
from tests.services.storage.storage_backend import StorageBackend

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.services.storage.default_storage import DefaultStorage
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.grpc_storage import GrpcStorage

if TYPE_CHECKING:
    from pathlib import Path


pytestmark = [pytest.mark.comp_services, pytest.mark.unit, pytest.mark.timeout(30)]


class Conversation(BaseModel):
    """What this module stores."""

    text: str
    turns: int


class TestStorageLogs:
    """Every line a strategy logs around a record, with a marker in its data."""

    WRITTEN = "private-words"

    async def test_a_remote_record_is_logged_by_collection_and_id_only(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        token = RequestContext.bind(task_id="tasks:t1", setup_id="setups:s1", mission_id="missions:m1")
        async with StorageBackend() as backend:
            schemas = {"talks": Conversation}
            storage = GrpcStorage("missions:m1", "setups:s1", "setup_versions:v1", schemas, backend.client_config())
            backend.put("missions:m1", "talks", "bad", {"text": "x", "turns": self.WRITTEN})

            with caplog.at_level(logging.INFO, logger="digitalkin"):
                await storage.upsert("talks", "good", {"text": self.WRITTEN, "turns": 1})
                await storage.update("talks", "good", {"text": self.WRITTEN, "turns": 2})
                assert [record.record_id for record in await storage.list("talks")] == ["good"]
                with pytest.raises(StorageServiceError):
                    await storage.read("talks", "bad")
            await storage.close()
        RequestContext.reset(token)

        unread = [r for r in caplog.records if "talks:bad" in r.getMessage()]
        assert [r.levelno for r in unread] == [logging.WARNING, logging.ERROR]
        assert self.WRITTEN not in caplog.text

    async def test_a_failed_creation_names_its_record(self) -> None:
        async with StorageBackend() as backend:
            schemas = {"talks": Conversation}
            storage = GrpcStorage("missions:m1", "setups:s1", "setup_versions:v1", schemas, backend.client_config())
            backend.fail_next(grpc.StatusCode.FAILED_PRECONDITION, "quota reached")

            with pytest.raises(StorageServiceError, match=r"^CreateRecord failed for talks:r1: .*quota reached"):
                await storage.store("talks", "r1", {"text": self.WRITTEN, "turns": 1})
            await storage.close()

    @pytest.mark.parametrize("operation", ["create", "update"])
    async def test_a_call_that_never_left_is_not_told_as_a_written_record(
        self, caplog: pytest.LogCaptureFixture, operation: str
    ) -> None:
        async with StorageBackend() as backend:
            schemas = {"talks": Conversation}
            storage = GrpcStorage("missions:m1", "setups:s1", "setup_versions:v1", schemas, backend.client_config())
            await storage.close()
            write = storage.store if operation == "create" else storage.update

            with caplog.at_level(logging.WARNING, logger="digitalkin"), pytest.raises(StorageServiceError):
                await write("talks", "r1", {"text": self.WRITTEN, "turns": 1})

        assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
            (logging.ERROR, f"The call to {operation} record talks:r1 failed on an unexpected error")
        ]
        assert self.WRITTEN not in caplog.text

    @pytest.mark.parametrize("in_band", [True, False], ids=["in-band", "status"])
    async def test_a_refused_deletion_is_a_warning_however_it_is_refused(
        self, caplog: pytest.LogCaptureFixture, in_band: bool
    ) -> None:
        async with StorageBackend() as backend:
            schemas = {"talks": Conversation}
            storage = GrpcStorage("missions:m1", "setups:s1", "setup_versions:v1", schemas, backend.client_config())
            if in_band:
                refusal = backend.error("r1", "FAILED_PRECONDITION", "kept")
                backend.answer_next("DeleteRecord", storage_dto_pb2.DeleteRecordResponse(result=refusal))
            else:
                backend.fail_next(grpc.StatusCode.FAILED_PRECONDITION, "kept")

            with caplog.at_level(logging.WARNING, logger="digitalkin"):
                assert await storage.remove("talks", "r1") is False
            await storage.close()

        assert [r.levelno for r in caplog.records if "talks:r1" in r.getMessage()] == [logging.WARNING]

    @pytest.mark.parametrize("in_band", [True, False], ids=["in-band", "status"])
    @pytest.mark.parametrize(
        ("rpc", "answer"),
        [
            ("CreateRecord", storage_dto_pb2.CreateRecordResponse),
            ("UpdateRecord", storage_dto_pb2.UpdateRecordResponse),
            ("DeleteRecord", storage_dto_pb2.DeleteRecordResponse),
        ],
    )
    async def test_a_denied_write_is_told_once_with_its_record(
        self, caplog: pytest.LogCaptureFixture, rpc: str, answer: type, in_band: bool
    ) -> None:
        async with StorageBackend() as backend:
            schemas = {"talks": Conversation}
            storage = GrpcStorage("missions:m1", "setups:s1", "setup_versions:v1", schemas, backend.client_config())
            if in_band:
                backend.answer_next(rpc, answer(result=backend.error("r1", "PERMISSION_DENIED", self.WRITTEN)))
            else:
                backend.fail_next(grpc.StatusCode.PERMISSION_DENIED, "not yours")
            data = {"text": self.WRITTEN, "turns": 1}

            with caplog.at_level(logging.WARNING, logger="digitalkin"), pytest.raises(PermissionDeniedError):
                await {
                    "CreateRecord": lambda: storage.store("talks", "r1", data),
                    "UpdateRecord": lambda: storage.update("talks", "r1", data),
                    "DeleteRecord": lambda: storage.remove("talks", "r1"),
                }[rpc]()
            await storage.close()

        assert [(r.levelno, r.getMessage()) for r in caplog.records if "talks" in r.getMessage()] == [
            (logging.WARNING, f"Record talks:r1 refused by {rpc}: [PERMISSION_DENIED]")
        ]
        assert self.WRITTEN not in caplog.text

    async def test_a_denied_collection_deletion_names_the_collection(self, caplog: pytest.LogCaptureFixture) -> None:
        async with StorageBackend() as backend:
            schemas = {"talks": Conversation}
            storage = GrpcStorage("missions:m1", "setups:s1", "setup_versions:v1", schemas, backend.client_config())
            backend.fail_next(grpc.StatusCode.PERMISSION_DENIED, "not yours")

            with caplog.at_level(logging.WARNING, logger="digitalkin"), pytest.raises(PermissionDeniedError):
                await storage.remove_collection("talks")
            await storage.close()

        assert [r.getMessage() for r in caplog.records if "talks" in r.getMessage()] == [
            "Collection talks not deleted: [PERMISSION_DENIED]"
        ]

    async def test_a_local_record_is_logged_by_collection_and_id_only(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.chdir(tmp_path)
        storage = DefaultStorage("missions:m1", "setups:s1", "setup_versions:v1", {"talks": Conversation})

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            await storage.upsert("talks", "good", {"text": self.WRITTEN, "turns": 1})
            await storage.update("talks", "good", {"text": self.WRITTEN, "turns": 2})
            await storage.remove("talks", "good")

        assert "talks:good" in caplog.text
        assert self.WRITTEN not in caplog.text

    async def test_a_file_that_cannot_be_written_is_one_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The caller is told the record is stored: only the log says it will not survive the process."""
        monkeypatch.chdir(tmp_path)
        storage = DefaultStorage("missions:m1", "setups:s1", "setup_versions:v1", {"talks": Conversation})
        storage.storage_file.mkdir()

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            await storage.store("talks", "good", {"text": self.WRITTEN, "turns": 1})

        assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
            (
                logging.ERROR,
                f"Storage file {storage.storage_file} not written: its last change is only in memory",
            )
        ]
        assert self.WRITTEN not in caplog.text
