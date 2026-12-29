"""An in-band refusal is logged by operation, known id and code: its message and a name never are.

A service that refuses one item answers an ``OperationError`` whose message, and sometimes the identifier next to it,
quotes what a user wrote: a file name, a setup name, a record. The caller still reads the whole text in the exception.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import grpc
import pytest
from agentic_mesh_protocol.context.v1 import context_dto_pb2
from agentic_mesh_protocol.cost.v1 import cost_dto_pb2, cost_messages_pb2
from agentic_mesh_protocol.filesystem.v1 import filesystem_dto_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from agentic_mesh_protocol.registry.v1 import registry_dto_pb2
from agentic_mesh_protocol.setup.v1 import setup_dto_pb2
from agentic_mesh_protocol.storage.v1 import storage_dto_pb2
from agentic_mesh_protocol.user_profile.v1 import user_profile_dto_pb2
from pydantic import BaseModel
from tests.services.cost.cost_backend import CostBackend
from tests.services.filesystem.filesystem_backend import FilesystemBackend
from tests.services.registry.registry_wire import RegistryWire
from tests.services.setup.setup_wire import SetupWire
from tests.services.storage.storage_backend import StorageBackend
from tests.services.user_profile.user_profile_backend import UserProfileBackend

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.services.registry import RegistryModuleType
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.modules.tool_error import ToolError
from digitalkin.services.cost.cost_strategy import CostConfig
from digitalkin.services.cost.grpc_cost import GrpcCost
from digitalkin.services.filesystem.exceptions import FilesystemServiceError
from digitalkin.services.filesystem.filesystem_strategy import FileFilter, UploadFileData
from digitalkin.services.filesystem.grpc_filesystem import GrpcFilesystem
from digitalkin.services.knowledge.exceptions import ConnectionToolError
from digitalkin.services.knowledge.grpc_knowledge import GrpcKnowledge
from digitalkin.services.registry.exceptions import RegistryServiceError
from digitalkin.services.setup.exceptions import SetupServiceError
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.grpc_storage import GrpcStorage
from digitalkin.services.user_profile.exceptions import UserProfileServiceError
from digitalkin.services.user_profile.grpc_user_profile import GrpcUserProfile

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.security, pytest.mark.timeout(30)]


class Talk(BaseModel):
    """What the storage of these tests holds."""

    text: str


class TestRefusalLogs:
    """``WRITTEN`` is in every message, and in the identifier wherever a service may name an item by its name."""

    WRITTEN = "pr1vate"
    SAID = "File pr1vate.pdf already exists"
    IDS = ("missions:m1", "setups:s1", "setup_versions:v1")

    @pytest.fixture(autouse=True)
    async def _fast_retries(self, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
        monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
        get_client_settings.cache_clear()
        yield
        await GrpcClientWrapper.close_all_cached_channels()

    @staticmethod
    def lines(caplog: pytest.LogCaptureFixture) -> list[tuple[int, str]]:
        """The visible lines, level and message."""
        return [(r.levelno, r.getMessage()) for r in caplog.records if r.levelno >= logging.WARNING]

    async def test_a_refused_file_is_told_by_its_id(self, caplog: pytest.LogCaptureFixture) -> None:
        async with FilesystemBackend() as backend:
            files = GrpcFilesystem(*self.IDS, backend.client_config())
            refusal = backend.error("pr1vate.pdf", "ALREADY_EXISTS", self.SAID)
            backend.answer_next("UpdateFile", filesystem_dto_pb2.UpdateFileResponse(result=refusal))
            backend.answer_next("GetFile", filesystem_dto_pb2.GetFileResponse(result=refusal))
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                with pytest.raises(FilesystemServiceError, match=self.SAID):
                    await files.update_file("files:f1", new_name="pr1vate.pdf")
                with pytest.raises(FilesystemServiceError, match=self.SAID):
                    await files.get_file("files:f1")
            await files.close()

        assert self.lines(caplog) == [
            (logging.WARNING, "UpdateFile of files:f1 refused: [ALREADY_EXISTS]"),
            (logging.WARNING, "GetFile of files:f1 refused: [ALREADY_EXISTS]"),
        ]
        assert self.WRITTEN not in caplog.text

    async def test_a_file_not_deleted_is_told_by_its_id_only_when_the_deletion_named_ids(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        async with FilesystemBackend() as backend:
            files = GrpcFilesystem(*self.IDS, backend.client_config())
            for identifier in ("files:f1", "pr1vate.pdf"):
                refusal = backend.error(identifier, "FAILED_PRECONDITION", self.SAID)
                backend.answer_next("DeleteFiles", filesystem_dto_pb2.DeleteFilesResponse(results=[refusal]))
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                await files.delete_files(FileFilter(file_ids=["files:f1"]))
                await files.delete_files(FileFilter(names=["pr1vate.pdf"]))
            await files.close()

        assert self.lines(caplog) == [
            (logging.WARNING, "Result files:f1 of DeleteFiles dropped: [FAILED_PRECONDITION]"),
            (logging.WARNING, "Result #1 of DeleteFiles dropped: [FAILED_PRECONDITION]"),
        ]
        assert self.WRITTEN not in caplog.text

    @pytest.mark.parametrize("code", [grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.PERMISSION_DENIED])
    async def test_a_file_whose_update_failed_is_told_by_its_id(
        self, caplog: pytest.LogCaptureFixture, code: grpc.StatusCode
    ) -> None:
        async with FilesystemBackend() as backend:
            files = GrpcFilesystem(*self.IDS, backend.client_config())
            backend.fail_next(code, "locked")
            with (
                caplog.at_level(logging.INFO, logger="digitalkin"),
                pytest.raises((FilesystemServiceError, PermissionDeniedError)) as failed,
            ):
                await files.update_file("files:f1", new_name="pr1vate.pdf")
            await files.close()

        assert [line for line in self.lines(caplog) if "files:f1" in line[1]] == [
            (logging.WARNING, f"Update of file files:f1 not confirmed: [{code.name}]")
        ]
        assert "files:f1" not in str(failed.value)
        assert self.WRITTEN not in caplog.text

    async def test_a_deletion_whose_first_call_failed_lists_the_ids_of_that_call(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        ids = [f"files:f{rank}" for rank in range(150)]
        async with FilesystemBackend() as backend:
            files = GrpcFilesystem(*self.IDS, backend.client_config())
            backend.fail_next(grpc.StatusCode.FAILED_PRECONDITION, "locked")
            with caplog.at_level(logging.DEBUG, logger="digitalkin"), pytest.raises(FilesystemServiceError):
                await files.delete_files(FileFilter(file_ids=ids))
            await files.close()

        assert [line for line in self.lines(caplog) if "files:f0" in line[1]] == [
            (
                logging.WARNING,
                "Deletion of 150 files not confirmed: [FAILED_PRECONDITION], the first 100 are "
                f"{', '.join(ids[:100])}",
            )
        ]

    async def test_a_failed_deletion_by_name_never_tells_the_name(self, caplog: pytest.LogCaptureFixture) -> None:
        async with FilesystemBackend() as backend:
            files = GrpcFilesystem(*self.IDS, backend.client_config())
            backend.fail_next(grpc.StatusCode.PERMISSION_DENIED, "not yours")
            with caplog.at_level(logging.INFO, logger="digitalkin"), pytest.raises(PermissionDeniedError):
                await files.delete_files(FileFilter(names=["pr1vate.pdf"]))
            await files.close()

        assert (
            logging.WARNING,
            "Deletion of files by filter stopped after 0 files deleted: [PERMISSION_DENIED]",
        ) in self.lines(caplog)
        assert self.WRITTEN not in caplog.text

    async def test_two_refused_files_of_one_size_are_told_apart_by_their_rank(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        names = ("a.txt", "pr1vate1.txt", "pr1vate2.txt")
        async with FilesystemBackend() as backend:
            files = GrpcFilesystem(*self.IDS, backend.client_config())
            backend.answer_next(
                "UploadFiles",
                filesystem_dto_pb2.UploadFilesResponse(
                    results=[backend.error(name, "INTERNAL", self.SAID) for name in names[1:]],
                    bulk=bulk_pb2.BulkResponse(total_processed=2, total_failed=2),
                ),
            )
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                await files.upload_files([
                    UploadFileData(content=b"xx", name=name, content_type="text/plain", type="DOCUMENT")
                    for name in names
                ])
            await files.close()

        assert self.lines(caplog) == [
            (logging.WARNING, f"File {rank} of 3 (text/plain, 2 bytes) not stored by UploadFiles: [INTERNAL]")
            for rank in (2, 3)
        ]
        assert self.WRITTEN not in caplog.text

    @pytest.mark.parametrize("code", [grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.PERMISSION_DENIED])
    async def test_an_upload_whose_first_call_failed_tells_how_much_was_lost(
        self, caplog: pytest.LogCaptureFixture, code: grpc.StatusCode
    ) -> None:
        async with FilesystemBackend() as backend:
            files = GrpcFilesystem(*self.IDS, backend.client_config())
            backend.fail_next(code, "quota")
            with (
                caplog.at_level(logging.INFO, logger="digitalkin"),
                pytest.raises((FilesystemServiceError, PermissionDeniedError)),
            ):
                await files.upload_files([
                    UploadFileData(content=b"xx", name=f"pr1vate{rank}.txt", type="DOCUMENT") for rank in range(150)
                ])
            await files.close()

        assert [line for line in self.lines(caplog) if line[1].startswith("Upload of")] == [
            (logging.WARNING, f"Upload of 150 files (300 bytes) not confirmed: [{code.name}]")
        ]
        assert self.WRITTEN not in caplog.text

    @pytest.mark.parametrize("operation", ["ListFiles", "SearchSetups", "ListSetups"])
    async def test_an_item_refused_on_a_second_page_is_told_by_its_rank_in_the_listing(
        self, caplog: pytest.LogCaptureFixture, operation: str
    ) -> None:
        with caplog.at_level(logging.INFO, logger="digitalkin"):
            if operation == "ListFiles":
                async with FilesystemBackend() as backend:
                    files = GrpcFilesystem(*self.IDS, backend.client_config())
                    refusal = backend.error("pr1vate", "INTERNAL", self.SAID)
                    backend.answer_next(operation, filesystem_dto_pb2.ListFilesResponse(results=[refusal]))
                    await files.get_files(FileFilter(), list_size=20, offset=20)
                    await files.close()
            elif operation == "SearchSetups":
                refusal = RegistryWire.refusal("pr1vate", "INTERNAL", self.SAID)
                async with RegistryWire() as wire:
                    wire.peer.answer(operation, registry_dto_pb2.SearchSetupsResponse(results=[refusal]))
                    await wire.client.search_setups(limit=20, offset=20)
            else:
                refusal = SetupWire.refusal("pr1vate", "INTERNAL", self.SAID)
                async with SetupWire() as wire:
                    wire.peer.answer(operation, setup_dto_pb2.ListSetupsResponse(results=[refusal]))
                    await wire.client.list_setups({"limit": 20, "offset": 20})

        assert self.lines(caplog) == [(logging.WARNING, f"Result #21 of {operation} dropped: [INTERNAL]")]
        assert self.WRITTEN not in caplog.text

    async def test_a_cost_dropped_from_a_listing_is_told_by_its_rank_over_all_pages(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        refused = cost_messages_pb2.CostResult(
            identifier="pr1vate", error=bulk_pb2.OperationError(code="INTERNAL", message=self.SAID)
        )
        pages = []
        for page in range(2):
            results = [
                cost_messages_pb2.CostResult(
                    identifier=f"pr1vate{page}{rank}", cost=cost_messages_pb2.Cost(name="pr1vate", type="OTHER")
                )
                for rank in range(98)
            ]
            unknown = cost_messages_pb2.CostResult(
                identifier="pr1vate", cost=cost_messages_pb2.Cost(name="pr1vate", type=99)
            )
            answer = cost_dto_pb2.ListCostsResponse(results=[*results, refused, unknown])
            answer.bulk.pagination.total_count = 200
            pages.append(answer)
        async with CostBackend() as backend:
            cost = GrpcCost(*self.IDS, {}, backend.config())
            backend.answers["ListCosts"] = pages
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                await cost.get_filtered()
            await cost.close()

        assert [line for _, line in self.lines(caplog)] == [
            "Result #99 of ListCosts dropped: [INTERNAL]",
            "Result #100 of ListCosts dropped: its cost type 99 is not one the SDK knows",
            "Result #199 of ListCosts dropped: [INTERNAL]",
            "Result #200 of ListCosts dropped: its cost type 99 is not one the SDK knows",
        ]
        assert self.WRITTEN not in caplog.text

    async def test_a_refused_setup_is_told_by_its_id(self, caplog: pytest.LogCaptureFixture) -> None:
        refusal = SetupWire.refusal("pr1vate name", "ALREADY_EXISTS", self.SAID)
        async with SetupWire() as wire:
            wire.peer.answer("CreateSetup", setup_dto_pb2.CreateSetupResponse(result=refusal))
            wire.peer.answer("GetSetup", setup_dto_pb2.GetSetupResponse(result=refusal))
            wire.peer.answer("DeleteSetup", setup_dto_pb2.DeleteSetupResponse(result=refusal))
            wire.peer.answer("ListSetups", setup_dto_pb2.ListSetupsResponse(results=[refusal]))
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                with pytest.raises(SetupServiceError, match=self.SAID):
                    await wire.client.create_setup({"name": "pr1vate name", "content": {"a": 1}})
                with pytest.raises(SetupServiceError, match=self.SAID):
                    await wire.client.get_setup({"setup_id": "setups:s1"})
                assert await wire.client.delete_setup({"setup_id": "setups:s1"}) is False
                await wire.client.list_setups({})

        assert self.lines(caplog) == [
            (logging.WARNING, "Setup Creation refused: [ALREADY_EXISTS]"),
            (logging.WARNING, "Get Setup of setups:s1 refused: [ALREADY_EXISTS]"),
            (logging.WARNING, "Setup setups:s1 not deleted: [ALREADY_EXISTS]"),
            (logging.WARNING, "Result #1 of ListSetups dropped: [ALREADY_EXISTS]"),
        ]
        assert self.WRITTEN not in caplog.text

    async def test_a_refused_module_is_told_by_its_id(self, caplog: pytest.LogCaptureFixture) -> None:
        refusal = RegistryWire.refusal("pr1vate name", "INTERNAL", self.SAID)
        async with RegistryWire() as wire:
            wire.peer.answer("RegisterModule", registry_dto_pb2.RegisterModuleResponse(result=refusal))
            wire.peer.answer("GetModule", registry_dto_pb2.GetModuleResponse(result=refusal))
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                registered = await wire.client.register(
                    "modules:m",
                    "10.0.0.1",
                    50051,
                    "1.0.0",
                    module_type=RegistryModuleType.TOOL_MODULE,
                    schemas=RegistryWire.SCHEMAS,
                )
                with pytest.raises(RegistryServiceError, match=self.SAID):
                    await wire.client.discover_by_id("modules:m")

        assert registered is None
        assert self.lines(caplog) == [
            (logging.WARNING, "Registration of module modules:m refused by the registry: [INTERNAL]"),
            (logging.WARNING, "GetModule of modules:m refused: [INTERNAL]"),
        ]
        assert self.WRITTEN not in caplog.text

    async def test_a_refused_profile_is_told_by_its_mission(self, caplog: pytest.LogCaptureFixture) -> None:
        async with UserProfileBackend() as backend:
            backend.answers["GetUserProfile"] = [
                user_profile_dto_pb2.GetUserProfileResponse(result=backend.refusal("pr1vate", "INTERNAL", self.SAID))
            ]
            profiles = GrpcUserProfile(*self.IDS, backend.config())
            with (
                caplog.at_level(logging.INFO, logger="digitalkin"),
                pytest.raises(UserProfileServiceError, match=self.SAID),
            ):
                await profiles.get_user_profile()
            await profiles.close()

        assert self.lines(caplog) == [(logging.WARNING, "GetUserProfile of missions:m1 refused: [INTERNAL]")]
        assert self.WRITTEN not in caplog.text

    @pytest.mark.parametrize(
        ("code", "raised", "level"),
        [
            ("INTERNAL", StorageServiceError, logging.ERROR),
            ("PERMISSION_DENIED", PermissionDeniedError, logging.WARNING),
        ],
    )
    async def test_a_refused_record_is_told_by_its_id(
        self, caplog: pytest.LogCaptureFixture, code: str, raised: type[Exception], level: int
    ) -> None:
        """The traceback a caller logs for the refusal hides the message too, whatever wraps it."""
        async with StorageBackend() as backend:
            storage = GrpcStorage(*self.IDS, {"talks": Talk}, backend.client_config())
            refusal = backend.error("r1", code, self.SAID)
            backend.answer_next("CreateRecord", storage_dto_pb2.CreateRecordResponse(result=refusal))
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                with pytest.raises(raised, match=self.SAID) as refused:
                    await storage.store("talks", "r1", {"text": "x"})
                logging.getLogger("digitalkin").error(
                    "Talk not kept", exc_info=ToolError.redact_exception(refused.value)
                )
            await storage.close()

        assert self.lines(caplog) == [
            (level, f"Record talks:r1 refused by CreateRecord: [{code}]"),
            (logging.ERROR, "Talk not kept"),
        ]
        assert f"{raised.__name__}: " in caplog.text
        # The frames of the traceback quote source lines: only the refusal's own words are looked for.
        assert self.WRITTEN not in caplog.text

    async def test_a_cost_refused_on_resend_is_told_by_its_code(self, caplog: pytest.LogCaptureFixture) -> None:
        configs = {"llm": CostConfig(cost_name="llm", cost_type="TOKEN_INPUT", unit="token", rate=1.0)}
        async with CostBackend() as backend:
            cost = GrpcCost(*self.IDS, configs, backend.config())
            backend.faults["CreateCost"] = [(grpc.StatusCode.UNAVAILABLE, "restarting", False)] * 3
            await cost.add("prompt", "llm", 10.0)
            caplog.clear()
            refusal = cost_messages_pb2.CostResult(
                identifier="pr1vate", error=bulk_pb2.OperationError(code="INTERNAL", message=self.SAID)
            )
            backend.answers["CreateCost"] = [cost_dto_pb2.CreateCostResponse(result=refusal)]
            with caplog.at_level(logging.INFO, logger="digitalkin"):
                await cost.close()

        ((level, line),) = self.lines(caplog)
        assert level == logging.ERROR
        assert line.startswith("Cost prompt x10.0 lost: refused on resend, key ")
        assert line.endswith(": CostServiceError: [INTERNAL]")
        assert self.WRITTEN not in caplog.text

    async def test_a_refused_connection_shows_its_code_in_a_traceback(self, monkeypatch: pytest.MonkeyPatch) -> None:
        answer = context_dto_pb2.GetConnectionToolsResponse()
        answer.result.error.code = "PROVIDER_ERROR"
        answer.result.error.message = self.SAID

        async def answers(*_args: object, **_options: object) -> context_dto_pb2.GetConnectionToolsResponse:
            return answer

        monkeypatch.setattr(GrpcKnowledge, "_connection_rpc", answers)
        knowledge = GrpcKnowledge.__new__(GrpcKnowledge)

        with pytest.raises(ConnectionToolError, match=self.SAID) as refused:
            await knowledge.get_connection_tools("connections:c1")

        assert str(ToolError.redact_exception(refused.value)) == "ConnectionToolError: [PROVIDER_ERROR]"
