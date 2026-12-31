"""GrpcErrorHandlerMixin: which exception leaves ``handle_grpc_errors`` and how bulk outcomes are read.

The ``except`` clauses of ``handle_grpc_errors`` overlap (``PermissionDeniedError`` is a
``ServerError``, a service error class may be one too), so each case below names the exact class,
message and cause that must come out. The ``<Domain>Result`` cases use real protocol messages of
several services, as a backend sends them.
"""

from __future__ import annotations

import asyncio
import logging

import pytest
from agentic_mesh_protocol.pagination.v1 import bulk_pb2
from agentic_mesh_protocol.setup.v1 import setup_messages_pb2
from agentic_mesh_protocol.storage.v1 import storage_messages_pb2

from pydantic import BaseModel, ValidationError

from digitalkin.grpc_servers.exceptions import (
    ConfigurationError,
    OperationRefusedError,
    PermissionDeniedError,
    ServerError,
    TransientServerError,
)
from digitalkin.grpc_servers.utils.grpc_error_handler import GrpcErrorHandlerMixin

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.timeout(5)]


class _Handler(GrpcErrorHandlerMixin):
    async def raise_inside(self, error: BaseException, service_error_class: type[Exception] | None = None) -> None:
        async with self.handle_grpc_errors("ReadRecord", service_error_class):
            raise error


class _PlainServiceError(Exception):
    """A service error outside the ServerError tree."""


class _ServerServiceError(ServerError):
    """A service error inside the ServerError tree, as the Grpc* strategies declare theirs."""


class _NarrowServiceError(_ServerServiceError):
    """A subclass of the service error."""


@pytest.mark.contract
class TestHandleGrpcErrors:
    @pytest.mark.parametrize(
        ("raised", "service_class", "expected_class", "expected_message"),
        [
            (
                _PlainServiceError("row locked"),
                _PlainServiceError,
                _PlainServiceError,
                "_PlainServiceError in ReadRecord: row locked",
            ),
            (
                _NarrowServiceError("row locked"),
                _ServerServiceError,
                _ServerServiceError,
                "_ServerServiceError in ReadRecord: row locked",
            ),
            (ServerError("[UNAVAILABLE] down"), None, ServerError, "ServerError in ReadRecord: [UNAVAILABLE] down"),
            (ConfigurationError("bad port"), None, ServerError, "ServerError in ReadRecord: bad port"),
            (
                ServerError("[UNAVAILABLE] down"),
                _PlainServiceError,
                ServerError,
                "gRPC ReadRecord failed: [UNAVAILABLE] down",
            ),
            (
                ServerError("[UNAVAILABLE] down"),
                _ServerServiceError,
                ServerError,
                "gRPC ReadRecord failed: [UNAVAILABLE] down",
            ),
            (KeyError("row"), _PlainServiceError, _PlainServiceError, "Unexpected error in ReadRecord: 'row'"),
            (ValueError("bad"), _ServerServiceError, _ServerServiceError, "Unexpected error in ReadRecord: bad"),
            (RuntimeError("bad"), None, ServerError, "Unexpected error in ReadRecord: bad"),
        ],
        ids=[
            "service_error",
            "service_error_subclass",
            "server_error_default_class",
            "server_error_subclass_default_class",
            "server_error_with_plain_service_class",
            "server_error_with_server_service_class",
            "unexpected_with_plain_service_class",
            "unexpected_with_server_service_class",
            "unexpected_default_class",
        ],
    )
    async def test_error_leaves_as_the_documented_class_with_its_cause(
        self,
        raised: Exception,
        service_class: type[Exception] | None,
        expected_class: type[Exception],
        expected_message: str,
    ) -> None:
        with pytest.raises(Exception) as error:  # ruff: ignore[pytest-raises-too-broad]
            await _Handler().raise_inside(raised, service_class)

        assert type(error.value) is expected_class
        assert str(error.value) == expected_message
        assert error.value.__cause__ is raised

    @pytest.mark.parametrize("service_class", [None, _PlainServiceError, _ServerServiceError])
    async def test_a_call_no_answer_confirmed_stays_transient(self, service_class: type[Exception] | None) -> None:
        """The caller must still tell "may have landed, resend under the same key" from a refusal."""
        raised = TransientServerError("[UNAVAILABLE] down (after 3 attempts)")

        with pytest.raises(TransientServerError) as error:
            await _Handler().raise_inside(raised, service_class)

        assert type(error.value) is TransientServerError
        assert str(error.value) == "gRPC ReadRecord failed: [UNAVAILABLE] down (after 3 attempts)"
        assert error.value.__cause__ is raised

    async def test_a_transient_failure_becomes_the_service_error_when_the_strategy_asks_for_it(self) -> None:
        handler = _Handler()
        handler.failed_call_as_service_error = True
        raised = TransientServerError("[UNAVAILABLE] down (after 3 attempts)")

        with pytest.raises(_ServerServiceError) as error:
            await handler.raise_inside(raised, _ServerServiceError)

        assert type(error.value) is _ServerServiceError
        assert error.value.__cause__ is raised

    async def test_body_without_error_runs_once_and_returns_normally(self) -> None:
        ran = []

        async with _Handler().handle_grpc_errors("ReadRecord", _PlainServiceError):
            ran.append("body")

        assert ran == ["body"]

    @pytest.mark.parametrize("error", [asyncio.CancelledError(), KeyboardInterrupt()], ids=["cancel", "interrupt"])
    async def test_cancellation_is_never_converted(self, error: BaseException) -> None:
        with pytest.raises(type(error)) as raised:
            await _Handler().raise_inside(error, _PlainServiceError)

        assert raised.value is error


@pytest.mark.security
class TestLogs:
    """One line per failure ``GrpcClientWrapper`` did not log, and nothing the user wrote in it."""

    class _Title(BaseModel):
        title: int

    @classmethod
    def _invalid(cls) -> ValidationError:
        with pytest.raises(ValidationError) as error:
            # The traceback quotes this line: the value is built, not written.
            cls._Title.model_validate({"title": "pr1" + "vate"})
        return error.value

    async def test_an_error_the_service_raises_is_logged_once(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.INFO, logger="digitalkin"), pytest.raises(_ServerServiceError):
            await _Handler().raise_inside(_ServerServiceError("no file answered"), _ServerServiceError)

        assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
            (logging.WARNING, "ReadRecord failed: no file answered")
        ]

    async def test_a_failed_call_turned_into_a_service_error_is_not_logged_again(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        converted = _ServerServiceError("cannot read")
        converted.__cause__ = ServerError("[UNAVAILABLE] down")

        with caplog.at_level(logging.DEBUG, logger="digitalkin"), pytest.raises(_ServerServiceError):
            await _Handler().raise_inside(converted, _ServerServiceError)

        assert caplog.messages == []

    async def test_a_service_error_caused_by_invalid_data_names_the_fields_not_the_values(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        cause = self._invalid()
        converted = _ServerServiceError(f"Invalid metadata for file 'pr1vate.pdf': {cause}")
        converted.__cause__ = cause

        with caplog.at_level(logging.INFO, logger="digitalkin"), pytest.raises(_ServerServiceError):
            await _Handler().raise_inside(converted, _ServerServiceError)

        (message,) = caplog.messages
        assert message.startswith("ReadRecord failed on invalid data: ")
        assert "title: " in message
        assert "pr1vate" not in caplog.text

    async def test_the_traceback_of_an_unexpected_error_hides_the_input(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level(logging.WARNING, logger="digitalkin"), pytest.raises(_PlainServiceError):
            await _Handler().raise_inside(self._invalid(), _PlainServiceError)

        assert caplog.messages == ["ReadRecord failed on an unexpected error"]
        assert "ValidationError" in caplog.text
        assert "pr1vate" not in caplog.text


@pytest.mark.security
class TestPermissionDeniedIsNeverMasked:
    """``PermissionDeniedError`` is a ``ServerError``: it must still leave untouched, whatever the service class."""

    @pytest.mark.parametrize(
        "service_class",
        [None, ServerError, _PlainServiceError, _ServerServiceError, PermissionDeniedError],
        ids=["default", "server_error", "plain_service", "server_service", "itself"],
    )
    async def test_same_exception_object_leaves_unwrapped(self, service_class: type[Exception] | None) -> None:
        denied = PermissionDeniedError("[/storage.v1.StorageService/ReadRecord] not your mission")

        with pytest.raises(PermissionDeniedError) as error:
            await _Handler().raise_inside(denied, service_class)

        assert error.value is denied
        assert str(error.value) == "[/storage.v1.StorageService/ReadRecord] not your mission"
        assert error.value.__cause__ is None


@pytest.mark.wire
class TestResultOutcomes:
    """``<Domain>Result`` as a backend returns it: an item, an ``OperationError``, or nothing set."""

    @staticmethod
    def _setup(identifier: str) -> setup_messages_pb2.SetupResult:
        return setup_messages_pb2.SetupResult(identifier=identifier, setup=setup_messages_pb2.Setup(id=identifier))

    @staticmethod
    def _failed(identifier: str, code: str, message: str) -> setup_messages_pb2.SetupResult:
        return setup_messages_pb2.SetupResult(
            identifier=identifier, error=bulk_pb2.OperationError(code=code, message=message)
        )

    def test_error_outcome_raises_the_service_error_naming_the_item(self) -> None:
        with pytest.raises(_PlainServiceError) as error:
            _Handler.raise_on_error(self._failed("setups:abc", "NOT_FOUND", "no such setup"), _PlainServiceError)

        assert str(error.value) == "setups:abc: NOT_FOUND no such setup"
        assert isinstance(error.value.__cause__, OperationRefusedError)
        assert error.value.__cause__.code == "NOT_FOUND"

    def test_error_outcome_of_another_domain_is_read_the_same_way(self) -> None:
        result = storage_messages_pb2.StorageResult(
            identifier="records:9", error=bulk_pb2.OperationError(code="PERMISSION_DENIED", message="not yours")
        )

        with pytest.raises(_ServerServiceError, match=r"^records:9: PERMISSION_DENIED not yours$"):
            _Handler.raise_on_error(result, _ServerServiceError)

    def test_item_and_unset_outcomes_do_not_raise(self) -> None:
        _Handler.raise_on_error(self._setup("setups:abc"), _PlainServiceError)
        _Handler.raise_on_error(setup_messages_pb2.SetupResult(identifier="setups:empty"), _PlainServiceError)

    def test_bulk_page_keeps_items_in_order_and_logs_every_dropped_one(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Errors first, in the middle and last; an item whose payload is empty is still an item."""
        monkeypatch.setattr(logging.getLogger("digitalkin"), "propagate", True)
        empty_item = setup_messages_pb2.SetupResult(identifier="setups:d", setup=setup_messages_pb2.Setup())
        page = [
            self._failed("setups:a", "PERMISSION_DENIED", "not yours"),
            self._setup("setups:b"),
            self._failed("setups:c", "NOT_FOUND", "gone"),
            empty_item,
            self._setup("setups:e"),
            self._failed("setups:f", "INTERNAL", "decode failed"),
        ]

        with caplog.at_level(logging.WARNING, logger="digitalkin"):
            kept = _Handler.successful_results("ListSetups", page)

        assert [r.identifier for r in kept] == ["setups:b", "setups:d", "setups:e"]
        assert kept[1] is empty_item
        dropped = list(dict.fromkeys(r.getMessage() for r in caplog.records if r.getMessage().startswith("Result ")))
        assert dropped == [
            "Result #1 of ListSetups dropped: [PERMISSION_DENIED]",
            "Result #3 of ListSetups dropped: [NOT_FOUND]",
            "Result #6 of ListSetups dropped: [INTERNAL]",
        ]

    @pytest.mark.parametrize("count", [0, 1, 3])
    def test_page_of_errors_only_is_an_empty_list_not_an_error(self, count: int) -> None:
        page = [self._failed(f"setups:{i}", "NOT_FOUND", "gone") for i in range(count)]

        assert _Handler.successful_results("ListSetups", iter(page)) == []

    def test_result_from_a_repeated_field_of_a_real_response_is_filtered(self) -> None:
        """The input is the protobuf repeated container a response carries, after a wire round-trip."""
        from agentic_mesh_protocol.setup.v1 import setup_dto_pb2

        sent = setup_dto_pb2.ListSetupsResponse(
            results=[self._setup("setups:a"), self._failed("setups:b", "NOT_FOUND", "gone"), self._setup("setups:c")]
        )
        received = setup_dto_pb2.ListSetupsResponse.FromString(sent.SerializeToString())

        kept = _Handler.successful_results("ListSetups", received.results)

        assert [(r.identifier, r.WhichOneof("outcome")) for r in kept] == [("setups:a", "setup"), ("setups:c", "setup")]
