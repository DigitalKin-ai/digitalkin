"""The real setup client over the backend double, in this process and without a socket (not a test module)."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import grpc
import grpc.aio
from tests.services.setup.mock_setup_servicer import MockSetupServicer
from typing_extensions import Self

from digitalkin.services.setup.grpc_setup import GrpcSetup

if TYPE_CHECKING:
    from google.protobuf.message import Message


class InProcessCall:
    """The servicer context of one call: the metadata sent, the status answered."""

    def __init__(self, metadata: tuple[tuple[str, str], ...]) -> None:
        self.metadata = metadata
        self.code: grpc.StatusCode | None = None
        self.details = ""

    def invocation_metadata(self) -> tuple[tuple[str, str], ...]:
        return self.metadata

    def set_code(self, code: grpc.StatusCode) -> None:
        self.code = code

    def set_details(self, details: str) -> None:
        self.details = details


class InProcessStub:
    """Calls the servicer as a channel would: messages serialized both ways, a status raised as an RPC error."""

    def __init__(self, backend: MockSetupServicer, calls: list[tuple[str, Message]]) -> None:
        self._backend = backend
        self._calls = calls
        # RPCs whose next answer is lost: the call is applied, then ends on UNAVAILABLE.
        self.lose_answer: set[str] = set()

    def __getattr__(self, rpc: str) -> Any:
        handler = object.__getattribute__(self._backend, rpc)

        async def call(request: Message, *, timeout: float | None, metadata: tuple[tuple[str, str], ...]) -> Message:
            del timeout
            received = type(request).FromString(request.SerializeToString())
            self._calls.append((rpc, received))
            context = InProcessCall(metadata)
            answer = handler(received, context)
            if context.code is not None:
                raise grpc.aio.AioRpcError(
                    context.code, grpc.aio.Metadata(), grpc.aio.Metadata(), details=context.details
                )
            if rpc in self.lose_answer:
                self.lose_answer.discard(rpc)
                raise grpc.aio.AioRpcError(
                    grpc.StatusCode.UNAVAILABLE, grpc.aio.Metadata(), grpc.aio.Metadata(), details="connection lost"
                )
            return type(answer).FromString(answer.SerializeToString())

        return call


class InProcessSetup(GrpcSetup):
    """``GrpcSetup`` on an :class:`InProcessStub`: the client's own requests, checks and error mapping.

    ``backend`` holds the state, ``calls`` every request in order. Interceptors and channel are left to
    the tests that dial ``SetupWire``.
    """

    def __init__(self) -> None:
        super().__init__()
        self.backend = MockSetupServicer()
        self.calls: list[tuple[str, Message]] = []
        self.stub = InProcessStub(self.backend, self.calls)

    def sent(self) -> list[str]:
        """The RPC names called since the last look, which clears them."""
        names = [rpc for rpc, _ in self.calls]
        self.calls.clear()
        return names

    def age_draft(self, setup_id: str, seconds: float) -> Self:
        """Move the last write of a setup's draft ``seconds`` into the past."""
        version, mission, written_at = self.backend.drafts[setup_id]
        self.backend.drafts[setup_id] = (version, mission, written_at - seconds)
        return self
