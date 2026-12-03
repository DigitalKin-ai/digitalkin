"""Both strategies of the graph contract: ``DefaultGraph`` direct, and ``GrpcGraph`` over an in-process server.

The server serves a ``DefaultGraph`` through ``GraphServicer`` with the SDK ``ValidationServerInterceptor`` in its
chain, so a scenario that passes on both proves the gRPC path adds nothing and loses nothing.
"""

from typing import TYPE_CHECKING, TypeVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from google.protobuf.message import Message

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.graph import DefaultGraph, EmbeddedGraphDb, GraphStrategy, GrpcGraph
from digitalkin.services.graph.testing import GraphServicer

if TYPE_CHECKING:
    import grpc

_M = TypeVar("_M", bound=Message)


class UncheckedGrpcGraph(GrpcGraph):
    """A client that does not validate: the server's own validation is what refuses the request."""

    @classmethod
    def prepare(cls, request: _M) -> _M:
        """Copy the request and key it, nothing else.

        Args:
            request: The request message.

        Returns:
            The keyed copy.
        """
        prepared = type(request)()
        prepared.CopyFrom(request)
        if "idempotency_key" in prepared.DESCRIPTOR.fields_by_name:
            cls.ensure_key(prepared)
        return prepared


KINDS = ["default", pytest.param("grpc", marks=pytest.mark.grpc)]


class Harness:
    """Builds callers of one in-memory database through the strategy under test."""

    def __init__(self, kind: str) -> None:
        self.kind = kind
        self.db = EmbeddedGraphDb()
        self.servers: list[grpc.aio.Server] = []
        self.clients: list[GrpcGraph] = []

    async def wrap(self, local: DefaultGraph, client_cls: type[GrpcGraph] = GrpcGraph) -> GraphStrategy:
        """The strategy under test for a local engine: itself, or a client of a server executing it.

        Args:
            local: The engine acting as one caller.
            client_cls: The client class (a test may relax ``prepare`` to reach the server's validation).

        Returns:
            ``local`` or the gRPC client of a server wrapping it.
        """
        if self.kind == "default":
            return local
        server, port = await GraphServicer.start(local)
        self.servers.append(server)
        client = client_cls(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE),
            timeout=15,
            stream_timeout=15,
        )
        self.clients.append(client)
        return client

    async def caller(
        self,
        user: str = "alice",
        org: str = "acme",
        role: int = common_enums_pb2.ORG_MEMBER,
        client_cls: type[GrpcGraph] = GrpcGraph,
        **kw: object,
    ) -> GraphStrategy:
        """A caller of the shared database.

        Args:
            user: User name.
            org: Organization name.
            role: ``OrgRole`` of the caller.
            client_cls: See ``wrap``.
            **kw: Other ``DefaultGraph`` arguments (``limits``…).

        Returns:
            The strategy under test, acting as that caller.
        """
        local = DefaultGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id=f"users:{user}",
            organization_id=f"organizations:{org}-00000000",
            org_role=role,
            db=self.db,
            **kw,
        )
        return await self.wrap(local, client_cls)

    async def close(self) -> None:
        for client in self.clients:
            await client.close()
        for server in self.servers:
            await server.stop(None)
        await GrpcClientWrapper.close_all_cached_channels()
        CircuitBreaker.clear_all()


@pytest.fixture(params=KINDS)
def kind(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
async def harness(kind: str):
    h = Harness(kind)
    CircuitBreaker.clear_all()
    yield h
    await h.close()


@pytest.fixture
async def alice(harness: Harness) -> GraphStrategy:
    return await harness.caller("alice")


@pytest.fixture
async def bob(harness: Harness) -> GraphStrategy:
    return await harness.caller("bob")


@pytest.fixture
async def admin(harness: Harness) -> GraphStrategy:
    return await harness.caller("root", role=common_enums_pb2.ORG_ADMIN)


@pytest.fixture
async def mallory(harness: Harness) -> GraphStrategy:
    return await harness.caller("mallory", org="evil")
