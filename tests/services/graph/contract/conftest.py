"""The three backends of the graph contract: ``DefaultGraph``, ``GrpcGraph`` over an in-process server, a live shard.

``default`` calls the local engine directly. ``grpc`` calls a ``GraphServicer`` wrapping the same engine, with the
SDK ``ValidationServerInterceptor`` in its chain: a scenario that passes on both proves the gRPC path adds nothing
and loses nothing. ``live`` calls the graph-service shard named by ``DK_GRAPH_LIVE_TARGET`` with forged principals
(skipped without it, as in CI): one run id per test keeps its graphs apart from every other test.
"""

import uuid
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack
from typing import TYPE_CHECKING, Any, TypeVar

import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from google.protobuf.message import Message
from tests.services.graph.live import LiveGraph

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


class Backend:
    """Parameters of the ``kind`` fixture: which backend a test runs on."""

    @staticmethod
    def local() -> list[Any]:
        """The in-process backends: the engine, and the gRPC client of a server wrapping it."""
        return ["default", pytest.param("grpc", marks=pytest.mark.grpc)]

    @classmethod
    def all(cls, live_bug: str = "") -> list[Any]:
        """Every backend; ``live_bug`` makes the live run a strict xfail with that ``BUG(back): ...`` reason.

        Args:
            live_bug: Why the shard departs from the spec, empty when it does not.

        Returns:
            The three parameters.
        """
        marks = [pytest.mark.grpc, LiveGraph.skip()]
        if live_bug:
            marks.append(pytest.mark.xfail(strict=True, reason=live_bug))
        return [*cls.local(), pytest.param("live", marks=marks)]

    @classmethod
    def diverging(cls, live_bug: str) -> pytest.MarkDecorator:
        """Run a test on every backend, the live one a strict xfail.

        Args:
            live_bug: ``BUG(back): ...``, the departure of the shard from the spec.

        Returns:
            The parametrization overriding the ``kind`` fixture.
        """
        return pytest.mark.parametrize("kind", cls.all(live_bug))

    @classmethod
    def sdk_bug(cls, bug: str) -> pytest.MarkDecorator:
        """Run a test on every backend, the in-process ones a strict xfail (the live shard follows the spec).

        Args:
            bug: ``BUG: ...``, the departure of ``DefaultGraph`` from the spec.

        Returns:
            The parametrization overriding the ``kind`` fixture.
        """
        xfail = pytest.mark.xfail(strict=True, reason=bug)
        return pytest.mark.parametrize(
            "kind",
            [
                pytest.param("default", marks=xfail),
                pytest.param("grpc", marks=[pytest.mark.grpc, xfail]),
                *cls.all()[2:],
            ],
        )

    @classmethod
    def wire_only(cls) -> pytest.MarkDecorator:
        """Run a test on the in-process backends only (it scripts or inspects the server side)."""
        return pytest.mark.parametrize("kind", cls.local())


KINDS = Backend.local()  # read by tests/services/graph/client/conftest.py (W1): drop once it calls Backend.local()


class Harness:
    """Builds callers of one store through the backend under test."""

    def __init__(self, kind: str, request: pytest.FixtureRequest | None = None) -> None:
        self.kind = kind
        self.request = request
        self.db = EmbeddedGraphDb()
        self.run = uuid.uuid4().hex[:12]
        self.servers: list[grpc.aio.Server] = []
        self.clients: list[GrpcGraph] = []
        self.stack = AsyncExitStack()

    @property
    def live(self) -> bool:
        """True on the live shard."""
        return self.kind == "live"

    def user(self, name: str) -> str:
        """The user id a caller named ``name`` has on this backend.

        Args:
            name: The user name given to ``caller``.

        Returns:
            The ``users:...`` id.
        """
        return LiveGraph.user_id(name, self.run) if self.live else f"users:{name}"

    def org(self, name: str) -> str:
        """The organization id a caller of ``name`` has on this backend.

        Args:
            name: The organization name given to ``caller``.

        Returns:
            The ``organizations:...`` id.
        """
        return LiveGraph.org_id(name, self.run) if self.live else f"organizations:{name}-00000000"

    def skip_live(self, reason: str) -> None:
        """Skip the test on the live shard.

        Args:
            reason: Why the live shard cannot run it.
        """
        if self.live:
            pytest.skip(f"live: {reason}")

    def diverges(self, live_bug: str) -> None:
        """Expect the rest of the test to fail on the live shard, strictly.

        Args:
            live_bug: ``BUG(back): ...``, the departure of the shard from the spec.
        """
        if self.live and self.request is not None:
            self.request.applymarker(pytest.mark.xfail(strict=True, reason=live_bug))

    def sdk_bug(self, bug: str) -> None:
        """Expect the rest of the test to fail on the in-process backends, strictly.

        Args:
            bug: ``BUG: ...``, the departure of ``DefaultGraph`` from the spec.
        """
        if not self.live and self.request is not None:
            self.request.applymarker(pytest.mark.xfail(strict=True, reason=bug))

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
        if self.live:
            pytest.fail("wrap serves a local engine: a live test builds its callers with caller()")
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
        **kw: Any,
    ) -> GraphStrategy:
        """A caller of the shared store.

        Args:
            user: User name.
            org: Organization name.
            role: ``OrgRole`` of the caller.
            client_cls: See ``wrap``.
            **kw: Other ``DefaultGraph`` arguments (``limits``…); the live shard has its own, so it skips.

        Returns:
            The strategy under test, acting as that caller.
        """
        if self.live:
            if kw:
                pytest.skip(f"live: the shard's {sorted(kw)} are its own configuration")
            return await self.stack.enter_async_context(
                LiveGraph.caller(user, org, role, run=self.run, client_cls=client_cls)
            )
        local = DefaultGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            user_id=self.user(user),
            organization_id=self.org(org),
            org_role=role,
            db=self.db,
            **kw,
        )
        return await self.wrap(local, client_cls)

    async def close(self) -> None:
        """Close every client, server and live caller."""
        await self.stack.aclose()
        for client in self.clients:
            await client.close()
        for server in self.servers:
            await server.stop(None)
        await GrpcClientWrapper.close_all_cached_channels()
        CircuitBreaker.clear_all()


@pytest.fixture(params=Backend.all())
def kind(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
async def harness(kind: str, request: pytest.FixtureRequest) -> AsyncIterator[Harness]:
    h = Harness(kind, request)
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
