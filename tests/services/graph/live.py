"""``GrpcGraph`` callers: of an in-process server over a local engine, or of a live shard (``DK_GRAPH_LIVE_TARGET``).

The shard trusts the ``x-dk-principal-bin`` metadata the services provider normally sets: a hand-built principal makes
any user of any organization a caller, with no database fixture. Ids carry a run suffix, so the callers of one run
are colleagues and never meet another run. Record ids use ``_``, never ``-``: the shard would merge the contexts.
The shard checks organization membership with Clerk where a person is named (ACL subject, responsible user): a forged
user is no member, so a test that names a person skips on the shard. Without ``DK_GRAPH_LIVE_TARGET`` no live case
is collected.
"""

import os
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

import grpc
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.graph.v1 import graph_messages_pb2, graph_service_pb2_grpc

from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.grpc_servers.models import ClientConfig
from digitalkin.models.settings.utils.channel import SecurityMode
from digitalkin.services.graph import GrpcGraph
from digitalkin.services.graph.graph_strategy import GraphStrategy
from digitalkin.services.graph.testing.servicer import GraphServicer


class Principal:
    """Adds the principal to every call."""

    def __init__(self, principal: graph_messages_pb2.Principal) -> None:
        self.pair = ("x-dk-principal-bin", principal.SerializeToString())

    def details(self, call: grpc.aio.ClientCallDetails) -> grpc.aio.ClientCallDetails:
        return grpc.aio.ClientCallDetails(
            call.method,
            call.timeout,
            grpc.aio.Metadata(*(call.metadata or ()), self.pair),
            call.credentials,
            call.wait_for_ready,
        )


class UnaryPrincipal(Principal, grpc.aio.UnaryUnaryClientInterceptor):
    async def intercept_unary_unary(
        self, continuation: Callable[..., Awaitable[Any]], details: Any, request: Any
    ) -> Any:
        return await continuation(self.details(details), request)


class StreamPrincipal(Principal, grpc.aio.UnaryStreamClientInterceptor):
    async def intercept_unary_stream(
        self, continuation: Callable[..., Awaitable[Any]], details: Any, request: Any
    ) -> Any:
        return await continuation(self.details(details), request)


class UploadPrincipal(Principal, grpc.aio.StreamUnaryClientInterceptor):
    async def intercept_stream_unary(
        self, continuation: Callable[..., Awaitable[Any]], details: Any, requests: Any
    ) -> Any:
        return await continuation(self.details(details), requests)


class LiveGraph:
    """Callers of the shard named by ``DK_GRAPH_LIVE_TARGET``, and of an in-process server."""

    @staticmethod
    def target() -> str:
        return os.environ.get("DK_GRAPH_LIVE_TARGET", "")

    @classmethod
    def params(
        cls, *values: Any, case_id: str | None = None, marks: tuple[pytest.MarkDecorator, ...] = ()
    ) -> list[Any]:
        """The live parameter, collected only when ``DK_GRAPH_LIVE_TARGET`` names a shard.

        Args:
            *values: The parameter values.
            case_id: The parameter id.
            marks: Marks added to ``grpc``.

        Returns:
            One parameter, or none without a shard.
        """
        return [pytest.param(*values, id=case_id, marks=[pytest.mark.grpc, *marks])] if cls.target() else []

    @staticmethod
    @asynccontextmanager
    async def served(strategy: GraphStrategy) -> AsyncGenerator[GrpcGraph, None]:
        """A client of an in-process ``GraphServicer`` executing ``strategy``, closed on exit.

        Args:
            strategy: The local engine acting as one caller.

        Yields:
            The client.
        """
        server, port = await GraphServicer.start(strategy)
        client = GrpcGraph(
            "missions:m1",
            "setups:s1",
            "setup_versions:sv-0000000001",
            ClientConfig(host="127.0.0.1", port=port, security=SecurityMode.INSECURE),
            timeout=15,
            stream_timeout=15,
        )
        try:
            yield client
        finally:
            await client.close()
            await server.stop(None)
            await GrpcClientWrapper.close_all_cached_channels()
            CircuitBreaker.clear_all()

    @staticmethod
    def user_id(user: str, run: str) -> str:
        """The id of the user named ``user`` in run ``run``."""
        return f"users:{user.replace('-', '_')}_{run}"

    @staticmethod
    def org_id(org: str, run: str) -> str:
        """The id of the organization named ``org`` in run ``run``."""
        return f"organizations:{org.replace('-', '_')}_{run}"

    @classmethod
    @asynccontextmanager
    async def caller(
        cls,
        user: str,
        org: str,
        role: int = common_enums_pb2.ORG_MEMBER,
        run: str | None = None,
        client_cls: type[GrpcGraph] = GrpcGraph,
    ) -> AsyncGenerator[GrpcGraph, None]:
        """A fresh caller named after ``user``, of a fresh organization named after ``org``, closed on exit.

        Callers given the same ``run`` share their ids: two users of one ``org`` are colleagues.

        Args:
            user: User name (``users:<user>_<run>``).
            org: Organization name (``organizations:<org>_<run>``).
            role: ``OrgRole`` of the caller.
            run: Run suffix shared by the callers of one test (a fresh one when omitted).
            client_cls: The client class (a test may relax ``prepare`` to reach the shard's validation).

        Yields:
            The client.
        """
        host, port = cls.target().rsplit(":", 1)
        client = client_cls(
            "missions:parity",
            "",
            "",
            ClientConfig(host=host, port=int(port), security=SecurityMode.INSECURE),
            timeout=30,
            stream_timeout=60,
        )
        run = run or uuid.uuid4().hex[:12]
        principal = graph_messages_pb2.Principal(
            user_id=cls.user_id(user, run),
            organization_id=cls.org_id(org, run),
            org_role=role,
            mission_id="missions:parity",
            task_id=f"parity_{uuid.uuid4().hex[:12]}",
            mission_type="task",
        )
        channel = grpc.aio.insecure_channel(
            cls.target(),
            interceptors=[UnaryPrincipal(principal), StreamPrincipal(principal), UploadPrincipal(principal)],
        )
        client.stub = graph_service_pb2_grpc.GraphServiceStub(channel)
        try:
            yield client
        finally:
            await channel.close()
            await client.close()
            await GrpcClientWrapper.close_all_cached_channels()
            CircuitBreaker.clear_all()
