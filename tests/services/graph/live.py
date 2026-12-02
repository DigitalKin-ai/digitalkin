"""A ``GrpcGraph`` caller of a live graph-service shard (``DK_GRAPH_LIVE_TARGET=host:port``).

The shard trusts the ``x-dk-principal-bin`` metadata the services provider normally sets: a hand-built principal makes
any user of any organization a caller, with no database fixture. A fresh user of a fresh organization per test keeps runs apart.
"""

import os
import uuid
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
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
    """Callers of the shard named by ``DK_GRAPH_LIVE_TARGET``."""

    @staticmethod
    def target() -> str:
        return os.environ.get("DK_GRAPH_LIVE_TARGET", "")

    @classmethod
    def skip(cls) -> pytest.MarkDecorator:
        return pytest.mark.skipif(
            not cls.target(), reason="set DK_GRAPH_LIVE_TARGET=host:port of a graph-service shard"
        )

    @classmethod
    @asynccontextmanager
    async def caller(
        cls, user: str, org: str, role: int = common_enums_pb2.ORG_MEMBER
    ) -> AsyncGenerator[GrpcGraph, None]:
        """A fresh caller named after ``user``, of a fresh organization named after ``org``, closed on exit.

        Yields:
            The client.
        """
        host, port = cls.target().rsplit(":", 1)
        client = GrpcGraph(
            "missions:parity",
            "",
            "",
            ClientConfig(host=host, port=int(port), security=SecurityMode.INSECURE),
            timeout=30,
            stream_timeout=60,
        )
        principal = graph_messages_pb2.Principal(  # no '-' in a record id: the shard would merge the contexts
            user_id=f"users:{user}_{uuid.uuid4().hex[:12]}",
            organization_id=f"organizations:{org.replace('-', '_')}_{uuid.uuid4().hex[:12]}",
            org_role=role,
            mission_id="missions:parity",
            task_id=f"parity-{uuid.uuid4().hex[:12]}",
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
