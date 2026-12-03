"""Graph service registration in ServicesConfig and ModuleContext."""

from unittest.mock import AsyncMock

from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.services.services import ServicesMode
from digitalkin.services.graph import DefaultGraph, GrpcGraph
from digitalkin.services.graph.client import KnowledgeGraph
from digitalkin.services.services_config import ServicesConfig


class TestServicesConfig:
    def test_graph_is_a_valid_strategy_name(self) -> None:
        assert "graph" in ServicesConfig.valid_strategy_names()

    def test_local_default_is_default_graph(self) -> None:
        config = ServicesConfig(mode=ServicesMode.LOCAL)
        assert config.graph is DefaultGraph
        assert isinstance(config.init_strategy("graph", "missions:m", "setups:s", "setup_versions:sv"), DefaultGraph)

    def test_remote_default_is_grpc_graph(self) -> None:
        assert ServicesConfig(mode=ServicesMode.REMOTE).graph is GrpcGraph


class TestModuleContext:
    async def test_graph_is_closed_on_cleanup(self) -> None:
        graph = AsyncMock()
        ctx = ModuleContext(
            communication=AsyncMock(),
            cost=AsyncMock(),
            filesystem=AsyncMock(),
            graph=graph,
            identity=AsyncMock(),
            registry=AsyncMock(),
            secret=AsyncMock(),
            storage=AsyncMock(),
            user_profile=AsyncMock(),
            session={"job_id": "j", "mission_id": "m", "setup_id": "s", "setup_version_id": "v"},
        )
        assert isinstance(ctx.graph, KnowledgeGraph)
        assert ctx.graph.port is graph
        await ctx.cleanup()
        graph.close.assert_awaited_once()
