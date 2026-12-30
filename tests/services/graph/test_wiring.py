"""Graph service registration in ServicesConfig and ModuleContext."""

import logging

import pytest
from tests.services.graph.client.conftest import Logs

from digitalkin.models.module.module_context import ModuleContext
from digitalkin.models.services.services import ServicesMode
from digitalkin.services.graph import DefaultGraph, GrpcGraph
from digitalkin.services.graph.client import KnowledgeGraph, Patch, SchemaMode
from digitalkin.services.graph.client.terms import IRI
from digitalkin.services.services_config import ServicesConfig

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(30)]


class Closing:
    """A service that writes its name to a shared journal when it is closed."""

    def __init__(self, name: str, journal: list[str]) -> None:
        """Build the service.

        Args:
            name: Its name in the journal.
            journal: The shared journal.
        """
        self.name, self.journal = name, journal

    async def close(self) -> None:
        """Write the name to the journal."""
        self.journal.append(self.name)


class ClosingGraph(DefaultGraph):
    """A real local engine that writes ``graph`` to a shared journal when it is closed (then closes for real)."""

    def __init__(self, journal: list[str], fail: Exception | None = None) -> None:
        """Build the engine.

        Args:
            journal: The shared journal.
            fail: Raised by ``close`` after the journal entry.
        """
        super().__init__("missions:m1", "setups:s1", "setup_versions:sv-0000000001")
        self.journal, self.fail = journal, fail

    async def close(self) -> None:
        """Close the engine, write the journal, then raise ``fail`` when set.

        Raises:
            Exception: ``fail``.
        """
        await super().close()
        self.journal.append("graph")
        if self.fail is not None:
            raise self.fail


class Context:
    """Build a ModuleContext whose services are journalled."""

    ORDER = (
        "communication",
        "cost",
        "storage",
        "registry",
        "knowledge",
        "filesystem",
        "graph",
        "user_profile",
        "secret",
        "identity",
    )

    @staticmethod
    def build(graph: DefaultGraph, journal: list[str], borrowed: frozenset[str] | None = None) -> ModuleContext:
        """A context over ``graph`` with every other service journalled."""
        services = {
            name: Closing(name, journal)
            for name in (
                "communication",
                "cost",
                "filesystem",
                "identity",
                "knowledge",
                "registry",
                "secret",
                "storage",
                "user_profile",
            )
        }
        return ModuleContext(
            graph=graph,
            session={"job_id": "j", "mission_id": "missions:m1", "setup_id": "setups:s1", "setup_version_id": "v"},
            borrowed=borrowed,
            **services,  # type: ignore[arg-type]
        )


@pytest.mark.contract
class TestServicesConfig:
    def test_graph_is_a_valid_strategy_name(self) -> None:
        assert "graph" in ServicesConfig.valid_strategy_names()

    def test_local_default_is_default_graph(self) -> None:
        config = ServicesConfig(mode=ServicesMode.LOCAL)
        strategy = config.init_strategy("graph", "missions:m", "setups:s", "setup_versions:sv")
        assert (config.graph, type(strategy)) == (DefaultGraph, DefaultGraph)
        assert (strategy.mission_id, strategy.setup_id, strategy.setup_version_id) == (
            "missions:m",
            "setups:s",
            "setup_versions:sv",
        )

    def test_remote_default_is_grpc_graph(self) -> None:
        assert ServicesConfig(mode=ServicesMode.REMOTE).graph is GrpcGraph


@pytest.mark.lifecycle
class TestModuleContext:
    async def test_the_context_wraps_the_strategy(self, caplog: pytest.LogCaptureFixture) -> None:
        graph = ClosingGraph([])
        with Logs.capture(caplog):
            ctx = Context.build(graph, [])
        assert (type(ctx.graph), ctx.graph.port) == (KnowledgeGraph, graph)
        assert Logs.validated(caplog, "GRAPH-CONTEXT-TYPED") == [
            "[VALIDATE GRAPH-CONTEXT-TYPED] context.graph wraps ClosingGraph in a KnowledgeGraph"
        ]

    async def test_the_wrapped_graph_works(self) -> None:
        ctx = Context.build(ClosingGraph([]), [])
        result = await ctx.graph.personal("g").patch(Patch().add(IRI("urn:a"), IRI("urn:p"), 1), create=SchemaMode.OPEN)
        assert (result.created, result.version) == (True, 1)

    async def test_the_graph_is_closed_on_cleanup_in_order(self) -> None:
        journal: list[str] = []
        await Context.build(ClosingGraph(journal), journal).cleanup()
        assert journal == list(Context.ORDER)

    async def test_a_borrowed_graph_is_left_open(self) -> None:
        journal: list[str] = []
        await Context.build(ClosingGraph(journal), journal, borrowed=frozenset({"graph"})).cleanup()
        assert journal == [name for name in Context.ORDER if name != "graph"]

    async def test_a_failing_close_is_logged_and_the_rest_still_closes(self, caplog: pytest.LogCaptureFixture) -> None:
        journal: list[str] = []
        context = Context.build(ClosingGraph(journal, fail=RuntimeError("socket gone")), journal)
        with Logs.capture(caplog):
            await context.cleanup()
        assert journal == list(Context.ORDER)
        [record] = [r for r in caplog.records if r.levelno == logging.ERROR]
        assert record.getMessage() == "Error closing ClosingGraph"
        assert record.exc_info is not None
        assert str(record.exc_info[1]) == "socket gone"
