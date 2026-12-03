"""Measure a gate on the graph the back benchmarks gates on (about 100 000 triples), built once."""

import functools
from collections.abc import Callable
from typing import ClassVar

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.logger import logger
from digitalkin.services.graph.embedded.gates import EmbeddedGates
from digitalkin.services.graph.embedded.limits import EmbeddedLimits
from digitalkin.services.graph.embedded.rdf import GraphTerms
from digitalkin.services.graph.errors import DefinitionInvalidError
from digitalkin.services.graph.testing.instances import InstanceGenerator
from digitalkin.services.graph.testing.load import LoadGraph
from digitalkin.services.graph.testing.schema import DefaultSchema
from digitalkin.services.graph.testing.shared import SharedFiles


class GateBench:
    """The benchmark graph and the registration-time measure of a gate on it."""

    IRI: ClassVar[str] = "urn:dk:graph:bench"

    @classmethod
    @functools.cache
    def graph(cls, nodes: int) -> tuple[ox.Store, ox.NamedNode | ox.BlankNode]:
        """Build the benchmark graph (once per process and size).

        Args:
            nodes: Subjects of the graph (``EmbeddedLimits.bench_nodes`` gives about 100 000 triples).

        Returns:
            The store holding it in the graph ``IRI``, and one subject to bind ``?focus`` to.
        """
        triples = LoadGraph.build(InstanceGenerator(DefaultSchema.rules()).instances(), nodes, SharedFiles.SEED)
        store = ox.Store()
        store.extend(GraphTerms.quads(triples, ox.NamedNode(cls.IRI)))
        return store, triples[0].subject  # type: ignore[return-value]

    @classmethod
    def measure(cls, gates: list[graph_messages_pb2.GateDefinition], clock: Callable[[], float]) -> None:
        """Evaluate each gate on the benchmark graph and refuse one over its budget.

        A LOCAL gate runs for one focus node, the others over the whole graph.

        Args:
            gates: The described gates.
            clock: Monotonic seconds.

        Raises:
            DefinitionInvalidError: ``GATE_DEFINITION_INVALID`` for a gate over its budget.
        """
        store, focus = cls.graph(EmbeddedLimits().bench_nodes)
        for gate in gates:
            probe = graph_messages_pb2.GateDefinition()
            probe.CopyFrom(gate)
            del probe.stages[:]
            del probe.graph_patterns[:]
            report = EmbeddedGates.evaluate(
                [probe],
                0,
                "bench",
                cls.IRI,
                (),
                {focus} if gate.scope_class == graph_enums_pb2.LOCAL else None,
                None,
                store=store,
                clock=clock,
                described=True,
            )
            verdict = report.verdicts[0]
            if verdict.over_budget:
                # TODO(validate): GRAPH-GATE-BENCH a gate over its budget on 100 000 triples is refused at registration
                logger.info(
                    "[VALIDATE GRAPH-GATE-BENCH] gate %s took %.0f ms on the benchmark graph",
                    gate.gate_id,
                    verdict.elapsed_ms,
                )
                msg = f"gate {gate.gate_id} took {verdict.elapsed_ms:.0f} ms on a 100000-triple graph, over its budget"
                raise DefinitionInvalidError(graph_enums_pb2.GATE_DEFINITION_INVALID, msg)
