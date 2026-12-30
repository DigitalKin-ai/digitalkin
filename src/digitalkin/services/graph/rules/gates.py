"""Evaluation of compiled gates on a set of triples (the audit semantic: the whole content, no delta)."""

from collections.abc import Iterable

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.services.graph.embedded.gates import EmbeddedGates


class GateEvaluator:
    """Run gates directly on pyoxigraph through ``EmbeddedGates``, budgets removed so timing never flips a verdict."""

    @staticmethod
    def unbudgeted(gates: Iterable[graph_messages_pb2.GateDefinition]) -> tuple[graph_messages_pb2.GateDefinition, ...]:
        """Copy gates without their time budget, described once so no evaluation describes them again.

        Args:
            gates: The gates.

        Returns:
            The described copies.
        """
        out = []
        for gate in gates:
            copy = EmbeddedGates.describe(gate)
            copy.ClearField("budget_ms")
            out.append(copy)
        return tuple(out)

    @staticmethod
    def verdicts(
        gates: Iterable[graph_messages_pb2.GateDefinition], triples: Iterable[ox.Triple]
    ) -> list[graph_messages_pb2.GateVerdict]:
        """Evaluate gates on a whole content.

        Args:
            gates: Gates from ``unbudgeted`` (described, no budget: a deterministic result).
            triples: The content.

        Returns:
            One verdict per gate, in order.
        """
        report = EmbeddedGates.evaluate(
            gates, graph_enums_pb2.STAGE_AUDIT, "g", "urn:dk:graph:g", triples, None, None, described=True
        )
        return list(report.verdicts)

    @classmethod
    def failing(
        cls, gates: Iterable[graph_messages_pb2.GateDefinition], triples: Iterable[ox.Triple]
    ) -> dict[str, int]:
        """Gates that do not pass.

        Args:
            gates: The gates.
            triples: The content.

        Returns:
            Gate id to offending rows (a gate in error counts 1000).
        """
        out: dict[str, int] = {}
        for v in cls.verdicts(gates, triples):
            if v.status == graph_enums_pb2.FAIL:
                out[v.gate_id] = v.row_count
            elif v.status != graph_enums_pb2.PASS:
                out[v.gate_id] = 1000
        return out
