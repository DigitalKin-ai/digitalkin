"""The dataset of a gate: the data and, on a STRICT graph, the pinned ontology; {{ontology}} names it."""

import logging
from typing import Any

import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build

from digitalkin.services.graph import GraphStrategy

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]


class Onto:
    """Gates reading the ontology and the verdicts they give."""

    OWL = "http://www.w3.org/2002/07/owl#Class"
    OUTSIDE = f"SELECT ?c WHERE {{ ?c a <{OWL}> }}"
    NAMED = f"SELECT ?c WHERE {{ GRAPH {{{{ontology}}}} {{ ?c a <{OWL}> }} }}"
    DATA_ONLY = f"SELECT ?c WHERE {{ GRAPH {{{{data}}}} {{ ?c a <{OWL}> }} }}"
    UNKNOWN_CLASS = (
        "SELECT ?focus ?t WHERE { GRAPH {{data}} { ?focus a ?t } FILTER NOT EXISTS { GRAPH {{ontology}} { ?t a <"
        + OWL
        + "> } } }"
    )

    @staticmethod
    async def strict(g: GraphStrategy) -> str:
        """A STRICT graph ``g`` bound to a pinned ontology; returns the ontology sha256."""
        sha = await Build.pin(g)
        await Build.create(g, schema_mode=graph_enums_pb2.STRICT, ontology_sha256=sha)
        return sha

    @staticmethod
    async def audit(g: GraphStrategy, sparql: str) -> graph_messages_pb2.GateVerdict:
        """The verdict of a whole-graph audit by one call gate."""
        result = await g.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref(), whole_graph=True, call_gates=[Build.gate("ONTO", sparql)])
        )
        (verdict,) = [v for v in result.report.verdicts if v.gate_id == "ONTO"]
        return verdict

    @staticmethod
    def typed(*pairs: tuple[str, str]) -> graph_messages_pb2.PatchBody:
        """A patch typing each subject with its class (``EX`` names)."""
        rdf_type = graph_messages_pb2.Term(iri="http://www.w3.org/1999/02/22-rdf-syntax-ns#type")
        return graph_messages_pb2.PatchBody(
            operations=[
                graph_messages_pb2.PatchOperation(
                    add=graph_messages_pb2.Triple(subject=Build.term(s), predicate=rdf_type, object=Build.term(c))
                )
                for s, c in pairs
            ]
        )

    @staticmethod
    def rows(verdict: graph_messages_pb2.GateVerdict) -> list[dict[str, Any]]:
        """The sample rows of a verdict."""
        return [dict(r) for r in verdict.rows]


@pytest.mark.contract
class TestGateOntologyDataset:
    """STRICT: ``{{ontology}}`` is ``urn:dk:onto:<sha256>``, data and ontology are merged in the default graph."""

    async def test_a_gate_reads_the_ontology_graph(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        sha = await Onto.strict(alice)
        verdict = await Onto.audit(alice, Onto.NAMED)
        assert (verdict.status, verdict.row_count, Onto.rows(verdict)) == (
            graph_enums_pb2.FAIL,
            1,
            [{"c": f"<{EX}Thing>"}],
        )
        assert Build.logged(caplog, "GRAPH-GATE-ONTOLOGY-DATASET") == [
            f"[VALIDATE GRAPH-GATE-ONTOLOGY-DATASET] gate ONTO reads {{{{ontology}}}} as urn:dk:onto:{sha}"
        ]

    async def test_a_pattern_outside_any_graph_clause_sees_the_data_and_the_ontology(self, alice) -> None:
        await Onto.strict(alice)
        verdict = await Onto.audit(alice, Onto.OUTSIDE)
        assert (verdict.status, Onto.rows(verdict)) == (graph_enums_pb2.FAIL, [{"c": f"<{EX}Thing>"}])

    async def test_the_data_graph_does_not_hold_the_ontology(self, alice) -> None:
        await Onto.strict(alice)
        verdict = await Onto.audit(alice, Onto.DATA_ONLY)
        assert (verdict.status, verdict.row_count, Onto.rows(verdict)) == (graph_enums_pb2.PASS, 0, [])

    async def test_a_local_gate_on_a_write_reads_the_ontology(self, alice) -> None:
        await Onto.strict(alice)
        result = await alice.validate(
            graph_dto_pb2.ValidateRequest(
                ref=Build.ref(),
                patch=Onto.typed(("a", "Thing"), ("b", "Other")),
                call_gates=[Build.gate("ONTO", Onto.UNKNOWN_CLASS)],
            )
        )
        (verdict,) = [v for v in result.report.verdicts if v.gate_id == "ONTO"]
        assert (verdict.scope_class, verdict.status, Onto.rows(verdict)) == (
            graph_enums_pb2.LOCAL,
            graph_enums_pb2.FAIL,
            [{"focus": f"<{EX}b>", "t": f"<{EX}Other>"}],
        )

    async def test_the_built_in_gates_keep_their_verdicts(self, alice) -> None:
        await Onto.strict(alice)
        result = await alice.validate(
            graph_dto_pb2.ValidateRequest(
                ref=Build.ref(),
                patch=graph_messages_pb2.PatchBody(
                    operations=[*Onto.typed(("a", "Thing")).operations, *Build.add(("a", "zzz", "b")).operations]
                ),
            )
        )
        assert [
            (v.gate_id, v.status, v.row_count) for v in result.report.verdicts if v.status != graph_enums_pb2.PASS
        ] == [("CLOSED-VOCAB", graph_enums_pb2.FAIL, 1)]
        clean = await alice.validate(
            graph_dto_pb2.ValidateRequest(
                ref=Build.ref(),
                patch=Onto.typed(("a", "Thing")),
            )
        )
        assert (
            clean.report.passed,
            [v.gate_id for v in clean.report.verdicts if v.status != graph_enums_pb2.PASS],
        ) == (
            True,
            [],
        )


@pytest.mark.contract
class TestGateOntologyOpen:
    """OPEN: no ontology, ``{{ontology}}`` designates the data graph itself."""

    async def test_the_ontology_placeholder_is_the_data_graph(self, alice, caplog) -> None:
        caplog.set_level(logging.INFO, logger="digitalkin")
        await Build.create(alice)
        await alice.apply_patch(Build.patch("g", graph_enums_pb2.USERS, ("a", "bad", "x")))
        info = await Build.get(alice)
        verdict = await Onto.audit(alice, f"SELECT ?s WHERE {{ GRAPH {{{{ontology}}}} {{ ?s <{EX}bad> ?o }} }}")
        assert (verdict.status, Onto.rows(verdict)) == (graph_enums_pb2.FAIL, [{"s": f"<{EX}a>"}])
        assert Build.logged(caplog, "GRAPH-GATE-ONTOLOGY-DATASET") == [
            f"[VALIDATE GRAPH-GATE-ONTOLOGY-DATASET] gate ONTO reads {{{{ontology}}}} as {info.graph.graph_iri}"
        ]
