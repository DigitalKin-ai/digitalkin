"""Blank nodes on every backend: ``isBLANK`` / ``isIRI`` / ``STR``, labels scoped to one request or one result.

``graph_messages.proto``: a blank node label is scoped to one request or one result. A patch or an update that writes
``_:b`` names a node of that request; a later request naming ``_:b`` (or the label a result showed) never reaches the
stored node. Results are compared up to relabelling, never by label text. Known gap of the shard, not tested here:
``ORDER BY`` still ranks those blank nodes among the IRIs.
"""

import logging
import re
from typing import Any

import pyoxigraph as ox
import pytest
from agentic_mesh_protocol.graph.v1 import graph_dto_pb2, graph_enums_pb2, graph_messages_pb2
from tests.services.graph.conftest import EX, Build
from tests.services.graph.contract.builders import Req
from tests.services.graph.contract.conftest import Harness

from digitalkin.services.graph import GateViolationError, GraphStrategy

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.timeout(60)]

Row = list[tuple[str, str]]


class Blank:
    """Terms, patches and result readers for blank-node tests."""

    P = f"{EX}p"
    Q = f"{EX}q"

    @staticmethod
    def term(iri: str = "", blank: str = "", lexical: str | None = None) -> graph_messages_pb2.Term:
        if blank:
            return graph_messages_pb2.Term(blank_node=blank)
        if lexical is not None:
            return graph_messages_pb2.Term(literal=graph_messages_pb2.Literal(lexical=lexical))
        return graph_messages_pb2.Term(iri=iri)

    @classmethod
    def add(cls, s: graph_messages_pb2.Term, p: str, o: graph_messages_pb2.Term) -> graph_messages_pb2.PatchOperation:
        return graph_messages_pb2.PatchOperation(
            add=graph_messages_pb2.Triple(subject=s, predicate=cls.term(p), object=o)
        )

    @classmethod
    def remove(
        cls, s: graph_messages_pb2.Term, p: str, o: graph_messages_pb2.Term
    ) -> graph_messages_pb2.PatchOperation:
        return graph_messages_pb2.PatchOperation(
            remove=graph_messages_pb2.Triple(subject=s, predicate=cls.term(p), object=o)
        )

    @classmethod
    def patch(cls, *ops: graph_messages_pb2.PatchOperation) -> graph_dto_pb2.ApplyPatchRequest:
        body = graph_messages_pb2.PatchBody(operations=list(ops))
        return graph_dto_pb2.ApplyPatchRequest(ref=Build.ref("g"), patch=body)

    @classmethod
    def update(cls, sparql: str) -> graph_dto_pb2.ApplyPatchRequest:
        return graph_dto_pb2.ApplyPatchRequest(
            ref=Build.ref("g"), patch=graph_messages_pb2.PatchBody(sparql_update=sparql)
        )

    @staticmethod
    def kind(term: graph_messages_pb2.Term) -> tuple[str, str]:
        which = term.WhichOneof("value")
        return {"iri": ("i", term.iri), "blank_node": ("b", term.blank_node)}.get(
            which or "", ("l", term.literal.lexical)
        )

    @classmethod
    async def select(cls, alice: GraphStrategy, sparql: str) -> list[Row]:
        """The rows of a SELECT over ``g``, each value as ``(kind, text)`` with ``b`` for a blank node."""
        frames = [f async for f in alice.query(Req.select("g", sparql=sparql))]
        return [
            [cls.kind(t) for t in row.values]
            for frame in frames
            if frame.WhichOneof("frame") == "solutions"
            for row in frame.solutions.rows
        ]

    @staticmethod
    def relabel(rows: list[Row]) -> list[Row]:
        """Rename the blank nodes ``0``, ``1``... in the order of their first appearance."""
        names: dict[str, str] = {}
        return [
            [("b", names.setdefault(text, str(len(names)))) if kind == "b" else (kind, text) for kind, text in row]
            for row in rows
        ]

    @classmethod
    async def content(cls, alice: GraphStrategy) -> list[Row]:
        """Every triple of ``g``, blank nodes renamed, in an order that does not depend on their labels."""
        rows = await cls.select(alice, "SELECT ?s ?p ?o WHERE { ?s ?p ?o }")
        return cls.relabel(sorted(rows, key=lambda r: ([(0, "") if k == "b" else (1, t) for k, t in r])))

    @classmethod
    async def stored(cls, alice: GraphStrategy) -> list[str]:
        """The labels the engine shows for the blank subjects of ``g``."""
        rows = await cls.select(alice, "SELECT DISTINCT ?s WHERE { ?s ?p ?o FILTER(isBLANK(?s)) }")
        return sorted(text for ((_, text),) in rows)


@pytest.mark.parity
class TestBlankNodeFunctions:
    """A stored blank node is a blank node: ``isBLANK`` true, ``isIRI`` / ``isURI`` false, ``STR`` an error."""

    async def test_isblank_isiri_isuri_and_str(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        await alice.apply_patch(Blank.patch(Blank.add(Blank.term(blank="b"), Blank.P, Blank.term(lexical="1"))))
        got = await Blank.select(
            alice,
            f"SELECT (isBLANK(?s) AS ?blank) (isIRI(?s) AS ?iri) (isURI(?s) AS ?uri) (STR(?s) AS ?text) "
            f"WHERE {{ ?s <{Blank.P}> ?o }}",
        )
        assert got == [[("l", "true"), ("l", "false"), ("l", "false"), ("l", "")]]

    async def test_a_filter_on_isblank_keeps_the_blank_subjects_only(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        await alice.apply_patch(
            Blank.patch(
                Blank.add(Blank.term(blank="b"), Blank.P, Blank.term(lexical="1")),
                Blank.add(Blank.term(f"{EX}s"), Blank.P, Blank.term(lexical="2")),
            )
        )
        blank = await Blank.select(alice, "SELECT ?o WHERE { ?s ?p ?o FILTER(isBLANK(?s)) }")
        iri = await Blank.select(alice, "SELECT ?o WHERE { ?s ?p ?o FILTER(isIRI(?s)) }")
        assert (blank, iri) == ([[("l", "1")]], [[("l", "2")]])


@pytest.mark.parity
class TestLabelsAreRequestScoped:
    """The label ``_:b`` of a patch is a node of that patch; no later request reaches the stored node by it."""

    async def seeded(self, alice: GraphStrategy) -> list[Row]:
        await alice.create_graph(Req.create())
        await alice.apply_patch(
            Blank.patch(
                Blank.add(Blank.term(blank="b"), Blank.P, Blank.term(lexical="1")),
                Blank.add(Blank.term(blank="b"), Blank.Q, Blank.term(f"{EX}o")),
            )
        )
        return await Blank.content(alice)

    async def test_one_label_in_one_patch_is_one_node(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        assert await self.seeded(alice) == [
            [("b", "0"), ("i", Blank.P), ("l", "1")],
            [("b", "0"), ("i", Blank.Q), ("i", f"{EX}o")],
        ]

    async def test_the_same_label_in_a_later_patch_is_another_node(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.seeded(alice)
        await alice.apply_patch(Blank.patch(Blank.add(Blank.term(blank="b"), Blank.P, Blank.term(lexical="2"))))
        assert await Blank.content(alice) == [
            [("b", "0"), ("i", Blank.P), ("l", "1")],
            [("b", "1"), ("i", Blank.P), ("l", "2")],
            [("b", "0"), ("i", Blank.Q), ("i", f"{EX}o")],
        ]

    async def test_a_label_added_and_removed_in_one_patch_leaves_nothing(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        await alice.apply_patch(
            Blank.patch(
                Blank.add(Blank.term(blank="y"), Blank.P, Blank.term(lexical="7")),
                Blank.remove(Blank.term(blank="y"), Blank.P, Blank.term(lexical="7")),
            )
        )
        assert await Blank.content(alice) == []

    @pytest.mark.parametrize("by", ["written", "shown"])
    @pytest.mark.parametrize("op", ["remove", "remove_matching", "replace_values"])
    async def test_a_later_patch_naming_the_stored_label_changes_nothing(
        self, op: str, by: str, harness: Harness
    ) -> None:
        alice = await harness.caller("alice", "org-a")
        before = await self.seeded(alice)
        label = "b" if by == "written" else (await Blank.stored(alice))[0]
        subject = Blank.term(blank=label)
        operation = {
            "remove": Blank.remove(subject, Blank.P, Blank.term(lexical="1")),
            "remove_matching": graph_messages_pb2.PatchOperation(
                remove_matching=graph_messages_pb2.TriplePattern(subject=subject)
            ),
            "replace_values": graph_messages_pb2.PatchOperation(
                replace_values=graph_messages_pb2.ReplaceValues(
                    subject=subject, predicate=Blank.term(Blank.P), values=[Blank.term(lexical="9")]
                )
            ),
        }[op]
        written = await alice.apply_patch(Blank.patch(operation))
        content = await Blank.content(alice)
        if op == "replace_values":
            assert content == [
                [("b", "0"), ("i", Blank.P), ("l", "1")],
                [("b", "1"), ("i", Blank.P), ("l", "9")],
                [("b", "0"), ("i", Blank.Q), ("i", f"{EX}o")],
            ]
        else:
            assert (written.unchanged, content) == (True, before)

    async def test_a_remove_naming_a_blank_object_by_its_shown_label_changes_nothing(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        await alice.apply_patch(Blank.patch(Blank.add(Blank.term(f"{EX}s"), Blank.P, Blank.term(blank="b"))))
        before = await Blank.content(alice)
        label = await self.object_label(alice)
        remove = Blank.remove(Blank.term(f"{EX}s"), Blank.P, Blank.term(blank=label))
        written = await alice.apply_patch(Blank.patch(remove))
        assert (written.unchanged, await Blank.content(alice)) == (True, before)

    @staticmethod
    async def object_label(alice: GraphStrategy) -> str:
        rows = await Blank.select(alice, "SELECT ?o WHERE { ?s ?p ?o FILTER(isBLANK(?o)) }")
        return rows[0][0][1]

    async def test_each_new_label_of_a_patch_is_logged_once(
        self, harness: Harness, caplog: pytest.LogCaptureFixture
    ) -> None:
        harness.skip_live("the in-process engine logs its [VALIDATE] lines")
        caplog.set_level(logging.INFO, logger="digitalkin")
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        await alice.apply_patch(
            Blank.patch(
                Blank.add(Blank.term(blank="b"), Blank.P, Blank.term(lexical="1")),
                Blank.add(Blank.term(blank="b"), Blank.Q, Blank.term(blank="c")),
            )
        )
        assert Build.logged(caplog, "GRAPH-BLANK-LABEL-SCOPE") == [
            "[VALIDATE GRAPH-BLANK-LABEL-SCOPE] label _:b is scoped to this patch",
            "[VALIDATE GRAPH-BLANK-LABEL-SCOPE] label _:c is scoped to this patch",
        ]

    async def test_an_update_naming_a_blank_node_makes_a_node_per_run(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        insert = f'INSERT DATA {{ _:b <{Blank.P}> "3" }}'
        await alice.apply_patch(Blank.update(insert))
        await alice.apply_patch(Blank.update(insert))
        assert await Blank.content(alice) == [
            [("b", "0"), ("i", Blank.P), ("l", "3")],
            [("b", "1"), ("i", Blank.P), ("l", "3")],
        ]

    async def test_an_update_deletes_a_blank_node_it_matches_with_a_variable(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.seeded(alice)
        await alice.apply_patch(Blank.update(f'DELETE WHERE {{ ?s <{Blank.P}> "1" }}'))
        assert await Blank.content(alice) == [[("b", "0"), ("i", Blank.Q), ("i", f"{EX}o")]]


@pytest.mark.parity
class TestBlankNodesInResults:
    """Every result that shows a blank node shows a blank node, whatever the engine calls it."""

    LABEL = re.compile(r"^[A-Za-z0-9_]+$")

    async def seeded(self, alice: GraphStrategy) -> None:
        await alice.create_graph(Req.create())
        await alice.apply_patch(
            Blank.patch(
                Blank.add(Blank.term(blank="b"), Blank.P, Blank.term(lexical="1")),
                Blank.add(Blank.term(f"{EX}s"), Blank.P, Blank.term(blank="c")),
            )
        )

    async def test_export_writes_blank_nodes(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.seeded(alice)
        frames = [
            f
            async for f in alice.export_graph(
                graph_dto_pb2.ExportRequest(ref=Build.ref("g"), format=graph_enums_pb2.N_TRIPLES)
            )
        ]
        document = b"".join(f.chunk.data for f in frames if f.WhichOneof("frame") == "chunk")
        triples = sorted(
            (type(q.subject).__name__, type(q.object).__name__)
            for q in ox.parse(document, format=ox.RdfFormat.N_TRIPLES)
        )
        assert triples == [("BlankNode", "Literal"), ("NamedNode", "BlankNode")]

    async def test_diff_versions_shows_blank_nodes(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.seeded(alice)
        frames = [
            f
            async for f in alice.diff_versions(
                graph_dto_pb2.DiffVersionsRequest(ref=Build.ref("g"), from_version=1, to_version=2)
            )
        ]
        added = [t for f in frames if f.WhichOneof("frame") == "page" for t in f.page.added]
        shown = sorted((Blank.kind(t.subject)[0], Blank.kind(t.object)[0]) for t in added)
        assert (shown, all(self.LABEL.match(Blank.kind(t.subject)[1]) for t in added if t.subject.blank_node)) == (
            [("b", "l"), ("i", "b")],
            True,
        )

    async def test_a_gate_row_shows_the_blank_node(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await alice.create_graph(Req.create())
        gate = graph_messages_pb2.GateDefinition(
            gate_id="G",
            sparql=f"SELECT ?focus WHERE {{ GRAPH {{{{data}}}} {{ ?focus <{Blank.P}> ?o }} }}",
            pass_when=graph_enums_pb2.EMPTY,
        )
        with pytest.raises(GateViolationError) as refused:
            await alice.apply_patch(
                graph_dto_pb2.ApplyPatchRequest(
                    ref=Build.ref("g"),
                    patch=Blank.patch(Blank.add(Blank.term(blank="b"), Blank.P, Blank.term(lexical="1"))).patch,
                    call_gates=[gate],
                )
            )
        rows = [dict(r) for v in refused.value.gate_report.verdicts for r in v.rows]
        assert [(list(r), r["focus"].startswith("_:")) for r in rows] == [(["focus"], True)]

    async def test_a_gate_over_a_stored_blank_node_sees_a_blank_node(self, harness: Harness) -> None:
        alice = await harness.caller("alice", "org-a")
        await self.seeded(alice)
        gate: Any = graph_messages_pb2.GateDefinition(
            gate_id="G",
            sparql=f"ASK {{ GRAPH {{{{data}}}} {{ ?s <{Blank.P}> ?o FILTER(isBLANK(?s) && !isIRI(?s)) }} }}",
            pass_when=graph_enums_pb2.ASK_FALSE,
        )
        audit = await alice.validate(
            graph_dto_pb2.ValidateRequest(ref=Build.ref("g"), whole_graph=True, call_gates=[gate])
        )
        assert [(v.gate_id, v.status) for v in audit.report.verdicts] == [("G", graph_enums_pb2.FAIL)]
