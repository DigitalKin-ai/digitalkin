"""Mutation runner: every gate must fail on the edit that breaks it and pass on the neighbour, or the suite fails."""

import dataclasses
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

import pyoxigraph as ox
from agentic_mesh_protocol.graph.v1 import graph_enums_pb2, graph_messages_pb2

from digitalkin.exceptions import DigitalKinError
from digitalkin.services.graph.rules.compiler import CompiledRules
from digitalkin.services.graph.rules.edit import Edit
from digitalkin.services.graph.rules.gates import GateEvaluator
from digitalkin.services.graph.rules.instances import InstanceGenerator
from digitalkin.services.graph.rules.mutation import Mutation, MutationGrid
from digitalkin.services.graph.rules.schema import SchemaView
from digitalkin.services.graph.rules.triple_index import Vocab


class GateNeverFiresError(DigitalKinError, AssertionError):
    """A gate was not proven: no edit makes it fail while its neighbour passes."""


@dataclass(frozen=True, slots=True)
class Proof:
    """One row of the grid, run.

    Attributes:
        gate_id: The gate.
        component: The constraint (``sh:minCount``...), ``synthesized`` when no grid row existed.
        label: The variant (``grid``, ``self-loop``, ``2-cycle``, ``long-cycle``, ``synthesized``).
        base: The class of the node the edit was applied to (``bare`` / ``node`` when no instance fits).
        ok: The gate passed on the base, failed on ``broken`` and passed on ``neighbour``.
        detail: Why it did not hold, when ``ok`` is false.
        broken: The failing graph.
        neighbour: The passing graph.
        broken_rows: Offending rows the gate reported on ``broken``.
    """

    gate_id: str
    component: str
    label: str
    base: str
    ok: bool
    detail: str
    broken: frozenset[ox.Triple]
    neighbour: frozenset[ox.Triple]
    broken_rows: int


@dataclass(frozen=True, slots=True)
class MutationReport:
    """The outcome of a run.

    Attributes:
        gates: The gates, by id.
        proofs: Every row run.
        unproven: Gates with no proof, or with a proof that did not hold.
    """

    gates: Mapping[str, graph_messages_pb2.GateDefinition]
    proofs: tuple[Proof, ...]
    unproven: tuple[str, ...]

    def fired(self) -> set[str]:
        """Return the gates proven to fire.

        Returns:
            Their ids.
        """
        return set(self.gates) - set(self.unproven)

    def assert_all_fire(self) -> None:
        """Fail when a gate never fires.

        Raises:
            GateNeverFiresError: Listing each unproven gate with the reason of its last attempt.
        """
        if not self.unproven:
            return
        lines = []
        for gid in self.unproven:
            why = [p.detail or "ok" for p in self.proofs if p.gate_id == gid] or ["no mutation and no witness found"]
            lines.append(f"{gid} ({self.gates[gid].description}): {'; '.join(why)}")
        msg = "gates that never fire:\n" + "\n".join(lines)
        raise GateNeverFiresError(msg)


class MutationRunner:
    """Replays the mutation grid on generated instances, with gates evaluated directly on pyoxigraph.

    A grid row with no witness on one side, a gate without row (SHACL-SPARQL, ``rdfs:domain``) and a row the caller
    does not supply are covered by a search: single triples added to an instance until the gate fails.
    """

    def __init__(self, rules: CompiledRules, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]]) -> None:
        """Prepare a run.

        Args:
            rules: The compiled rules.
            instances: One valid cluster per class (``InstanceGenerator.instances``).
        """
        self.rules = rules
        self.instances = instances
        self.schema = SchemaView(rules)
        self.gates = {g.gate_id: g for g in GateEvaluator.unbudgeted(rules.gates)}
        self.checked: dict[tuple[str, frozenset[ox.Triple]], bool] = {}

    @classmethod
    def expand(cls, m: Mutation) -> list[tuple[str, Mutation]]:
        """List the variants of a row; an acyclic gate is also run on a 2-cycle and a long cycle.

        Args:
            m: A grid row.

        Returns:
            Labelled rows.
        """
        if m.component != "kg:AcyclicProperty" or m.path is None:
            return [("grid", m)]
        focus, path = ox.NamedNode(Vocab.FOCUS_MUTATION), ox.NamedNode(m.path)
        v = [MutationGrid.fresh(i) for i in range(6)]
        chain = tuple(ox.Triple(v[i], path, v[i + 1]) for i in range(4))
        return [
            ("self-loop", m),
            (
                "2-cycle",
                dataclasses.replace(
                    m,
                    break_values=(v[0],),
                    break_context=(ox.Triple(v[0], path, focus),),
                    pass_values=(v[0],),
                    pass_context=(ox.Triple(v[0], path, v[1]),),
                ),
            ),
            (
                "long-cycle",
                dataclasses.replace(
                    m,
                    break_values=(v[0],),
                    break_context=(*chain, ox.Triple(v[4], path, focus)),
                    pass_values=(v[0],),
                    pass_context=(*chain, ox.Triple(v[4], path, v[5])),
                ),
            ),
        ]

    def bases(self, targets: Iterable[str]) -> list[tuple[str, ox.NamedNode, frozenset[ox.Triple]]]:
        """List the instances an edit can start from.

        Args:
            targets: Target classes (N-Triples) of the gate; empty = any instance.

        Returns:
            (name, focus, triples): instances of a target class or subclass, else every instance, then a bare node.
        """
        wanted = {ox.NamedNode(t.strip("<>")) for t in targets}
        out = [
            (Edit.local(c.value), InstanceGenerator.root(c), triples)
            for c, triples in self.instances.items()
            if not wanted or self.schema.supers.get(c, {c}) & wanted
        ]
        if wanted and not out:
            return [("node", min(wanted, key=str), frozenset())]
        return [*out, ("bare", ox.NamedNode(InstanceGenerator.ROOT + "focus"), frozenset())]

    def verdict(self, gate_id: str, triples: frozenset[ox.Triple]) -> graph_messages_pb2.GateVerdict:
        """Evaluate one gate on a graph.

        Args:
            gate_id: The gate.
            triples: The graph.

        Returns:
            Its verdict.
        """
        return GateEvaluator.verdicts([self.gates[gate_id]], triples)[0]

    def prove(self, m: Mutation, label: str) -> Proof:
        """Run one row on every base until it holds.

        Args:
            m: The row (both sides present, a single property path).
            label: The variant.

        Returns:
            The proof, ``ok`` false with the reason of the last base when none holds.
        """
        passing, failing = graph_enums_pb2.PASS, graph_enums_pb2.FAIL
        detail = "no base"
        for name, focus, base in self.bases(m.targets):
            if self.verdict(m.gate_id, base).status != passing:
                detail = f"the gate already fails on the valid {name} instance"
                continue
            try:
                broken = frozenset(
                    Edit.replace(base, focus, m.path or "", m.break_values or (), m.break_context, inverse=m.inverse)
                )
                neighbour = frozenset(
                    Edit.replace(base, focus, m.path or "", m.pass_values or (), m.pass_context, inverse=m.inverse)
                )
            except (ValueError, TypeError) as e:
                detail = f"on {name}: {e}"
                continue
            b, n = self.verdict(m.gate_id, broken), self.verdict(m.gate_id, neighbour)
            if b.status == failing and n.status == passing:
                return Proof(
                    gate_id=m.gate_id,
                    component=m.component,
                    label=label,
                    base=name,
                    ok=True,
                    detail="",
                    broken=broken,
                    neighbour=neighbour,
                    broken_rows=b.row_count,
                )
            detail = (
                f"{label} on {name}: broken {graph_enums_pb2.GateStatus.Name(b.status)}, "
                f"neighbour {graph_enums_pb2.GateStatus.Name(n.status)}"
            )
        return Proof(
            gate_id=m.gate_id,
            component=m.component,
            label=label,
            base="",
            ok=False,
            detail=detail,
            broken=frozenset(),
            neighbour=frozenset(),
            broken_rows=0,
        )

    def synthesize(self, gate_id: str) -> Proof:
        """Search a witness for a gate with no usable grid row: one value of one property added to an instance.

        Args:
            gate_id: The gate.

        Returns:
            The proof, ``ok`` false when no candidate makes the gate fail.
        """
        props = {p.value for p in self.schema.props} | {
            m.path for m in self.rules.mutations if m.path is not None and not m.path.startswith("urn:dk:mutation:")
        }
        stock = MutationGrid.stock(self.schema.classes)
        for name, focus, base in self.bases(()):
            if self.verdict(gate_id, base).status != graph_enums_pb2.PASS:
                continue
            for path in sorted(props):
                for value, ctx in stock:
                    broken = frozenset(Edit.replace(base, focus, path, (value,), ctx, inverse=False))
                    v = self.verdict(gate_id, broken)
                    if v.status == graph_enums_pb2.FAIL:
                        return Proof(
                            gate_id=gate_id,
                            component="synthesized",
                            label="synthesized",
                            base=name,
                            ok=True,
                            detail="",
                            broken=broken,
                            neighbour=base,
                            broken_rows=v.row_count,
                        )
        return Proof(
            gate_id=gate_id,
            component="synthesized",
            label="synthesized",
            base="",
            ok=False,
            detail="no witness found by search",
            broken=frozenset(),
            neighbour=frozenset(),
            broken_rows=0,
        )

    def run(self, extra: Iterable[Mutation] = ()) -> MutationReport:
        """Prove every gate.

        Args:
            extra: Hand-written rows (a gate the grid cannot describe: aggregates over several nodes, long paths).

        Returns:
            The proofs and the gates left unproven.

        Raises:
            ValueError: An extra row names a gate that does not exist.
        """
        rows = [*self.rules.mutations, *extra]
        unknown = {m.gate_id for m in rows} - set(self.gates)
        if unknown:
            msg = f"mutations for unknown gates: {sorted(unknown)}"
            raise ValueError(msg)
        proofs: list[Proof] = []
        unproven: list[str] = []
        for gid in sorted(self.gates):
            usable = [
                m
                for m in rows
                if m.gate_id == gid and m.path is not None and m.break_values is not None and m.pass_values is not None
            ]
            found = [self.prove(v, label) for m in usable for label, v in self.expand(m)] or [self.synthesize(gid)]
            proofs += found
            if not all(p.ok for p in found):
                unproven.append(gid)
        return MutationReport(self.gates, tuple(proofs), tuple(unproven))
