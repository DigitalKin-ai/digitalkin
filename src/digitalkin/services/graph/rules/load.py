"""Deterministic load graphs: clusters of valid instances cloned from the generated templates."""

import random
from collections.abc import Iterable, Mapping

import pyoxigraph as ox

from digitalkin.services.graph.canonical import GraphCanonicalizer
from digitalkin.services.graph.rules.instances import InstanceGenerator


class LoadGraph:
    """Graphs of a given node count, valid for every gate of the schema, identical for a given seed."""

    NODE = "urn:dk:node:"
    SEED = 20261125

    @classmethod
    def build(cls, instances: Mapping[ox.NamedNode, frozenset[ox.Triple]], nodes: int, seed: int) -> list[ox.Triple]:
        """Clone random instance templates until the graph holds ``nodes`` nodes.

        A node is a subject. The last clusters are chosen among the templates that fit in what is left, so the count
        is exact whenever a one-node template exists (otherwise the graph stops short of ``nodes``).

        Args:
            instances: One valid cluster per class (``InstanceGenerator.instances``).
            nodes: Target node count.
            seed: Seed of the choice of classes (``random.Random``).

        Returns:
            The triples, sorted.
        """
        rng = random.Random(seed)  # ruff: ignore[suspicious-non-cryptographic-random-usage]
        sizes = {c: len({t.subject for t in instances[c]}) for c in sorted(instances, key=str)}
        out: list[ox.Triple] = []
        total = 0
        counter = 0
        while True:
            fits = [c for c, n in sizes.items() if n <= nodes - total]
            if not fits:
                break
            kind = rng.choice(fits)
            old, new = InstanceGenerator.root(kind).value, f"{cls.NODE}{counter:08d}"
            out.extend(InstanceGenerator.move(instances[kind], old, new))
            total += sizes[kind]
            counter += 1
        return sorted(out, key=str)

    @staticmethod
    def ntriples(triples: Iterable[ox.Triple]) -> str:
        """Write sorted N-Triples.

        Args:
            triples: The triples.

        Returns:
            One triple per line, sorted.
        """
        lines = (ox.serialize(triples, format=ox.RdfFormat.N_TRIPLES) or b"").decode().splitlines()
        return "\n".join(sorted(lines)) + "\n" if lines else ""

    @staticmethod
    def digest(triples: Iterable[ox.Triple]) -> str:
        """Hash with ``rdfc10-xsd``.

        Args:
            triples: The triples.

        Returns:
            The hex sha256.
        """
        return GraphCanonicalizer.digest(triples)
