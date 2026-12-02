"""Short valid examples, one per class, as the toolkit's ``describe`` shows them to the agent."""

from collections.abc import Mapping

import pyoxigraph as ox

from digitalkin.services.graph.rules.compiler import CompiledRules


class GenerationError(Exception):
    """No instance of a class satisfies every gate (the constraints contradict each other or need a cycle)."""


class ExampleBuilder:
    """Turns generated instances into Turtle snippets."""

    @staticmethod
    def build(
        rules: CompiledRules,
        instances: Mapping[ox.NamedNode, frozenset[ox.Triple]] | None = None,
        prefixes: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        """One valid instance per class, as Turtle.

        Args:
            rules: The compiled rules.
            instances: Already generated instances; generated from the rules when omitted (this needs the
                ``testing`` generator, imported on demand).
            prefixes: Prefixes to abbreviate IRIs in the snippets.

        Returns:
            Class IRI to a Turtle snippet (a few triples, sorted), sorted by class.

        Raises:
            GenerationError: A class has no valid instance.
        """
        if instances is None:
            from digitalkin.services.graph.testing.instances import InstanceGenerator

            instances = InstanceGenerator(rules).instances()
        return {
            c.value: (
                ox.serialize(sorted(instances[c], key=str), format=ox.RdfFormat.TURTLE, prefixes=dict(prefixes or {}))
                or b""
            ).decode()
            for c in sorted(instances, key=str)
        }
