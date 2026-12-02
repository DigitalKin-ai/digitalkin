"""Command line: ``python -m digitalkin.services.graph.testing.generate --nodes N --seed S --out FILE``.

Writes a deterministic N-Triples graph of ``N`` nodes valid for the schema (the built-in ``DefaultSchema``, or
``--ontology`` / ``--shapes`` Turtle files) and prints ``{nodes, seed, triples, sha256}`` (``rdfc10-xsd``).
``--shared-dir DIR`` instead writes every generated file of the shared corpus (see ``tests/shared/README.md``).
"""

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path

from digitalkin.services.graph.rules.compiler import RuleCompiler
from digitalkin.services.graph.testing.instances import InstanceGenerator
from digitalkin.services.graph.testing.load import LoadGraph
from digitalkin.services.graph.testing.schema import DefaultSchema
from digitalkin.services.graph.testing.shared import SharedFiles


class GenerateCli:
    """Entry point of the generator."""

    @classmethod
    def main(cls, argv: Sequence[str] | None = None) -> int:
        """Run the command.

        Args:
            argv: Arguments (default: ``sys.argv``).

        Returns:
            The exit code.
        """
        parser = argparse.ArgumentParser(prog="python -m digitalkin.services.graph.testing.generate")
        parser.add_argument("--nodes", type=int, help="number of nodes of the graph")
        parser.add_argument("--seed", type=int, default=SharedFiles.SEED, help="seed of the choice of classes")
        parser.add_argument("--out", type=Path, help="N-Triples file to write")
        parser.add_argument("--ontology", type=Path, help="Turtle ontology (default: the built-in schema)")
        parser.add_argument("--shapes", type=Path, help="Turtle SHACL shapes (default: the built-in schema)")
        parser.add_argument("--shared-dir", type=Path, help="write the shared corpus files below this directory")
        args = parser.parse_args(argv)
        if args.shared_dir is not None:
            for path in SharedFiles.write(args.shared_dir):
                sys.stdout.write(f"{path}\n")
            return 0
        if args.nodes is None or args.out is None:
            parser.error("--nodes and --out are required (or --shared-dir)")
        if args.ontology or args.shapes:
            rules = RuleCompiler.compile(
                ontology=args.ontology.read_text(encoding="utf-8") if args.ontology else None,
                shapes=args.shapes.read_text(encoding="utf-8") if args.shapes else None,
            )
        else:
            rules = DefaultSchema.rules()
        triples = LoadGraph.build(InstanceGenerator(rules).instances(), args.nodes, args.seed)
        args.out.write_text(LoadGraph.ntriples(triples), encoding="utf-8")
        summary = {"nodes": args.nodes, "seed": args.seed, "triples": len(triples), "sha256": LoadGraph.digest(triples)}
        sys.stdout.write(json.dumps(summary) + "\n")
        return 0


if __name__ == "__main__":
    sys.exit(GenerateCli.main())
