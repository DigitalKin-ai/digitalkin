"""``python -m digitalkin.services.graph.testing`` runs the generator."""

import sys

from digitalkin.services.graph.testing.generate import GenerateCli

if __name__ == "__main__":
    sys.exit(GenerateCli.main())
