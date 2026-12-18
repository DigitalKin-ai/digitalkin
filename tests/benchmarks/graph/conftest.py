"""Graph benchmarks run only when selected with ``-m benchmarks``; the default suite stays fast."""

import pytest


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip every test of this folder unless the marker expression selects ``benchmarks``."""
    if "benchmarks" in config.getoption("-m", default=""):
        return
    skip = pytest.mark.skip(reason="graph benchmark: run with -m benchmarks")
    for item in items:
        if item.path.parent == config.rootpath / "tests" / "benchmarks" / "graph":
            item.add_marker(skip)
