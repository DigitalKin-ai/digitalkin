"""The production toolkit never loads the test kit."""

import subprocess  # ruff: ignore[suspicious-subprocess-import]
import sys

import pytest

pytestmark = [pytest.mark.service_knowledge_graph, pytest.mark.comp_services, pytest.mark.unit, pytest.mark.timeout(60)]


class TestProductionImports:
    def test_importing_the_graph_toolkit_loads_no_testing_module(self) -> None:
        code = (
            "import sys\n"
            "import digitalkin.community.agno.toolkits.graph\n"
            "print(sorted(m for m in sys.modules if m.startswith('digitalkin.services.graph.testing')))\n"
        )
        run = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True)  # ruff: ignore[subprocess-without-shell-equals-true]
        assert run.stdout == "[]\n"
