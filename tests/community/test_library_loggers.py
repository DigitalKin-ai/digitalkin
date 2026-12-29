"""Tests that agno and LiteLLM log through the shared SDK handler.

Each case runs in a fresh interpreter: the libraries create their handlers at import. The probes are compiled
under a file of the library, because the source of a record follows its calling file.
"""

import json
import os
import subprocess
import sys

import pytest

pytestmark = [pytest.mark.comp_community, pytest.mark.unit]


class TestLibraryLoggers:
    """One line per library record, with ``source`` ``lib`` and the libraries' level."""

    LITELLM = """
import logging
import digitalkin.community.litellm
import litellm
exec(compile('''
for name in ("LiteLLM", "LiteLLM Router", "LiteLLM Proxy"):
    logging.getLogger(name).warning("probe <%s>", name)
''', litellm.__file__, "exec"))
"""

    AGNO = """
import digitalkin.community.agno
from agno.agent import Agent
from agno.agent._init import set_debug
from agno.team import Team
from agno.team._init import _set_debug
from agno.utils import log
agent = Agent()
# What every run does: both put the agno logger back to INFO.
set_debug(agent)
_set_debug(Team(members=[agent]))
exec(compile('''
for logger in (log.agent_logger, log.team_logger, log.workflow_logger):
    logger.info("probe info <%s>" % logger.name)
    logger.warning("probe warning <%s>" % logger.name)
''', log.__file__, "exec"))
"""

    @staticmethod
    def run(code: str, **variables: str) -> tuple[list[dict], str]:
        env = {key: value for key, value in os.environ.items() if not key.startswith(("DIGITALKIN_LOG_", "LITELLM_"))}
        done = subprocess.run(
            [sys.executable, "-c", code],
            env=env | variables,
            capture_output=True,
            text=True,
            timeout=120,
            check=True,
        )
        records = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
        return records, done.stdout + done.stderr

    def test_litellm_warning_is_one_lib_line(self) -> None:
        records, output = self.run(self.LITELLM)

        for name in ("LiteLLM", "LiteLLM Router", "LiteLLM Proxy"):
            assert output.count(f"probe <{name}>") == 1
            [record] = [r for r in records if r["message"] == f"probe <{name}>"]
            assert record["source"] == "lib"
            assert "extra" not in record

    def test_litellm_secrets_stay_redacted(self) -> None:
        secret = "sk-" + "a1B2" * 10
        _, output = self.run(
            "import logging, digitalkin.community.litellm\n"
            f"logging.getLogger('LiteLLM').warning('probe api_key=%s', '{secret}')\n"
        )

        assert "probe" in output
        assert secret not in output

    @pytest.mark.parametrize(("variables", "info_lines"), [({}, 0), ({"DIGITALKIN_LOG_LIBS_LEVEL": "INFO"}, 1)])
    def test_agno_follows_the_libs_level_after_set_debug(self, variables: dict[str, str], info_lines: int) -> None:
        records, output = self.run(self.AGNO, **variables)

        for name in ("agno", "agno-team", "agno-workflow"):
            assert output.count(f"probe info <{name}>") == info_lines
            assert output.count(f"probe warning <{name}>") == 1
            assert [r["source"] for r in records if r["message"] == f"probe warning <{name}>"] == ["lib"]

    def test_importing_digitalkin_does_not_import_the_libraries(self) -> None:
        _, output = self.run(
            "import sys, digitalkin, digitalkin.logger\nprint(sorted({'agno', 'litellm'} & set(sys.modules)))\n"
        )

        assert output.strip().splitlines()[-1] == "[]"
