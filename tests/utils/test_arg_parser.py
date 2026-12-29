"""The help of a parser built on ``ArgParser``."""

import sys
from argparse import ArgumentParser

import pytest

from digitalkin.utils.arg_parser import ArgParser

pytestmark = [pytest.mark.comp_utils, pytest.mark.unit]


def test_help_prints_the_help_of_each_subcommand_on_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    class Handler(ArgParser):
        def _add_subparser_args(self, parser: ArgumentParser) -> None:
            commands = parser.add_subparsers()
            commands.add_parser("serve").add_argument("--port", help="port to listen on")
            commands.add_parser("check").add_argument("--deep", help="check everything")

    monkeypatch.setattr(sys, "argv", ["prog", "--help"])

    with pytest.raises(SystemExit) as ended:
        Handler("prog")

    printed = capsys.readouterr()
    assert not ended.value.code
    assert printed.out.startswith("usage: prog [-h]")
    assert "port to listen on" in printed.out
    assert "check everything" in printed.out
    assert not printed.err
