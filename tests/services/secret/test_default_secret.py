"""DefaultSecret: the in-memory secret strategy, keyed by setup.

How far it stands in for the remote strategy (the shape of a secret, refused ids) is held to the protocol
in ``test_grpc_secret.py``; this file pins the local semantics a module developer relies on.
"""

from __future__ import annotations

import logging
from typing import Any
from unittest.mock import patch

import pytest
from tests.services.storage.storage_backend import SdkLogTap

from digitalkin.services.secret.default_secret import DefaultSecret

pytestmark = [pytest.mark.comp_services, pytest.mark.timeout(10)]


@pytest.mark.unit
class TestDefaultSecret:
    """``get_secret`` answers with the secret of the strategy's own setup, or None."""

    async def test_a_setup_without_secret_reads_none_and_says_which_setup(self) -> None:
        secret = DefaultSecret("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        secret.db["setups:beta"] = {"api_key": "someone else"}

        with patch("digitalkin.services.secret.default_secret.logger") as log:
            assert await secret.get_secret() is None

        assert [call.args for call in log.warning.call_args_list] == [
            ("No secret found for setup_id: %s", "setups:alpha")
        ]

    async def test_the_stored_secret_is_read_back_whole(self) -> None:
        secret = DefaultSecret("missions:alpha", "setups:alpha", "setup_versions:alpha-1")

        secret.add_secret({"api_key": "sk-ünï", "port": "5432", "blank": "", "json": '{"id": 7}'})

        assert await secret.get_secret() == {"api_key": "sk-ünï", "port": "5432", "blank": "", "json": '{"id": 7}'}

    async def test_an_empty_secret_is_a_secret_not_a_missing_one(self) -> None:
        secret = DefaultSecret("missions:alpha", "setups:alpha", "setup_versions:alpha-1")

        secret.add_secret({})

        assert await secret.get_secret() == {}

    async def test_a_second_secret_replaces_the_first_instead_of_merging(self) -> None:
        secret = DefaultSecret("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        secret.add_secret({"api_key": "old", "region": "eu"})

        secret.add_secret({"api_key": "new"})

        assert await secret.get_secret() == {"api_key": "new"}


@pytest.mark.security
class TestSetupScope:
    """The secret belongs to the setup: the mission and the setup version do not select it."""

    async def test_strategies_sharing_one_store_read_the_secret_of_their_own_setup(self) -> None:
        alpha = DefaultSecret("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        same_setup = DefaultSecret("missions:beta", "setups:alpha", "setup_versions:alpha-2")
        near_miss = DefaultSecret("missions:alpha", "setups:alpha-2", "setup_versions:alpha-1")
        other = DefaultSecret("missions:alpha", "setups:beta", "setup_versions:alpha-1")
        same_setup.db = near_miss.db = other.db = alpha.db

        other.add_secret({"api_key": "beta"})
        alpha.add_secret({"api_key": "alpha"})

        assert [await strategy.get_secret() for strategy in (alpha, same_setup, near_miss, other)] == [
            {"api_key": "alpha"},
            {"api_key": "alpha"},
            None,
            {"api_key": "beta"},
        ]
        assert alpha.db == {"setups:beta": {"api_key": "beta"}, "setups:alpha": {"api_key": "alpha"}}


@pytest.mark.parity
class TestSecretShape:
    """The service answers a flat object of strings; ``add_secret`` takes nothing else."""

    @pytest.mark.parametrize(
        ("secret_data", "refused"),
        [
            ({"api_key": "sk-kept-out", "port": 5432}, "{'port': 'int'}"),
            ({"api_key": "sk-kept-out", "ratio": 0.5}, "{'ratio': 'float'}"),
            ({"api_key": "sk-kept-out", "enabled": True}, "{'enabled': 'bool'}"),
            ({"api_key": "sk-kept-out", "rotated_by": None}, "{'rotated_by': 'NoneType'}"),
            ({"api_key": "sk-kept-out", "scopes": ["read"]}, "{'scopes': 'list'}"),
            ({"api_key": "sk-kept-out", "oauth": {"id": "7"}}, "{'oauth': 'dict'}"),
            ({"api_key": "sk-kept-out", 7: "sk-kept-out"}, "{7: 'str'}"),
            (["api_key", "sk-kept-out"], "list"),
            ("sk-kept-out", "str"),
            (None, "NoneType"),
        ],
        ids=["int", "float", "bool", "null", "list", "nested", "non-string-key", "a-list", "a-string", "none"],
    )
    async def test_anything_but_a_dict_of_strings_is_refused_and_leaves_the_secret_as_it_was(
        self, secret_data: Any, refused: str
    ) -> None:
        secret = DefaultSecret("missions:alpha", "setups:alpha", "setup_versions:alpha-1")
        secret.add_secret({"api_key": "previous"})

        with SdkLogTap() as log, pytest.raises(ValueError) as refusal:
            secret.add_secret(secret_data)

        assert str(refusal.value) == (
            f"A secret is a flat dict of strings, as the secret service answers it; refused: {refused}"
        )
        assert log.messages(logging.WARNING) == [
            f"[VALIDATE LOCAL-SECRET-STRINGS] secret of setups:alpha refused: {refused}"
        ]
        # A secret value never reaches a log line or an error message.
        assert all("sk-kept-out" not in line for line in [str(refusal.value), *log.messages()])
        assert await secret.get_secret() == {"api_key": "previous"}
