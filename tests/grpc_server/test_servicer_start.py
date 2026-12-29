"""A server starts whatever the formats of its module declare: the names masked in the log are a help, not a need."""

from __future__ import annotations

from typing import Annotated, Any, ClassVar

import pytest
from pydantic import BaseModel, SecretStr

from digitalkin.debug_value import DebugValue
from tests.grpc_server.grpc_server_support import ProbeModule, ServedModule

pytestmark = [pytest.mark.comp_grpc_server, pytest.mark.unit]


class OddSetup(BaseModel):
    """A field whose annotation has no hash."""

    note: Annotated[str, {"a": 1}] | None = None
    door: SecretStr = SecretStr("")


class TestServicerStart:
    """The registration of the marked fields never stops a server."""

    @pytest.mark.parametrize("missing", ["secret_format", "setup_format"])
    async def test_a_module_without_a_format(self, monkeypatch: pytest.MonkeyPatch, missing: str) -> None:
        class Undeclared(ProbeModule):
            name = "Undeclared"

        for owner in Undeclared.__mro__:
            if missing in vars(owner):
                monkeypatch.delattr(owner, missing)

        assert ServedModule(Undeclared, monkeypatch).servicer.module_class is Undeclared

    async def test_an_annotation_without_a_hash(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(DebugValue, "secret_fields", set())

        class Odd(ProbeModule):
            name = "Odd"
            setup_format: ClassVar[Any] = OddSetup

        ServedModule(Odd, monkeypatch)

        assert "door" in DebugValue.secret_fields
