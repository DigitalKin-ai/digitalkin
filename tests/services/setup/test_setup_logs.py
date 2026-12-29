"""What the setup strategies log: ids and sizes, never what a user wrote in a setup."""

from __future__ import annotations

import logging
from typing import Any

import pytest
from pydantic import TypeAdapter, ValidationError
from tests.services.setup.setup_wire import SetupWire
from tests.services.storage.storage_backend import SdkLogTap

from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.exceptions import SetupServiceError

pytestmark = [pytest.mark.comp_services, pytest.mark.unit, pytest.mark.timeout(30)]


class TestSetupLogs:
    """Every write, read and refusal, with a marker in each text the user wrote."""

    WRITTEN = "private-words"

    @classmethod
    def payload(cls, **fields: Any) -> dict[str, Any]:
        return {
            "name": f"name {cls.WRITTEN}",
            "content": {"prompt": cls.WRITTEN, "nested": {cls.WRITTEN: [cls.WRITTEN]}},
            "documentation": f"about {cls.WRITTEN}",
            "structure": {"prompt": cls.WRITTEN},
            **fields,
        }

    async def test_a_local_setup_is_logged_by_id_only(self) -> None:
        local = DefaultSetup()
        with SdkLogTap() as log:
            created = await local.create_setup(self.payload())
            await local.update_setup(self.payload(setup_id=created.id))
            with pytest.raises(ValueError, match="Struct"):
                await local.create_setup(self.payload(content={self.WRITTEN: {self.WRITTEN}}))

        assert any(created.id in message for message in log.messages())
        assert log.messages(containing=self.WRITTEN) == []

    async def test_a_remote_setup_is_logged_by_id_only(self, wire: SetupWire) -> None:
        with SdkLogTap() as log:
            created = await wire.client.create_setup(self.payload())
            await wire.client.update_setup(self.payload(setup_id=created.id))
            await wire.client.write_revision(self.payload(setup_id=created.id))
            await wire.client.get_setup({"setup_id": created.id, "structure_key": "prompt"})

        assert any(created.id in message for message in log.messages())
        assert log.messages(logging.INFO, containing=self.WRITTEN) == []
        assert log.messages(containing=self.WRITTEN)

    @pytest.mark.parametrize(
        ("unexpected", "logged"),
        [(False, "Setup Creation failed on invalid data: "), (True, "Setup Creation failed on an unexpected error")],
        ids=["invalid-data", "unexpected"],
    )
    async def test_a_failure_is_logged_without_the_value_it_refused(
        self, wire: SetupWire, caplog: pytest.LogCaptureFixture, unexpected: bool, logged: str
    ) -> None:
        with pytest.raises(ValidationError) as refused:
            TypeAdapter(dict[str, int]).validate_python({"prompt": self.WRITTEN})
        error: Exception = refused.value
        if unexpected:
            error = RuntimeError("broken")
            error.__cause__ = refused.value

        with caplog.at_level(logging.WARNING, logger="digitalkin"), pytest.raises((SetupServiceError, ValueError)):
            async with wire.client.handle_grpc_errors("Setup Creation"):
                raise error

        (record,) = caplog.records
        assert record.levelno == (logging.ERROR if unexpected else logging.WARNING)
        assert record.getMessage().startswith(logged)
        assert ("RuntimeError" if unexpected else "int_parsing") in caplog.text
        assert self.WRITTEN not in caplog.text
