"""GrpcSetup against Horizon's answers: the NOT_FOUND status and its structure_key resolver.

Horizon (services-provider ``grpc/services/setup/index.ts``, ``setup-version/index.ts``) never fills the
in-band ``result.error``: a missing or archived setup, version or structure key is the ``NOT_FOUND`` status.
Its ``structure-key.ts`` matches the whole key against a top-level key, else splits on ``.`` after reading
``[n]`` as an index, and answers ``{key as sent: value}``. The double of ``mock_setup_servicer`` does the
same; the peer scripts the status where a test needs it on a method the double would answer.
"""

from __future__ import annotations

import logging
import operator
from typing import Any

import grpc
import pytest
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.setup.v1 import setup_dto_pb2, setup_messages_pb2, setup_version_dto_pb2
from pydantic import BaseModel, ValidationError
from tests.services.setup.setup_wire import SetupWire

from digitalkin.services.setup.exceptions import SetupServiceError
from digitalkin.services.setup.setup_strategy import SetupData, SetupVersionData

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(20)]

CONTENT: dict[str, Any] = {
    "notes.md": "the notes file",
    "limits": {"max.tokens": 8000},
    "items": [{"title": "t0"}, {"title": "t1"}],
    "llm": {"provider": "litellm"},
}


@pytest.mark.edge_case
class TestNotFoundStatus:
    """Each method answers a NOT_FOUND status as its docstring says: a lookup error, or False for a setup's deletion."""

    @pytest.mark.parametrize(("method", "rpc", "payload"), SetupWire.CALLS)
    async def test_the_status_is_a_lookup_error_or_a_refused_deletion(
        self, wire: SetupWire, method: str, rpc: str, payload: dict[str, Any]
    ) -> None:
        wire.peer.answer(rpc, (grpc.StatusCode.NOT_FOUND, "Setup not found with id setups:s1"))

        if method == "delete_setup":
            assert await operator.methodcaller(method, payload)(wire.client) is False
            return
        with pytest.raises(SetupServiceError) as missing:
            await operator.methodcaller(method, payload)(wire.client)

        # A LookupError is what ModuleServicer.resolve_setup documents for an unknown setup.
        assert isinstance(missing.value, LookupError)
        assert str(missing.value) == f"[gRPC-client:SetupService.{rpc}] [NOT_FOUND] Setup not found with id setups:s1"

    async def test_an_archived_setup_reads_as_missing_and_is_archived_again(self, wire: SetupWire) -> None:
        """Horizon archives (``setup/index.ts:364``): GetSetup answers NOT_FOUND, a second delete answers OK."""
        setup = await wire.client.create_setup({"name": "voice", "content": {"tone": "warm"}})
        assert await wire.client.delete_setup({"setup_id": setup.id}) is True

        with pytest.raises(LookupError):
            await wire.client.get_setup({"setup_id": setup.id})
        assert await wire.client.delete_setup({"setup_id": setup.id}) is True
        assert await wire.client.delete_setup({"setup_id": "setups:never"}) is False


@pytest.mark.contract
class TestKeyedReadInHorizonForm:
    """A key path of the SDK grammar reaches Horizon in a form its resolver reads, or is resolved here."""

    @pytest.mark.parametrize(
        ("key", "sent", "value"),
        [
            pytest.param('["llm"]', "llm", {"provider": "litellm"}, id="quoted-plain-key-sent-bare"),
            pytest.param('["notes.md"]', None, "the notes file", id="quoted-dotted-key-read-whole"),
            pytest.param("llm.provider", "llm.provider", "litellm", id="plain-path"),
            pytest.param("items[1].title", "items[1].title", "t1", id="indexed-path"),
            pytest.param("items.0.title", "items.0.title", "t0", id="dotted-index"),
            pytest.param('limits["max.tokens"]', None, 8000, id="dotted-key-below-the-top-read-whole"),
            pytest.param("items[-1].title", None, "t1", id="negative-index-read-whole"),
        ],
    )
    async def test_the_part_is_answered_under_the_key_as_asked(
        self, wire: SetupWire, key: str, sent: str | None, value: object
    ) -> None:
        setup = await wire.client.create_setup({"name": "files", "content": CONTENT})
        wire.peer.calls.clear()

        read = await wire.client.get_setup({"setup_id": setup.id, "structure_key": key})

        assert read.current_setup_version.content == {key: value}
        assert wire.peer.sent("GetSetup") == [setup_dto_pb2.GetSetupRequest(setup_id=setup.id, structure_key=sent)]

    @pytest.mark.parametrize("key", ['["readme.md"]', 'limits["max.chars"]', "llm.model"])
    async def test_a_key_the_content_lacks_is_a_lookup_error(self, wire: SetupWire, key: str) -> None:
        setup = await wire.client.create_setup({"name": "files", "content": CONTENT})

        with pytest.raises(SetupServiceError) as missing:
            await wire.client.get_setup({"setup_id": setup.id, "structure_key": key})

        assert isinstance(missing.value, LookupError)

    @pytest.mark.parametrize(
        ("key", "content"),
        [
            pytest.param('["notes.md"]', {"notes": {"md": "nested"}}, id="dotted-key-absent-nested-twin"),
            pytest.param('["a[0]"]', {"a": ["first"]}, id="indexed-key-absent-list-twin"),
            pytest.param("[0].a", {"0": {"a": "keyed"}}, id="leading-index-on-an-object"),
        ],
    )
    async def test_a_key_horizon_would_walk_elsewhere_is_resolved_here(
        self, wire: SetupWire, key: str, content: dict[str, Any]
    ) -> None:
        """Sent bare, Horizon's walk would answer the twin under the key as asked: read whole, it is missing."""
        setup = await wire.client.create_setup({"name": "twins", "content": content})
        wire.peer.calls.clear()

        with pytest.raises(SetupServiceError) as missing:
            await wire.client.get_setup({"setup_id": setup.id, "structure_key": key})

        assert isinstance(missing.value, LookupError)
        assert wire.peer.sent("GetSetup") == [setup_dto_pb2.GetSetupRequest(setup_id=setup.id)]

    @pytest.mark.parametrize("key", ["..", "."])
    async def test_a_path_of_dots_is_never_sent_empty(self, wire: SetupWire, key: str) -> None:
        """An empty ``structure_key`` fails the proto's min_len 1: the setup is read whole instead."""
        setup = await wire.client.create_setup({"name": "files", "content": CONTENT})
        wire.peer.calls.clear()

        await wire.client.get_setup({"setup_id": setup.id, "structure_key": key})

        assert wire.peer.sent("GetSetup") == [setup_dto_pb2.GetSetupRequest(setup_id=setup.id)]

    async def test_a_malformed_key_is_refused_before_the_wire(self, wire: SetupWire) -> None:
        with pytest.raises(ValueError, match="malformed path"):
            await wire.client.get_setup({"setup_id": "setups:s1", "structure_key": 'limits["max'})
        assert wire.peer.calls == []


@pytest.mark.security
class TestDroppedItemLog:
    """A listed item the client cannot read is logged by its id and size: its content may hold a secret."""

    @pytest.mark.parametrize("listing", ["list_setups", "list_setup_versions"])
    async def test_the_drop_log_names_the_item_and_never_its_content(
        self, wire: SetupWire, caplog: pytest.LogCaptureFixture, listing: str
    ) -> None:
        unreadable = setup_messages_pb2.SetupVersion(
            id="setup_versions:bad", setup_id="setups:bad", version="1.0.0", content={"k": "SECRET-VALUE"}
        )
        bulk = bulk_pb2.BulkResponse(total_processed=1, pagination=pagination_pb2.PaginationResponse(total_count=1))
        if listing == "list_setups":
            item = SetupWire.setup_message("setups:bad", current_setup_version=unreadable)
            wire.peer.answer(
                "ListSetups",
                setup_dto_pb2.ListSetupsResponse(
                    results=[setup_messages_pb2.SetupResult(identifier="setups:bad", setup=item)], bulk=bulk
                ),
            )
        else:
            item = unreadable
            wire.peer.answer(
                "ListSetupVersions",
                setup_version_dto_pb2.ListSetupVersionsResponse(
                    results=[setup_messages_pb2.SetupResult(identifier="setup_versions:bad", version=item)], bulk=bulk
                ),
            )

        with caplog.at_level(logging.DEBUG, logger="digitalkin"):
            await operator.methodcaller(listing, {"setup_id": "setups:bad"})(wire.client)

        dropped = [r.getMessage() for r in caplog.records if "SETUP-LIST-SKIP-UNREADABLE" in r.getMessage()]
        assert len(dropped) == 1
        assert (
            f"{'setups:bad' if listing == 'list_setups' else 'setup_versions:bad'} ({item.ByteSize()} bytes)"
            in (dropped[0])
        )
        assert not [r.getMessage() for r in caplog.records if "SECRET-VALUE" in r.getMessage()]

    @pytest.mark.parametrize("model", [SetupVersionData, SetupData])
    def test_a_validation_error_of_a_setup_model_never_repeats_its_input(self, model: type[BaseModel]) -> None:
        """The error text is logged by every caller that drops an item; a short content sits whole in its input."""
        version = {"id": "setup_versions:v", "setup_id": "setups:s", "version": "1", "content": {"k": "SECRET-VALUE"}}
        payload = version if model is SetupVersionData else {"id": "setups:s", "current_setup_version": version}

        with pytest.raises(ValidationError) as refused:
            model.model_validate(payload)

        assert "SECRET-VALUE" not in str(refused.value)
