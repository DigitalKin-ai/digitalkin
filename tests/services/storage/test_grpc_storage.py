"""GrpcStorage against a StorageService that follows the protocol.

Every test drives the real client (channel, interceptors, retry loop, circuit breaker, protobuf
serialization) against ``StorageBackend``: a ``grpc.aio`` server that checks each request against
its ``buf.validate`` rules and answers as the service does. Only the service itself is faked, and
none of its code comes from the SDK.
"""

import asyncio
import datetime as dt
import logging
import re
from collections.abc import AsyncIterator, Iterator
from typing import Any, ClassVar

import grpc
import pytest
from agentic_mesh_protocol.common.v1 import common_enums_pb2
from agentic_mesh_protocol.pagination.v1 import bulk_pb2, pagination_pb2
from agentic_mesh_protocol.storage.v1 import storage_dto_pb2, storage_messages_pb2
from google.protobuf import json_format, text_format
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, Field
from tests.services.storage.storage_backend import SdkLogTap, StorageBackend

from digitalkin.grpc_servers.exceptions import PermissionDeniedError
from digitalkin.grpc_servers.interceptors.request_ids import RequestContext
from digitalkin.grpc_servers.utils.circuit_breaker import CircuitBreaker
from digitalkin.models.grpc_servers.circuit_breaker import CBState
from digitalkin.models.services.filesystem import FileType
from digitalkin.models.services.services import Context
from digitalkin.models.services.storage import DataType, Visibility
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.storage.exceptions import StorageServiceError
from digitalkin.services.storage.grpc_storage import GrpcStorage

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(20)]


class Note(BaseModel):
    title: str
    rank: int = 0


class Free(BaseModel, extra="allow"):
    pass


class Report(BaseModel):
    name: str
    file_type: FileType
    seen_at: dt.datetime
    scores: dict[str, float] = Field(default_factory=dict)
    lines: list[int] = Field(default_factory=list)
    owner: str | None = None


class Call:
    """One public operation on record ``r1`` of the ``notes`` collection, picked by name."""

    rpc: ClassVar[dict[str, str]] = {
        "store": "CreateRecord",
        "read": "GetRecord",
        "update": "UpdateRecord",
        "remove": "DeleteRecord",
        "list": "ListRecords",
        "remove_collection": "DeleteCollection",
    }

    @staticmethod
    async def run(storage: GrpcStorage, operation: str, context: Context = Context.MISSIONS) -> Any:
        match operation:
            case "store":
                return await storage.store("notes", "r1", {"title": "new"}, context=context)
            case "read":
                return await storage.read("notes", "r1", context=context)
            case "update":
                return await storage.update("notes", "r1", {"title": "new"}, context=context)
            case "upsert":
                return await storage.upsert("notes", "r1", {"title": "new"}, context=context)
            case "remove":
                return await storage.remove("notes", "r1", context=context)
            case "list":
                return await storage.list("notes", context=context)
            case _:
                return await storage.remove_collection("notes", context=context)

    @staticmethod
    def typed(value: Any) -> Any:
        """Return ``value`` with the type of every leaf, so ``1``, ``1.0`` and ``True`` differ."""
        if isinstance(value, dict):
            return {key: Call.typed(item) for key, item in value.items()}
        if isinstance(value, list):
            return [Call.typed(item) for item in value]
        return (type(value).__name__, value)

    @staticmethod
    def as_read(value: Any) -> Any:
        """Return what the contract says a stored JSON value reads back as."""
        if isinstance(value, dict):
            return {key: Call.as_read(item) for key, item in value.items()}
        if isinstance(value, list):
            return [Call.as_read(item) for item in value]
        if isinstance(value, bool) or not isinstance(value, int | float):
            return value
        # Struct holds doubles: a whole number below 2**53 in magnitude is an int, anything else (±2**53 too) a float.
        return int(value) if float(value).is_integer() and abs(value) < 2**53 else float(value)


@pytest.fixture
def request_ids() -> Iterator[None]:
    token = RequestContext.bind(task_id="tasks:t1", setup_id="setups:s1", mission_id="missions:m1")
    yield
    RequestContext.reset(token)


@pytest.fixture
async def backend() -> AsyncIterator[StorageBackend]:
    async with StorageBackend() as running:
        yield running


@pytest.fixture
async def storage(
    backend: StorageBackend, request_ids: None, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[GrpcStorage]:
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
    get_client_settings.cache_clear()
    client = GrpcStorage(
        "missions:m1",
        "setups:s1",
        "setup_versions:sv1",
        {"notes": Note, "free": Free, "reports": Report},
        backend.client_config(),
    )
    yield client
    await client.close()
    get_client_settings.cache_clear()


@pytest.mark.wire
class TestRequestsOnTheWire:
    """Each operation sends exactly one request, and the service's own rules accept it."""

    @pytest.mark.parametrize("operation", ["store", "read", "update", "remove", "list", "remove_collection"])
    @pytest.mark.parametrize(("kind", "wire_kind"), [(Context.MISSIONS, 1), (Context.SETUP, 2)])
    async def test_an_owner_context_is_sent_as_its_kind_only(
        self, storage: GrpcStorage, backend: StorageBackend, operation: str, kind: Context, wire_kind: int
    ) -> None:
        await Call.run(storage, operation, kind)

        assert backend.rpcs() == [Call.rpc[operation]]
        request = backend.calls[0][1]
        assert request.context == wire_kind
        assert request.collection == "notes"
        if operation not in {"list", "remove_collection"}:
            assert request.record_id == "r1"
        assert backend.refused == []

    async def test_a_cross_owner_listing_is_sent_as_its_kind(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        await storage.list("notes", context=Context.USERS)

        assert [request.context for request in backend.requests("ListRecords")] == [3]
        assert backend.refused == []

    @pytest.mark.parametrize("kind", [Context.UNSPECIFIED, Context.ORGANIZATIONS])
    @pytest.mark.parametrize("operation", ["store", "read", "update", "upsert", "remove", "list", "remove_collection"])
    async def test_a_context_the_service_refuses_is_refused_before_any_request(
        self, storage: GrpcStorage, backend: StorageBackend, kind: Context, operation: str
    ) -> None:
        """UNSPECIFIED breaks ``not_in: 0``; ORGANIZATIONS is no storage scope of the services provider."""
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})

        with pytest.raises(ValueError, match=rf"^Storage has no {kind.name} context"):
            await Call.run(storage, operation, kind)

        assert backend.calls == []
        assert backend.records["missions:m1", "notes", "r1"].data["title"] == "kept"

    async def test_a_setup_version_id_without_its_prefix_is_still_the_setup_kind(
        self, backend: StorageBackend, request_ids: None
    ) -> None:
        client = GrpcStorage("missions:m1", "setups:s1", "sv-raw-7", {"notes": Note}, backend.client_config())
        try:
            await client.store("notes", "r1", {"title": "a"}, context=Context.SETUP)
            await client.store("notes", "r1", {"title": "b"})
        finally:
            await client.close()

        assert [request.context for request in backend.requests("CreateRecord")] == [2, 1]

    async def test_every_request_carries_the_ambient_ids(self, storage: GrpcStorage, backend: StorageBackend) -> None:
        for operation in ("store", "read", "update", "list", "remove", "remove_collection"):
            await Call.run(storage, operation)

        assert len(backend.headers) == 6
        for headers in backend.headers:
            assert {key: headers.get(key) for key in ("x-task-id", "x-setup-id", "x-mission-id")} == {
                "x-task-id": "tasks:t1",
                "x-setup-id": "setups:s1",
                "x-mission-id": "missions:m1",
            }

    async def test_store_sends_the_payload_as_json_with_its_type_and_scope(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        await storage.store(
            "reports",
            "rep-1",
            {
                "name": "a.png",
                "file_type": FileType.IMAGE,
                "seen_at": dt.datetime(2026, 1, 1, 12, 30, tzinfo=dt.timezone(dt.timedelta(hours=2))),
                "scores": {"precision": 0.25},
                "lines": [3, 1, 2],
            },
            data_type=DataType.VIEW,
            visibility=Visibility.INTERNAL,
            context=Context.SETUP,
        )

        assert [json_format.MessageToDict(r, preserving_proto_field_name=True) for _, r in backend.calls] == [
            {
                "context": "SETUP_VERSIONS",
                "collection": "reports",
                "record_id": "rep-1",
                "data_type": "VIEW",
                "visibility": "INTERNAL",
                "data": {
                    "name": "a.png",
                    "file_type": "FILE_TYPE_IMAGE",
                    "seen_at": "2026-01-01T12:30:00+02:00",
                    "scores": {"precision": 0.25},
                    "lines": [3, 1, 2],
                    "owner": None,
                },
            }
        ]

    @pytest.mark.parametrize(
        ("data_type", "wire_type"),
        [(DataType.OUTPUT, 1), (DataType.VIEW, 2), (DataType.LOGS, 3), (DataType.OTHER, 4)],
    )
    async def test_a_data_type_is_sent_and_read_back_as_itself(
        self, storage: GrpcStorage, backend: StorageBackend, data_type: DataType, wire_type: int
    ) -> None:
        stored = await storage.store("notes", "r1", {"title": "a"}, data_type=data_type)
        created = await storage.upsert("notes", "r2", {"title": "b"}, data_type=data_type)

        assert [request.data_type for request in backend.requests("CreateRecord")] == [wire_type, wire_type]
        assert stored.data_type is data_type
        assert created.data_type is data_type
        assert (await storage.read("notes", "r2")).data_type is data_type

    @pytest.mark.parametrize(
        ("visibility", "wire_scope"),
        [(Visibility.UNSPECIFIED, 0), (Visibility.PUBLIC, 1), (Visibility.PRIVATE, 2), (Visibility.INTERNAL, 3)],
    )
    async def test_a_scope_is_sent_as_its_wire_number_on_create_and_update(
        self, storage: GrpcStorage, backend: StorageBackend, visibility: Visibility, wire_scope: int
    ) -> None:
        await storage.store("notes", "r1", {"title": "a"}, visibility=visibility)
        await storage.update("notes", "r1", {"title": "b"}, visibility=visibility)

        assert [request.visibility for _, request in backend.calls] == [wire_scope, wire_scope]
        assert backend.refused == []

    async def test_a_listing_filter_is_sent_in_the_caller_order_without_unspecified(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        await storage.list("notes", visibilities=[Visibility.INTERNAL, Visibility.UNSPECIFIED, Visibility.PUBLIC])
        await storage.list("notes", visibilities=[Visibility.UNSPECIFIED])
        await storage.list("notes")

        assert [list(request.visibilities) for request in backend.requests("ListRecords")] == [[3, 1], [], []]
        # UNSPECIFIED in the filter is refused by the service: none of the three was.
        assert backend.refused == []

    @pytest.mark.parametrize(
        ("limit", "offset", "sent"),
        [
            (0, 0, None),
            (0, 5, (20, 5)),
            (1, 0, (1, 0)),
            (37, 12, (37, 12)),
            (100, 0, (100, 0)),
            (101, 0, (100, 0)),
            (250, 40, (100, 40)),
        ],
    )
    async def test_a_page_request_stays_within_the_protocol_bounds(
        self, storage: GrpcStorage, backend: StorageBackend, limit: int, offset: int, sent: tuple[int, int] | None
    ) -> None:
        await storage.list("notes", limit=limit, offset=offset)

        request = backend.requests("ListRecords")[0]
        assert request.HasField("pagination") is (sent is not None)
        if sent is not None:
            assert (request.pagination.limit, request.pagination.offset) == sent
        assert backend.refused == []

    async def test_optional_selectors_are_absent_unless_given(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        await storage.read("notes", "r1")
        await storage.read("notes", "r1", storage_id="storage:0123456789abcdef")
        await storage.list("notes")
        await storage.list("notes", record_id="r7")

        reads = backend.requests("GetRecord")
        lists = backend.requests("ListRecords")
        assert [request.HasField("storage_id") for request in reads] == [False, True]
        assert reads[1].storage_id == "storage:0123456789abcdef"
        assert [request.HasField("record_id") for request in lists] == [False, True]
        assert lists[1].record_id == "r7"
        assert backend.refused == []


@pytest.mark.contract
class TestRecordsFromTheService:
    """A returned record is the service's record, field for field."""

    @pytest.mark.smoke
    async def test_a_created_record_carries_what_the_service_assigned(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        stored = await storage.store("notes", "r1", {"title": "a", "rank": 3})

        kept = backend.records["missions:m1", "notes", "r1"]
        assert re.fullmatch(r"storage:[0-9a-f]{32}", stored.storage_id)
        assert stored.model_dump(exclude={"data", "creation_date", "update_date"}) == {
            "context": "missions:m1",
            "collection": "notes",
            "record_id": "r1",
            "data_type": DataType.OUTPUT,
            "visibility": Visibility.PRIVATE,
            "storage_id": kept.storage_id,
        }
        # UTC-aware, like DefaultStorage: equal to the service's instants read as UTC.
        assert (stored.creation_date, stored.update_date) == (
            kept.created_at.ToDatetime(tzinfo=dt.timezone.utc),
            kept.updated_at.ToDatetime(tzinfo=dt.timezone.utc),
        )
        assert stored.data == Note(title="a", rank=3)

    async def test_the_owner_is_the_one_the_service_resolved_not_the_local_id(
        self, backend: StorageBackend, request_ids: None
    ) -> None:
        client = GrpcStorage(
            "missions:stale", "setups:s1", "setup_versions:sv1", {"notes": Note}, backend.client_config()
        )
        try:
            stored = await client.store("notes", "r1", {"title": "a"})
            listed = await client.list("notes")
        finally:
            await client.close()

        assert stored.context == "missions:m1"
        assert [record.context for record in listed] == ["missions:m1"]

    @pytest.mark.parametrize(
        ("service_default", "expected"),
        [
            (common_enums_pb2.PRIVATE, Visibility.PRIVATE),
            (common_enums_pb2.INTERNAL, Visibility.INTERNAL),
            (common_enums_pb2.PUBLIC, Visibility.PUBLIC),
        ],
    )
    async def test_an_unspecified_scope_reads_back_as_the_service_default(
        self, storage: GrpcStorage, backend: StorageBackend, service_default: int, expected: Visibility
    ) -> None:
        backend.default_visibility = service_default

        stored = await storage.store("notes", "r1", {"title": "a"})
        created = await storage.upsert("notes", "r2", {"title": "b"})

        assert stored.visibility is expected
        assert created.visibility is expected
        assert [record.visibility for record in await storage.list("notes")] == [expected, expected]

    async def test_an_update_keeps_the_identity_and_the_scope_it_was_not_given(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        first = await storage.store(
            "notes", "r1", {"title": "a"}, data_type=DataType.LOGS, visibility=Visibility.PUBLIC
        )
        await asyncio.sleep(0.002)

        updated = await storage.update("notes", "r1", {"title": "b", "rank": 2})
        rescoped = await storage.update("notes", "r1", {"title": "c"}, visibility=Visibility.INTERNAL)

        assert updated.data == Note(title="b", rank=2)
        assert updated.visibility is Visibility.PUBLIC
        assert updated.data_type is DataType.LOGS
        assert (updated.storage_id, updated.creation_date) == (first.storage_id, first.creation_date)
        assert updated.update_date > first.update_date
        assert rescoped.visibility is Visibility.INTERNAL
        assert (await storage.read("notes", "r1")).visibility is Visibility.INTERNAL

    async def test_a_typed_payload_reads_back_equal_to_what_was_stored(self, storage: GrpcStorage) -> None:
        seen_at = dt.datetime(2026, 1, 1, 12, 30, tzinfo=dt.timezone(dt.timedelta(hours=2)))
        payload = {
            "name": "a.png",
            "file_type": FileType.IMAGE,
            "seen_at": seen_at,
            "scores": {"precision": 0.25, "recall": 1.0},
            "lines": [3, 1, 2],
            "owner": None,
        }

        stored = await storage.store("reports", "rep-1", payload)
        read = await storage.read("reports", "rep-1")

        assert stored.data == read.data == Report(**payload)
        assert read.data.file_type is FileType.IMAGE
        assert read.data.seen_at == seen_at
        assert read.data.seen_at.utcoffset() == dt.timedelta(hours=2)
        assert Call.typed(read.data.lines) == [("int", 3), ("int", 1), ("int", 2)]

    async def test_a_storage_id_addresses_one_incarnation_of_a_record(self, storage: GrpcStorage) -> None:
        first = await storage.store("notes", "r1", {"title": "first"})
        assert await storage.remove("notes", "r1") is True
        second = await storage.store("notes", "r1", {"title": "second"})

        assert second.storage_id != first.storage_id
        assert await storage.read("notes", "r1", storage_id=first.storage_id) is None
        assert (await storage.read("notes", "r1", storage_id=second.storage_id)).data == Note(title="second")
        assert (await storage.read("notes", "r1")).storage_id == second.storage_id

    async def test_a_record_written_by_someone_else_is_read_with_its_own_fields(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        backend.put("missions:m1", "notes", "decoy", {"title": "decoy"})
        theirs = backend.put(
            "missions:m1", "notes", "theirs", {"title": "t", "rank": 9}, common_enums_pb2.PUBLIC, data_type=4
        )
        backend.put("missions:other", "notes", "theirs", {"title": "foreign owner", "rank": 1})

        read = await storage.read("notes", "theirs")

        assert read.model_dump(exclude={"data", "creation_date", "update_date"}) == {
            "context": "missions:m1",
            "collection": "notes",
            "record_id": "theirs",
            "data_type": DataType.OTHER,
            "visibility": Visibility.PUBLIC,
            "storage_id": theirs.storage_id,
        }
        assert (read.creation_date, read.update_date) == (
            theirs.created_at.ToDatetime(tzinfo=dt.timezone.utc),
            theirs.updated_at.ToDatetime(tzinfo=dt.timezone.utc),
        )
        assert read.data == Note(title="t", rank=9)


@pytest.mark.regression
class TestPayloadNumbers:
    """Numbers cross a real ``Struct`` (doubles only) and read back with the documented types."""

    @pytest.mark.parametrize(
        ("stored", "read"),
        [
            (1, ("int", 1)),
            (1.0, ("int", 1)),
            (0, ("int", 0)),
            (-7, ("int", -7)),
            (1.5, ("float", 1.5)),
            (-0.25, ("float", -0.25)),
            (2**53 - 1, ("int", 2**53 - 1)),
            (-(2**53 - 1), ("int", -(2**53 - 1))),
            # ±2**53 is also what ±(2**53 + 1) is stored as: read as an int it would pass for an exact number.
            (2**53, ("float", float(2**53))),
            (-(2**53), ("float", -float(2**53))),
            (float(2**53), ("float", float(2**53))),
            (2**53 + 1, ("float", float(2**53))),
            (-(2**53) - 1, ("float", -float(2**53))),
            (2**53 + 2, ("float", float(2**53 + 2))),
            (-(2**53) - 2, ("float", float(-(2**53) - 2))),
            (1e300, ("float", 1e300)),
            (True, ("bool", True)),
            (False, ("bool", False)),
            (None, ("NoneType", None)),
            ("7", ("str", "7")),
        ],
    )
    async def test_a_scalar_reads_back_with_its_documented_type(
        self, storage: GrpcStorage, stored: Any, read: tuple[str, Any]
    ) -> None:
        await storage.store("free", "n", {"decoy": "x", "value": stored, "nested": {"deep": [stored]}})

        data = (await storage.read("free", "n")).data.model_dump()

        assert Call.typed(data) == {"decoy": ("str", "x"), "value": read, "nested": {"deep": [read]}}

    @pytest.mark.property
    @settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(
        payload=st.dictionaries(
            st.text(alphabet=st.characters(categories=("Ll", "Nd")), min_size=1, max_size=8),
            st.recursive(
                st.none()
                | st.booleans()
                # Beyond +-2**53 an int is not a double: what was stored is no longer what was sent.
                | st.integers(min_value=-(2**53), max_value=2**53)
                | st.floats(allow_nan=False, allow_infinity=False)
                | st.text(max_size=12),
                lambda children: (
                    st.lists(children, max_size=3)
                    | st.dictionaries(st.text(min_size=1, max_size=6), children, max_size=3)
                ),
                max_leaves=8,
            ),
            min_size=1,  # the service refuses an empty payload (storage.schema.ts:88-90)
            max_size=5,
        )
    )
    async def test_any_json_payload_survives_the_struct_round_trip(
        self, storage: GrpcStorage, payload: dict[str, Any]
    ) -> None:
        written = await storage.upsert("free", "any", payload)
        read = await storage.read("free", "any")

        assert Call.typed(read.data.model_dump()) == Call.typed(Call.as_read(payload))
        assert Call.typed(written.data.model_dump()) == Call.typed(Call.as_read(payload))


@pytest.mark.contract
class TestAbsentRecord:
    """Only the service's own "no such record" answer reads as absent, in either of its two forms."""

    @pytest.mark.parametrize("as_status", [False, True], ids=["outcome", "status"])
    async def test_an_absent_record_is_none_or_false_after_one_request(
        self, storage: GrpcStorage, backend: StorageBackend, as_status: bool
    ) -> None:
        backend.not_found_as_status = as_status
        backend.put("missions:m1", "notes", "other", {"title": "present"})
        backend.put("missions:other", "notes", "ghost", {"title": "another owner's"})

        with SdkLogTap() as log:
            assert await storage.read("notes", "ghost") is None
            assert await storage.update("notes", "ghost", {"title": "x"}) is None
            assert await storage.remove("notes", "ghost") is False

        # An absent record is an answer, not a failure: nothing is logged as one.
        assert log.messages(logging.WARNING) == []
        assert backend.rpcs() == ["GetRecord", "UpdateRecord", "DeleteRecord"]
        assert CircuitBreaker.get_or_create("StorageService").state is CBState.CLOSED
        assert backend.records["missions:other", "notes", "ghost"].data["title"] == "another owner's"

    @pytest.mark.parametrize("as_status", [False, True], ids=["outcome", "status"])
    async def test_upsert_creates_the_record_the_service_reported_absent(
        self, storage: GrpcStorage, backend: StorageBackend, as_status: bool
    ) -> None:
        backend.not_found_as_status = as_status

        created = await storage.upsert("notes", "r1", {"title": "a"}, visibility=Visibility.PUBLIC)

        assert backend.rpcs() == ["UpdateRecord", "CreateRecord"]
        assert created.storage_id == backend.records["missions:m1", "notes", "r1"].storage_id
        assert created.visibility is Visibility.PUBLIC

    @pytest.mark.regression
    @pytest.mark.parametrize("operation", ["read", "update", "upsert"])
    async def test_a_failure_that_only_mentions_not_found_is_not_an_absent_record(
        self, storage: GrpcStorage, backend: StorageBackend, operation: str
    ) -> None:
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})
        backend.fail_next(grpc.StatusCode.UNAVAILABLE, "shard 3 said [NOT_FOUND] for its peer", times=3)

        with pytest.raises(StorageServiceError, match=r"\[UNAVAILABLE\] shard 3 said"):
            await Call.run(storage, operation)

        # Retried three times, and never followed by a create over the unreachable record.
        assert backend.rpcs() == [Call.rpc.get(operation, "UpdateRecord")] * 3
        assert backend.records["missions:m1", "notes", "r1"].data["title"] == "kept"


@pytest.mark.edge_case
class TestServiceFailures:
    """A failed call surfaces as documented, after the documented number of attempts."""

    @pytest.mark.parametrize("operation", ["store", "read", "update", "list"])
    @pytest.mark.parametrize(
        ("code", "attempts"),
        [
            (grpc.StatusCode.UNAVAILABLE, 3),
            (grpc.StatusCode.INTERNAL, 3),
            (grpc.StatusCode.DEADLINE_EXCEEDED, 3),
            (grpc.StatusCode.UNKNOWN, 1),
            (grpc.StatusCode.RESOURCE_EXHAUSTED, 1),
            (grpc.StatusCode.UNAUTHENTICATED, 1),
            (grpc.StatusCode.FAILED_PRECONDITION, 1),
            (grpc.StatusCode.INVALID_ARGUMENT, 1),
        ],
    )
    async def test_a_failed_call_raises_with_the_status_and_its_details(
        self, storage: GrpcStorage, backend: StorageBackend, operation: str, code: grpc.StatusCode, attempts: int
    ) -> None:
        backend.put("missions:m1", "notes", "r0", {"title": "kept"})
        backend.fail_next(code, "backend said no", times=attempts)

        with pytest.raises(StorageServiceError, match=rf"\[{code.name}\] backend said no") as failure:
            await Call.run(storage, operation)

        assert not isinstance(failure.value, PermissionDeniedError)
        assert backend.rpcs() == [Call.rpc[operation]] * attempts
        assert list(backend.records) == [("missions:m1", "notes", "r0")]
        # The fault queue is drained: the very next call goes through.
        assert [record.record_id for record in await storage.list("notes")] == ["r0"]

    @pytest.mark.parametrize("operation", ["remove", "remove_collection"])
    @pytest.mark.parametrize(
        ("code", "attempts"),
        [(grpc.StatusCode.UNAVAILABLE, 3), (grpc.StatusCode.UNAUTHENTICATED, 1), (grpc.StatusCode.UNKNOWN, 1)],
    )
    async def test_a_failed_deletion_answers_false_and_deletes_nothing(
        self, storage: GrpcStorage, backend: StorageBackend, operation: str, code: grpc.StatusCode, attempts: int
    ) -> None:
        await storage.store("notes", "r1", {"title": "kept"})
        backend.fail_next(code, "backend said no", times=attempts)

        with SdkLogTap() as log:
            assert await Call.run(storage, operation) is False

        assert backend.rpcs() == ["CreateRecord", *[Call.rpc[operation]] * attempts]
        assert list(backend.records) == [("missions:m1", "notes", "r1")]
        assert len(log.messages(logging.WARNING, "not deleted: ")) == 1
        # A record that was not deleted keeps its lock entry.
        assert ("missions:m1", "notes", "r1") in storage._record_locks

    async def test_a_create_of_an_existing_key_replaces_the_record_in_place(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        """Horizon's CreateRecord is an upsert (``storage.repository.ts:119-123``): no ``ALREADY_EXISTS``."""
        first = backend.put("missions:m1", "notes", "r1", {"title": "first writer", "rank": 1}, common_enums_pb2.PUBLIC)

        stored = await storage.store("notes", "r1", {"title": "second writer"}, data_type=DataType.LOGS)

        kept = backend.records["missions:m1", "notes", "r1"]
        assert (kept.storage_id, kept.created_at) == (first.storage_id, first.created_at)
        assert (stored.data, stored.data_type, stored.visibility) == (
            Note(title="second writer"),
            DataType.LOGS,
            Visibility.PRIVATE,
        )
        assert len(backend.records) == 1

    @pytest.mark.parametrize(
        ("operation", "answer"),
        [
            ("store", storage_dto_pb2.CreateRecordResponse),
            ("read", storage_dto_pb2.GetRecordResponse),
            ("update", storage_dto_pb2.UpdateRecordResponse),
        ],
    )
    async def test_an_error_outcome_other_than_not_found_raises(
        self, storage: GrpcStorage, backend: StorageBackend, operation: str, answer: Any
    ) -> None:
        backend.answer_next(Call.rpc[operation], answer(result=backend.error("r1", "INTERNAL", "index is rebuilding")))

        with SdkLogTap() as log, pytest.raises(StorageServiceError, match=r"r1: INTERNAL index is rebuilding"):
            await Call.run(storage, operation)

        # The call itself succeeded: no other layer tells this refusal.
        assert log.messages(logging.WARNING) == [
            f"Record notes:r1 refused by {Call.rpc[operation]}: [INTERNAL]"
        ]
        assert backend.rpcs() == [Call.rpc[operation]]

    async def test_an_error_outcome_on_delete_answers_false(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        await storage.store("notes", "r1", {"title": "kept"})
        backend.answer_next(
            "DeleteRecord",
            storage_dto_pb2.DeleteRecordResponse(result=backend.error("r1", "INTERNAL", "index is rebuilding")),
        )

        with SdkLogTap() as log:
            assert await storage.remove("notes", "r1") is False
        assert log.messages(logging.WARNING) == [
            "Record notes:r1 refused by DeleteRecord: [INTERNAL]"
        ]
        assert ("missions:m1", "notes", "r1") in storage._record_locks
        assert await storage.remove("notes", "r1") is True
        assert ("missions:m1", "notes", "r1") not in storage._record_locks

    async def test_a_collection_with_failed_records_answers_false_and_says_how_many(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        await storage.store("notes", "r1", {"title": "a"})
        backend.answer_next(
            "DeleteCollection",
            storage_dto_pb2.DeleteCollectionResponse(bulk=bulk_pb2.BulkResponse(total_processed=5, total_failed=2)),
        )

        with SdkLogTap() as log:
            assert await storage.remove_collection("notes") is False

        assert log.messages(logging.WARNING) == ["2 of the 5 records of collection notes not deleted"]
        assert ("missions:m1", "notes", "r1") in storage._record_locks

    @pytest.mark.parametrize("limit", [-5, -1])
    async def test_a_page_the_protocol_forbids_is_refused_not_answered_empty(
        self, storage: GrpcStorage, backend: StorageBackend, limit: int
    ) -> None:
        backend.put("missions:m1", "notes", "r1", {"title": "a"})

        with pytest.raises(StorageServiceError, match=r"\[INVALID_ARGUMENT\] invalid ListRecordsRequest: pagination"):
            await storage.list("notes", limit=limit)

        assert [rpc for rpc, _ in backend.refused] == ["ListRecords"]

    async def test_an_unspecified_context_is_refused_with_value_error_not_sent_for_the_service_to_refuse(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        """The service has no default context: STORAGE_CONTEXT_UNSPECIFIED is a refusal (``not_in: 0``)."""
        backend.put("missions:m1", "notes", "r1", {"title": "a"})

        with pytest.raises(ValueError, match=r"^Storage has no UNSPECIFIED context"):
            await storage.list("notes", context=Context.UNSPECIFIED)

        assert backend.calls == []


@pytest.mark.security
class TestRefusals:
    """A refusal by the service is never mistaken for an absent record or a transient failure."""

    @pytest.mark.parametrize("operation", ["store", "read", "update", "upsert", "remove", "list", "remove_collection"])
    async def test_a_permission_denied_status_propagates_after_one_request(
        self, storage: GrpcStorage, backend: StorageBackend, operation: str
    ) -> None:
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})
        backend.fail_next(grpc.StatusCode.PERMISSION_DENIED, "mission m1 may not touch notes")

        with pytest.raises(PermissionDeniedError, match="mission m1 may not touch notes"):
            await Call.run(storage, operation)

        assert backend.rpcs() == [Call.rpc.get(operation, "UpdateRecord")]
        assert backend.records["missions:m1", "notes", "r1"].data["title"] == "kept"
        assert CircuitBreaker.get_or_create("StorageService").state is CBState.CLOSED

    @pytest.mark.parametrize(
        ("operation", "answer"),
        [
            ("store", storage_dto_pb2.CreateRecordResponse),
            ("read", storage_dto_pb2.GetRecordResponse),
            ("update", storage_dto_pb2.UpdateRecordResponse),
            ("upsert", storage_dto_pb2.UpdateRecordResponse),
            ("remove", storage_dto_pb2.DeleteRecordResponse),
        ],
    )
    async def test_a_permission_denied_outcome_propagates_like_the_status(
        self, storage: GrpcStorage, backend: StorageBackend, operation: str, answer: Any
    ) -> None:
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})
        rpc = Call.rpc.get(operation, "UpdateRecord")
        backend.answer_next(rpc, answer(result=backend.error("r1", "PERMISSION_DENIED", "owner mismatch")))

        with pytest.raises(PermissionDeniedError, match=r"^r1: PERMISSION_DENIED owner mismatch$"):
            await Call.run(storage, operation)

        # In particular an upsert does not go on to create the record it was refused.
        assert backend.rpcs() == [rpc]
        assert backend.records["missions:m1", "notes", "r1"].data["title"] == "kept"

    async def test_many_refusals_never_open_the_circuit(self, storage: GrpcStorage, backend: StorageBackend) -> None:
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})
        backend.fail_next(grpc.StatusCode.PERMISSION_DENIED, "no", times=8)

        for _ in range(8):
            with pytest.raises(PermissionDeniedError):
                await storage.read("notes", "r1")

        assert CircuitBreaker.get_or_create("StorageService").state is CBState.CLOSED
        assert (await storage.read("notes", "r1")).data == Note(title="kept")
        assert len(backend.requests("GetRecord")) == 9

    async def test_another_owner_s_records_are_neither_read_listed_nor_removed(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        backend.put("missions:other", "notes", "r1", {"title": "theirs"}, common_enums_pb2.PUBLIC)
        backend.put("missions:m1", "notes", "r2", {"title": "mine"})

        assert await storage.read("notes", "r1") is None
        assert [record.record_id for record in await storage.list("notes")] == ["r2"]
        assert await storage.remove("notes", "r1") is False
        assert await storage.remove_collection("notes") is True

        assert list(backend.records) == [("missions:other", "notes", "r1")]


@pytest.mark.chaos
class TestCircuitBreaker:
    """Real ``UNAVAILABLE`` answers open the circuit; while open nothing is sent and nothing reads as absent."""

    @pytest.fixture
    def breaker_settings(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("CLIENT_MAX_RETRIES", "0")
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_FAIL_MAX", "2")
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT", "120")

    @pytest.fixture
    async def fragile(
        self, backend: StorageBackend, request_ids: None, breaker_settings: None
    ) -> AsyncIterator[GrpcStorage]:
        get_client_settings.cache_clear()
        CircuitBreaker.remove("StorageService")
        client = GrpcStorage("missions:m1", "setups:s1", "setup_versions:sv1", {"notes": Note}, backend.client_config())
        yield client
        await client.close()
        get_client_settings.cache_clear()

    async def test_the_circuit_opens_after_the_configured_failures_and_sends_nothing_while_open(
        self, fragile: GrpcStorage, backend: StorageBackend
    ) -> None:
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})
        backend.fail_next(grpc.StatusCode.UNAVAILABLE, "down", times=2)
        breaker = CircuitBreaker.get_or_create("StorageService")

        with pytest.raises(StorageServiceError, match=r"\[UNAVAILABLE\] down"):
            await fragile.read("notes", "r1")
        assert breaker.state is CBState.CLOSED
        with pytest.raises(StorageServiceError, match=r"\[UNAVAILABLE\] down"):
            await fragile.read("notes", "r1")
        assert breaker.state is CBState.OPEN

        with SdkLogTap() as log:
            with pytest.raises(StorageServiceError, match="Circuit open for StorageService"):
                await fragile.read("notes", "r1")
            with pytest.raises(StorageServiceError, match="Circuit open for StorageService"):
                await fragile.update("notes", "r1", {"title": "x"})
            with pytest.raises(StorageServiceError, match="Circuit open for StorageService"):
                await fragile.upsert("notes", "r1", {"title": "x"})
            with pytest.raises(StorageServiceError, match="Circuit open for StorageService"):
                await fragile.store("notes", "r2", {"title": "x"})
            with pytest.raises(StorageServiceError, match="Circuit open for StorageService"):
                await fragile.list("notes")
            assert await fragile.remove("notes", "r1") is False
            assert await fragile.remove_collection("notes") is False

        # Nothing was sent while open; read and update share GetRecord, told once.
        assert backend.rpcs() == ["GetRecord", "GetRecord"]
        kept_back = log.messages(logging.WARNING, containing="StorageService")
        assert len(kept_back) == 6
        assert all(" not sent: Circuit open for StorageService, retry after " in line for line in kept_back)
        # The two that answer False instead of raising say what was not deleted.
        assert log.messages(logging.WARNING, containing="not deleted") == [
            "Record notes:r1 not deleted: the circuit of the storage service is open",
            "Collection notes not deleted: the circuit of the storage service is open",
        ]
        assert backend.records["missions:m1", "notes", "r1"].data["title"] == "kept"

    async def test_an_open_circuit_lets_one_call_through_after_its_timeout_and_closes_on_success(
        self, backend: StorageBackend, request_ids: None, breaker_settings: None, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("CLIENT_CIRCUIT_BREAKER_RESET_TIMEOUT", "0.2")
        get_client_settings.cache_clear()
        CircuitBreaker.remove("StorageService")
        client = GrpcStorage("missions:m1", "setups:s1", "setup_versions:sv1", {"notes": Note}, backend.client_config())
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})
        backend.fail_next(grpc.StatusCode.UNAVAILABLE, "down", times=2)
        try:
            for _ in range(2):
                with pytest.raises(StorageServiceError, match=r"\[UNAVAILABLE\] down"):
                    await client.read("notes", "r1")
            await asyncio.sleep(0.25)

            assert (await client.read("notes", "r1")).data == Note(title="kept")
            assert CircuitBreaker.get_or_create("StorageService").state is CBState.CLOSED
            assert (await client.read("notes", "r1")).data == Note(title="kept")
        finally:
            await client.close()
            get_client_settings.cache_clear()

        assert backend.rpcs() == ["GetRecord"] * 4

    async def test_answers_from_a_reachable_service_do_not_count_as_failures(
        self, fragile: GrpcStorage, backend: StorageBackend
    ) -> None:
        backend.not_found_as_status = True
        for code in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.ALREADY_EXISTS):
            backend.fail_next(code, "answered")
            with pytest.raises(StorageServiceError):
                await fragile.list("notes")
        for _ in range(3):
            assert await fragile.read("notes", "ghost") is None

        assert CircuitBreaker.get_or_create("StorageService").state is CBState.CLOSED
        assert len(backend.calls) == 6

    async def test_a_success_between_two_failures_keeps_the_circuit_closed(
        self, fragile: GrpcStorage, backend: StorageBackend
    ) -> None:
        for _ in range(3):
            backend.fail_next(grpc.StatusCode.UNAVAILABLE, "blip")
            with pytest.raises(StorageServiceError):
                await fragile.list("notes")
            assert await fragile.list("notes") == []

        assert CircuitBreaker.get_or_create("StorageService").state is CBState.CLOSED
        assert len(backend.calls) == 6

    @pytest.mark.lifecycle
    async def test_closing_one_client_leaves_the_other_working(
        self, backend: StorageBackend, request_ids: None
    ) -> None:
        first = GrpcStorage("missions:m1", "setups:s1", "setup_versions:sv1", {"notes": Note}, backend.client_config())
        second = GrpcStorage("missions:m1", "setups:s1", "setup_versions:sv1", {"notes": Note}, backend.client_config())
        try:
            await first.store("notes", "r1", {"title": "a"})
            await first.close()

            assert (await second.read("notes", "r1")).data == Note(title="a")
            assert "StorageService" in CircuitBreaker._instances
        finally:
            await second.close()

        assert "StorageService" not in CircuitBreaker._instances


@pytest.mark.wire
@pytest.mark.edge_case
class TestAnswersFromAPeer:
    """Answers the SDK did not write: unknown enum numbers, missing fields, mixed pages."""

    @staticmethod
    def record(record_id: str, data: dict[str, Any] | None, **fields: Any) -> storage_messages_pb2.StorageRecord:
        record = storage_messages_pb2.StorageRecord(
            storage_id=f"storage:{record_id}", context="missions:m1", collection="notes", record_id=record_id, **fields
        )
        if data is not None:
            record.data.update(data)
        return record

    async def test_a_page_keeps_its_good_records_in_order_and_names_each_dropped_one(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        results = [
            backend.error("broken", "INTERNAL", "decode failed"),
            storage_messages_pb2.StorageResult(record=self.record("r1", {"title": "one"}, data_type=1, visibility=2)),
            storage_messages_pb2.StorageResult(record=self.record("no-title", {"rank": 4}, data_type=1, visibility=2)),
            storage_messages_pb2.StorageResult(record=self.record("future", {"title": "x"}, data_type=99)),
            storage_messages_pb2.StorageResult(record=self.record("no-data", None, data_type=1)),
            storage_messages_pb2.StorageResult(
                record=self.record("future-scope", {"title": "y"}, data_type=1, visibility=17)
            ),
            backend.error("denied", "PERMISSION_DENIED", "owner mismatch"),
            storage_messages_pb2.StorageResult(record=self.record("r5", {"rank": 5, "title": "five"}, data_type=3)),
        ]
        backend.answer_next("ListRecords", storage_dto_pb2.ListRecordsResponse(results=results))

        with SdkLogTap() as log:
            listed = await storage.list("notes")

        assert [(r.record_id, r.data, r.data_type, r.visibility) for r in listed] == [
            ("r1", Note(title="one"), DataType.OUTPUT, Visibility.PRIVATE),
            ("r5", Note(title="five", rank=5), DataType.LOGS, Visibility.UNSPECIFIED),
        ]
        assert [record.creation_date for record in listed] == [None, None]
        # Every record left out is logged by its id, its size and why, never its content (a session holds the
        # conversation).
        skipped = log.messages(logging.WARNING)[2:]
        assert log.messages(logging.WARNING)[:2] == [
            "Result broken of ListRecords dropped: [INTERNAL]",
            "Result denied of ListRecords dropped: [PERMISSION_DENIED]",
        ]
        assert [line.split(" (")[0] for line in skipped] == [
            f"Record notes:{result.record.record_id}"
            for result in (results[2], results[3], results[4], results[5])
        ]
        assert [f"({result.record.ByteSize()} bytes)" in line for result, line in zip(results[2:6], skipped)] == [
            True
        ] * 4
        assert log.messages(logging.WARNING, "Record notes:no-title")[0].endswith(
            "cannot be read: Validation failed for 'notes': title: Field required"
        )
        assert not [line for line in skipped if "_value" in line]

    @pytest.mark.parametrize(
        "answer",
        [
            storage_dto_pb2.GetRecordResponse(),
            storage_dto_pb2.GetRecordResponse(result=storage_messages_pb2.StorageResult(identifier="r1")),
            storage_dto_pb2.GetRecordResponse(
                result=storage_messages_pb2.StorageResult(
                    record=storage_messages_pb2.StorageRecord(collection="notes", record_id="r1", data_type=99)
                )
            ),
            storage_dto_pb2.GetRecordResponse(
                result=storage_messages_pb2.StorageResult(
                    record=storage_messages_pb2.StorageRecord(collection="notes", record_id="r1", data_type=1)
                )
            ),
        ],
        ids=["no-result", "no-outcome", "unknown-data-type", "no-payload"],
    )
    async def test_an_unreadable_answer_raises_instead_of_reading_as_absent(
        self, storage: GrpcStorage, backend: StorageBackend, answer: storage_dto_pb2.GetRecordResponse
    ) -> None:
        backend.answer_next("GetRecord", answer)

        with pytest.raises(StorageServiceError, match=r"^Invalid record data for notes:r1: "):
            await storage.read("notes", "r1")

    async def test_an_unreadable_update_answer_does_not_trigger_a_create(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        backend.put("missions:m1", "notes", "r1", {"title": "kept"})
        backend.answer_next("UpdateRecord", storage_dto_pb2.UpdateRecordResponse())

        with pytest.raises(StorageServiceError):
            await storage.upsert("notes", "r1", {"title": "x"})

        assert backend.rpcs() == ["UpdateRecord"]

    async def test_a_record_without_optional_fields_reads_with_empty_defaults(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        backend.answer_next(
            "GetRecord",
            storage_dto_pb2.GetRecordResponse(
                result=storage_messages_pb2.StorageResult(
                    record=storage_messages_pb2.StorageRecord(collection="free", record_id="bare", data_type=2)
                )
            ),
        )

        read = await storage.read("free", "bare")

        assert read.model_dump(exclude={"data"}) == {
            "context": "",
            "collection": "free",
            "record_id": "bare",
            "data_type": DataType.VIEW,
            "visibility": Visibility.UNSPECIFIED,
            "creation_date": None,
            "update_date": None,
            "storage_id": "",
        }
        assert read.data.model_dump() == {}


@pytest.mark.contract
@pytest.mark.edge_case
class TestListingAgainstTheService:
    """Pages are cut by the service after its filters; the client only bounds what it asks for."""

    @staticmethod
    def seed(backend: StorageBackend, count: int) -> list[str]:
        """Store ``count`` notes as another writer, every third one PUBLIC and every seventh INTERNAL."""
        for index in range(count):
            scope = common_enums_pb2.PUBLIC if index % 3 == 2 else common_enums_pb2.PRIVATE
            if index % 7 == 6:
                scope = common_enums_pb2.INTERNAL
            backend.put("missions:m1", "notes", f"n{index:03d}", {"title": f"t{index}", "rank": index}, scope)
        backend.put("missions:m1", "free", "elsewhere", {"title": "another collection"})
        backend.put("setup_versions:s1", "notes", "setup-note", {"title": "setup scope"})
        return [f"n{index:03d}" for index in range(count)]

    @pytest.mark.parametrize(
        ("limit", "offset", "window"),
        [
            (0, 0, slice(0, 20)),
            (0, 15, slice(15, 35)),
            (7, 0, slice(0, 7)),
            (100, 0, slice(0, 100)),
            (100, 60, slice(60, 130)),
            (250, 0, slice(0, 100)),
            (250, 125, slice(125, 130)),
            (5, 130, slice(130, 130)),
        ],
    )
    async def test_a_page_is_the_requested_window_of_the_collection(
        self, storage: GrpcStorage, backend: StorageBackend, limit: int, offset: int, window: slice
    ) -> None:
        ids = self.seed(backend, 130)

        listed = await storage.list("notes", limit=limit, offset=offset)

        assert [record.record_id for record in listed] == ids[window]
        assert [record.data.rank for record in listed] == list(range(130))[window]

    async def test_a_limit_above_the_protocol_maximum_is_capped_and_says_so(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        self.seed(backend, 130)

        with SdkLogTap() as log:
            exact = await storage.list("notes", limit=100)
            over = await storage.list("notes", limit=101)

        assert (len(exact), len(over)) == (100, 100)
        assert log.messages(logging.WARNING) == [
            "Listing of collection notes limited to 100 records, the largest page, instead of 101"
        ]

    async def test_a_scope_filter_is_applied_before_the_page_is_cut(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        self.seed(backend, 60)
        public = [f"n{i:03d}" for i in range(60) if i % 3 == 2 and i % 7 != 6]
        internal = [f"n{i:03d}" for i in range(60) if i % 7 == 6]
        both = [f"n{i:03d}" for i in range(60) if i % 3 == 2 or i % 7 == 6]

        only_internal = await storage.list("notes", visibilities=[Visibility.INTERNAL])
        public_page = await storage.list("notes", visibilities=[Visibility.PUBLIC], limit=5, offset=3)
        either = await storage.list("notes", visibilities=[Visibility.INTERNAL, Visibility.PUBLIC], limit=100)
        unfiltered = await storage.list("notes", visibilities=[Visibility.UNSPECIFIED], limit=100)

        assert [record.record_id for record in only_internal] == internal
        assert [record.record_id for record in public_page] == public[3:8]
        assert [record.record_id for record in either] == both
        assert len(unfiltered) == 60

    async def test_a_record_id_filter_selects_that_record_only(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        self.seed(backend, 40)

        assert [(r.record_id, r.data.rank) for r in await storage.list("notes", record_id="n033")] == [("n033", 33)]
        assert await storage.list("notes", record_id="n0") == []

    async def test_a_page_of_records_this_client_cannot_read_does_not_end_the_listing(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        """Another writer's records fill the whole second page: the third page is still read."""
        for index in range(250):
            payload = {"rank": index} if 100 <= index < 200 else {"title": f"t{index}", "rank": index}
            backend.put("missions:m1", "notes", f"n{index:03d}", payload)
        pages: list[tuple[int, int | None]] = []
        listed: list[str] = []

        with SdkLogTap() as log:
            offset: int | None = 0
            while offset is not None:
                records, offset = await storage.list_page("notes", limit=100, offset=offset)
                pages.append((len(records), offset))
                listed += [record.record_id for record in records]

        assert pages == [(100, 100), (0, 200), (50, None)]
        assert listed == [f"n{index:03d}" for index in (*range(100), *range(200, 250))]
        assert backend.rpcs() == ["ListRecords"] * 3
        skipped = log.messages(logging.WARNING, "left out of the listing")
        assert [line.split(" (")[0] for line in skipped] == [
            f"Record notes:n{index:03d}" for index in range(100, 200)
        ]
        assert all(line.endswith("title: Field required") and "_value" not in line for line in skipped)
        assert log.messages(containing="results of collection notes")[1] == (
            "0 of the 100 results of collection notes read at offset 100, the service counts 250 records"
        )

    @pytest.mark.parametrize(
        ("count", "limit", "pages"),
        [
            (200, 100, [(100, 100), (100, None)]),
            (130, 50, [(50, 50), (50, 100), (30, None)]),
            (0, 100, [(0, None)]),
            (25, 0, [(20, 20), (5, None)]),
        ],
    )
    async def test_the_listing_ends_at_the_total_the_service_counts(
        self, storage: GrpcStorage, backend: StorageBackend, count: int, limit: int, pages: list[tuple[int, int | None]]
    ) -> None:
        ids = self.seed(backend, count)
        seen: list[tuple[int, int | None]] = []
        listed: list[str] = []

        offset: int | None = 0
        while offset is not None:
            records, offset = await storage.list_page("notes", limit=limit, offset=offset)
            seen.append((len(records), offset))
            listed += [record.record_id for record in records]

        assert seen == pages
        assert listed == ids
        assert backend.rpcs() == ["ListRecords"] * len(pages)

    async def test_a_service_that_leaves_the_total_at_zero_is_read_until_a_short_page(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        """``GrpcCost._list_all`` reads on past a full page without a total; the storage listing does too."""
        ids = self.seed(backend, 250)
        backend.without_total = True
        seen: list[tuple[int, int | None]] = []
        listed: list[str] = []

        offset: int | None = 0
        while offset is not None:
            records, offset = await storage.list_page("notes", limit=100, offset=offset)
            seen.append((len(records), offset))
            listed += [record.record_id for record in records]

        assert seen == [(100, 100), (100, 200), (50, None)]
        assert listed == ids

    @pytest.mark.parametrize(
        ("results", "total"),
        [(0, 50), (3, 0)],
        ids=["empty-page-claiming-more", "page-without-a-total"],
    )
    async def test_a_page_with_nothing_left_by_the_service_count_ends_the_listing(
        self, storage: GrpcStorage, backend: StorageBackend, results: int, total: int
    ) -> None:
        """An empty page cannot be followed (its next offset would be its own); past the total nothing is."""
        backend.answer_next(
            "ListRecords",
            storage_dto_pb2.ListRecordsResponse(
                results=[
                    storage_messages_pb2.StorageResult(
                        record=TestAnswersFromAPeer.record(f"r{i}", {"title": "x"}, data_type=1, visibility=2)
                    )
                    for i in range(results)
                ],
                bulk=bulk_pb2.BulkResponse(pagination=pagination_pb2.PaginationResponse(total_count=total)),
            ),
        )

        records, offset = await storage.list_page("notes", limit=100, offset=0)

        assert (len(records), offset) == (results, None)

    async def test_each_context_kind_lists_its_own_records(self, storage: GrpcStorage, backend: StorageBackend) -> None:
        self.seed(backend, 3)
        backend.put("missions:other", "notes", "shared", {"title": "shared"}, common_enums_pb2.PUBLIC)
        backend.put("missions:other", "notes", "secret", {"title": "secret"}, common_enums_pb2.PRIVATE)

        assert [r.record_id for r in await storage.list("notes")] == ["n000", "n001", "n002"]
        assert [(r.record_id, r.context) for r in await storage.list("notes", context=Context.SETUP)] == [
            ("setup-note", "setup_versions:s1")
        ]
        assert [(r.record_id, r.context) for r in await storage.list("notes", context=Context.USERS)] == [
            ("n002", "missions:m1"),
            ("shared", "missions:other"),
        ]


@pytest.mark.idempotency
@pytest.mark.concurrency
class TestUpsertAgainstTheService:
    """``upsert`` over a real channel: one writer at a time per record, never a blind create."""

    async def test_an_existing_record_is_overwritten_in_one_request(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        first = backend.put("missions:m1", "notes", "r1", {"title": "old", "rank": 1}, common_enums_pb2.PUBLIC, 2)
        backend.put("missions:m1", "notes", "r2", {"title": "neighbour"})

        written = await storage.upsert("notes", "r1", {"title": "new"}, data_type=DataType.LOGS)

        assert backend.rpcs() == ["UpdateRecord"]
        assert written.data == Note(title="new", rank=0)
        # The protocol's update carries no type: the record keeps its identity, type and scope.
        assert (written.storage_id, written.data_type, written.visibility) == (
            first.storage_id,
            DataType.VIEW,
            Visibility.PUBLIC,
        )
        assert backend.records["missions:m1", "notes", "r2"].data["title"] == "neighbour"

    async def test_concurrent_upserts_of_one_new_record_create_it_once(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        results = await asyncio.gather(
            *(storage.upsert("notes", "r1", {"title": f"writer-{i}", "rank": i}) for i in range(6)),
            return_exceptions=True,
        )

        assert [result for result in results if isinstance(result, Exception)] == []
        assert backend.rpcs().count("CreateRecord") == 1
        assert backend.rpcs().count("UpdateRecord") == 6
        assert len({result.storage_id for result in results}) == 1
        assert (await storage.read("notes", "r1")).data == Note(title="writer-5", rank=5)

    async def test_a_create_after_a_missed_update_replaces_a_record_another_writer_created_meanwhile(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        """No compare-and-set on the service: the later write wins, the record keeps its identity."""
        theirs = backend.put("missions:m1", "notes", "r1", {"title": "their record"})
        backend.answer_next(
            "UpdateRecord", storage_dto_pb2.UpdateRecordResponse(result=backend.error("r1", "NOT_FOUND", "gone"))
        )

        await storage.upsert("notes", "r1", {"title": "mine"})

        assert backend.rpcs() == ["UpdateRecord", "CreateRecord"]
        kept = backend.records["missions:m1", "notes", "r1"]
        assert (kept.storage_id, kept.data["title"]) == (theirs.storage_id, "mine")

    async def test_removing_a_collection_wipes_this_owner_s_collection_only(
        self, storage: GrpcStorage, backend: StorageBackend
    ) -> None:
        await storage.upsert("notes", "r1", {"title": "a"})
        await storage.upsert("notes", "r2", {"title": "b"})
        await storage.upsert("free", "f1", {"anything": 1})
        await storage.upsert("notes", "r1", {"title": "setup"}, context=Context.SETUP)
        backend.put("missions:other", "notes", "r1", {"title": "theirs"})

        assert await storage.remove_collection("notes") is True

        assert list(backend.records) == [
            ("missions:m1", "free", "f1"),
            ("setup_versions:s1", "notes", "r1"),
            ("missions:other", "notes", "r1"),
        ]
        assert sorted(storage._record_locks) == [("missions:m1", "free", "f1"), ("setup_versions:sv1", "notes", "r1")]
        assert await storage.list("notes") == []
