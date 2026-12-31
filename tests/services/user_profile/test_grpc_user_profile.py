"""GrpcUserProfile against a UserProfileService that speaks the published protocol over a real channel.

The backend (``user_profile_backend.UserProfileBackend``) validates every request with its
``buf.validate`` rules and answers from protobuf messages; it shares no code with the SDK. Nothing
replaces ``exec_grpc_query``: the retry policy, the permission interceptor and the error mapping
all run as in production. Profiles are compared as whole dicts, so a dropped, renamed or
re-typed field fails the test.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import grpc
import pytest
from agentic_mesh_protocol.user_profile.v1 import user_profile_dto_pb2, user_profile_messages_pb2
from google.protobuf import struct_pb2, timestamp_pb2
from tests.services.user_profile.user_profile_backend import UserProfileBackend
from tests.written_log import WrittenLog

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils.circuit_breaker import CBState, CircuitBreaker
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.user_profile.exceptions import UserProfileServiceError
from digitalkin.services.user_profile.grpc_user_profile import GrpcUserProfile

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(30)]


class People:
    """Ids and profiles shared by the tests; every id satisfies the protocol's own rules."""

    MISSION = "missions:alpha"
    OTHER_MISSION = "missions:beta"
    SETUP = "setups:alpha"
    VERSION = "setup_versions:alpha-1"

    @staticmethod
    def ada() -> user_profile_messages_pb2.UserProfile:
        """A profile with every field set, an int64 beyond double precision and a lot without timestamp."""
        metadata = struct_pb2.Struct()
        metadata.update({"theme": "dark", "beta": True, "seats": 3, "tags": ["a", None], "limits": {"ratio": 0.25}})
        return user_profile_messages_pb2.UserProfile(
            user_id="users:ada",
            organization_id="organizations:analytical",
            email="ada@example.org",
            first_name="Ada",
            last_name="Lövelace ✓",
            locale="en-GB",
            created_at=timestamp_pb2.Timestamp(seconds=1_700_000_000, nanos=123_000_000),
            updated_at=timestamp_pb2.Timestamp(seconds=1_700_086_400),
            metadata=metadata,
            subscription=user_profile_messages_pb2.Subscription(
                tier="pro",
                status="past_due",
                start=timestamp_pb2.Timestamp(seconds=1_700_000_000),
                end=timestamp_pb2.Timestamp(seconds=1_702_592_000, nanos=1),
            ),
            credits=[
                user_profile_messages_pb2.CreditLot(
                    source="plan",
                    total=2**53 + 1,
                    remaining=0.1 + 0.2,
                    timestamp=timestamp_pb2.Timestamp(seconds=1_700_000_000, nanos=500_000),
                ),
                user_profile_messages_pb2.CreditLot(source="gift", total=0, remaining=0.0),
                user_profile_messages_pb2.CreditLot(source="top-up", total=250, remaining=249.5),
            ],
        )

    @staticmethod
    def ada_as_dict() -> dict[str, Any]:
        """``ada()`` in proto3 JSON: int64 as decimal strings, timestamps in RFC 3339, numbers as floats."""
        return {
            "user_id": "users:ada",
            "organization_id": "organizations:analytical",
            "email": "ada@example.org",
            "first_name": "Ada",
            "last_name": "Lövelace ✓",
            "locale": "en-GB",
            "org_role": "ORG_ROLE_UNSPECIFIED",
            "created_at": "2023-11-14T22:13:20.123Z",
            "updated_at": "2023-11-15T22:13:20Z",
            "metadata": {"theme": "dark", "beta": True, "seats": 3.0, "tags": ["a", None], "limits": {"ratio": 0.25}},
            "subscription": {
                "tier": "pro",
                "status": "past_due",
                "start": "2023-11-14T22:13:20Z",
                "end": "2023-12-14T22:13:20.000000001Z",
            },
            "credits": [
                {
                    "source": "plan",
                    "total": "9007199254740993",
                    "remaining": 0.30000000000000004,
                    "timestamp": "2023-11-14T22:13:20.000500Z",
                },
                {"source": "gift", "total": "0", "remaining": 0.0},
                {"source": "top-up", "total": "250", "remaining": 249.5},
            ],
        }

    @staticmethod
    def bob() -> user_profile_messages_pb2.UserProfile:
        """A profile holding only what the protocol requires."""
        return user_profile_messages_pb2.UserProfile(
            user_id="users:bob", organization_id="organizations:b", email="bob@example.org"
        )


@pytest.fixture(autouse=True)
async def _fast_retries(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """Keep the documented retry policy (2 retries) but wait 1 ms between attempts."""
    monkeypatch.setenv("CLIENT_BACKOFF_BASE_MS", "1")
    get_client_settings.cache_clear()
    yield
    await GrpcClientWrapper.close_all_cached_channels()


@pytest.fixture
async def backend() -> AsyncIterator[UserProfileBackend]:
    async with UserProfileBackend() as running:
        yield running


@pytest.fixture
async def profile(backend: UserProfileBackend) -> AsyncIterator[GrpcUserProfile]:
    client = GrpcUserProfile(People.MISSION, People.SETUP, People.VERSION, backend.config())
    yield client
    await client.close()


@pytest.mark.wire
class TestProfileConversion:
    """The ``UserProfile`` of the mission's owner comes back as one dict, ``mission_cost`` folded in."""

    async def test_a_full_profile_is_converted_field_for_field(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        backend.profiles[People.MISSION] = People.ada()
        backend.mission_costs[People.MISSION] = 12.345678901234567

        assert await profile.get_user_profile() == {**People.ada_as_dict(), "mission_cost": 12.345678901234567}
        assert backend.named("GetUserProfile") == [
            user_profile_dto_pb2.GetUserProfileRequest(mission_id=People.MISSION)
        ]

    async def test_a_minimal_profile_keeps_every_scalar_key_and_omits_the_unset_messages(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        """Unset strings and lists are present with their default; unset sub-messages have no key."""
        backend.profiles[People.MISSION] = People.bob()

        assert await profile.get_user_profile() == {
            "user_id": "users:bob",
            "organization_id": "organizations:b",
            "email": "bob@example.org",
            "first_name": "",
            "last_name": "",
            "locale": "",
            "org_role": "ORG_ROLE_UNSPECIFIED",
            "credits": [],
            "mission_cost": 0.0,
        }

    async def test_each_mission_reads_the_profile_and_the_cost_of_its_own_owner(
        self, backend: UserProfileBackend
    ) -> None:
        """Two missions of different users, plus a mission whose id only starts like the first."""
        backend.profiles = {
            "missions:alph": People.bob(),
            People.OTHER_MISSION: People.bob(),
            People.MISSION: People.ada(),
        }
        backend.mission_costs = {"missions:alph": 9.0, People.OTHER_MISSION: 7.5, People.MISSION: 0.125}
        clients = {
            mission_id: GrpcUserProfile(mission_id, People.SETUP, People.VERSION, backend.config())
            for mission_id in (People.MISSION, People.OTHER_MISSION)
        }

        fetched = {mission_id: await client.get_user_profile() for mission_id, client in clients.items()}

        assert {
            mission_id: (found["user_id"], found["mission_cost"]) for mission_id, found in fetched.items() if found
        } == {People.MISSION: ("users:ada", 0.125), People.OTHER_MISSION: ("users:bob", 7.5)}
        assert [request.mission_id for request in backend.named("GetUserProfile")] == [
            People.MISSION,
            People.OTHER_MISSION,
        ]
        for client in clients.values():
            await client.close()

    async def test_the_mission_cost_is_read_again_on_every_call(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        """``mission_cost`` is a running total: a cached profile would report a stale one."""
        backend.profiles[People.MISSION] = People.bob()
        costs = []
        for spent in (0.0, 1.5, 1.5000000000000002):
            backend.mission_costs[People.MISSION] = spent
            costs.append((await profile.get_user_profile() or {}).get("mission_cost"))

        assert costs == [0.0, 1.5, 1.5000000000000002]
        assert len(backend.named("GetUserProfile")) == 3


@pytest.mark.contract
class TestProfileOutcome:
    """``get_user_profile``: "user profile data, or None if not found"; a failed call raises."""

    @pytest.mark.parametrize("in_band", [False, True], ids=["status", "outcome"])
    async def test_a_mission_without_profile_reads_none_while_its_neighbours_hold_one(
        self, profile: GrpcUserProfile, backend: UserProfileBackend, in_band: bool
    ) -> None:
        """The service answers NOT_FOUND as a status (services provider) or in the result (protocol)."""
        backend.not_found_in_band = in_band
        backend.profiles[People.OTHER_MISSION] = People.ada()
        backend.mission_costs[People.MISSION] = 4.0

        with patch("digitalkin.services.user_profile.grpc_user_profile.logger") as log:
            assert await profile.get_user_profile() is None

        assert [call.args for call in log.warning.call_args_list] == [
            ("Mission %s has no user profile", People.MISSION)
        ]
        assert len(backend.named("GetUserProfile")) == 1
        # An absent profile is an answer: the next call still reaches the service and reads a profile.
        backend.profiles[People.MISSION] = People.bob()
        assert (await profile.get_user_profile() or {}).get("user_id") == "users:bob"

    @pytest.mark.parametrize(
        "status",
        [
            grpc.StatusCode.FAILED_PRECONDITION,
            grpc.StatusCode.UNAUTHENTICATED,
            grpc.StatusCode.INVALID_ARGUMENT,
            grpc.StatusCode.ALREADY_EXISTS,
        ],
    )
    async def test_a_status_other_than_not_found_is_raised_not_read_as_no_profile(
        self, profile: GrpcUserProfile, backend: UserProfileBackend, status: grpc.StatusCode
    ) -> None:
        backend.profiles[People.MISSION] = People.ada()
        backend.faults["GetUserProfile"] = [(status, "profile store refused")]

        with pytest.raises(UserProfileServiceError, match=rf"\[{status.name}\] profile store refused$"):
            await profile.get_user_profile()

        assert len(backend.named("GetUserProfile")) == 1

    @pytest.mark.parametrize(
        ("code", "message"),
        [
            ("PERMISSION_DENIED", "mission belongs to another organization"),
            ("INTERNAL", "profile store unreachable"),
            ("UNAVAILABLE", "profile store restarting"),
        ],
    )
    async def test_an_error_outcome_other_than_not_found_is_raised_not_read_as_no_profile(
        self, profile: GrpcUserProfile, backend: UserProfileBackend, code: str, message: str
    ) -> None:
        """The profile exists: ``None`` would tell the caller the mission has no user."""
        backend.profiles[People.MISSION] = People.ada()
        backend.answers["GetUserProfile"] = [
            user_profile_dto_pb2.GetUserProfileResponse(
                result=backend.refusal(People.MISSION, code, message), mission_cost=3.0
            )
        ]

        with pytest.raises((UserProfileServiceError, PermissionDeniedError), match=message):
            await profile.get_user_profile()

    @pytest.mark.parametrize(
        "result",
        [
            None,
            user_profile_messages_pb2.UserProfileResult(identifier="missions:alpha"),
            user_profile_messages_pb2.UserProfileResult(identifier="missions:alpha", secret=struct_pb2.Struct()),
        ],
        ids=["no-result", "no-outcome", "secret-outcome"],
    )
    async def test_an_answer_breaking_the_response_rule_is_not_read_as_a_blank_profile(
        self,
        profile: GrpcUserProfile,
        backend: UserProfileBackend,
        result: user_profile_messages_pb2.UserProfileResult | None,
    ) -> None:
        """Protocol rule ``get_user_profile_response.outcome``: "result must hold a UserProfile or an OperationError"."""
        backend.answers["GetUserProfile"] = [user_profile_dto_pb2.GetUserProfileResponse(result=result)]

        with pytest.raises(UserProfileServiceError):
            await profile.get_user_profile()


@pytest.mark.security
class TestResourceAccess:
    """``check_resource_access`` asks about one resource of one kind; only an explicit grant allows."""

    async def test_a_check_kept_back_by_an_open_circuit_reaches_the_caller_that_logs_it(
        self, profile: GrpcUserProfile, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The runner and ConfigSetupModule log this error, and only this one: the client's own line is at debug."""
        monkeypatch.setattr(CircuitBreaker, "_instances", {})
        profile.caller_logs_failure = True
        breaker = CircuitBreaker.get_or_create(profile.service_name)
        while breaker.state is not CBState.OPEN:
            breaker.record_failure()

        with WrittenLog() as log, pytest.raises(UserProfileServiceError, match="Circuit open"):
            await profile.check_resource_access("setup_id", People.SETUP)

        assert not log.visible
        assert "CheckResourceAccess not sent: Circuit open" in log.debug

    @pytest.mark.parametrize(
        ("kind", "granted", "near_miss"),
        [
            ("setup_id", "setups:alpha", "setups:alpha-2"),
            ("module_id", "modules:ocr", "modules:oc"),
            ("mission_id", "missions:alpha", "missions:ALPHA"),
            ("storage_id", "storage:bucket", "storage:buckets"),
            ("file_id", "files:report", "files:reports"),
        ],
    )
    async def test_the_verdict_follows_the_grant_for_this_kind_and_this_id(
        self, profile: GrpcUserProfile, backend: UserProfileBackend, kind: str, granted: str, near_miss: str
    ) -> None:
        """Every other kind holds a grant too, so a request sent under the wrong oneof field reads denied."""
        backend.grants = {(kind, granted)} | {
            (other, near_miss) for other in ("setup_id", "module_id", "mission_id", "storage_id", "file_id")
        } - {(kind, near_miss)}

        verdicts = [
            await profile.check_resource_access(kind, granted),  # type: ignore[arg-type]
            await profile.check_resource_access(kind, near_miss),  # type: ignore[arg-type]
        ]

        assert verdicts == [True, False]
        assert backend.named("CheckResourceAccess") == [
            user_profile_dto_pb2.CheckResourceAccessRequest(**{kind: granted}),
            user_profile_dto_pb2.CheckResourceAccessRequest(**{kind: near_miss}),
        ]

    async def test_an_id_granted_as_a_setup_is_refused_when_asked_under_another_kind(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        backend.grants = {("setup_id", "setups:shared-name")}

        assert await profile.check_resource_access("setup_id", "setups:shared-name") is True
        with pytest.raises((ServerError, UserProfileServiceError), match=r"module_id:string\.prefix"):
            await profile.check_resource_access("module_id", "setups:shared-name")

    @pytest.mark.parametrize(
        ("kind", "resource_id", "violation"),
        [
            ("setup_id", "alpha", "setup_id:string.prefix"),
            ("setup_id", "setups:", "setup_id:string.min_len"),
            ("mission_id", "", "mission_id:string.min_len"),
            ("file_id", "file:report", "file_id:string.prefix"),
        ],
    )
    async def test_an_id_the_protocol_refuses_raises_and_is_never_read_as_a_verdict(
        self, profile: GrpcUserProfile, backend: UserProfileBackend, kind: str, resource_id: str, violation: str
    ) -> None:
        backend.grants = {(kind, resource_id)}

        with pytest.raises((ServerError, UserProfileServiceError)) as refusal:
            await profile.check_resource_access(kind, resource_id)  # type: ignore[arg-type]

        assert violation in str(refusal.value).split("[INVALID_ARGUMENT] ")[1].split("; ")
        assert len(backend.named("CheckResourceAccess")) == 1

    async def test_a_kind_outside_the_oneof_is_refused_before_any_rpc(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        backend.grants = {("setup_id", "setups:alpha")}

        with pytest.raises(UserProfileServiceError, match=r"^Unexpected error in CheckResourceAccess: .*\"user_id\""):
            await profile.check_resource_access("user_id", "setups:alpha")  # type: ignore[arg-type]

        assert backend.calls == []

    async def test_a_permission_denied_status_surfaces_as_permission_denied_error_after_one_call(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        backend.grants = {("setup_id", "setups:alpha")}
        backend.faults["CheckResourceAccess"] = [(grpc.StatusCode.PERMISSION_DENIED, "caller unknown")]

        with pytest.raises(PermissionDeniedError) as refusal:
            await profile.check_resource_access("setup_id", "setups:alpha")

        assert str(refusal.value) == (
            "[/agentic_mesh_protocol.user_profile.v1.UserProfileService/CheckResourceAccess] caller unknown"
        )
        assert len(backend.named("CheckResourceAccess")) == 1

    @pytest.mark.parametrize(
        ("status", "attempts"),
        [
            (grpc.StatusCode.UNAVAILABLE, 3),
            (grpc.StatusCode.INTERNAL, 3),
            (grpc.StatusCode.DEADLINE_EXCEEDED, 3),
            (grpc.StatusCode.UNAUTHENTICATED, 1),
        ],
    )
    async def test_a_failed_check_raises_for_a_granted_resource_instead_of_answering(
        self, profile: GrpcUserProfile, backend: UserProfileBackend, status: grpc.StatusCode, attempts: int
    ) -> None:
        """Neither "allowed" nor "denied" may be invented when the backend gave no verdict."""
        backend.grants = {("setup_id", "setups:alpha")}
        backend.faults["CheckResourceAccess"] = [(status, "no verdict")] * 3

        with pytest.raises((ServerError, UserProfileServiceError), match=rf"\[{status.name}\] no verdict"):
            await profile.check_resource_access("setup_id", "setups:alpha")

        assert len(backend.named("CheckResourceAccess")) == attempts


@pytest.mark.chaos
class TestTransportFailure:
    """A failed ``GetUserProfile`` is retried when transient, raised otherwise, never read as "no profile"."""

    async def test_a_transient_outage_is_retried_until_the_profile_is_read(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        backend.profiles[People.MISSION] = People.bob()
        backend.mission_costs[People.MISSION] = 2.5
        backend.faults["GetUserProfile"] = [
            (grpc.StatusCode.INTERNAL, "restarting"),
            (grpc.StatusCode.UNAVAILABLE, "restarting"),
        ]

        fetched = await profile.get_user_profile()

        assert fetched is not None
        assert (fetched["user_id"], fetched["mission_cost"]) == ("users:bob", 2.5)
        assert len(backend.named("GetUserProfile")) == 3

    async def test_an_outage_outlasting_the_retries_raises_after_three_attempts(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        backend.profiles[People.MISSION] = People.bob()
        backend.faults["GetUserProfile"] = [(grpc.StatusCode.UNAVAILABLE, "restarting")] * 3

        with pytest.raises((ServerError, UserProfileServiceError)) as failure:
            await profile.get_user_profile()

        assert str(failure.value).endswith(
            "[gRPC-client:UserProfileService.GetUserProfile] [UNAVAILABLE] restarting (after 3 attempts)"
        )
        assert len(backend.named("GetUserProfile")) == 3

    async def test_a_failed_rpc_raises_the_error_class_the_contract_names(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        """``get_user_profile`` docstring: "Raises: UserProfileServiceError: If the gRPC operation fails."."""
        backend.faults["GetUserProfile"] = [(grpc.StatusCode.FAILED_PRECONDITION, "store sealed")]

        with pytest.raises(UserProfileServiceError):
            await profile.get_user_profile()

    @pytest.mark.security
    async def test_a_permission_denied_status_surfaces_as_permission_denied_error_after_one_call(
        self, profile: GrpcUserProfile, backend: UserProfileBackend
    ) -> None:
        backend.profiles[People.MISSION] = People.ada()
        backend.faults["GetUserProfile"] = [(grpc.StatusCode.PERMISSION_DENIED, "mission not owned")]

        with pytest.raises(PermissionDeniedError) as refusal:
            await profile.get_user_profile()

        assert str(refusal.value) == (
            "[/agentic_mesh_protocol.user_profile.v1.UserProfileService/GetUserProfile] mission not owned"
        )
        assert len(backend.named("GetUserProfile")) == 1

    @pytest.mark.validation
    async def test_a_mission_id_outside_the_protocol_namespace_is_refused_once(
        self, backend: UserProfileBackend
    ) -> None:
        """``DefaultUserProfile`` takes any mission id; the service wants ``missions:``."""
        backend.profiles["m1"] = People.ada()
        client = GrpcUserProfile("m1", People.SETUP, People.VERSION, backend.config())

        with pytest.raises((ServerError, UserProfileServiceError)) as refusal:
            await client.get_user_profile()

        assert "mission_id:string.prefix" in str(refusal.value).split("[INVALID_ARGUMENT] ")[1].split("; ")
        assert len(backend.named("GetUserProfile")) == 1
        await client.close()
