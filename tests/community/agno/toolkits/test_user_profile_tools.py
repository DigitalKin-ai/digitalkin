"""UserProfileTools: lazy fetch, what is cached, what is retried, and never a raise into the agent.

The strategy is the production ``GrpcUserProfile`` wherever its behaviour decides the outcome: its
stub is the only fake, and it answers real protobuf messages or raises real gRPC status errors, so
the profile crosses the same ``ProtoUtils`` conversion and error mapping as in production.
"""

import json
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import grpc
import pytest
from agentic_mesh_protocol.user_profile.v1 import user_profile_dto_pb2, user_profile_messages_pb2

from digitalkin.community.agno.toolkits import UserProfileTools
from digitalkin.services.user_profile import DefaultUserProfile
from digitalkin.services.user_profile.grpc_user_profile import GrpcUserProfile

pytestmark = [pytest.mark.comp_community]

UNAVAILABLE = {"error": "user profile is not available", "metadata": {"success": False, "tool": "get_user_profile"}}


class Backend:
    """The user-profile service behind a real ``GrpcUserProfile``: a scripted stub answering protobuf."""

    def __init__(self, *answers: Callable[[], Any]) -> None:
        """Script one answer per ``GetUserProfile`` call; the last one repeats."""
        self.answers = list(answers)
        self.requests: list[user_profile_dto_pb2.GetUserProfileRequest] = []
        self.strategy = GrpcUserProfile.__new__(GrpcUserProfile)
        self.strategy.mission_id = "missions:m1"
        self.strategy.setup_id = "setups:agent"
        self.strategy.setup_version_id = "setup_versions:v1"
        self.strategy.stub = SimpleNamespace(GetUserProfile=self._get_user_profile)
        self.tools = UserProfileTools(self.strategy)

    async def _get_user_profile(self, request: Any, timeout: float | None = None, metadata: Any = None) -> Any:
        self.requests.append(request)
        answer = self.answers[min(len(self.requests), len(self.answers)) - 1]
        return answer()

    async def ask(self) -> dict[str, Any]:
        """Call the tool.

        Returns:
            The decoded envelope.
        """
        return json.loads(await self.tools.get_user_profile())

    @staticmethod
    def profile() -> user_profile_dto_pb2.GetUserProfileResponse:
        """A found profile with a running mission cost.

        Returns:
            The response.
        """
        profile = user_profile_messages_pb2.UserProfile(
            user_id="users:u1", organization_id="organizations:o1", email="zoe@example.com", first_name="Zoë"
        )
        profile.credits.add(source="plan", total=100, remaining=37.5)
        return user_profile_dto_pb2.GetUserProfileResponse(
            result=user_profile_messages_pb2.UserProfileResult(identifier="users:u1", profile=profile),
            mission_cost=12.25,
        )

    @staticmethod
    def refusal(code: str) -> Callable[[], user_profile_dto_pb2.GetUserProfileResponse]:
        """An in-band error outcome of the given code.

        Returns:
            A factory of the response.
        """

        def build() -> user_profile_dto_pb2.GetUserProfileResponse:
            response = user_profile_dto_pb2.GetUserProfileResponse()
            response.result.error.code = code
            response.result.error.message = f"{code} from the backend"
            return response

        return build

    @staticmethod
    def status(code: grpc.StatusCode) -> Callable[[], Any]:
        """A gRPC status failure of the call itself.

        Returns:
            A factory that raises the ``AioRpcError``.
        """

        def fail() -> Any:
            raise grpc.aio.AioRpcError(code, grpc.aio.Metadata(), grpc.aio.Metadata(), f"{code.name} on the wire")

        return fail

    @staticmethod
    def crash() -> Any:
        """A failure inside the client call that is not a gRPC status.

        Raises:
            ValueError: Always.
        """
        msg = "malformed response"
        raise ValueError(msg)


@pytest.mark.contract
class TestProfile:
    """The agent reads the profile the service holds for this mission, mission cost included."""

    async def test_the_profile_crosses_the_grpc_conversion_with_its_mission_cost(self) -> None:
        backend = Backend(Backend.profile)

        raw = await backend.tools.get_user_profile()

        envelope = json.loads(raw)
        assert envelope["metadata"] == {"success": True, "tool": "get_user_profile"}
        output = envelope["output"]
        assert {key: output[key] for key in ("user_id", "organization_id", "email", "first_name", "mission_cost")} == {
            "user_id": "users:u1",
            "organization_id": "organizations:o1",
            "email": "zoe@example.com",
            "first_name": "Zoë",
            "mission_cost": 12.25,
        }
        assert [(lot["source"], lot["remaining"]) for lot in output["credits"]] == [("plan", 37.5)]
        assert "Zoë" in raw, "non-ASCII text reaches the model as written, not as \\u escapes"
        assert [request.mission_id for request in backend.requests] == ["missions:m1"]

    async def test_the_profile_is_fetched_once_for_the_toolkits_lifetime(self) -> None:
        backend = Backend(Backend.profile, Backend.refusal("INTERNAL"))

        first, second, third = await backend.ask(), await backend.ask(), await backend.ask()

        assert first == second == third
        assert first["output"]["email"] == "zoe@example.com"
        assert len(backend.requests) == 1

    async def test_each_mission_reads_its_own_profile(self) -> None:
        mine, other = DefaultUserProfile("missions:m1", "", ""), DefaultUserProfile("missions:m2", "", "")
        other.db = mine.db
        other.add_user_profile({"name": "Bob", "plan": "free"})
        mine.add_user_profile({"name": "Ada", "plan": "pro"})

        assert [
            json.loads(await UserProfileTools(strategy).get_user_profile())["output"] for strategy in (mine, other)
        ] == [
            {"name": "Ada", "plan": "pro", "mission_cost": 0.0},
            {"name": "Bob", "plan": "free", "mission_cost": 0.0},
        ]

    def test_the_single_function_carries_no_function_label(self) -> None:
        tools = UserProfileTools(DefaultUserProfile("missions:m1", "", ""))

        assert tools.display_labels("get_user_profile", {}) == ("User profile", None)
        assert list(tools.async_functions) == ["get_user_profile"]


@pytest.mark.edge_case
class TestNoProfile:
    """A missing profile is an answer and is cached; an empty stored profile still carries its mission cost."""

    async def test_a_mission_without_profile_is_unavailable_and_not_asked_again(self) -> None:
        backend = Backend(Backend.refusal("NOT_FOUND"), Backend.profile)

        assert await backend.ask() == UNAVAILABLE
        assert await backend.ask() == UNAVAILABLE
        assert len(backend.requests) == 1, "a successful 'no profile' is cached"

    async def test_nothing_to_report_is_unavailable(self) -> None:
        strategy = DefaultUserProfile("missions:m1", "", "")

        assert json.loads(await UserProfileTools(strategy).get_user_profile()) == UNAVAILABLE

    async def test_an_empty_stored_profile_reports_its_mission_cost(self) -> None:
        """Strategy contract: the answer is the profile fields plus ``mission_cost``, so it is never empty."""
        strategy = DefaultUserProfile("missions:m1", "", "")
        strategy.add_user_profile({})

        assert json.loads(await UserProfileTools(strategy).get_user_profile())["output"] == {"mission_cost": 0.0}


@pytest.mark.regression
class TestFailuresAreRetried:
    """A service failure is answered as "unavailable", never raised, and never cached."""

    async def test_a_service_error_is_retried_on_the_next_call(self) -> None:
        backend = Backend(Backend.crash, Backend.crash, Backend.profile)

        assert await backend.ask() == UNAVAILABLE
        assert await backend.ask() == UNAVAILABLE
        assert (await backend.ask())["output"]["email"] == "zoe@example.com"
        assert (await backend.ask())["output"]["email"] == "zoe@example.com"
        assert len(backend.requests) == 3, "retried while failing, cached once fetched"

    @pytest.mark.parametrize(
        "code",
        [grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.FAILED_PRECONDITION, grpc.StatusCode.UNAUTHENTICATED],
        ids=lambda code: code.name,
    )
    async def test_a_grpc_status_failure_is_an_envelope_not_a_raise_and_is_retried(self, code: grpc.StatusCode) -> None:
        """``toolkits/base.py``: every toolkit returns consistently and never raises into the agent loop."""
        backend = Backend(Backend.status(code), Backend.profile)

        assert await backend.ask() == UNAVAILABLE
        assert (await backend.ask())["output"]["email"] == "zoe@example.com"

    @pytest.mark.parametrize("code", ["PERMISSION_DENIED", "INTERNAL", "UNAVAILABLE"])
    async def test_a_backend_refusal_is_not_cached_as_no_profile(self, code: str) -> None:
        """Only "not found" is a successful ``None``; any other error outcome is a failure to retry."""
        backend = Backend(Backend.refusal(code), Backend.profile)

        assert await backend.ask() == UNAVAILABLE
        assert (await backend.ask())["output"]["email"] == "zoe@example.com"
