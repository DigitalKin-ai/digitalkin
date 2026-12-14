"""GrpcSecret against a UserProfileService that speaks the published protocol over a real channel.

The backend (``user_profile_backend.UserProfileBackend``) validates every request with its
``buf.validate`` rules and keeps the secrets as ``google.protobuf.Struct``; it shares no code with
the SDK. Nothing replaces ``exec_grpc_query``: the retry policy, the permission interceptor and the
error mapping all run as in production.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import grpc
import pytest
from agentic_mesh_protocol.user_profile.v1 import user_profile_dto_pb2, user_profile_messages_pb2
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from tests.services.user_profile.user_profile_backend import UserProfileBackend

from digitalkin.grpc_servers.exceptions import PermissionDeniedError, ServerError
from digitalkin.grpc_servers.utils.grpc_client_wrapper import GrpcClientWrapper
from digitalkin.models.settings.client.client import get_client_settings
from digitalkin.services.secret.default_secret import DefaultSecret
from digitalkin.services.secret.exceptions import SecretServiceError
from digitalkin.services.secret.grpc_secret import GrpcSecret
from digitalkin.services.user_profile.grpc_user_profile import GrpcUserProfile

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.comp_services, pytest.mark.grpc, pytest.mark.timeout(30)]


class Vault:
    """Ids and secrets shared by the tests; every id satisfies the protocol's own rules."""

    MISSION = "missions:alpha"
    OTHER_MISSION = "missions:beta"
    SETUP = "setups:alpha"
    VERSION = "setup_versions:alpha-1"

    @staticmethod
    def nested() -> dict[str, Any]:
        """A secret using every JSON shape a ``Struct`` carries without loss."""
        return {
            "api_key": "sk-ünï/cödé ✓",
            "blank": "",
            "ratio": 0.1 + 0.2,
            "tiny": 5e-324,
            "enabled": False,
            "rotated_by": None,
            "scopes": ["read", "", "write", None, True, 2.5, ["nested", {"deep": []}]],
            "oauth": {"client": {"id": "abc", "secret": "s3cr3t"}, "extras": {}},
        }

    @staticmethod
    def flat() -> dict[str, str]:
        """A secret as the services provider answers it: a flat object of strings, one per bound key."""
        return {"api_key": "sk-ünï/cödé ✓", "blank": "", "port": "5432", "json": '{"id": 7}'}

    @staticmethod
    def json_values() -> st.SearchStrategy[Any]:
        """JSON values without integers: what a ``Struct`` round-trips exactly."""
        return st.recursive(
            st.none()
            | st.booleans()
            | st.floats(allow_nan=False, allow_infinity=False).filter(lambda number: not number.is_integer())
            | st.text(max_size=12),
            lambda children: (
                st.lists(children, max_size=3) | st.dictionaries(st.text(max_size=6), children, max_size=3)
            ),
            max_leaves=12,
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
async def secret(backend: UserProfileBackend) -> AsyncIterator[GrpcSecret]:
    client = GrpcSecret(Vault.MISSION, Vault.SETUP, Vault.VERSION, backend.config())
    yield client
    await client.close()


@pytest.mark.wire
class TestSecretRoundTrip:
    """The ``Struct`` attached to the setup comes back as the dict it encodes."""

    async def test_the_secret_of_this_setup_is_read_among_those_of_its_neighbours(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.store_secret("setups:alph", {"api_key": "prefix of the id"})
        backend.store_secret("setups:alpha-2", {"api_key": "id as a prefix"})
        backend.store_secret(Vault.SETUP, Vault.nested())
        backend.store_secret("setups:beta", {"api_key": "someone else"})

        assert await secret.get_secret() == Vault.nested()
        assert backend.named("GetSetupSecret") == [
            user_profile_dto_pb2.GetSetupSecretRequest(setup_id=Vault.SETUP, mission_id=Vault.MISSION)
        ]

    async def test_an_empty_secret_object_is_an_empty_dict_not_a_missing_secret(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.store_secret(Vault.SETUP, {})

        assert await secret.get_secret() == {}

    async def test_each_read_asks_the_backend_so_a_rotated_secret_is_seen(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.store_secret(Vault.SETUP, {"api_key": "old", "region": "eu"})
        first = await secret.get_secret()
        backend.store_secret(Vault.SETUP, {"api_key": "new"})

        assert (first, await secret.get_secret()) == ({"api_key": "old", "region": "eu"}, {"api_key": "new"})
        assert len(backend.named("GetSetupSecret")) == 2

    async def test_the_request_carries_the_mission_of_each_strategy(self, backend: UserProfileBackend) -> None:
        """The secret belongs to the setup; the mission tells the backend on whose behalf it is read."""
        backend.store_secret(Vault.SETUP, {"api_key": "shared"})
        clients = [
            GrpcSecret(mission_id, Vault.SETUP, Vault.VERSION, backend.config())
            for mission_id in (Vault.OTHER_MISSION, Vault.MISSION)
        ]

        assert [await client.get_secret() for client in clients] == [{"api_key": "shared"}] * 2
        assert [(request.setup_id, request.mission_id) for request in backend.named("GetSetupSecret")] == [
            (Vault.SETUP, Vault.OTHER_MISSION),
            (Vault.SETUP, Vault.MISSION),
        ]
        for client in clients:
            await client.close()


@pytest.mark.property
class TestSecretRoundTripProperty:
    """Any secret made of strings, booleans, nulls, fractional numbers, lists and objects is read exactly."""

    @settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
    @given(values=st.dictionaries(st.text(max_size=8), Vault.json_values(), max_size=5))
    async def test_a_json_secret_without_integers_comes_back_identical(
        self, secret: GrpcSecret, backend: UserProfileBackend, values: dict[str, Any]
    ) -> None:
        backend.store_secret(Vault.SETUP, values)

        fetched = await secret.get_secret()

        assert fetched == values
        assert json.dumps(fetched, sort_keys=True) == json.dumps(values, sort_keys=True)


@pytest.mark.parity
class TestParityWithDefaultSecret:
    """A module developed on ``DefaultSecret`` reads the same secret once it runs on ``GrpcSecret``."""

    async def test_a_secret_of_strings_reads_the_same_in_both_modes(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        local = DefaultSecret(Vault.MISSION, Vault.SETUP, Vault.VERSION)
        local.add_secret(Vault.flat())
        backend.store_secret(Vault.SETUP, Vault.flat())

        assert await secret.get_secret() == await local.get_secret()
        # Same types too: a Struct keeps no key order, so the keys are sorted.
        assert json.dumps(await secret.get_secret(), sort_keys=True) == json.dumps(
            await local.get_secret(), sort_keys=True
        )

    @pytest.mark.parametrize(
        ("stored", "as_served"),
        [
            ({"port": 5432}, {"port": "5432"}),
            ({"limits": {"retries": 3, "sizes": [1, 2, 3]}}, {"limits": '{"retries": 3, "sizes": [1, 2, 3]}'}),
            ({"tenant": 2**53 + 1}, {"tenant": "9007199254740993"}),
        ],
        ids=["port", "nested", "beyond-double-precision"],
    )
    async def test_a_number_or_an_object_is_refused_locally_as_the_service_never_answers_one(
        self, secret: GrpcSecret, backend: UserProfileBackend, stored: dict[str, Any], as_served: dict[str, str]
    ) -> None:
        """``f"{secret['port']}"`` gave ``5432`` locally and ``5432.0`` remotely; production answers ``"5432"``.

        The services provider decrypts each bound key to a string, so a module only ever reads strings:
        ``DefaultSecret`` refuses the shapes it would never see, and the string form reads the same in both modes.
        """
        local = DefaultSecret(Vault.MISSION, Vault.SETUP, Vault.VERSION)
        with pytest.raises(ValueError, match="flat dict of strings"):
            local.add_secret(stored)
        assert await local.get_secret() is None

        local.add_secret(as_served)
        backend.store_secret(Vault.SETUP, as_served)

        assert json.dumps(await secret.get_secret()) == json.dumps(await local.get_secret())


@pytest.mark.validation
class TestRequestValidation:
    """The protocol wants ``setups:`` and ``missions:`` ids; ``DefaultSecret`` takes any string."""

    @pytest.mark.parametrize(
        ("mission_id", "setup_id", "violations"),
        [
            ("m1", "s1", {"setup_id:string.prefix", "mission_id:string.prefix"}),
            ("missions:alpha", "setup:alpha", {"setup_id:string.prefix"}),
            ("missions:alpha", "setups:", {"setup_id:string.min_len"}),
            ("mission:alpha", "setups:alpha", {"mission_id:string.prefix"}),
        ],
    )
    async def test_ids_outside_the_protocol_namespaces_are_refused_once(
        self, backend: UserProfileBackend, mission_id: str, setup_id: str, violations: set[str]
    ) -> None:
        backend.store_secret(setup_id, {"api_key": "present"})
        client = GrpcSecret(mission_id, setup_id, Vault.VERSION, backend.config())

        with pytest.raises((ServerError, SecretServiceError)) as refusal:
            await client.get_secret()

        assert violations <= set(str(refusal.value).split("[INVALID_ARGUMENT] ")[1].split("; "))
        assert len(backend.named("GetSetupSecret")) == 1
        await client.close()


@pytest.mark.contract
class TestOutcome:
    """``get_secret``: "the secret values, or None if not found"; any other failure raises."""

    @pytest.mark.parametrize(
        ("in_band", "logged"),
        [
            (
                False,
                (
                    "[VALIDATE SECRET-NOT-FOUND-STATUS] secret fetch: setup_id=%s mission_id=%s status=NOT_FOUND %s",
                    Vault.SETUP,
                    Vault.MISSION,
                    f"Setup not found: {Vault.SETUP}",
                ),
            ),
            (
                True,
                (
                    "secret fetch: setup_id=%s mission_id=%s error=%s %s",
                    Vault.SETUP,
                    Vault.MISSION,
                    "NOT_FOUND",
                    f"no secret for {Vault.SETUP}",
                ),
            ),
        ],
        ids=["status", "outcome"],
    )
    async def test_a_setup_the_service_does_not_find_reads_none_while_its_neighbours_hold_one(
        self, secret: GrpcSecret, backend: UserProfileBackend, in_band: bool, logged: tuple[str, ...]
    ) -> None:
        """The services provider answers NOT_FOUND as a status; the protocol also allows it in the result."""
        backend.not_found_in_band = in_band
        backend.store_secret("setups:beta", {"api_key": "someone else"})

        with patch("digitalkin.services.secret.grpc_secret.logger") as log:
            assert await secret.get_secret() is None

        assert len(backend.named("GetSetupSecret")) == 1
        assert [call.args for call in log.info.call_args_list] == [logged]
        assert log.warning.call_args_list == []

    async def test_a_module_declaring_no_key_reads_an_empty_secret_not_none(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.store_secret(Vault.SETUP, {})

        assert await secret.get_secret() == {}

    async def test_an_optional_key_without_binding_is_absent_from_the_secret(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.required[Vault.SETUP] = ["api_key"]
        backend.store_secret(Vault.SETUP, {"api_key": "bound"})

        assert await secret.get_secret() == {"api_key": "bound"}

    async def test_a_required_key_without_binding_raises_naming_the_keys_after_one_call(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.required[Vault.SETUP] = ["api_key", "region", "token"]
        backend.store_secret(Vault.SETUP, {"region": "eu"})

        with (
            patch("digitalkin.services.secret.grpc_secret.logger") as log,
            pytest.raises(SecretServiceError) as refusal,
        ):
            await secret.get_secret()

        assert str(refusal.value) == (
            "SecretServiceError in GetSetupSecret: Setup setups:alpha declares a required secret key the user of "
            "missions:alpha has not bound: Missing required secret bindings: api_key, token"
        )
        assert [call.args for call in log.warning.call_args_list] == [
            (
                "[VALIDATE SECRET-UNBOUND-KEY] GetSetupSecret setup_id=%s mission_id=%s: %s",
                Vault.SETUP,
                Vault.MISSION,
                "Missing required secret bindings: api_key, token",
            )
        ]
        assert len(backend.named("GetSetupSecret")) == 1

    @pytest.mark.parametrize(
        ("code", "message"),
        [
            ("PERMISSION_DENIED", "mission may not read this setup"),
            ("INTERNAL", "vault unreachable"),
            ("UNAVAILABLE", "vault sealed"),
            ("FAILED_PRECONDITION", "secret is being rotated"),
        ],
    )
    async def test_an_error_outcome_other_than_not_found_is_raised_not_read_as_no_secret(
        self, secret: GrpcSecret, backend: UserProfileBackend, code: str, message: str
    ) -> None:
        """The setup does hold a secret: answering ``None`` tells the module it has none."""
        backend.store_secret(Vault.SETUP, {"api_key": "present"})
        backend.answers["GetSetupSecret"] = [
            user_profile_dto_pb2.GetSetupSecretResponse(result=backend.refusal(Vault.SETUP, code, message))
        ]

        with pytest.raises((SecretServiceError, PermissionDeniedError), match=message):
            await secret.get_secret()

    @pytest.mark.parametrize(
        "result",
        [
            None,
            user_profile_messages_pb2.UserProfileResult(identifier="setups:alpha"),
            user_profile_messages_pb2.UserProfileResult(
                identifier="setups:alpha", profile=user_profile_messages_pb2.UserProfile(user_id="users:1")
            ),
        ],
        ids=["no-result", "no-outcome", "profile-outcome"],
    )
    async def test_an_answer_breaking_the_response_rule_is_not_read_as_an_empty_secret(
        self,
        secret: GrpcSecret,
        backend: UserProfileBackend,
        result: user_profile_messages_pb2.UserProfileResult | None,
    ) -> None:
        """Protocol rule ``get_setup_secret_response.outcome``: "result must hold a secret or an OperationError"."""
        backend.answers["GetSetupSecret"] = [user_profile_dto_pb2.GetSetupSecretResponse(result=result)]

        with pytest.raises(SecretServiceError):
            await secret.get_secret()


@pytest.mark.chaos
class TestTransportFailure:
    """A failed RPC is retried when transient, raised otherwise, and never read as a missing secret."""

    async def test_a_transient_outage_is_retried_until_the_secret_is_read(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.store_secret(Vault.SETUP, {"api_key": "present"})
        backend.faults["GetSetupSecret"] = [
            (grpc.StatusCode.UNAVAILABLE, "restarting"),
            (grpc.StatusCode.DEADLINE_EXCEEDED, "slow start"),
        ]

        assert await secret.get_secret() == {"api_key": "present"}
        assert len(backend.named("GetSetupSecret")) == 3

    async def test_an_outage_outlasting_the_retries_raises_after_three_attempts(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.store_secret(Vault.SETUP, {"api_key": "present"})
        backend.faults["GetSetupSecret"] = [(grpc.StatusCode.UNAVAILABLE, "restarting")] * 3

        with pytest.raises((ServerError, SecretServiceError)) as failure:
            await secret.get_secret()

        assert str(failure.value).endswith(
            "[gRPC-client:UserProfileService.GetSetupSecret] [UNAVAILABLE] restarting (after 3 attempts)"
        )
        assert len(backend.named("GetSetupSecret")) == 3
        assert await secret.get_secret() == {"api_key": "present"}

    async def test_a_failed_rpc_raises_the_error_class_the_contract_names(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        """``get_secret`` docstring: "Raises: SecretServiceError: If the gRPC operation fails."."""
        backend.faults["GetSetupSecret"] = [(grpc.StatusCode.FAILED_PRECONDITION, "vault sealed")]

        with pytest.raises(SecretServiceError):
            await secret.get_secret()

    @pytest.mark.parametrize(
        "status",
        [grpc.StatusCode.UNAUTHENTICATED, grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.ALREADY_EXISTS],
    )
    async def test_a_status_that_is_not_transient_is_raised_after_one_call(
        self, secret: GrpcSecret, backend: UserProfileBackend, status: grpc.StatusCode
    ) -> None:
        """Only NOT_FOUND (no secret) and FAILED_PRECONDITION (unbound key) carry a meaning of their own."""
        backend.store_secret(Vault.SETUP, {"api_key": "present"})
        backend.faults["GetSetupSecret"] = [(status, "refused")]

        with pytest.raises(SecretServiceError, match=rf"\[{status.name}\] refused$"):
            await secret.get_secret()

        assert len(backend.named("GetSetupSecret")) == 1

    async def test_a_not_found_status_is_an_answer_that_never_opens_the_circuit(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        for _ in range(8):
            assert await secret.get_secret() is None

        backend.store_secret(Vault.SETUP, {"api_key": "present"})
        assert await secret.get_secret() == {"api_key": "present"}
        assert len(backend.named("GetSetupSecret")) == 9

    @pytest.mark.security
    async def test_a_permission_denied_status_surfaces_as_permission_denied_error_after_one_call(
        self, secret: GrpcSecret, backend: UserProfileBackend
    ) -> None:
        backend.store_secret(Vault.SETUP, {"api_key": "present"})
        backend.faults["GetSetupSecret"] = [(grpc.StatusCode.PERMISSION_DENIED, "mission not owned")]

        with pytest.raises(PermissionDeniedError) as refusal:
            await secret.get_secret()

        assert str(refusal.value) == (
            "[/agentic_mesh_protocol.user_profile.v1.UserProfileService/GetSetupSecret] mission not owned"
        )
        assert len(backend.named("GetSetupSecret")) == 1


@pytest.mark.lifecycle
class TestChannelSharing:
    """``secret`` reuses the ``user_profile`` client config: both strategies ride one pooled channel."""

    async def test_closing_the_profile_client_leaves_the_secret_client_working(
        self, backend: UserProfileBackend
    ) -> None:
        backend.store_secret(Vault.SETUP, {"api_key": "present"})
        profile = GrpcUserProfile(Vault.MISSION, Vault.SETUP, Vault.VERSION, backend.config())
        secret = GrpcSecret(Vault.MISSION, Vault.SETUP, Vault.VERSION, backend.config())
        key = GrpcClientWrapper.channel_cache_key(backend.config())
        assert secret._channel is profile._channel

        await profile.close()
        await profile.close()

        assert await secret.get_secret() == {"api_key": "present"}
        assert key in GrpcClientWrapper._channel_cache

        await secret.close()

        assert key not in GrpcClientWrapper._channel_cache
        assert key not in GrpcClientWrapper._ref_counts
