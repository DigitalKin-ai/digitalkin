"""Coverage for DefaultUserProfile (in-memory strategy, was ~39%)."""

from __future__ import annotations

from digitalkin.services.user_profile.default_user_profile import DefaultUserProfile


def _profile() -> DefaultUserProfile:
    return DefaultUserProfile(mission_id="m1", setup_id="s1", setup_version_id="sv1")


class TestDefaultUserProfile:
    async def test_get_missing_returns_none(self) -> None:
        assert await _profile().get_user_profile() is None

    async def test_add_then_get_roundtrip(self) -> None:
        up = _profile()
        up.add_user_profile({"name": "alice", "role": "admin"})
        assert await up.get_user_profile() == {"name": "alice", "role": "admin"}

    async def test_isolated_per_mission(self) -> None:
        a = DefaultUserProfile(mission_id="ma", setup_id="s", setup_version_id="sv")
        a.add_user_profile({"x": 1})
        b = DefaultUserProfile(mission_id="mb", setup_id="s", setup_version_id="sv")
        assert await b.get_user_profile() is None

    async def test_check_resource_access_allows(self) -> None:
        # Local strategy has no access backend → always grants.
        assert await _profile().check_resource_access("setup_id", "setups:x") is True


class TestCallerRole:
    async def test_member_when_no_profile(self) -> None:
        from agentic_mesh_protocol.common.v1 import common_enums_pb2

        assert await _profile().caller_role() == common_enums_pb2.ORG_MEMBER

    async def test_reads_org_role_by_name_and_caches_per_job(self) -> None:
        from agentic_mesh_protocol.common.v1 import common_enums_pb2

        up = _profile()
        up.add_user_profile({"org_role": "ORG_ADMIN"})
        assert await up.caller_role() == common_enums_pb2.ORG_ADMIN
        up.add_user_profile({"org_role": "ORG_MEMBER"})  # the cached value wins for the rest of the job
        assert await up.caller_role() == common_enums_pb2.ORG_ADMIN

    async def test_unspecified_counts_as_member(self) -> None:
        from agentic_mesh_protocol.common.v1 import common_enums_pb2

        up = _profile()
        up.add_user_profile({"org_role": "ORG_ROLE_UNSPECIFIED"})
        assert await up.caller_role() == common_enums_pb2.ORG_MEMBER

    async def test_grpc_profile_dict_feeds_caller_role(self) -> None:
        from agentic_mesh_protocol.common.v1 import common_enums_pb2
        from agentic_mesh_protocol.user_profile.v1 import user_profile_messages_pb2

        from digitalkin.utils.proto_utils import ProtoUtils

        up = _profile()
        profile = user_profile_messages_pb2.UserProfile(user_id="users:a", org_role=common_enums_pb2.ORG_ADMIN)
        up.add_user_profile(ProtoUtils.proto_to_dict(profile, with_defaults=True))
        assert await up.caller_role() == common_enums_pb2.ORG_ADMIN
