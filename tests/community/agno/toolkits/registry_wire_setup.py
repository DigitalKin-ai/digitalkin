"""A setup backend for the registry manager tests whose every answer crosses the protobuf wire.

``DefaultSetup`` hands back the very objects it stores: an int stays an int, an empty map stays ``{}``
and the caller may alias the stored version. ``GrpcSetup`` reads a ``Setup`` message instead: the
content is a ``Struct`` (every number a double), an empty map is absent, and each answer is a new
object. ``WireSetup`` keeps ``DefaultSetup``'s bookkeeping and sends each answer through the real
messages and the conversion ``GrpcSetup`` uses, so a test sees what production sees.
"""

import datetime as dt
import json
from typing import Any

from agentic_mesh_protocol.setup.v1 import setup_messages_pb2

from digitalkin.models.services.registry import (
    ModuleInfo,
    RegistryModuleType,
    RegistrySetupStatus,
    RegistryVisibility,
    SetupInfo,
)
from digitalkin.models.services.storage import Visibility
from digitalkin.services.registry import DefaultRegistry
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.setup_strategy import SetupData, SetupVersionData, SetupVersionPage
from digitalkin.utils.proto_utils import ProtoUtils


class WireSetup(DefaultSetup):
    """``DefaultSetup`` answering through ``setup.v1`` messages, serialized and parsed back."""

    @staticmethod
    def version_message(version: SetupVersionData) -> setup_messages_pb2.SetupVersion:
        """Encode a stored version as the backend would send it.

        Args:
            version: The stored version.

        Returns:
            The ``SetupVersion`` message.
        """
        message = setup_messages_pb2.SetupVersion(
            id=version.id,
            setup_id=version.setup_id,
            version=version.version,
            documentation=version.documentation,
            content=version.content,
            structure=version.structure,
            draft=version.draft,
        )
        message.created_at.FromDatetime(version.creation_date)
        return message

    @classmethod
    def version_over_the_wire(cls, version: SetupVersionData) -> SetupVersionData:
        """Send a stored version over the wire and read it as ``GrpcSetup`` does.

        Args:
            version: The stored version.

        Returns:
            The version as a gRPC client receives it.
        """
        received = setup_messages_pb2.SetupVersion.FromString(cls.version_message(version).SerializeToString())
        return SetupVersionData(**ProtoUtils.proto_to_dict(received, with_defaults=True))

    @classmethod
    def setup_message(cls, setup: SetupData) -> setup_messages_pb2.Setup:
        """Encode a stored setup as the backend would send it.

        Args:
            setup: The stored setup.

        Returns:
            The ``Setup`` message.
        """
        return setup_messages_pb2.Setup(
            id=setup.id,
            organization_id=setup.organisation_id,
            owner_id=setup.owner_id,
            module_id=setup.module_id,
            name=setup.name,
            status=setup.status.name,
            visibility=setup.visibility.name,
            current_setup_version=cls.version_message(setup.current_setup_version),
        )

    @classmethod
    def setup_over_the_wire(cls, setup: SetupData) -> SetupData:
        """Send a stored setup over the wire and read it as ``GrpcSetup`` does.

        Args:
            setup: The stored setup.

        Returns:
            The setup as a gRPC client receives it.
        """
        received = setup_messages_pb2.Setup.FromString(cls.setup_message(setup).SerializeToString())
        return SetupData(**ProtoUtils.proto_to_dict(received, with_defaults=True))

    async def get_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Read a setup over the wire.

        Returns:
            The setup as a gRPC client receives it.
        """
        return self.setup_over_the_wire(await super().get_setup(setup_dict))

    async def create_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Create a setup and answer it over the wire.

        Returns:
            The created setup as a gRPC client receives it.
        """
        return self.setup_over_the_wire(await super().create_setup(setup_dict))

    async def update_setup(self, setup_dict: dict[str, Any]) -> SetupData:
        """Cut a revision and answer the setup over the wire.

        Returns:
            The updated setup as a gRPC client receives it.
        """
        return self.setup_over_the_wire(await super().update_setup(setup_dict))

    async def change_visibility(self, setup_dict: dict[str, Any]) -> SetupData:
        """Change the visibility and answer the setup over the wire.

        Returns:
            The setup as a gRPC client receives it.
        """
        return self.setup_over_the_wire(await super().change_visibility(setup_dict))

    async def set_current_setup_version(self, setup_dict: dict[str, Any]) -> SetupData:
        """Activate a version and answer the setup over the wire.

        Returns:
            The setup as a gRPC client receives it.
        """
        return self.setup_over_the_wire(await super().set_current_setup_version(setup_dict))

    async def get_setup_version(self, setup_dict: dict[str, Any]) -> SetupVersionData:
        """Read a version over the wire.

        Returns:
            The version as a gRPC client receives it.
        """
        return self.version_over_the_wire(await super().get_setup_version(setup_dict))

    async def list_setup_versions(self, setup_dict: dict[str, Any]) -> SetupVersionPage:
        """List the versions over the wire.

        Returns:
            The page, each version as a gRPC client receives it.
        """
        page = await super().list_setup_versions(setup_dict)
        return page.model_copy(
            update={"setup_versions": [self.version_over_the_wire(version) for version in page.setup_versions]}
        )


class RegistryWorld:
    """Two setups of each object type over one setup backend and one registry, as a deployment holds them.

    Each setup has its own backing module, a two-version history (the first one served, the second staged)
    and a configuration carrying a marker no other setup holds, so a test can tell which setup an answer
    came from and whether a refused action wrote anything.
    """

    KINDS = (
        ("tool", RegistryModuleType.TOOL_MODULE),
        ("service", RegistryModuleType.SERVICE),
        ("kin", RegistryModuleType.ARCHETYPE),
    )

    def __init__(self, backend: type[DefaultSetup] = WireSetup) -> None:
        """Seed the stores.

        Args:
            backend: The setup backend class under the managers.
        """
        self.setup = backend()
        self.registry = DefaultRegistry("", "", "")
        # ``create`` exists on services only, and DefaultSetup mints every created setup on module "local".
        self.registry._modules["local"] = ModuleInfo(
            module_id="local", module_type=RegistryModuleType.SERVICE, module_name="local"
        )
        created = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
        for kind, module_type in self.KINDS:
            for rank in ("a", "b"):
                setup_id, module_id = f"setups:{kind}-{rank}", f"modules:{kind}-{rank}"
                history = [
                    SetupVersionData(
                        id=f"{setup_id}:v{number}",
                        setup_id=setup_id,
                        version=f"1.0.{number}",
                        documentation=f"{kind} {rank} documentation",
                        content={"marker": f"CONTENT-OF-{kind}-{rank}-v{number}", "items": [{"title": "t0"}]},
                        structure={"marker": f"MAP-OF-{kind}-{rank}"} if kind == "service" else None,
                        creation_date=created + dt.timedelta(minutes=number),
                    )
                    for number in (0, 1)
                ]
                self.setup.setups[setup_id] = SetupData(
                    id=setup_id,
                    name=f"{kind} {rank}",
                    organisation_id="org",
                    owner_id="owner",
                    module_id=module_id,
                    status=RegistrySetupStatus.READY,
                    visibility=Visibility.PRIVATE,
                    current_setup_version=history[0],
                )
                self.setup.versions[setup_id] = history
                self.registry._modules[module_id] = ModuleInfo(
                    module_id=module_id, module_type=module_type, module_name=f"{kind}-{rank}-module"
                )
                self.registry.add_setup(
                    SetupInfo(
                        setup_id=setup_id,
                        name=f"{kind} {rank}",
                        documentation=f"{kind} {rank} documentation",
                        status=RegistrySetupStatus.READY,
                        module_id=module_id,
                        module_name=f"{kind}-{rank}-module",
                        module_type=module_type,
                        setup_version="1.0.0",
                        visibility=RegistryVisibility.PRIVATE,
                        tags=[kind, rank],
                        config=history[0].content,
                    )
                )

    def snapshot(self) -> str:
        """Everything the setup backend stores, to prove a refused action changed nothing.

        Returns:
            The stored setups and version histories as one JSON text.
        """
        return json.dumps(
            {
                "setups": {key: value.model_dump(mode="json") for key, value in self.setup.setups.items()},
                "versions": {
                    key: [version.model_dump(mode="json") for version in history]
                    for key, history in self.setup.versions.items()
                },
            },
            sort_keys=True,
        )
