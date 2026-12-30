"""DefaultSetup held to the backend double through the real client.

A module developed against ``DefaultSetup`` ships against ``GrpcSetup``. The reference side here is
the production client on a real channel to a backend double written from the protocol alone (it
imports nothing from the SDK), so the comparison is not the SDK against itself. Where the fake
serves what the wire refuses, or keeps a value the wire changes, the correct test is marked xfail.
"""

from __future__ import annotations

import operator
from typing import TYPE_CHECKING, Any

import pytest
from tests.services.registry.backend_peer import BackendPeer

from digitalkin.grpc_servers.exceptions import ServerError
from digitalkin.services.setup.default_setup import DefaultSetup
from digitalkin.services.setup.exceptions import SetupServiceError
from digitalkin.services.setup.setup_strategy import SetupData, SetupPage, SetupVersionData, SetupVersionPage

if TYPE_CHECKING:
    from tests.services.setup.setup_wire import SetupWire

    from digitalkin.services.setup.setup_strategy import SetupStrategy

pytestmark = [pytest.mark.comp_services, pytest.mark.parity, pytest.mark.grpc, pytest.mark.timeout(20)]


class Transcript:
    """What one strategy answered to a scenario, in a form two strategies can be compared on.

    Identifiers become ordinals of first appearance, the creation time is dropped, and the three
    context ids (``local`` in memory, the caller's context on the wire) and a server-chosen
    version label are replaced by a placeholder: those differ by design, everything else must not.
    """

    def __init__(self, strategy: SetupStrategy, labels: set[str]) -> None:
        self.strategy = strategy
        self.labels = labels
        self.ordinals: dict[str, str] = {}
        self.steps: list[Any] = []

    def ordinal(self, identifier: str) -> str:
        return self.ordinals.setdefault(identifier, f"#{len(self.ordinals) + 1}")

    def plain(self, answer: Any) -> Any:
        if isinstance(answer, SetupVersionData):
            return {
                "id": self.ordinal(answer.id),
                "setup": self.ordinal(answer.setup_id),
                "label": answer.version if answer.version in self.labels else "<server-chosen>",
                "documentation": answer.documentation,
                "content": BackendPeer.typed(answer.content),
                "structure": answer.structure,
            }
        if isinstance(answer, SetupData):
            return {
                "id": self.ordinal(answer.id),
                "name": answer.name,
                "status": answer.status,
                "visibility": answer.visibility,
                "serving": self.plain(answer.current_setup_version),
            }
        if isinstance(answer, SetupPage):
            return {"total": answer.total_count, "setups": [self.plain(setup) for setup in answer.setups]}
        if isinstance(answer, SetupVersionPage):
            return {
                "total": answer.total_count,
                "serving": self.ordinal(answer.current_setup_version_id),
                "versions": [self.plain(version) for version in answer.setup_versions],
            }
        return answer

    async def call(self, method: str, payload: dict[str, Any]) -> Any:
        """Run one step; a not-found refusal is recorded by class, any other error is the test's."""
        try:
            answer = await operator.methodcaller(method, payload)(self.strategy)
        except SetupServiceError:
            self.steps.append((method, "refused: SetupServiceError"))
            return None
        except ServerError:
            # The backend refuses a published version's deletion by a status, which the client raises as it is.
            if method != "delete_setup_version":
                raise
            self.steps.append((method, "refused: SetupServiceError"))
            return None
        self.steps.append((method, self.plain(answer)))
        return answer

    @staticmethod
    async def outcome(strategy: SetupStrategy, method: str, payload: dict[str, Any]) -> Any:
        """The answer of one call, or the class of the error that refused it."""
        try:
            return await operator.methodcaller(method, payload)(strategy)
        except (ValueError, TypeError, AttributeError, SetupServiceError, ServerError) as refused:
            return type(refused)

    @staticmethod
    async def of_the_reference_scenario(strategy: SetupStrategy) -> list[Any]:
        """Two setups through every method: cut, stage, activate, edit, project, page, delete."""
        told = Transcript(strategy, {"9.0.0", "9.0.1"})
        alpha = await told.call(
            "create_setup",
            {
                "name": "alpha",
                "content": {"llm": {"provider": "litellm", "temperature": 0.25}, "limits": {"max.tokens": 8000}},
                "documentation": "first",
                "structure": {"llm.provider": "which backend routes the call"},
            },
        )
        beta = await told.call("create_setup", {"name": "beta", "content": {"enabled": False, "tools": [{"n": 1}]}})
        # Ids are taken now, as text: in memory an answer is the live record and moves with the store.
        alpha_id, alpha_first, beta_id, beta_first = (
            alpha.id,
            alpha.current_setup_version.id,
            beta.id,
            beta.current_setup_version.id,
        )
        await told.call("update_setup", {"setup_id": alpha_id, "name": "alpha v2", "content": {"v": 2}})
        await told.call(
            "update_setup",
            {
                "setup_id": alpha_id,
                "name": "alpha v3",
                "content": {"v": 3},
                "documentation": "staged",
                "set_as_current": False,
            },
        )
        cut = (
            await told.call(
                "create_setup_version",
                {
                    "setup_id": alpha_id,
                    "version": "9.0.0",
                    "content": {"v": 9, "deep": {"k": [1, 2]}},
                    "structure": {"v": "knob"},
                },
            )
        ).id
        await told.call("get_setup", {"setup_id": alpha_id})
        await told.call("list_setup_versions", {"setup_id": alpha_id})
        await told.call("list_setup_versions", {"setup_id": alpha_id, "limit": 2, "offset": 1})
        await told.call("set_current_setup_version", {"setup_id": alpha_id, "setup_version_id": cut})
        await told.call("get_setup", {"setup_id": alpha_id, "structure_key": "deep.k[1]"})
        await told.call("get_setup", {"setup_id": alpha_id, "structure_key": "deep.k[2]"})
        await told.call(
            "update_setup_version",
            {"setup_version_id": cut, "version": "9.0.1", "documentation": "", "structure": {}},
        )
        await told.call("get_setup", {"setup_id": alpha_id})
        await told.call("delete_setup_version", {"setup_version_id": cut})
        await told.call("delete_setup_version", {"setup_version_id": alpha_first})
        await told.call("delete_setup_version", {"setup_version_id": alpha_first})
        await told.call(
            "set_current_setup_version",
            {"setup_id": alpha_id, "setup_version_id": beta_first},
        )
        await told.call("change_visibility", {"setup_id": beta_id, "visibility": "Internal"})
        await told.call("list_setups", {})
        await told.call("list_setups", {"limit": 1, "offset": 1})
        await told.call("list_setups", {"statuses": ["paused", "draft"]})
        await told.call("list_setup_versions", {"setup_id": alpha_id})
        await told.call("delete_setup", {"setup_id": beta_id})
        await told.call("delete_setup", {"setup_id": beta_id})
        await told.call("get_setup", {"setup_id": beta_id})
        await told.call("get_setup_version", {"setup_version_id": beta_first})
        await told.call("update_setup", {"setup_id": beta_id, "name": "gone", "content": {"v": 1}})
        await told.call("list_setups", {})
        return told.steps


@pytest.mark.smoke
class TestTheSameScenario:
    """One scenario over every method reads the same on both sides, step by step."""

    async def test_every_step_answers_the_same(self, wire: SetupWire) -> None:
        on_the_wire = await Transcript.of_the_reference_scenario(wire.client)
        in_memory = await Transcript.of_the_reference_scenario(DefaultSetup())

        assert len(on_the_wire) == 28
        for step, (remote, local) in enumerate(zip(on_the_wire, in_memory, strict=True)):
            assert local == remote, f"step {step} ({remote[0]}) diverges"


@pytest.mark.validation
class TestWhatTheBackendRefuses:
    """A call the wire refuses must not be served by the fake."""

    @pytest.mark.parametrize(
        ("method", "payload"),
        [
            pytest.param("create_setup", {"name": "x", "content": "text"}, id="create-content-text"),
            pytest.param("create_setup", {"name": "x", "content": [{"a": 1}]}, id="create-content-list"),
            pytest.param("create_setup", {"name": "", "content": {}}, id="create-empty-name"),
            pytest.param("update_setup", {"setup_id": "{setup}", "name": "x"}, id="update-no-content"),
            pytest.param("list_setups", {"statuses": [3]}, id="status-by-number"),
            pytest.param("list_setups", {"statuses": ["unspecified"]}, id="status-unspecified"),
            pytest.param("change_visibility", {"setup_id": "{setup}", "visibility": "org"}, id="visibility-unknown"),
            pytest.param(
                "set_current_setup_version",
                {"setup_id": "{setup}", "setup_version_id": "{foreign}"},
                id="activate-foreign-version",
            ),
            pytest.param("get_setup", {"setup_id": "{setup}", "structure_key": "nope"}, id="projection-missing-path"),
            pytest.param("create_setup", {"name": "x"}, id="create-without-content"),
            pytest.param("create_setup", {"name": "x", "content": []}, id="create-content-empty-list"),
            pytest.param("create_setup", {"name": "n" * 256, "content": {}}, id="create-name-over-255"),
            pytest.param("create_setup", {"name": "x", "content": {"tags": {"a", "b"}}}, id="create-content-not-json"),
            pytest.param(
                "update_setup_version",
                {"setup_version_id": "{version}", "content": {1: "int key"}},
                id="edit-content-not-json",
            ),
            pytest.param(
                "create_setup_version",
                {"setup_id": "{setup}", "version": "v" * 129, "content": {}},
                id="cut-label-over-128",
            ),
            pytest.param(
                "update_setup_version",
                {"setup_version_id": "{version}", "version": "v" * 129},
                id="edit-label-over-128",
            ),
            pytest.param("list_setups", {"offset": -1}, id="setups-negative-offset"),
            pytest.param("list_setup_versions", {"setup_id": "{setup}", "offset": -1}, id="versions-negative-offset"),
            # AIP-158: a negative page size is refused before any call; 0 and above 100 are served (TestPageSize).
            pytest.param("list_setup_versions", {"setup_id": "{setup}", "limit": -1}, id="versions-negative-limit"),
            pytest.param("list_setups", {"limit": -1}, id="setups-negative-limit"),
        ],
    )
    async def test_a_call_refused_on_the_wire_is_refused_in_memory_and_stores_nothing(
        self, wire: SetupWire, method: str, payload: dict[str, Any]
    ) -> None:
        answers = []
        for strategy in (wire.client, DefaultSetup()):
            seeded = await strategy.create_setup({"name": "seeded", "content": {"a": 1}})
            other = await strategy.create_setup({"name": "other", "content": {"b": 1}})
            ids = {
                "{setup}": seeded.id,
                "{version}": seeded.current_setup_version.id,
                "{foreign}": other.current_setup_version.id,
            }
            answer = await Transcript.outcome(
                strategy,
                method,
                {key: ids.get(value, value) if isinstance(value, str) else value for key, value in payload.items()},
            )
            listed = await strategy.list_setups({})
            history = await strategy.list_setup_versions({"setup_id": seeded.id})
            answers.append((answer, listed.total_count, history.total_count, history.setup_versions[0].version))

        (remote, *remote_state), (local, *local_state) = answers
        if not isinstance(remote, type):
            pytest.fail(f"the wire served {method}: this case is not a refusal")
        assert isinstance(local, type), f"the fake served what the wire refused with {remote.__name__}"
        assert local_state == remote_state == [2, 1, "1.0.0"]


@pytest.mark.edge_case
class TestPageSize:
    """AIP-158 on both sides: 0 asks for the default page of 20, a size above 100 is lowered to 100."""

    async def test_an_out_of_range_page_size_is_served_the_same_on_both_sides(self, wire: SetupWire) -> None:
        pages = []
        for strategy in (wire.client, DefaultSetup()):
            setup = await strategy.create_setup({"name": "seeded", "content": {"v": 0}})
            for index in range(1, 102):
                await strategy.create_setup_version({"setup_id": setup.id, "version": f"9.{index}", "content": {}})
            for _ in range(101):
                await strategy.create_setup({"name": "more", "content": {}})
            pages.append([
                (
                    len(versions.setup_versions),
                    versions.setup_versions[0].version,
                    versions.total_count,
                    len(setups.setups),
                    setups.total_count,
                )
                for limit in (0, 101, 5000)
                for versions in [await strategy.list_setup_versions({"setup_id": setup.id, "limit": limit})]
                for setups in [await strategy.list_setups({"limit": limit})]
            ])

        assert (
            pages[1]
            == pages[0]
            == [
                (20, "9.101", 102, 20, 102),
                (100, "9.101", 102, 100, 102),
                (100, "9.101", 102, 100, 102),
            ]
        )


@pytest.mark.wire
class TestStoredValues:
    """What is written reads back the same value, of the same type, on both sides."""

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(3.0, id="whole-float"),
            pytest.param(-0.0, id="negative-zero"),
            pytest.param(2**53, id="int-at-2**53"),
            pytest.param(9.5, id="fraction"),
            pytest.param([1, 2.0, {"deep": 3.0}], id="nested-list"),
            pytest.param(True, id="bool-stays-bool"),
            pytest.param(None, id="null"),
            pytest.param(2**53 + 1, id="int-with-no-double"),
            pytest.param(2**60, id="int-beyond-2**53"),
            pytest.param((4, 5.5), id="tuple"),
        ],
    )
    async def test_a_created_value_reads_back_the_same_on_both_sides(self, wire: SetupWire, value: object) -> None:
        read = []
        for strategy in (wire.client, DefaultSetup()):
            created = await strategy.create_setup({"name": "n", "content": {"value": value, "anchor": 1}})
            fetched = await strategy.get_setup({"setup_id": created.id})
            read.append(BackendPeer.typed(fetched.current_setup_version.content))

        assert read[1] == read[0]

    async def test_an_edited_whole_number_reads_back_as_int_on_both_sides(self, wire: SetupWire) -> None:
        """The whole-number rule of ``SetupVersionData`` holds on every read path, an in-place edit included."""
        read = []
        for strategy in (wire.client, DefaultSetup()):
            created = await strategy.create_setup({"name": "n", "content": {"count": 1}})
            await strategy.update_setup_version({
                "setup_version_id": created.current_setup_version.id,
                "content": {"count": 3.0, "ratio": 0.5},
            })
            fetched = await strategy.get_setup({"setup_id": created.id})
            read.append(BackendPeer.typed(fetched.current_setup_version.content))

        assert read[0] == {"count": ("int", 3), "ratio": ("float", 0.5)}
        assert read[1] == read[0]

    @pytest.mark.parametrize(
        "mutate",
        [
            pytest.param(
                lambda _written, returned: returned.current_setup_version.content.update(leak=1), id="returned"
            ),
            pytest.param(lambda written, _returned: written["nested"].update(leak=1), id="callers-own-dict"),
        ],
    )
    async def test_a_read_is_a_copy_the_caller_can_change_without_touching_the_store(
        self, wire: SetupWire, mutate: Any
    ) -> None:
        """Over the wire every answer is a fresh message; the contract is silent on aliasing in memory."""
        read = []
        for strategy in (wire.client, DefaultSetup()):
            written = {"nested": {"a": 1}}
            created = await strategy.create_setup({"name": "n", "content": written})
            mutate(written, await strategy.get_setup({"setup_id": created.id}))
            read.append((await strategy.get_setup({"setup_id": created.id})).current_setup_version.content)

        assert read[0] == {"nested": {"a": 1}}
        assert read[1] == read[0]

    async def test_an_answer_keeps_saying_what_it_said(self, wire: SetupWire) -> None:
        """A caller holding the created setup still reads its first version after a later update."""
        said = []
        for strategy in (wire.client, DefaultSetup()):
            created = await strategy.create_setup({"name": "before", "content": {"v": 0}})
            await strategy.update_setup({"setup_id": created.id, "name": "after", "content": {"v": 1}})
            said.append((created.name, created.current_setup_version.content))

        assert said[0] == ("before", {"v": 0})
        assert said[1] == said[0]
