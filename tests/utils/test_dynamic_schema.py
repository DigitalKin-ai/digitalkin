"""Dynamic schema fetchers: metadata lookup, parallel resolution, error and timeout outcomes.

Contract (``docs/module_authoring.md``): a fetcher is a zero-argument sync or async callable;
``resolve`` runs the fetchers in parallel and raises on the first error; ``resolve_safe`` returns a
``ResolveResult`` with ``values``, ``errors``, ``success``, ``partial`` and ``get(key, default)``.
"""

import asyncio
from typing import Annotated, Any

import pytest
from annotated_types import MinLen
from pydantic import BaseModel, Field

from digitalkin.models.utils.dynamic_schema import ResolveResult
from digitalkin.utils.dynamic_schema import Dynamic, DynamicField, DynamicSchemaResolver

pytestmark = [pytest.mark.comp_utils]


class Gate:
    """Fetchers that only return once every one of them has started.

    A resolver that runs fetchers one after the other never opens the gate, so the test
    fails on its timeout instead of on a wall-clock guess.
    """

    def __init__(self, parties: int) -> None:
        """Expect ``parties`` fetchers."""
        self.parties = parties
        self.started: list[str] = []
        self.cancelled: list[str] = []
        self.open = asyncio.Event()

    def fetcher(self, key: str, *, fail: Exception | None = None) -> Any:
        """Build a fetcher that waits for the others.

        Args:
            key: Name recorded when the fetcher starts.
            fail: Exception to raise once the gate is open, if any.

        Returns:
            The async fetcher.
        """

        async def fetch() -> str:
            self.started.append(key)
            if len(self.started) == self.parties:
                self.open.set()
            await asyncio.wait_for(self.open.wait(), timeout=2)
            if fail is not None:
                raise fail
            return f"{key}-value"

        return fetch

    def hanging(self, key: str) -> Any:
        """Build a fetcher that never returns and records its cancellation.

        Args:
            key: Name recorded when the fetcher is cancelled.

        Returns:
            The async fetcher.
        """

        async def fetch() -> str:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                self.cancelled.append(key)
                raise
            return "never"

        return fetch


@pytest.mark.unit
class TestDynamicFieldIdentity:
    """Equality follows the fetchers; the hash stays consistent with it."""

    def test_equality_and_hash_follow_the_fetchers(self) -> None:
        def first() -> list[str]:
            return ["a"]

        def second() -> list[str]:
            return ["a"]

        same_a = DynamicField(enum=first, default=second)
        same_b = DynamicField(default=second, enum=first)
        other_fetcher = DynamicField(enum=second, default=second)
        other_key = DynamicField(options=first, default=second)

        assert same_a == same_b
        assert hash(same_a) == hash(same_b)
        # Same keys, different callables: not equal, even though the key-based hash collides.
        assert same_a != other_fetcher
        assert hash(same_a) == hash(other_fetcher)
        assert same_a != other_key
        assert len({same_a, same_b, other_fetcher, other_key}) == 3

    def test_compared_with_a_foreign_object_is_simply_unequal(self) -> None:
        def fetch() -> list[str]:
            return ["a"]

        meta = DynamicField(enum=fetch)

        assert meta != {"enum": fetch}
        assert meta != "DynamicField(enum)"

    def test_repr_lists_the_keys_in_declaration_order(self) -> None:
        assert repr(DynamicField(enum=list, default=str, title=str)) == "DynamicField(enum, default, title)"
        assert repr(DynamicField()) == "DynamicField()"

    def test_dynamic_is_the_documented_alias(self) -> None:
        from digitalkin.utils import Dynamic as ExportedDynamic

        assert ExportedDynamic is DynamicField
        assert Dynamic is DynamicField


@pytest.mark.contract
class TestDocumentedNames:
    """The names ``docs/module_authoring.md`` and ``docs/api/dynamic_schema.md`` tell authors to use."""

    def test_resolver_exposes_the_documented_static_methods(self) -> None:
        from digitalkin import utils

        assert {"Dynamic", "DynamicField", "DynamicSchemaResolver", "Fetcher", "ResolveResult"} <= set(utils.__all__)
        assert utils.DynamicSchemaResolver is DynamicSchemaResolver
        assert utils.ResolveResult is ResolveResult
        # Static: callable on the class, without an instance.
        for name in ("get_dynamic_metadata", "has_dynamic", "get_fetchers", "resolve", "resolve_safe"):
            assert isinstance(vars(DynamicSchemaResolver)[name], staticmethod), name

    def test_every_name_the_api_doc_imports_from_the_package_exists(self) -> None:
        import importlib
        import re
        from pathlib import Path

        doc = (Path(__file__).parents[2] / "docs" / "api" / "dynamic_schema.md").read_text()
        imported = {
            name.strip()
            for line in re.findall(r"^from digitalkin\.utils import (.+)$", doc, flags=re.MULTILINE)
            for name in line.split(",")
        }
        package = importlib.import_module("digitalkin.utils")

        assert imported >= {"Dynamic", "DynamicSchemaResolver", "ResolveResult"}
        assert [name for name in imported if name not in vars(package)] == []
        assert "DEFAULT_TIMEOUT" not in doc

    def test_the_resolver_methods_the_api_doc_lists_exist(self) -> None:
        import re
        from pathlib import Path

        doc = (Path(__file__).parents[2] / "docs" / "api" / "dynamic_schema.md").read_text()

        listed = set(re.findall(r"`DynamicSchemaResolver\.(\w+)\(", doc))

        assert listed >= {"get_dynamic_metadata", "has_dynamic", "get_fetchers", "resolve", "resolve_safe"}
        assert [name for name in listed if name not in vars(DynamicSchemaResolver)] == []


@pytest.mark.unit
class TestMetadataLookup:
    """The marker is found wherever it sits in the ``Annotated`` metadata."""

    def test_marker_is_found_behind_other_metadata(self) -> None:
        def enum_fetcher() -> list[str]:
            return ["a", "b"]

        def default_fetcher() -> str:
            return "a"

        marker = Dynamic(enum=enum_fetcher, default=default_fetcher)

        class Model(BaseModel):
            plain: str = Field(default="a", description="static", json_schema_extra={"config": True})
            constrained: Annotated[str, MinLen(1), "note"] = "a"
            choice: Annotated[str, MinLen(1), "note", marker, "trailing"] = Field(
                default="a", json_schema_extra={"config": True}
            )

        field = Model.model_fields["choice"]

        assert DynamicSchemaResolver.get_dynamic_metadata(field) is marker
        assert DynamicSchemaResolver.has_dynamic(field) is True
        assert DynamicSchemaResolver.get_fetchers(field) == {"enum": enum_fetcher, "default": default_fetcher}
        assert DynamicSchemaResolver.get_fetchers(field)["enum"] is enum_fetcher
        # The static hints declared next to the marker are untouched.
        assert field.json_schema_extra == {"config": True}
        for name in ("plain", "constrained"):
            assert DynamicSchemaResolver.get_dynamic_metadata(Model.model_fields[name]) is None
            assert DynamicSchemaResolver.has_dynamic(Model.model_fields[name]) is False
            assert DynamicSchemaResolver.get_fetchers(Model.model_fields[name]) == {}


@pytest.mark.contract
class TestResolve:
    """``resolve``: every fetcher's value, or the first error."""

    async def test_sync_and_async_fetchers_resolve_to_their_values_in_fetcher_order(self) -> None:
        async def late() -> list[str]:
            await asyncio.sleep(0.02)
            return ["x", "y"]

        async def early() -> None:
            await asyncio.sleep(0)

        fetchers = {"enum": late, "default": lambda: 0, "title": early, "flags": lambda: {"a": [1, 2.5]}}

        resolved = await DynamicSchemaResolver.resolve(fetchers)

        # Falsy and None results are values, not "missing"; the slowest fetcher is first because it was declared first.
        assert resolved == {"enum": ["x", "y"], "default": 0, "title": None, "flags": {"a": [1, 2.5]}}
        assert list(resolved) == ["enum", "default", "title", "flags"]

    async def test_resolves_the_fetchers_of_a_model_field(self) -> None:
        async def fetch_models() -> list[str]:
            await asyncio.sleep(0)
            return ["gpt-4o", "claude"]

        class Setup(BaseModel):
            temperature: float = 0.1
            model_name: Annotated[str, Dynamic(enum=fetch_models, default=lambda: "claude")] = "gpt-4o"

        fetchers = DynamicSchemaResolver.get_fetchers(Setup.model_fields["model_name"])

        assert await DynamicSchemaResolver.resolve(fetchers) == {"enum": ["gpt-4o", "claude"], "default": "claude"}
        assert (
            await DynamicSchemaResolver.resolve(DynamicSchemaResolver.get_fetchers(Setup.model_fields["temperature"]))
            == {}
        )

    async def test_the_error_that_happens_first_is_raised_not_the_first_declared(self) -> None:
        """A sequential resolver would raise the slow fetcher's error: it is declared first."""
        slow_error = RuntimeError("slow")
        fast_error = ValueError("fast")

        async def slow_failure() -> str:
            await asyncio.sleep(0.2)
            raise slow_error

        def fast_failure() -> str:
            raise fast_error

        with pytest.raises(ValueError, match=r"^fast$") as caught:
            await DynamicSchemaResolver.resolve({"ok": lambda: 1, "slow": slow_failure, "fast": fast_failure})

        assert caught.value is fast_error

    async def test_async_fetcher_error_propagates_unchanged(self) -> None:
        error = LookupError("backend down")

        async def failing() -> str:
            await asyncio.sleep(0)
            raise error

        with pytest.raises(LookupError) as caught:
            await DynamicSchemaResolver.resolve({"ok": lambda: 1, "enum": failing})

        assert caught.value is error

    async def test_fetcher_returning_a_future_is_awaited(self) -> None:
        loop = asyncio.get_running_loop()

        def from_executor() -> "asyncio.Future[list[str]]":
            return loop.run_in_executor(None, lambda: ["a", "b"])

        assert await DynamicSchemaResolver.resolve({"enum": from_executor}) == {"enum": ["a", "b"]}


@pytest.mark.contract
class TestResolveSafe:
    """``resolve_safe``: never raises for a fetcher, sorts every key into values or errors."""

    async def test_every_key_lands_in_exactly_one_bucket(self) -> None:
        sync_error = ValueError("sync")
        async_error = RuntimeError("async")

        def sync_failure() -> str:
            raise sync_error

        async def async_failure() -> str:
            await asyncio.sleep(0)
            raise async_error

        async def async_ok() -> list[str]:
            await asyncio.sleep(0)
            return ["a"]

        result = await DynamicSchemaResolver.resolve_safe({
            "bad_sync": sync_failure,
            "enum": async_ok,
            "bad_async": async_failure,
            "default": lambda: "",
        })

        assert isinstance(result, ResolveResult)
        assert result.values == {"enum": ["a"], "default": ""}
        assert set(result.errors) == {"bad_sync", "bad_async"}
        assert result.errors["bad_sync"] is sync_error
        assert result.errors["bad_async"] is async_error
        assert (result.success, result.partial) == (False, True)
        assert result.get("default", "fallback") is result.values["default"]
        assert result.get("bad_sync", "fallback") == "fallback"

    async def test_all_failures_is_neither_success_nor_partial(self) -> None:
        def failing() -> str:
            msg = "nope"
            raise KeyError(msg)

        result = await DynamicSchemaResolver.resolve_safe({"a": failing, "b": failing})

        assert result.values == {}
        assert [type(error) for error in result.errors.values()] == [KeyError, KeyError]
        assert sorted(result.errors) == ["a", "b"]
        assert (result.success, result.partial) == (False, False)

    async def test_all_successes(self) -> None:
        result = await DynamicSchemaResolver.resolve_safe({"enum": lambda: ["a", "b"], "default": lambda: None})

        assert result.values == {"enum": ["a", "b"], "default": None}
        assert result.errors == {}
        assert (result.success, result.partial) == (True, False)

    async def test_no_fetchers(self) -> None:
        result = await DynamicSchemaResolver.resolve_safe({})

        assert (result.values, result.errors, result.success, result.partial) == ({}, {}, True, False)
        assert await DynamicSchemaResolver.resolve({}) == {}


@pytest.mark.concurrency
class TestParallelism:
    """Fetchers run together: each one here blocks until all of them have started."""

    async def test_resolve_starts_every_fetcher_before_any_returns(self) -> None:
        gate = Gate(parties=3)

        resolved = await DynamicSchemaResolver.resolve({key: gate.fetcher(key) for key in ("a", "b", "c")})

        assert resolved == {"a": "a-value", "b": "b-value", "c": "c-value"}
        assert gate.started == ["a", "b", "c"]

    async def test_resolve_safe_starts_every_fetcher_before_any_returns(self) -> None:
        gate = Gate(parties=3)
        error = ValueError("b failed")

        result = await DynamicSchemaResolver.resolve_safe({
            "a": gate.fetcher("a"),
            "b": gate.fetcher("b", fail=error),
            "c": gate.fetcher("c"),
        })

        assert result.values == {"a": "a-value", "c": "c-value"}
        assert result.errors == {"b": error}
        assert gate.started == ["a", "b", "c"]


@pytest.mark.edge_case
class TestTimeout:
    """The timeout bounds the whole resolution and leaves no fetcher running."""

    async def test_resolve_raises_and_cancels_the_fetchers_still_running(self) -> None:
        gate = Gate(parties=0)

        with pytest.raises(asyncio.TimeoutError):
            async with asyncio.timeout(0.05):
                await DynamicSchemaResolver.resolve({
                    "fast": lambda: 1,
                    "slow": gate.hanging("slow"),
                    "slower": gate.hanging("slower"),
                })

        assert sorted(gate.cancelled) == ["slow", "slower"]

    async def test_a_fetcher_finishing_after_the_deadline_is_a_timeout_not_a_value(self) -> None:
        """The fetchers above never finish, so a deadline applied ten times too loosely would still pass them.

        This one finishes six deadlines late: only the deadline actually given turns it into a timeout.
        """

        async def late() -> str:
            await asyncio.sleep(0.3)
            return "late"

        with pytest.raises(asyncio.TimeoutError):
            async with asyncio.timeout(0.05):
                await DynamicSchemaResolver.resolve({"fast": lambda: 1, "late": late})

        result = await DynamicSchemaResolver.resolve_safe({"fast": lambda: 1, "late": late}, budget=0.05)

        assert result.values == {"fast": 1}
        assert list(result.errors) == ["late"]
        assert isinstance(result.errors["late"], asyncio.TimeoutError)

    async def test_zero_is_a_timeout_not_the_absence_of_one(self) -> None:
        """``budget=0`` is falsy: a truthiness check would wait for the fetcher forever."""
        gate = Gate(parties=0)

        with pytest.raises(asyncio.TimeoutError):
            async with asyncio.timeout(0):
                await DynamicSchemaResolver.resolve({"slow": gate.hanging("slow")})

        result = await DynamicSchemaResolver.resolve_safe({"slow": gate.hanging("slow")}, budget=0)
        assert result.values == {}
        assert isinstance(result.errors["slow"], asyncio.TimeoutError)

    async def test_no_timeout_waits_for_a_fetcher_slower_than_any_small_default(self) -> None:
        async def fetcher() -> str:
            await asyncio.sleep(0.15)
            return "done"

        assert await DynamicSchemaResolver.resolve({"key": fetcher}) == {"key": "done"}
        assert (await DynamicSchemaResolver.resolve_safe({"key": fetcher}, budget=5)).values == {"key": "done"}

    async def test_resolve_safe_tells_timeouts_from_failures_and_successes(self) -> None:
        gate = Gate(parties=0)
        error = ValueError("failed before the deadline")

        async def failing() -> str:
            await asyncio.sleep(0)
            raise error

        async def fast() -> str:
            await asyncio.sleep(0.01)
            return "fast"

        result = await DynamicSchemaResolver.resolve_safe(
            {"slow": gate.hanging("slow"), "bad": failing, "fast": fast, "sync": lambda: 7}, budget=0.1
        )

        assert result.values == {"fast": "fast", "sync": 7}
        assert sorted(result.errors) == ["bad", "slow"]
        # The fetcher that failed keeps its own error; only the unfinished one is a timeout.
        assert result.errors["bad"] is error
        assert isinstance(result.errors["slow"], asyncio.TimeoutError)
        assert (result.success, result.partial) == (False, True)
        assert gate.cancelled == ["slow"]

    async def test_resolve_safe_with_only_timeouts_is_a_total_failure(self) -> None:
        gate = Gate(parties=0)

        result = await DynamicSchemaResolver.resolve_safe({"a": gate.hanging("a"), "b": gate.hanging("b")}, budget=0.05)

        assert result.values == {}
        assert sorted(result.errors) == ["a", "b"]
        assert all(isinstance(error, asyncio.TimeoutError) for error in result.errors.values())
        assert (result.success, result.partial) == (False, False)
        assert sorted(gate.cancelled) == ["a", "b"]


@pytest.mark.unit
class TestResolveResult:
    """``success`` / ``partial`` / ``get`` over the four value-error combinations."""

    @pytest.mark.parametrize(
        ("values", "errors", "success", "partial"),
        [
            ({}, {}, True, False),
            ({"a": 1, "b": 2}, {}, True, False),
            ({"a": 1}, {"b": ValueError("x")}, False, True),
            ({}, {"a": ValueError("x"), "b": ValueError("y")}, False, False),
            # A falsy value is still a value.
            ({"a": None}, {"b": ValueError("x")}, False, True),
        ],
    )
    def test_flags(self, values: dict[str, Any], errors: dict[str, Exception], success: bool, partial: bool) -> None:
        result = ResolveResult(values=values, errors=errors)

        assert (result.success, result.partial) == (success, partial)

    def test_get_returns_stored_falsy_values_and_defaults_only_for_absent_keys(self) -> None:
        result = ResolveResult(values={"zero": 0, "empty": [], "none": None}, errors={"bad": ValueError("x")})

        assert result.get("zero", 5) == 0
        assert result.get("empty", ["fallback"]) == []
        assert result.get("none", "fallback") is None
        assert result.get("bad", "fallback") == "fallback"
        assert result.get("missing", "fallback") == "fallback"
        assert result.get("missing") is None

    def test_two_results_do_not_share_their_buckets(self) -> None:
        first, second = ResolveResult(), ResolveResult()
        first.values["a"] = 1
        first.errors["b"] = ValueError("x")

        assert (second.values, second.errors) == ({}, {})
