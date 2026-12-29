"""Tests for reading and editing a document at the paths a structure map names.

The path grammar is a cross-repo contract: the agent writes the paths, the backend resolves them
against stored JSON, and ``JsonStructure`` must read them the same way. The tests feed paths as a
peer writes them (quoted keys, keys that look like indices, dotted indices) against documents
where the naive reading lands on another value, and check every edit against the whole document.
"""

import copy
import json
from typing import Any
from unittest.mock import Mock, call

import pytest
from google.protobuf import json_format, struct_pb2
from hypothesis import given, settings
from hypothesis import strategies as st

from digitalkin.utils import json_structure
from digitalkin.utils.json_structure import JsonStructure

pytestmark = [pytest.mark.comp_utils]


@pytest.mark.edge_case
class TestClip:
    """The one thing done to an authored map: bound each description's length."""

    @staticmethod
    def _text(length: int) -> str:
        """A text whose every position differs from its neighbours, so a cut is seen where it lands."""
        return "".join(chr(0x61 + index % 26) for index in range(length))

    @pytest.mark.parametrize("length", [0, 1, 511, 512])
    def test_a_description_up_to_the_budget_is_untouched(self, length: int) -> None:
        text = self._text(length)

        assert JsonStructure.clip({"a": text}) == {"a": text}

    @pytest.mark.parametrize("length", [513, 514, 5000])
    def test_a_longer_description_keeps_its_first_511_characters_and_an_ellipsis(self, length: int) -> None:
        text = self._text(length)

        assert JsonStructure.clip({"a": text}) == {"a": text[:511] + "…"}

    def test_only_the_long_entry_changes_and_it_is_logged_with_its_path_and_length(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Entries are neither dropped, reordered nor judged: a path naming nothing is the agent's business."""
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "debug", recorded)
        authored = {"llm.model": "which model answers", 'nowhere["at.all"]': self._text(900), "": "", "z": "last"}
        before = dict(authored)

        clipped = JsonStructure.clip(authored)

        assert list(clipped.items()) == [
            ("llm.model", "which model answers"),
            ('nowhere["at.all"]', self._text(900)[:511] + "…"),
            ("", ""),
            ("z", "last"),
        ]
        assert authored == before
        assert recorded.call_args_list == [call("json structure: clipped %s from %d chars", 'nowhere["at.all"]', 900)]


@pytest.mark.wire
@pytest.mark.validation
class TestDecode:
    """Every form the grammar allows must split into the right segments, whoever wrote the path."""

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("llm", ["llm"]),
            ("llm.provider", ["llm", "provider"]),
            ("a.b.c", ["a", "b", "c"]),
            ('limits["max.tokens"]', ["limits", "max.tokens"]),
            ('["a[0]"]', ["a[0]"]),
            ('["say\\"hi\\""]', ['say"hi"']),
            ('["back\\\\slash"]', ["back\\slash"]),
            ('["\\\\\\""]', ['\\"']),
            ('[""]', [""]),
            ('a[""].b', ["a", "", "b"]),
            ("résumé", ["résumé"]),
            ("tools[0]", ["tools", 0]),
            ("[0]", [0]),
            ("tools[12].name", ["tools", 12, "name"]),
            ("m[1][0]", ["m", 1, 0]),
            ("t[-1]", ["t", -1]),
            ("0", ["0"]),
            ("a.0", ["a", "0"]),
            ('a["0"]', ["a", "0"]),
            ('["a"]["b"]', ["a", "b"]),
            ('["a"].b', ["a", "b"]),
            ('a["b.c"][0].d', ["a", "b.c", 0, "d"]),
        ],
    )
    def test_reads_every_grammar_form(self, path: str, expected: list[str | int]) -> None:
        """A quoted or dotted digit stays a key (a string); only a bare bracket is an index (an int)."""
        decoded = JsonStructure._decode(path)

        assert decoded == expected
        assert [type(segment) for segment in decoded] == [type(segment) for segment in expected]

    @pytest.mark.parametrize(
        "path", ["a[", "a[x]", 'a["b', "a[0", 'a["b"x', 'a["b"', 'a["b\\', "a[]", "a[1.5]", 'a[0]["']
    )
    def test_malformed_paths_raise(self, path: str) -> None:
        """A path the backend could not parse either is refused, not guessed at."""
        with pytest.raises(ValueError, match="malformed path") as refused:
            JsonStructure._decode(path)

        assert str(refused.value) == f"malformed path: {path!r}"

    @pytest.mark.parametrize(
        "path",
        [
            "tools[1_0]",
            "tools[ 1 ]",
            "tools[+1]",
            "tools[٣]",
            "tools[\n1]",
            "tools[-]",
            "tools[--1]",
            "tools[-٣]",
            "tools[-1_0]",
        ],
    )
    def test_an_index_that_is_not_written_in_plain_digits_is_malformed(self, path: str) -> None:
        """The grammar's index is ``tools[0]``; ``canonical`` already takes ASCII digits only for the dotted form.

        A model or a peer writing one of these gets an element back here while the backend, which
        resolves the grammar and not Python's integer literals, finds nothing at that path.
        """
        with pytest.raises(ValueError, match="malformed path"):
            JsonStructure._decode(path)


@pytest.mark.wire
class TestResolve:
    """Reading values back at those paths."""

    @staticmethod
    def _document() -> dict[str, Any]:
        """A document where each naive reading of a path lands on a different value than the right one."""
        return {
            "llm": {"provider": "litellm", "temperature": 0.2},
            "limits": {
                "max.tokens": 8000,
                "max": {"tokens": 1},
                "": "blank",
                "0": "a key that looks like an index",
                'say"hi"': "quoted",
                "back\\slash": "escaped",
                "a[0]": "brackets",
                "a": ["not this one"],
            },
            "tools": [{"name": "search"}, {"name": "fetch"}, {"name": "browse"}],
            "matrix": [[1, 2], [3, [4, 5]]],
            "flags": [],
            "off": False,
            "zero": 0,
            "missing": None,
            "big": 2**53 + 1,
        }

    @staticmethod
    def _hits() -> list[tuple[str, Any]]:
        return [
            ("llm", {"provider": "litellm", "temperature": 0.2}),
            ("llm.provider", "litellm"),
            ('limits["max.tokens"]', 8000),
            ("limits.max.tokens", 1),
            ('limits[""]', "blank"),
            ("limits.0", "a key that looks like an index"),
            ('limits["0"]', "a key that looks like an index"),
            ('limits["say\\"hi\\""]', "quoted"),
            ('limits["back\\\\slash"]', "escaped"),
            ('limits["a[0]"]', "brackets"),
            ("limits.a[0]", "not this one"),
            ("tools[1].name", "fetch"),
            ('["tools"][2]["name"]', "browse"),
            ("tools[-1].name", "browse"),
            ("tools[-3].name", "search"),
            ("matrix[1][1][0]", 4),
            ("flags", []),
            ("off", False),
            ("zero", 0),
            ("missing", None),
            ("big", 2**53 + 1),
        ]

    @staticmethod
    def _misses() -> list[str]:
        return [
            "absent",
            "llm.absent",
            "llm[0]",
            "llm.provider.deeper",
            "llm.provider.lite",
            "llm.provider[0]",
            "limits[0]",
            "tools[3]",
            "tools[-4]",
            "tools.1",
            "tools.name",
            "flags[0]",
            "matrix[0].0",
            "missing.x",
            "zero[0]",
        ]

    @pytest.mark.parametrize(("path", "expected"), _hits())
    def test_reads_the_value_at_a_path(self, path: str, expected: Any) -> None:
        resolved = JsonStructure.resolve(self._document(), [path])

        assert resolved == {path: expected}
        assert type(resolved[path]) is type(expected)

    @pytest.mark.parametrize("path", _misses())
    def test_an_unresolvable_path_is_dropped_and_logged(self, path: str, monkeypatch: pytest.MonkeyPatch) -> None:
        """Dropped input is logged with its content. A string is not indexed, and a dotted digit is not an index.

        Asserted on the logger rather than caplog: the project logger does not propagate,
        so a root-level capture sees nothing and the assertion would pass vacuously.
        """
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "debug", recorded)

        assert JsonStructure.resolve(self._document(), [path]) == {}
        assert recorded.call_args_list == [call("json structure: unresolved path %s", path)]

    def test_hits_and_misses_interleaved_keep_every_hit_under_its_own_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A miss does not end the read, and a stored ``null``, ``false``, ``0`` or ``[]`` is a hit."""
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "debug", recorded)
        hits, misses = self._hits(), self._misses()
        paths = [path for pair in zip(misses, (path for path, _ in hits), strict=False) for path in pair]
        paths += [path for path, _ in hits[len(misses) :]]

        resolved = JsonStructure.resolve(self._document(), paths)

        assert list(resolved.items()) == hits
        assert recorded.call_args_list == [call("json structure: unresolved path %s", path) for path in misses]

    def test_the_document_is_not_changed_by_a_read(self) -> None:
        document = self._document()

        JsonStructure.resolve(document, [path for path, _ in self._hits()] + self._misses())

        assert document == self._document()

    def test_a_malformed_path_raises_rather_than_being_dropped(self) -> None:
        """Distinct from unresolvable: this one cannot be parsed at all, even behind a path that resolves."""
        with pytest.raises(ValueError, match="malformed path"):
            JsonStructure.resolve(self._document(), ["llm", 'a["'])


@pytest.mark.validation
class TestPatch:
    """Replacing the value at a path that already exists."""

    @staticmethod
    def _document() -> dict[str, Any]:
        return {
            "llm": {"model": "small", "temperature": 0.2},
            "limits": {"max.tokens": 8000, "max": {"tokens": 1}, "0": "key"},
            "tools": [{"name": "search"}, {"name": "fetch"}, {"name": "browse"}],
            "region": "eu-west",
            "off": None,
        }

    @pytest.mark.parametrize(
        ("path", "value", "key", "after"),
        [
            ("llm.model", "large", "llm", {"model": "large", "temperature": 0.2}),
            ('["llm"]["temperature"]', 2**53 + 1, "llm", {"model": "small", "temperature": 2**53 + 1}),
            ("llm", "inline", "llm", "inline"),
            ('limits["max.tokens"]', 16000, "limits", {"max.tokens": 16000, "max": {"tokens": 1}, "0": "key"}),
            ("limits.max.tokens", 2, "limits", {"max.tokens": 8000, "max": {"tokens": 2}, "0": "key"}),
            ("limits.0", "k", "limits", {"max.tokens": 8000, "max": {"tokens": 1}, "0": "k"}),
            ("tools[1].name", "get", "tools", [{"name": "search"}, {"name": "get"}, {"name": "browse"}]),
            ("tools[2]", ["last"], "tools", [{"name": "search"}, {"name": "fetch"}, ["last"]]),
            ("tools[0]", None, "tools", [None, {"name": "fetch"}, {"name": "browse"}]),
            ("region", None, "region", None),
            ("off", {"now": "set"}, "off", {"now": "set"}),
        ],
    )
    def test_replaces_the_value_and_nothing_else(self, path: str, value: Any, key: str, after: Any) -> None:
        document = self._document()

        assert JsonStructure.patch(document, path, value) is None

        assert document == {**self._document(), key: after}
        assert list(document) == list(self._document())

    @pytest.mark.parametrize(
        ("path", "refusal"),
        [
            ("absent", "'absent' not found: patch only changes an existing element; use append to add one"),
            ("llm.absent", "'llm.absent' not found: patch only changes an existing element; use append to add one"),
            ("tools[3]", "'tools[3]' not found: patch only changes an existing element; use append to add one"),
            ("tools.1", "'tools.1' not found: patch only changes an existing element; use append to add one"),
            ("limits[0]", "'limits[0]' not found: patch only changes an existing element; use append to add one"),
            ("region.zone", "'region.zone' not found: patch only changes an existing element; use append to add one"),
            ("region[0]", "'region[0]' not found: patch only changes an existing element; use append to add one"),
            ("off.model", "'off.model' not found: patch only changes an existing element; use append to add one"),
            ("", "empty path: name the element to edit (replacing the whole document is update's job)"),
            ('llm["', "malformed path: 'llm[\"'"),
            ("tools[-1]", "negative list index in 'tools[-1]': give the item's position counted from 0"),
            ("tools[-1].name", "negative list index in 'tools[-1].name': give the item's position counted from 0"),
        ],
    )
    def test_a_path_naming_nothing_is_refused_and_the_document_is_untouched(self, path: str, refusal: str) -> None:
        """Patch never creates, never indexes a string, and takes no index counted from the end."""
        document = self._document()

        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            JsonStructure.patch(document, path, "x")

        assert str(refused.value) == refusal
        assert document == self._document()


@pytest.mark.validation
class TestAppend:
    """Adding a new element: a key that does not exist yet, or one more item of a list."""

    @staticmethod
    def _document() -> dict[str, Any]:
        return {
            "llm": {"model": "small"},
            "tools": [{"name": "search", "tags": ["web"]}, {"name": "fetch", "tags": []}],
            "matrix": [[1], [2, 3]],
            "region": "eu-west",
            "off": None,
        }

    @pytest.mark.parametrize(
        ("path", "value", "added", "key", "after"),
        [
            ("llm.temperature", 0.2, "llm.temperature", "llm", {"model": "small", "temperature": 0.2}),
            (
                "llm.fallback.model",
                "tiny",
                "llm.fallback.model",
                "llm",
                {"model": "small", "fallback": {"model": "tiny"}},
            ),
            (
                'llm["max.tokens"].hard',
                9,
                'llm["max.tokens"].hard',
                "llm",
                {"model": "small", "max.tokens": {"hard": 9}},
            ),
            (
                "llm.cache.hot.ttl",
                60,
                "llm.cache.hot.ttl",
                "llm",
                {"model": "small", "cache": {"hot": {"ttl": 60}}},
            ),
            (
                'quota["per.day"].soft["a b"]',
                [5],
                'quota["per.day"].soft["a b"]',
                "quota",
                {"per.day": {"soft": {"a b": [5]}}},
            ),
            ("limits", None, "limits", "limits", None),
            (
                "tools[1].owner.team",
                "ops",
                "tools[1].owner.team",
                "tools",
                [
                    {"name": "search", "tags": ["web"]},
                    {"name": "fetch", "tags": [], "owner": {"team": "ops"}},
                ],
            ),
            (
                "tools[0].tags",
                "search",
                "tools[0].tags[1]",
                "tools",
                [
                    {"name": "search", "tags": ["web", "search"]},
                    {"name": "fetch", "tags": []},
                ],
            ),
            (
                "tools[1].tags",
                ["a", "b"],
                "tools[1].tags[0]",
                "tools",
                [
                    {"name": "search", "tags": ["web"]},
                    {"name": "fetch", "tags": [["a", "b"]]},
                ],
            ),
            ("matrix[1]", 4, "matrix[1][2]", "matrix", [[1], [2, 3, 4]]),
            ("matrix", [], "matrix[2]", "matrix", [[1], [2, 3], []]),
        ],
    )
    def test_adds_the_element_returns_its_path_and_changes_nothing_else(
        self, path: str, value: Any, added: str, key: str, after: Any
    ) -> None:
        """A list value pushed onto a list is one new item, and the returned path reads the added value back."""
        document = self._document()

        assert JsonStructure.append(document, path, copy.deepcopy(value)) == added

        assert document == {**self._document(), key: after}
        assert JsonStructure.resolve(document, [added]) == {added: value}

    @pytest.mark.parametrize(
        ("path", "refusal"),
        [
            ("region", "'region' already holds a value: append only adds; use patch to change it"),
            ("llm", "'llm' already holds a value: append only adds; use patch to change it"),
            ("llm.model", "'llm.model' already holds a value: append only adds; use patch to change it"),
            ("tools[0]", "'tools[0]' already holds a value: append only adds; use patch to change it"),
            ("off", "'off' already holds a value: append only adds; use patch to change it"),
            ("tools[5].name", "cannot add at 'tools[5].name': 5 does not exist and only object keys are created"),
            ("tools[2]", "cannot add at 'tools[2]': 2 does not exist and only object keys are created"),
            ("region.zone", "cannot add at 'region.zone': 'zone' does not exist and only object keys are created"),
            ("off.model", "cannot add at 'off.model': 'model' does not exist and only object keys are created"),
            ("llm[0]", "cannot add at 'llm[0]': 0 does not exist and only object keys are created"),
            ("tools.name", "cannot add at 'tools.name': 'name' does not exist and only object keys are created"),
            (
                "llm.cache[0]",
                "cannot add at 'llm.cache[0]': list index [0] does not exist and only object keys are created",
            ),
            (
                "llm.cache.entries[2].ttl",
                "cannot add at 'llm.cache.entries[2].ttl': list index [2] does not exist and only object keys are created",
            ),
            ("", "empty path: name the element to edit (replacing the whole document is update's job)"),
            ("tools[", "malformed path: 'tools['"),
            ("tools[-1].tags", "negative list index in 'tools[-1].tags': give the item's position counted from 0"),
        ],
    )
    def test_a_refused_path_leaves_the_document_untouched(self, path: str, refusal: str) -> None:
        """Append never overwrites (a stored null is a value) and creates object keys only, never half a path."""
        document = self._document()

        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            JsonStructure.append(document, path, "x")

        assert str(refused.value) == refusal
        assert document == self._document()


@pytest.mark.validation
class TestRemove:
    """Removing one existing element: an object key or a list item."""

    @staticmethod
    def _document() -> dict[str, Any]:
        return {
            "llm": {"model": "small", "temperature": 0.2},
            "limits": {"max.tokens": 8000, "max": {"tokens": 1}},
            "tools": ["search", "fetch", "browse"],
            "matrix": [[1, 2], [3]],
            "off": None,
        }

    @pytest.mark.parametrize(
        ("path", "after"),
        [
            ("llm.model", {"llm": {"temperature": 0.2}}),
            ('limits["max.tokens"]', {"limits": {"max": {"tokens": 1}}}),
            ("limits.max.tokens", {"limits": {"max.tokens": 8000, "max": {}}}),
            ("tools[0]", {"tools": ["fetch", "browse"]}),
            ("tools[1]", {"tools": ["search", "browse"]}),
            ("tools[2]", {"tools": ["search", "fetch"]}),
            ("matrix[0][1]", {"matrix": [[1], [3]]}),
            ("matrix[1]", {"matrix": [[1, 2]]}),
        ],
    )
    def test_removes_the_element_and_nothing_else(self, path: str, after: dict[str, Any]) -> None:
        document = self._document()

        assert JsonStructure.remove(document, path) is None

        assert document == {**self._document(), **after}

    @pytest.mark.parametrize("key", ["llm", "off"])
    def test_a_top_level_key_is_removed_whatever_it_holds(self, key: str) -> None:
        """A stored null is an element like another: the key goes, it is not left behind as null."""
        document = self._document()

        JsonStructure.remove(document, key)

        assert document == {name: value for name, value in self._document().items() if name != key}

    @pytest.mark.parametrize(
        ("path", "refusal"),
        [
            ("absent", "'absent' not found: nothing to remove"),
            ("llm.absent", "'llm.absent' not found: nothing to remove"),
            ("tools[3]", "'tools[3]' not found: nothing to remove"),
            ("tools.1", "'tools.1' not found: nothing to remove"),
            ("tools[0][0]", "'tools[0][0]' not found: nothing to remove"),
            ("off.x", "'off.x' not found: nothing to remove"),
            ("", "empty path: name the element to edit (replacing the whole document is update's job)"),
            ("tools[-1]", "negative list index in 'tools[-1]': give the item's position counted from 0"),
            ("tools[", "malformed path: 'tools['"),
        ],
    )
    def test_a_refused_path_leaves_the_document_untouched(self, path: str, refusal: str) -> None:
        document = self._document()

        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            JsonStructure.remove(document, path)

        assert str(refused.value) == refusal
        assert document == self._document()


@pytest.mark.validation
class TestMisplaced:
    """An edit's map entries must describe what it wrote, nothing else."""

    @staticmethod
    def _document() -> dict[str, Any]:
        return {
            "llm": {"model": "small"},
            "tools": [{"name": "search"}, {"name": "fetch", "1": "a key that looks like an index"}],
        }

    def test_entries_at_and_under_the_written_element_are_in_place(self) -> None:
        entries = {
            "tools[1]": "the fetcher",
            "tools[1].name": "its name",
            '["tools"][1]["name"]': "same, quoted",
            "tools[1].1": "a digit key",
        }

        assert JsonStructure.misplaced(entries, self._document(), "tools[1]") == []

    def test_every_misplaced_entry_is_listed_in_the_order_given(self) -> None:
        """The pushed item landed at tools[1]: a guessed index, a parent, a sibling, a typo and a key-for-index all miss."""
        entries = {
            "tools[1].name": "in place",
            "tools[0].name": "guessed index",
            "tools": "the parent",
            "tools[1]": "in place",
            "llm.model": "another element",
            "tools[1].nmae": "typo under the right element",
            "tools.1.name": "a key where the index is",
            "tools[10]": "an index that only starts the same",
        }

        assert JsonStructure.misplaced(entries, self._document(), "tools[1]") == [
            "tools[0].name",
            "tools",
            "llm.model",
            "tools[1].nmae",
            "tools.1.name",
            "tools[10]",
        ]

    def test_no_entries_is_never_misplaced(self) -> None:
        assert JsonStructure.misplaced({}, self._document(), "llm") == []

    @pytest.mark.parametrize(
        ("entries", "path", "match"),
        [
            ({"llm.model": "fine", 'llm["': "broken"}, "llm", "malformed path"),
            ({"llm.model": "fine"}, "", "empty path"),
            ({"llm.model": "fine"}, "tools[-1]", "negative list index"),
            ({"llm.model": "fine"}, "llm[", "malformed path"),
        ],
    )
    def test_an_unusable_path_or_a_malformed_entry_is_refused(
        self, entries: dict[str, str], path: str, match: str
    ) -> None:
        with pytest.raises(ValueError, match=match):
            JsonStructure.misplaced(entries, self._document(), path)

    @pytest.mark.parametrize(("entry", "match"), [("tools[-1].name", "negative list index"), ("", "empty path")])
    def test_an_entry_that_cannot_key_the_map_is_refused(self, entry: str, match: str) -> None:
        """Documented under Raises; a stored ``tools[-1]`` entry never matches the ``tools[1]`` item it describes."""
        with pytest.raises(ValueError, match=match):
            JsonStructure.misplaced({"tools[1].name": "in place", entry: "unusable"}, self._document(), "tools")


@pytest.mark.unit
class TestPrune:
    """Removing the map entries that describe one element, before its new ones go in."""

    @staticmethod
    def _map() -> dict[str, str]:
        return {
            "llm": "the model section",
            "llm.model": "which model answers",
            '["llm"].fallback.model': "the backup model",
            "llmx": "a sibling whose name starts the same",
            'limits["llm.model"]': "a quoted key spelled like the path",
            "tools": "what it may call",
            "tools[0]": "the first tool",
            "tools[1]": "the second tool",
            "tools[1].name": "the second tool's name",
            "tools[10]": "the eleventh tool",
            "tools.1": "a key named 1, not the second item",
            'tools["': "an entry that cannot be parsed",
        }

    @pytest.mark.parametrize(
        ("path", "dropped"),
        [
            ("llm", ["llm", "llm.model", '["llm"].fallback.model']),
            ("llm.model", ["llm.model"]),
            ('["llm"]["fallback"]', ['["llm"].fallback.model']),
            ("tools[1]", ["tools[1]", "tools[1].name"]),
            ("tools.1", ["tools.1"]),
            ("tools", ["tools", "tools[0]", "tools[1]", "tools[1].name", "tools[10]", "tools.1"]),
            ("absent", []),
        ],
    )
    def test_drops_the_entry_at_the_path_and_those_under_it_and_logs_each(
        self, path: str, dropped: list[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Entries are compared segment by segment: spellings do not matter, a key ``1`` is not an index ``[1]``.

        Parents, siblings and unparsable entries stay, in their order, and the stored map is not changed.
        """
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "info", recorded)
        stored = self._map()

        kept = JsonStructure.prune(stored, path)

        assert list(kept.items()) == [(entry, text) for entry, text in self._map().items() if entry not in dropped]
        assert stored == self._map()
        assert recorded.call_args_list == [
            call("json structure: dropped %s (%s), described again by the edit of %s", entry, self._map()[entry], path)
            for entry in dropped
        ]

    @pytest.mark.parametrize(
        ("path", "match"), [("", "empty path"), ("tools[-1]", "negative"), ("tools[", "malformed")]
    )
    def test_an_unusable_path_is_refused(self, path: str, match: str) -> None:
        with pytest.raises(ValueError, match=match):
            JsonStructure.prune(self._map(), path)


@pytest.mark.unit
class TestForget:
    """The map after a removal: the element's entries go, later list items move down one."""

    @staticmethod
    def _map() -> dict[str, str]:
        return {
            "tools": "what it may call",
            "tools[0]": "search",
            "tools[1]": "fetch",
            "tools[1].name": "fetch's name",
            '["tools"][2]': "browse",
            "tools[2].tags[2]": "browse's third tag",
            "tools[3]": "crawl",
            "tools[10].name": "the eleventh's name",
            "tools.2": "a key named 2, not the third item",
            "other[2]": "another list at the same depth",
            "llm.model": "which model answers",
            'tools["': "an entry that cannot be parsed",
        }

    def test_removing_a_list_item_moves_only_the_later_items_of_that_list_down(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only the index at the removed item's depth moves; a renamed entry is written in the grammar's form."""
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "info", recorded)
        stored = self._map()

        forgotten = JsonStructure.forget(stored, "tools[1]")

        assert list(forgotten.items()) == [
            ("tools", "what it may call"),
            ("tools[0]", "search"),
            ("tools[1]", "browse"),
            ("tools[1].tags[2]", "browse's third tag"),
            ("tools[2]", "crawl"),
            ("tools[9].name", "the eleventh's name"),
            ("tools.2", "a key named 2, not the third item"),
            ("other[2]", "another list at the same depth"),
            ("llm.model", "which model answers"),
            ('tools["', "an entry that cannot be parsed"),
        ]
        assert stored == self._map()
        renames = [args.args for args in recorded.call_args_list if args.args[0].startswith("json structure: renamed")]
        assert renames == [
            ("json structure: renamed %s to %s after removing %s", '["tools"][2]', "tools[1]", "tools[1]"),
            ("json structure: renamed %s to %s after removing %s", "tools[2].tags[2]", "tools[1].tags[2]", "tools[1]"),
            ("json structure: renamed %s to %s after removing %s", "tools[3]", "tools[2]", "tools[1]"),
            ("json structure: renamed %s to %s after removing %s", "tools[10].name", "tools[9].name", "tools[1]"),
        ]

    def test_removing_the_last_item_renames_nothing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "info", recorded)
        stored = {"tools[0]": "a", "tools[1].name": "b", "tools[2]": "c", "tools[2].name": "d"}

        assert JsonStructure.forget(stored, "tools[2]") == {"tools[0]": "a", "tools[1].name": "b"}
        assert [args.args[0] for args in recorded.call_args_list] == [
            "json structure: dropped %s (%s), described again by the edit of %s"
        ] * 2

    @pytest.mark.parametrize(
        ("path", "kept"),
        [
            ("tools", ["other[2]", "llm.model", 'tools["']),
            ("llm.model", [entry for entry in _map() if entry != "llm.model"]),
            ("tools.2", [entry for entry in _map() if entry != "tools.2"]),
        ],
    )
    def test_removing_a_key_only_drops_its_entries(self, path: str, kept: list[str]) -> None:
        """Nothing is renamed: a key removed from an object moves no sibling."""
        assert list(JsonStructure.forget(self._map(), path).items()) == [(entry, self._map()[entry]) for entry in kept]

    def test_a_nested_list_moves_only_its_own_items(self) -> None:
        """The outer list's items, another outer item's inner list and a shallower entry all stay."""
        stored = {
            "a[0].b[1]": "inner",
            "a[1]": "outer",
            "a[0].b[2].c": "inner next",
            "a[1].b[2]": "the same inner index under another outer item",
            'a[0]["b.c"][2]': "a quoted key spelled like the list",
            "a[0].b": "the list itself",
        }

        assert JsonStructure.forget(stored, "a[0].b[0]") == {
            "a[0].b[0]": "inner",
            "a[1]": "outer",
            "a[0].b[1].c": "inner next",
            "a[1].b[2]": "the same inner index under another outer item",
            'a[0]["b.c"][2]': "a quoted key spelled like the list",
            "a[0].b": "the list itself",
        }

    def test_a_renamed_entry_keeps_its_quoted_keys_readable(self) -> None:
        """A renamed entry is re-encoded, so its keys must survive the grammar's quoting rule."""
        forgotten = JsonStructure.forget({'cfg["max.tokens"][2]["a\\"b"]': "third"}, 'cfg["max.tokens"][0]')

        assert forgotten == {'cfg["max.tokens"][1]["a\\"b"]': "third"}
        assert JsonStructure.resolve({"cfg": {"max.tokens": ["b", {'a"b': "third"}]}}, list(forgotten)) == {
            'cfg["max.tokens"][1]["a\\"b"]': "third"
        }

    @pytest.mark.parametrize(
        ("path", "match"), [("", "empty path"), ("tools[-1]", "negative"), ("tools[", "malformed")]
    )
    def test_an_unusable_path_is_refused(self, path: str, match: str) -> None:
        with pytest.raises(ValueError, match=match):
            JsonStructure.forget(self._map(), path)

    @pytest.mark.property
    @given(removed=st.integers(min_value=0, max_value=7), data=st.data())
    @settings(max_examples=150)
    def test_the_map_follows_the_content_through_any_removal(self, removed: int, data: st.DataObject) -> None:
        """Every entry of another item survives and still reads the value it described before the removal."""
        described = data.draw(st.lists(st.integers(min_value=0, max_value=7), unique=True))
        stored = {f"items[{index}].id": f"id {index}" for index in described}
        stored |= {f"items[{index}].tags[0]": f"tag {index}" for index in described}
        content = {"items": [{"id": f"id {index}", "tags": [f"tag {index}"]} for index in range(8)]}

        JsonStructure.remove(content, f"items[{removed}]")
        forgotten = JsonStructure.forget(stored, f"items[{removed}]")

        assert sorted(forgotten.values()) == sorted(
            text for text in stored.values() if text not in {f"id {removed}", f"tag {removed}"}
        )
        assert JsonStructure.resolve(content, list(forgotten)) == forgotten


@pytest.mark.property
class TestGrammarProperties:
    """Properties that must hold for any document, not just the examples."""

    @given(
        document=st.dictionaries(
            st.text(min_size=1, max_size=8).filter(lambda k: not set(k) & set('.["]\\')),
            st.one_of(st.integers(), st.text(max_size=8), st.booleans(), st.none()),
            max_size=6,
        )
    )
    @settings(max_examples=300)
    def test_every_plain_key_resolves_at_its_own_name(self, document: dict[str, Any]) -> None:
        """A plain key is its own path — the first grammar rule, over generated documents."""
        assert JsonStructure.resolve(document, list(document)) == document

    @given(key=st.text(max_size=12), decoy=st.text(max_size=12))
    @settings(max_examples=300)
    def test_a_bracket_quoted_key_resolves_whatever_it_contains(self, key: str, decoy: str) -> None:
        """The second rule is the interop risk: a quoted key must survive any content, beside any other key."""
        escaped = key.replace("\\", "\\\\").replace('"', '\\"')
        path = f'["{escaped}"]'

        assert JsonStructure.resolve({decoy: "decoy", key: "value"}, [path]) == {path: "value"}

    @given(
        segments=st.lists(
            st.one_of(st.text(max_size=8), st.integers(min_value=0, max_value=50)),
            min_size=1,
            max_size=6,
        )
    )
    @settings(max_examples=300)
    def test_an_encoded_path_decodes_back_to_its_segments(self, segments: list[str | int]) -> None:
        """A map entry renamed after a removal must still be read the way it was meant."""
        decoded = JsonStructure._decode(JsonStructure._encode(segments))

        assert decoded == segments
        assert [type(segment) for segment in decoded] == [type(segment) for segment in segments]

    @given(
        segments=st.lists(
            st.one_of(st.text(max_size=6), st.integers(min_value=0, max_value=3)),
            min_size=1,
            max_size=5,
        )
    )
    @settings(max_examples=300)
    def test_a_path_built_child_by_child_reads_the_leaf_it_names(self, segments: list[str | int]) -> None:
        """``child`` writes the path and ``resolve`` reads it: any keys, any nesting of lists and objects.

        Each list holds decoys before the wanted index and each object a decoy key, so a path that
        lost or mistyped one segment reads something else.
        """
        document: Any = "leaf"
        for segment in reversed(segments):
            if isinstance(segment, int):
                document = [f"decoy {index}" for index in range(segment)] + [document]
            else:
                document = {segment: document, segment + "~": "decoy"}
        path: str | None = None
        for segment in segments:
            path = JsonStructure.child(path, segment)

        assert path is not None
        assert JsonStructure.resolve(document, [path]) == {path: "leaf"}

    @given(depth=st.integers(min_value=1, max_value=400))
    @settings(max_examples=30)
    def test_a_deeply_nested_path_resolves(self, depth: int) -> None:
        document: dict[str, Any] = {"leaf": "found"}
        for _ in range(depth):
            document = {"n": document}
        path = ".".join(["n"] * depth + ["leaf"])

        assert JsonStructure.resolve(document, [path]) == {path: "found"}


@pytest.mark.unit
class TestChild:
    """``child`` names an element under a parent path, quoting the key when the grammar requires it."""

    @pytest.mark.parametrize(
        ("parent", "segment", "expected"),
        [
            (None, "catalog", "catalog"),
            (None, 0, "[0]"),
            (None, "", '[""]'),
            ("", "catalog", "catalog"),
            ("catalog", "products", "catalog.products"),
            ("catalog.products", 3, "catalog.products[3]"),
            ("catalog.products[3]", "name", "catalog.products[3].name"),
            ("catalog.products[3]", 0, "catalog.products[3][0]"),
            ("limits", "max.tokens", 'limits["max.tokens"]'),
            ("limits", "a[0]", 'limits["a[0]"]'),
            ("limits", 'say"hi"', 'limits["say\\"hi\\""]'),
            ("limits", "back\\slash", 'limits["back\\\\slash"]'),
            ("limits", "", 'limits[""]'),
            ("limits", "0", "limits.0"),
            ('limits["max.tokens"]', "hard", 'limits["max.tokens"].hard'),
            ('["limits"]["max"]', "tokens", "limits.max.tokens"),
        ],
    )
    def test_joins_a_key_or_an_index_in_the_path_grammar(
        self, parent: str | None, segment: str | int, expected: str
    ) -> None:
        """A string ``"0"`` is a key and an int ``0`` an index; the parent comes back in the grammar's own spelling."""
        assert JsonStructure.child(parent, segment) == expected


@pytest.mark.edge_case
class TestPlace:
    """``place`` writes whatever is at the path: push onto a list, replace a value, or create it (DEV-938)."""

    @staticmethod
    def _document() -> dict[str, Any]:
        return {"items": [1, 2], "rows": [[1], [2]], "a": {"b": 1, "none": None}, "text": "old"}

    @pytest.mark.parametrize(
        ("path", "value", "at", "replaced", "key", "after"),
        [
            ("items", [3, 4], None, False, "items", [1, 2, 3, 4]),
            ("items", 3, None, False, "items", [1, 2, 3]),
            ("items", {"k": [5]}, None, False, "items", [1, 2, {"k": [5]}]),
            ("items", [], None, False, "items", [1, 2]),
            ("rows", [[3]], None, False, "rows", [[1], [2], [3]]),
            ("rows[1]", [8, 9], None, False, "rows", [[1], [2, 8, 9]]),
            ("items", [9, 8], 0, False, "items", [9, 8, 1, 2]),
            ("items", [9, 8], 1, False, "items", [1, 9, 8, 2]),
            ("items", [9, 8], 2, False, "items", [1, 2, 9, 8]),
            ("items", 9, 1, False, "items", [1, 9, 2]),
            ("rows[0]", 0, 0, False, "rows", [[0, 1], [2]]),
            ("a.b", {"c": 2}, None, True, "a", {"b": {"c": 2}, "none": None}),
            ("a.b", [7, 8], None, True, "a", {"b": [7, 8], "none": None}),
            ("a.none", "set", None, True, "a", {"b": 1, "none": "set"}),
            ("a", "flat", None, True, "a", "flat"),
            ("text", None, None, True, "text", None),
            ("items[1]", "two", None, True, "items", [1, "two"]),
            ("a.new.deep", [1, 2], None, False, "a", {"b": 1, "none": None, "new": {"deep": [1, 2]}}),
            ('a["x.y"]', "quoted", None, False, "a", {"b": 1, "none": None, "x.y": "quoted"}),
            ("fresh", "created", None, False, "fresh", "created"),
        ],
    )
    def test_writes_at_the_path_and_says_whether_a_value_was_replaced(
        self, path: str, value: Any, at: int | None, replaced: bool, key: str, after: Any
    ) -> None:
        """Only a replaced non-list value answers ``True``; pushing, inserting and creating answer ``False``."""
        document = self._document()

        assert JsonStructure.place(document, path, value, at) is replaced

        assert document == {**self._document(), key: after}

    @pytest.mark.parametrize(
        ("path", "at", "refusal"),
        [
            ("items", 3, "at=3 is outside the list at 'items' (2 items)"),
            ("items", -1, "at=-1 is outside the list at 'items' (2 items)"),
            ("text", 0, "at=0 inserts into a list, and 'text' holds no list"),
            ("a", 0, "at=0 inserts into a list, and 'a' holds no list"),
            ("absent", 0, "at=0 inserts into a list, and 'absent' holds no list"),
            ("items[3].name", None, "cannot add at 'items[3].name': 3 does not exist and only object keys are created"),
            (
                "text.deeper",
                None,
                "cannot add at 'text.deeper': 'deeper' does not exist and only object keys are created",
            ),
            (
                "a.list[0]",
                None,
                "cannot add at 'a.list[0]': list index [0] does not exist and only object keys are created",
            ),
            ("items[", None, "malformed path: 'items['"),
        ],
    )
    def test_a_refused_write_leaves_the_document_untouched(self, path: str, at: int | None, refusal: str) -> None:
        document = self._document()

        with pytest.raises(ValueError) as refused:  # ruff: ignore[pytest-raises-too-broad]
            JsonStructure.place(document, path, [9], at)

        assert str(refused.value) == refusal
        assert document == self._document()


@pytest.mark.edge_case
class TestFit:
    """``fit`` measures the longest piece of a text that fits a budget once JSON-encoded (escapes count)."""

    @pytest.mark.parametrize(
        ("text", "budget", "tail", "length"),
        [
            ("abcdef", 5, False, 3),
            ("abc", 5, False, 3),
            ("abc", 4, False, 2),
            ("abc", 2, False, 0),
            ("abc", 1, False, 0),
            ("abc", 0, False, 0),
            ("", 0, False, 0),
            ('""""', 6, False, 2),
            ('""""', 5, False, 1),
            ("a\nb", 5, False, 2),
            ("a\nb", 4, False, 1),
            ("a\nb", 5, True, 2),
            ("a\nb", 4, True, 1),
            ("\x01\x01a", 9, True, 2),
            ("\x01\x01a", 8, True, 1),
            ("a\x01\x01", 9, False, 2),
            ("é" * 4, 6, False, 4),
            ("\U0001f525" * 4, 5, False, 3),
            ('ab"', 4, True, 1),
            ('"ab', 4, True, 2),
        ],
    )
    def test_measures_the_longest_fitting_piece(self, text: str, budget: int, tail: bool, length: int) -> None:
        """The two quotes count, an escape counts its written length, and a non-ASCII character counts one."""
        assert JsonStructure.fit(text, budget, tail=tail) == length

    @pytest.mark.property
    @given(st.text(max_size=60), st.integers(min_value=0, max_value=200), st.booleans())
    @settings(max_examples=300)
    def test_the_piece_fits_and_one_more_character_does_not(self, text: str, budget: int, tail: bool) -> None:
        length = JsonStructure.fit(text, budget, tail=tail)
        piece = text[len(text) - length :] if tail else text[:length]
        longer = text[len(text) - length - 1 :] if tail else text[: length + 1]

        assert 0 <= length <= len(text)
        assert length == 0 or len(json.dumps(piece, ensure_ascii=False)) <= budget
        assert length == len(text) or len(json.dumps(longer, ensure_ascii=False)) > budget


@pytest.mark.validation
class TestNested:
    """``nested`` finds a path inside another, which a single write of the outer one would replace."""

    @pytest.mark.parametrize(
        ("paths", "pair"),
        [
            (["catalog.products", "catalog"], ("catalog", "catalog.products")),
            (["x", "a.b", "y.z", "a"], ("a", "a.b")),
            (["intro", "items", 'items[0]["a.b"]'], ("items", 'items[0]["a.b"]')),
            (['["a"]', "c", "a.b.c"], ('["a"]', "a.b.c")),
            (["t[1]", "t[10].x", "t[1].x"], ("t[1]", "t[1].x")),
            (
                ['limits["max.tokens"]', "limits.max.tokens", 'limits["max.tokens"].hard'],
                ('limits["max.tokens"]', 'limits["max.tokens"].hard'),
            ),
            (["products", "products", "intro"], None),
            (["a", '["a"]'], None),
            (["catalog", "catalogs", "cat"], None),
            (["a.b", "a.c", "b.a"], None),
            (["t[1]", "t[10]", "t[11].x"], None),
            (["t.1", "t[1].x"], None),
            (['limits["max.tokens"]', "limits.max.tokens"], None),
            ([], None),
        ],
    )
    def test_finds_the_one_path_inside_another(self, paths: list[str], pair: tuple[str, str] | None) -> None:
        """Segments are compared, not spellings: a longer name, a longer index or a key for an index is not inside."""
        assert JsonStructure.nested(paths) == pair

    @pytest.mark.parametrize(
        ("paths", "match"),
        [(["a", "items[-1]"], "negative list index"), (["a", ""], "empty path"), (["a", "b["], "malformed path")],
    )
    def test_an_unusable_path_is_refused_even_behind_usable_ones(self, paths: list[str], match: str) -> None:
        with pytest.raises(ValueError, match=match):
            JsonStructure.nested(paths)


@pytest.mark.edge_case
class TestPage:
    """``page`` slices a list or an object by count and by JSON size (DEV-949)."""

    @pytest.mark.parametrize(
        ("value", "offset", "limit", "budget", "page", "following"),
        [
            # Each item is 10 JSON characters: two take 24 with the brackets and the separator, three take 36.
            (["a" * 8] * 5, 0, None, 24, ["a" * 8] * 2, 2),
            (["a" * 8] * 5, 0, None, 23, ["a" * 8], 1),
            (["a" * 8] * 5, 0, None, 35, ["a" * 8] * 2, 2),
            (["a" * 8] * 5, 0, None, 36, ["a" * 8] * 3, 3),
            (["a" * 8] * 5, 3, None, 36, ["a" * 8] * 2, None),
            (["é" * 8] * 5, 0, None, 24, ["é" * 8] * 2, 2),
            ([1, 2, 3, 4], 1, 2, 1000, [2, 3], 3),
            ([1, 2, 3, 4], 2, 2, 1000, [3, 4], None),
            ([1, 2, 3, 4], 3, 2, 1000, [4], None),
            ([1, 2, 3, 4], 0, 4, 1000, [1, 2, 3, 4], None),
            ([1, 2, 3, 4], 0, 3, 7, [1, 2], 2),
            (["x" * 100, "y"], 0, None, 10, ["x" * 100], 1),
            (["y", "x" * 100, "z"], 1, None, 10, ["x" * 100], 2),
            (["x" * 100], 0, None, 0, ["x" * 100], None),
            ([1], 1, None, 10, [], None),
            ([1], 5, None, 10, [], None),
            ([], 0, None, 10, [], None),
            # Each entry is 18 JSON characters: two take 40 with the braces and the separator.
            ({f"k{index}": "v" * 10 for index in (3, 0, 2, 1)}, 1, None, 40, {"k1": "v" * 10, "k2": "v" * 10}, 3),
            ({f"k{index}": "v" * 10 for index in (3, 0, 2, 1)}, 1, None, 39, {"k1": "v" * 10}, 2),
            ({f"k{index}": "v" * 10 for index in (3, 0, 2, 1)}, 2, None, 40, {"k2": "v" * 10, "k3": "v" * 10}, None),
            ({"b": 2, "a": 1, "c": 3}, 0, 2, 1000, {"a": 1, "b": 2}, 2),
            # {"z": 2, "éééé": 1} is 19 characters as the caller sends it (accents unescaped); "z" sorts first.
            ({"é" * 4: 1, "z": 2}, 0, None, 19, {"z": 2, "é" * 4: 1}, None),
            ({"é" * 4: 1, "z": 2}, 0, None, 18, {"z": 2}, 1),
            # {"a": "éééé", "b": 1} is 21 characters.
            ({"b": 1, "a": "é" * 4}, 0, None, 21, {"a": "é" * 4, "b": 1}, None),
            ({"b": 1, "a": "é" * 4}, 0, None, 20, {"a": "é" * 4}, 1),
            ({"b": {"z": 1, "y": [2]}, "a": "x" * 50}, 1, None, 5, {"b": {"z": 1, "y": [2]}}, None),
            ({"a": 1}, 1, None, 10, {}, None),
            ({}, 0, 3, 10, {}, None),
        ],
    )
    def test_a_page_holds_what_fits_the_limit_and_the_budget(
        self,
        value: list[Any] | dict[str, Any],
        offset: int,
        limit: int | None,
        budget: int,
        page: Any,
        following: int | None,
    ) -> None:
        """A budget equal to the page's JSON length fits and one character less does not; one item always goes."""
        cut, next_offset = JsonStructure.page(value, offset, limit, budget)

        assert cut == page
        assert list(cut) == list(page)
        assert type(cut) is type(value)
        assert next_offset == following

    @pytest.mark.property
    @given(
        items=st.lists(
            st.one_of(st.integers(), st.text(max_size=12), st.none(), st.lists(st.booleans(), max_size=3)), max_size=12
        ),
        offset=st.integers(min_value=0, max_value=14),
        limit=st.one_of(st.none(), st.integers(min_value=1, max_value=6)),
        budget=st.integers(min_value=0, max_value=90),
    )
    @settings(max_examples=400)
    def test_a_list_page_is_the_longest_run_that_fits(
        self, items: list[Any], offset: int, limit: int | None, budget: int
    ) -> None:
        """The page is measured as the JSON the caller will send, so it is compared with that JSON's real length."""
        rest = items[offset:]
        most = len(rest) if limit is None else min(limit, len(rest))
        expected = max(
            (
                count
                for count in range(most + 1)
                if count <= 1 or len(json.dumps(rest[:count], ensure_ascii=False)) <= budget
            ),
            default=0,
        )

        page, next_offset = JsonStructure.page(items, offset, limit, budget)

        assert page == rest[:expected]
        assert next_offset == (offset + expected if offset + expected < len(items) else None)

    @pytest.mark.property
    @given(
        document=st.dictionaries(st.text(max_size=6), st.one_of(st.integers(), st.text(max_size=10)), max_size=10),
        offset=st.integers(min_value=0, max_value=11),
        limit=st.one_of(st.none(), st.integers(min_value=1, max_value=5)),
        budget=st.integers(min_value=0, max_value=90),
    )
    @settings(max_examples=400)
    def test_an_object_page_is_the_longest_run_of_sorted_keys_that_fits(
        self, document: dict[str, Any], offset: int, limit: int | None, budget: int
    ) -> None:
        rest = sorted(document.items())[offset:]
        most = len(rest) if limit is None else min(limit, len(rest))
        expected = max(
            (
                count
                for count in range(most + 1)
                if count <= 1 or len(json.dumps(dict(rest[:count]), ensure_ascii=False)) <= budget
            ),
            default=0,
        )

        page, next_offset = JsonStructure.page(document, offset, limit, budget)

        assert list(page.items()) == rest[:expected]
        assert next_offset == (offset + expected if offset + expected < len(document) else None)

    @pytest.mark.property
    @pytest.mark.regression
    @given(
        document=st.dictionaries(st.text(max_size=6), st.integers(), max_size=12),
        limit=st.one_of(st.none(), st.integers(min_value=1, max_value=4)),
        budget=st.integers(min_value=0, max_value=60),
        data=st.data(),
    )
    @settings(max_examples=200)
    def test_following_the_next_offset_reads_every_key_once_whatever_order_each_read_comes_in(
        self, document: dict[str, Any], limit: int | None, budget: int, data: st.DataObject
    ) -> None:
        """A protobuf Struct's key order changes between reads, so position-cut pages skipped or repeated keys (B7)."""
        seen: list[tuple[str, Any]] = []
        offset: int | None = 0
        while offset is not None:
            read = dict(data.draw(st.permutations(list(document.items()))))
            page, following = JsonStructure.page(read, offset, limit, budget)
            assert following is None or following > offset
            seen.extend(page.items())
            offset = following

        assert seen == sorted(document.items())

    @pytest.mark.property
    @given(path=st.text(alphabet='ab.[]01-"\\٣', max_size=10))
    @settings(max_examples=600)
    def test_a_path_sorts_by_the_segments_the_grammar_reads(self, path: str) -> None:
        """The split without decoding gives the very key the decoder gives, whatever the path."""
        try:
            segments = JsonStructure._decode(path)
        except ValueError:
            segments = [path]

        assert JsonStructure.order(path) == (tuple((int(isinstance(s, str)), s) for s in segments), path)

    @pytest.mark.wire
    def test_a_configuration_read_back_from_a_struct_is_paged_within_the_budget(self) -> None:
        """Values come back from a real Struct as floats (``2**53 + 1`` as ``9007199254740992.0``), which are longer as JSON."""
        stored = {"zeta": 2**53 + 1, "alpha": 7, "mid": [1, 2], "beta": 0.5, "omega": {"n": 3}}
        reads = []
        for order in (list(stored), list(reversed(stored)), sorted(stored, key=len)):
            sent = struct_pb2.Struct()
            sent.update({key: stored[key] for key in order})
            received = struct_pb2.Struct()
            received.ParseFromString(sent.SerializeToString())
            reads.append(json_format.MessageToDict(received))

        first, second_offset = JsonStructure.page(reads[0], 0, None, 40)
        second, third_offset = JsonStructure.page(reads[1], 2, None, 40)
        third, end = JsonStructure.page(reads[2], 4, None, 40)

        # As ints the first three entries would take exactly 40 characters and share the first page.
        assert (first, second_offset) == ({"alpha": 7.0, "beta": 0.5}, 2)
        assert (second, third_offset) == ({"mid": [1.0, 2.0], "omega": {"n": 3.0}}, 4)
        assert (third, end) == ({"zeta": 9007199254740992.0}, None)
        assert [len(json.dumps(page, ensure_ascii=False)) for page in (first, second, third)] == [27, 40, 28]


@pytest.mark.regression
class TestCanonical:
    """A list index joined with "." (``items.0.title``, as Gemini writes it) is read as ``items[0].title``.

    The backend resolves only the bracket form, so a dotted index stored in a map or sent to an edit names
    nothing there.
    """

    @staticmethod
    def _document() -> dict[str, Any]:
        return {
            "items": [{"title": "a", "tags": ["x", "y"]}],
            "matrix": [[1], [2, 3]],
            "by_id": {"0": "zero", "1": ["p", "q"]},
            "limits": {"max.tokens": [7, 8]},
            "count": 5,
        }

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            ("items.0.title", "items[0].title"),
            ("items.0", "items[0]"),
            ("items.0.tags.1", "items[0].tags[1]"),
            ("items[0].tags.1", "items[0].tags[1]"),
            ("matrix.1.0", "matrix[1][0]"),
            ("items.30.title", "items[30].title"),
            ("items.5.0", "items[5].0"),
            ("by_id.1.0", "by_id.1[0]"),
            ('limits["max.tokens"].1', 'limits["max.tokens"][1]'),
            ('["items"].0.title', "items[0].title"),
        ],
    )
    def test_a_dotted_index_on_a_list_is_bracketed(
        self, path: str, expected: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Only a digit key that lands on a list becomes an index, wherever it sits, and the rewrite is logged."""
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "info", recorded)

        assert JsonStructure.canonical(self._document(), path) == expected
        assert recorded.call_args_list == [
            call("[VALIDATE DOTTED-INDEX] json structure: read %s as %s", path, expected)
        ]

    @pytest.mark.parametrize(
        "path",
        [
            "items[0].title",
            '["items"][0].title',
            "by_id.0",
            "by_id.1",
            'limits["max.tokens"]',
            "absent.0",
            "count.0",
            "items.title",
            "items.-1",
            "items.٣",
            "items.²",
            "items.1e0",
            "",
            "a[",
            "items.0[",
        ],
    )
    def test_a_path_with_nothing_to_rewrite_comes_back_as_written_and_logs_nothing(
        self, path: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An object key ``"0"`` stays a key, a non-ASCII or signed digit is no index, a malformed path is the caller's."""
        recorded = Mock()
        monkeypatch.setattr(json_structure.logger, "info", recorded)

        assert JsonStructure.canonical(self._document(), path) is path
        recorded.assert_not_called()

    def test_a_document_that_is_a_list_is_indexed_from_its_first_segment(self) -> None:
        assert JsonStructure.canonical([{"title": "a"}, {"0": ["b"]}], "1.0.0") == "[1].0[0]"

    @pytest.mark.parametrize(
        ("dotted", "value"),
        [
            ("items.0.tags.1", "y"),
            ("matrix.1.0", 2),
            ("by_id.1.0", "p"),
            ('limits["max.tokens"].1', 8),
            ("by_id.0", "zero"),
        ],
    )
    def test_the_canonical_path_reads_the_element_the_dotted_one_meant(self, dotted: str, value: Any) -> None:
        """The dotted form itself resolves to nothing unless every digit is a real key."""
        written = JsonStructure.canonical(self._document(), dotted)

        assert JsonStructure.resolve(self._document(), [written]) == {written: value}

    def test_the_document_is_not_changed(self) -> None:
        document = self._document()

        JsonStructure.canonical(document, "items.0.tags.1")

        assert document == self._document()


@pytest.mark.contract
class TestDotted:
    """The form a key path is sent to the setup backend in, or None where its walk would read another value.

    The backend matches the whole text against a top-level key, else reads ``[n]`` as ``.n.``, splits on
    ``.`` and drops empty segments (services-provider ``structure-key.ts``); a ``structure_key`` of ``""``
    fails the proto's min_len 1.
    """

    @pytest.mark.parametrize(
        ("path", "sent"),
        [
            pytest.param('["llm"]', "llm", id="quoted-plain-key-bare"),
            pytest.param("llm.provider", "llm.provider", id="plain-path"),
            pytest.param("items[1].title", "items[1].title", id="indexed-path"),
            pytest.param('["notes.md"]', None, id="quoted-dotted-key-walked-to-notes-md"),
            pytest.param('["a[0]"]', None, id="quoted-indexed-key-walked-to-a-0"),
            pytest.param("[0].a", None, id="leading-index"),
            pytest.param("[0]", None, id="leading-index-alone"),
            pytest.param("..", None, id="only-dots"),
            pytest.param(".", None, id="one-dot"),
            pytest.param('limits["max.tokens"]', None, id="dotted-key-below-the-top"),
        ],
    )
    def test_a_path_is_sent_only_where_horizon_reads_it_alike(self, path: str, sent: str | None) -> None:
        assert JsonStructure.dotted(path) == sent
