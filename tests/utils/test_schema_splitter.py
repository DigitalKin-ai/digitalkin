"""Tests for ``SchemaSplitter``: one combined schema in, a JSON schema and a uiSchema out.

Two invariants hold whatever the schema: the JSON schema is the input with every ``ui:*`` keyword
taken out and nothing else touched, and each ``ui:*`` keyword lands in the uiSchema at the place
react-jsonschema-form reads it (under its property name, ``items``, or the variant's position).
Every example asserts both halves whole, on schemas where the ``ui:*`` keyword is not on the first
property, the first variant or the top level.
"""

import copy
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from pydantic import BaseModel, Field

from digitalkin.utils.schema_splitter import SchemaSplitter

pytestmark = [pytest.mark.comp_utils]


class TreeNode(BaseModel):
    """A model that refers to itself, as pydantic emits it: a ``$defs`` entry holding its own ``$ref``."""

    label: str = Field(default="", json_schema_extra={"ui:widget": "text"})
    children: list["TreeNode"] = Field(default_factory=list)


class Tree(BaseModel):
    """The setup holding the self-referencing model."""

    root: TreeNode


class Credentials(BaseModel):
    """A nested model with one widget."""

    user: str = "admin"
    password: str = Field(default="", json_schema_extra={"ui:widget": "password"})


class Connection(BaseModel):
    """A model reaching ``Credentials`` directly, optionally and through a list."""

    host: str = Field(default="localhost", description="Where it listens")
    port: int = Field(default=5432, json_schema_extra={"ui:widget": "updown", "ui:options": {"step": 1}})
    main: Credentials = Field(default_factory=Credentials)
    backup: Credentials | None = Field(default=None, json_schema_extra={"ui:help": "Used when main fails"})
    others: list[Credentials] = Field(default_factory=list)


class Cluster(BaseModel):
    """One level up: ``Connection`` is now a definition itself, reached directly, optionally and through a list."""

    name: str = "main"
    primary: Connection
    standby: Connection | None = None
    replicas: list[Connection] = Field(default_factory=list)


class Schemas:
    """An independent reading of the two invariants, and generated schemas to hold the splitter to them."""

    @classmethod
    def without_ui(cls, node: Any) -> Any:
        """Return ``node`` with every ``ui:*`` key removed at any depth.

        Returns:
            A copy; only valid for schemas that carry no ``ui:*`` key inside data (``default``, ``examples``).
        """
        if isinstance(node, dict):
            return {key: cls.without_ui(value) for key, value in node.items() if not key.startswith("ui:")}
        if isinstance(node, list):
            return [cls.without_ui(item) for item in node]
        return node

    @classmethod
    def ui_of(cls, node: dict[str, Any]) -> dict[str, Any]:
        """Return the uiSchema of a schema made of ``properties`` and ``items`` only.

        Returns:
            The node's own ``ui:*`` keys, then one entry per property (and ``items``) that carries any.
        """
        ui = {key: value for key, value in node.items() if key.startswith("ui:")}
        for name, prop in node.get("properties", {}).items():
            if below := cls.ui_of(prop):
                ui[name] = below
        if "items" in node and (below := cls.ui_of(node["items"])):
            ui["items"] = below
        return ui

    @classmethod
    def ui_keys(cls, node: Any) -> list[str]:
        """List every ``ui:*`` key left anywhere in ``node``.

        Returns:
            The keys found, with repeats.
        """
        if isinstance(node, dict):
            return [key for key in node if key.startswith("ui:")] + [
                found for value in node.values() for found in cls.ui_keys(value)
            ]
        if isinstance(node, list):
            return [found for item in node for found in cls.ui_keys(item)]
        return []

    @classmethod
    def nodes(cls) -> st.SearchStrategy[dict[str, Any]]:
        """Generate object and array schemas, ``ui:*`` keywords scattered at any depth.

        Returns:
            A strategy of schemas using ``type``, ``title``, ``ui:*``, ``properties`` and ``items``.
        """
        names = st.sampled_from(["name", "items", "properties", "anyOf", "then", "value", "x"])
        keywords = st.fixed_dictionaries(
            {},
            optional={
                "type": st.sampled_from(["string", "integer", "object", "array"]),
                "title": st.text(max_size=5),
                "default": st.one_of(st.integers(), st.text(max_size=5), st.none()),
                "ui:widget": st.sampled_from(["text", "select", "hidden"]),
                "ui:options": st.dictionaries(st.sampled_from(["rows", "inline"]), st.integers(), max_size=2),
            },
        )
        return st.recursive(
            keywords,
            lambda children: st.builds(
                lambda base, properties, items: (
                    base | ({"properties": properties} if properties else {}) | ({"items": items} if items else {})
                ),
                keywords,
                st.dictionaries(names, children, max_size=3),
                st.one_of(st.none(), children),
            ),
            max_leaves=12,
        )


@pytest.mark.unit
class TestSplit:
    """Whole outputs, both halves, for each place a ``ui:*`` keyword may sit."""

    @pytest.mark.parametrize(
        ("schema", "json_schema", "ui_schema"),
        [
            pytest.param(
                {
                    "type": "object",
                    "ui:order": ["email", "name"],
                    "required": ["name"],
                    "properties": {
                        "name": {"type": "string", "title": "Name"},
                        "email": {"type": "string", "ui:widget": "email", "ui:options": {"rows": 2}},
                        "legacy": True,
                    },
                },
                {
                    "type": "object",
                    "required": ["name"],
                    "properties": {
                        "name": {"type": "string", "title": "Name"},
                        "email": {"type": "string"},
                        "legacy": True,
                    },
                },
                {"ui:order": ["email", "name"], "email": {"ui:widget": "email", "ui:options": {"rows": 2}}},
                id="properties",
            ),
            pytest.param(
                {
                    "type": "object",
                    "properties": {
                        "plain": {"type": "object", "properties": {"a": {"type": "string"}}},
                        "outer": {
                            "type": "object",
                            "properties": {
                                "first": {"type": "string"},
                                "inner": {
                                    "type": "object",
                                    "ui:title": "Inner",
                                    "properties": {"leaf": {"type": "string", "ui:widget": "password"}, "flag": False},
                                },
                            },
                        },
                    },
                },
                {
                    "type": "object",
                    "properties": {
                        "plain": {"type": "object", "properties": {"a": {"type": "string"}}},
                        "outer": {
                            "type": "object",
                            "properties": {
                                "first": {"type": "string"},
                                "inner": {
                                    "type": "object",
                                    "properties": {"leaf": {"type": "string"}, "flag": False},
                                },
                            },
                        },
                    },
                },
                {"outer": {"inner": {"ui:title": "Inner", "leaf": {"ui:widget": "password"}}}},
                id="nested-properties",
            ),
            pytest.param(
                {
                    "type": "object",
                    "properties": {
                        "plain": {"type": "array", "items": {"type": "string"}},
                        "tags": {
                            "type": "array",
                            "ui:options": {"orderable": True},
                            "items": {
                                "type": "object",
                                "properties": {
                                    "label": {"type": "string"},
                                    "color": {"type": "string", "ui:widget": "color"},
                                },
                            },
                        },
                        "grid": {
                            "type": "array",
                            "items": {"type": "array", "items": {"type": "integer", "ui:widget": "updown"}},
                        },
                    },
                },
                {
                    "type": "object",
                    "properties": {
                        "plain": {"type": "array", "items": {"type": "string"}},
                        "tags": {
                            "type": "array",
                            "items": {
                                "type": "object",
                                "properties": {"label": {"type": "string"}, "color": {"type": "string"}},
                            },
                        },
                        "grid": {"type": "array", "items": {"type": "array", "items": {"type": "integer"}}},
                    },
                },
                {
                    "tags": {"ui:options": {"orderable": True}, "items": {"color": {"ui:widget": "color"}}},
                    "grid": {"items": {"items": {"ui:widget": "updown"}}},
                },
                id="array-items",
            ),
            pytest.param(
                {
                    "type": "array",
                    "ui:options": {"addable": False},
                    "items": {
                        "type": "object",
                        "properties": {"id": {"type": "integer"}, "name": {"type": "string", "ui:widget": "text"}},
                    },
                },
                {
                    "type": "array",
                    "items": {"type": "object", "properties": {"id": {"type": "integer"}, "name": {"type": "string"}}},
                },
                {"ui:options": {"addable": False}, "items": {"name": {"ui:widget": "text"}}},
                id="root-array",
            ),
            pytest.param(
                {
                    "type": "object",
                    "$defs": {
                        "Plain": {"type": "object", "properties": {"a": {"type": "string"}}},
                        "Leaf": {"type": "string", "ui:widget": "color", "ui:options": {"alpha": False}},
                        "Inner": {
                            "type": "object",
                            "ui:order": ["secret"],
                            "properties": {
                                "secret": {"type": "string", "ui:widget": "password"},
                                "tint": {"$ref": "#/$defs/Leaf"},
                            },
                        },
                        "Outer": {
                            "type": "object",
                            "ui:order": ["mail", "inner"],
                            "properties": {
                                "mail": {"type": "string", "ui:widget": "email"},
                                "inner": {"$ref": "#/$defs/Inner"},
                                "many": {"type": "array", "items": {"$ref": "#/$defs/Inner"}},
                                "labels": {"type": "array", "items": {"type": "string"}},
                            },
                        },
                        "Alias": "string",
                    },
                    "properties": {
                        "plain": {"$ref": "#/$defs/Plain"},
                        "outer": {"$ref": "#/$defs/Outer"},
                        "unknown": {"$ref": "#/$defs/Missing"},
                        "remote": {"$ref": "https://example.test/schema.json"},
                    },
                },
                {
                    "type": "object",
                    "$defs": {
                        "Plain": {"type": "object", "properties": {"a": {"type": "string"}}},
                        "Leaf": {"type": "string"},
                        "Inner": {
                            "type": "object",
                            "properties": {"secret": {"type": "string"}, "tint": {"$ref": "#/$defs/Leaf"}},
                        },
                        "Outer": {
                            "type": "object",
                            "properties": {
                                "mail": {"type": "string"},
                                "inner": {"$ref": "#/$defs/Inner"},
                                "many": {"type": "array", "items": {"$ref": "#/$defs/Inner"}},
                                "labels": {"type": "array", "items": {"type": "string"}},
                            },
                        },
                        "Alias": "string",
                    },
                    "properties": {
                        "plain": {"$ref": "#/$defs/Plain"},
                        "outer": {"$ref": "#/$defs/Outer"},
                        "unknown": {"$ref": "#/$defs/Missing"},
                        "remote": {"$ref": "https://example.test/schema.json"},
                    },
                },
                {
                    "outer": {
                        "ui:order": ["mail", "inner"],
                        "mail": {"ui:widget": "email"},
                        "inner": {
                            "ui:order": ["secret"],
                            "secret": {"ui:widget": "password"},
                            "tint": {"ui:widget": "color", "ui:options": {"alpha": False}},
                        },
                        "many": {
                            "items": {
                                "ui:order": ["secret"],
                                "secret": {"ui:widget": "password"},
                                "tint": {"ui:widget": "color", "ui:options": {"alpha": False}},
                            }
                        },
                    }
                },
                id="refs-through-three-definitions",
            ),
            pytest.param(
                {
                    "$defs": {
                        "Box": {
                            "ui:order": ["a"],
                            "ui:title": "Box",
                            "properties": {"a": {"type": "string", "ui:widget": "w"}},
                        }
                    },
                    "properties": {
                        "first": {"$ref": "#/$defs/Box"},
                        "second": {"$ref": "#/$defs/Box", "ui:order": ["b"], "ui:help": "own"},
                        "third": {"type": "array", "items": {"$ref": "#/$defs/Box"}, "ui:title": "List"},
                    },
                },
                {
                    "$defs": {"Box": {"properties": {"a": {"type": "string"}}}},
                    "properties": {
                        "first": {"$ref": "#/$defs/Box"},
                        "second": {"$ref": "#/$defs/Box"},
                        "third": {"type": "array", "items": {"$ref": "#/$defs/Box"}},
                    },
                },
                {
                    "first": {"ui:order": ["a"], "ui:title": "Box", "a": {"ui:widget": "w"}},
                    "second": {"ui:order": ["b"], "ui:title": "Box", "a": {"ui:widget": "w"}, "ui:help": "own"},
                    "third": {
                        "ui:title": "List",
                        "items": {"ui:order": ["a"], "ui:title": "Box", "a": {"ui:widget": "w"}},
                    },
                },
                id="a-property-overrides-its-definition",
            ),
            pytest.param(
                {
                    "$defs": {"Box": {"ui:field": "box", "properties": {"a": {"type": "string"}}}},
                    "properties": {
                        "required_box": {"$ref": "#/$defs/Box"},
                        "optional_box": {
                            "anyOf": [{"$ref": "#/$defs/Box"}, {"type": "null"}],
                            "default": None,
                            "ui:help": "may be empty",
                        },
                        "either": {"oneOf": [{"type": "string"}, {"$ref": "#/$defs/Box"}]},
                    },
                },
                {
                    "$defs": {"Box": {"properties": {"a": {"type": "string"}}}},
                    "properties": {
                        "required_box": {"$ref": "#/$defs/Box"},
                        "optional_box": {"anyOf": [{"$ref": "#/$defs/Box"}, {"type": "null"}], "default": None},
                        "either": {"oneOf": [{"type": "string"}, {"$ref": "#/$defs/Box"}]},
                    },
                },
                {
                    "required_box": {"ui:field": "box"},
                    "optional_box": {"anyOf": [{"ui:field": "box"}, {}], "ui:help": "may be empty"},
                    "either": {"oneOf": [{}, {"ui:field": "box"}]},
                },
                id="optional-and-union-of-definitions",
            ),
            pytest.param(
                {
                    "oneOf": [
                        {"type": "object", "properties": {"number": {"type": "integer"}}},
                        {
                            "type": "object",
                            "ui:title": "Text",
                            "properties": {"text": {"type": "string", "ui:widget": "textarea"}},
                        },
                    ],
                    "anyOf": [{"type": "integer"}, {"type": "string", "ui:widget": "text"}],
                },
                {
                    "oneOf": [
                        {"type": "object", "properties": {"number": {"type": "integer"}}},
                        {"type": "object", "properties": {"text": {"type": "string"}}},
                    ],
                    "anyOf": [{"type": "integer"}, {"type": "string"}],
                },
                {
                    "oneOf": [{}, {"ui:title": "Text", "text": {"ui:widget": "textarea"}}],
                    "anyOf": [{}, {"ui:widget": "text"}],
                },
                id="root-variants-keep-their-position",
            ),
            pytest.param(
                {
                    "type": "object",
                    "properties": {"mode": {"type": "string", "ui:widget": "radio"}},
                    "allOf": [
                        {"properties": {"always": {"type": "number", "ui:widget": "range"}}},
                        {
                            "if": {"properties": {"mode": {"const": "advanced"}}, "required": ["mode"]},
                            "then": {
                                "required": ["detail"],
                                "properties": {
                                    "detail": {"type": "string", "ui:widget": "textarea"},
                                    "list": {
                                        "type": "array",
                                        "ui:options": {"orderable": True},
                                        "items": {"type": "string", "ui:widget": "text"},
                                    },
                                },
                            },
                            "else": {
                                "properties": {
                                    "simple": {"type": "string", "ui:widget": "text", "ui:placeholder": "value"}
                                }
                            },
                        },
                        True,
                    ],
                },
                {
                    "type": "object",
                    "properties": {"mode": {"type": "string"}},
                    "allOf": [
                        {"properties": {"always": {"type": "number"}}},
                        {
                            "if": {"properties": {"mode": {"const": "advanced"}}, "required": ["mode"]},
                            "then": {
                                "required": ["detail"],
                                "properties": {
                                    "detail": {"type": "string"},
                                    "list": {"type": "array", "items": {"type": "string"}},
                                },
                            },
                            "else": {"properties": {"simple": {"type": "string"}}},
                        },
                        True,
                    ],
                },
                {
                    "mode": {"ui:widget": "radio"},
                    "always": {"ui:widget": "range"},
                    "detail": {"ui:widget": "textarea"},
                    "list": {"ui:options": {"orderable": True}, "items": {"ui:widget": "text"}},
                    "simple": {"ui:widget": "text", "ui:placeholder": "value"},
                },
                id="allOf-conditionals-merge-into-the-parent",
            ),
            pytest.param(
                {
                    "type": "object",
                    "properties": {"mode": {"type": "string"}},
                    "if": {"properties": {"mode": {"const": "advanced"}}},
                    "then": {
                        "properties": {
                            "detail": {
                                "type": "object",
                                "properties": {"deep": {"type": "string", "ui:widget": "select"}},
                            }
                        }
                    },
                    "else": {"properties": {"simple": {"type": "string", "ui:widget": "text"}}},
                },
                {
                    "type": "object",
                    "properties": {"mode": {"type": "string"}},
                    "if": {"properties": {"mode": {"const": "advanced"}}},
                    "then": {"properties": {"detail": {"type": "object", "properties": {"deep": {"type": "string"}}}}},
                    "else": {"properties": {"simple": {"type": "string"}}},
                },
                {"detail": {"deep": {"ui:widget": "select"}}, "simple": {"ui:widget": "text"}},
                id="root-conditional",
            ),
            pytest.param(
                {
                    "type": "object",
                    "allOf": [
                        {
                            "$defs": {
                                "Inner": {"type": "object", "ui:order": ["x"], "properties": {"x": {"type": "string"}}},
                                "Scalar": "string",
                            },
                            "allOf": [
                                {"properties": {"deep": {"type": "string", "ui:widget": "text"}, "scalar": "string"}},
                                True,
                            ],
                            "oneOf": [{"type": "string"}, {"type": "integer", "ui:widget": "updown"}],
                            "items": {"type": "string", "ui:widget": "color"},
                        }
                    ],
                },
                {
                    "type": "object",
                    "allOf": [
                        {
                            "$defs": {
                                "Inner": {"type": "object", "properties": {"x": {"type": "string"}}},
                                "Scalar": "string",
                            },
                            "allOf": [{"properties": {"deep": {"type": "string"}, "scalar": "string"}}, True],
                            "oneOf": [{"type": "string"}, {"type": "integer"}],
                            "items": {"type": "string"},
                        }
                    ],
                },
                {
                    "deep": {"ui:widget": "text"},
                    "oneOf": [{}, {"ui:widget": "updown"}],
                    "items": {"ui:widget": "color"},
                },
                id="keywords-nested-inside-an-allOf-item",
            ),
            pytest.param(
                {
                    "$defs": {
                        "Inner": {
                            "ui:order": ["secret"],
                            "properties": {"secret": {"type": "string", "ui:widget": "password"}},
                        },
                        "Outer": {
                            "properties": {
                                "maybe": {"anyOf": [{"$ref": "#/$defs/Inner"}, {"type": "null"}], "default": None},
                                "either": {"oneOf": [{"type": "string"}, {"$ref": "#/$defs/Inner"}]},
                                "size": {"anyOf": [{"type": "integer"}, {"type": "string", "ui:widget": "radio"}]},
                                "tone": {"oneOf": [{"type": "integer"}, {"type": "string", "ui:widget": "color"}]},
                            }
                        },
                    },
                    "properties": {"first": {"type": "string"}, "outer": {"$ref": "#/$defs/Outer"}},
                },
                {
                    "$defs": {
                        "Inner": {"properties": {"secret": {"type": "string"}}},
                        "Outer": {
                            "properties": {
                                "maybe": {"anyOf": [{"$ref": "#/$defs/Inner"}, {"type": "null"}], "default": None},
                                "either": {"oneOf": [{"type": "string"}, {"$ref": "#/$defs/Inner"}]},
                                "size": {"anyOf": [{"type": "integer"}, {"type": "string"}]},
                                "tone": {"oneOf": [{"type": "integer"}, {"type": "string"}]},
                            }
                        },
                    },
                    "properties": {"first": {"type": "string"}, "outer": {"$ref": "#/$defs/Outer"}},
                },
                {
                    "outer": {
                        "maybe": {"anyOf": [{"ui:order": ["secret"], "secret": {"ui:widget": "password"}}, {}]},
                        "either": {"oneOf": [{}, {"ui:order": ["secret"], "secret": {"ui:widget": "password"}}]},
                        "size": {"anyOf": [{}, {"ui:widget": "radio"}]},
                        "tone": {"oneOf": [{}, {"ui:widget": "color"}]},
                    }
                },
                id="optional-and-union-reference-inside-a-definition",
            ),
            pytest.param(
                {
                    "$defs": {
                        "Wire": {"properties": {"iban": {"type": "string", "ui:placeholder": "FR76"}}},
                        "Card": {
                            "ui:field": "card",
                            "properties": {"number": {"type": "string", "ui:widget": "password"}},
                        },
                        "Address": {
                            "ui:order": ["city"],
                            "properties": {"city": {"type": "string", "ui:widget": "text"}},
                        },
                    },
                    "type": "object",
                    "properties": {"kind": {"type": "string"}},
                    "oneOf": [{"$ref": "#/$defs/Wire"}, {"$ref": "#/$defs/Card"}],
                    "anyOf": [{"type": "object"}, {"$ref": "#/$defs/Card"}],
                    "allOf": [{"required": ["kind"]}, {"properties": {"billing": {"$ref": "#/$defs/Address"}}}],
                    "if": {"properties": {"kind": {"const": "ship"}}},
                    "then": {"properties": {"shipping": {"$ref": "#/$defs/Address"}}},
                    "else": {"properties": {"pickup": {"type": "array", "items": {"$ref": "#/$defs/Address"}}}},
                },
                {
                    "$defs": {
                        "Wire": {"properties": {"iban": {"type": "string"}}},
                        "Card": {"properties": {"number": {"type": "string"}}},
                        "Address": {"properties": {"city": {"type": "string"}}},
                    },
                    "type": "object",
                    "properties": {"kind": {"type": "string"}},
                    "oneOf": [{"$ref": "#/$defs/Wire"}, {"$ref": "#/$defs/Card"}],
                    "anyOf": [{"type": "object"}, {"$ref": "#/$defs/Card"}],
                    "allOf": [{"required": ["kind"]}, {"properties": {"billing": {"$ref": "#/$defs/Address"}}}],
                    "if": {"properties": {"kind": {"const": "ship"}}},
                    "then": {"properties": {"shipping": {"$ref": "#/$defs/Address"}}},
                    "else": {"properties": {"pickup": {"type": "array", "items": {"$ref": "#/$defs/Address"}}}},
                },
                {
                    "oneOf": [
                        {"iban": {"ui:placeholder": "FR76"}},
                        {"ui:field": "card", "number": {"ui:widget": "password"}},
                    ],
                    "anyOf": [{}, {"ui:field": "card", "number": {"ui:widget": "password"}}],
                    "billing": {"ui:order": ["city"], "city": {"ui:widget": "text"}},
                    "shipping": {"ui:order": ["city"], "city": {"ui:widget": "text"}},
                    "pickup": {"items": {"ui:order": ["city"], "city": {"ui:widget": "text"}}},
                },
                id="root-combinators-resolve-their-references",
            ),
            pytest.param(
                {"type": "array", "items": {"type": "object", "properties": {"id": {"type": "integer"}}}},
                {"type": "array", "items": {"type": "object", "properties": {"id": {"type": "integer"}}}},
                {},
                id="root-array-with-nothing-to-say",
            ),
            pytest.param({}, {}, {}, id="empty"),
        ],
    )
    def test_splits_into_the_json_schema_and_the_ui_schema(
        self, schema: dict[str, Any], json_schema: dict[str, Any], ui_schema: dict[str, Any]
    ) -> None:
        before = copy.deepcopy(schema)

        split = SchemaSplitter.split(schema)

        assert split == (json_schema, ui_schema)
        assert schema == before

    def test_a_pydantic_model_is_split_as_it_emits_its_schema(self) -> None:
        """The schema a module really publishes: definitions, an optional nested model, a list of them."""
        schema = Connection.model_json_schema()

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert json_schema == Schemas.without_ui(schema)
        assert Schemas.ui_keys(json_schema) == []
        assert ui_schema == {
            "port": {"ui:widget": "updown", "ui:options": {"step": 1}},
            "main": {"password": {"ui:widget": "password"}},
            "backup": {"anyOf": [{"password": {"ui:widget": "password"}}, {}], "ui:help": "Used when main fails"},
            "others": {"items": {"password": {"ui:widget": "password"}}},
        }

    def test_a_model_nested_one_level_deeper_keeps_the_same_ui_under_its_property(self) -> None:
        """``Connection`` as a definition: its own optional, list and nested references are read from ``$defs``.

        What the model says of itself as the root must be found again, whole, under each property that
        holds it: directly, in the first variant of the optional one, and under ``items`` of the list.
        """
        _, connection_ui = SchemaSplitter.split(Connection.model_json_schema())
        schema = Cluster.model_json_schema()

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert json_schema == Schemas.without_ui(schema)
        assert Schemas.ui_keys(json_schema) == []
        assert connection_ui["backup"]["anyOf"] == [{"password": {"ui:widget": "password"}}, {}]
        assert ui_schema == {
            "primary": connection_ui,
            "standby": {"anyOf": [connection_ui, {}]},
            "replicas": {"items": connection_ui},
        }

    @pytest.mark.parametrize("keyword", ["oneOf", "anyOf"])
    def test_a_boolean_variant_stays_in_the_json_schema_and_the_variants_before_it_keep_their_place(
        self, keyword: str
    ) -> None:
        """``true`` and ``false`` are schemas, not ``ui:*`` keywords: they stay in the JSON half, where they were.

        At the root, under a property and inside a definition, which are three different walks.

        Whether the mirrored list gets an empty entry for a trailing boolean is left open (either fix of the
        known gap is right); the variants before it keep their index whatever is done after them.
        """
        variants = [
            {"type": "string"},
            {"$ref": "#/$defs/Box"},
            {"type": "integer", "ui:widget": "updown"},
            True,
            False,
        ]
        schema = {
            "$defs": {"Box": {"ui:field": "box"}, "Choice": {keyword: [{"type": "string", "ui:widget": "w"}, False]}},
            keyword: variants,
            "properties": {"first": {"type": "string"}, "either": {keyword: variants}},
        }
        stripped = [{"type": "string"}, {"$ref": "#/$defs/Box"}, {"type": "integer"}, True, False]

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert json_schema == {
            "$defs": {"Box": {}, "Choice": {keyword: [{"type": "string"}, False]}},
            keyword: stripped,
            "properties": {"first": {"type": "string"}, "either": {keyword: stripped}},
        }
        assert set(ui_schema) == {keyword, "either"}
        assert ui_schema[keyword][:3] == [{}, {"ui:field": "box"}, {"ui:widget": "updown"}]
        assert ui_schema["either"][keyword][:2] == [{}, {"ui:field": "box"}]

    @pytest.mark.parametrize("keyword", ["oneOf", "anyOf"])
    def test_the_inline_variants_of_a_property_lose_their_ui_keywords_in_the_json_schema(self, keyword: str) -> None:
        """The JSON half on its own (the uiSchema half is in ``TestSplitKnownGaps``): no ``ui:*`` keyword reaches the validator.

        The variant holding them is neither the first nor a reference, and they sit two levels down too.
        """
        variants = [
            {"type": "integer"},
            {"$ref": "#/$defs/Box"},
            {
                "type": "object",
                "ui:title": "Free form",
                "properties": {"text": {"type": "string", "ui:widget": "textarea"}},
            },
            {"type": "array", "items": {"type": "string", "ui:widget": "color"}},
        ]
        schema = {
            "$defs": {"Box": {"type": "object", "ui:field": "box"}},
            "properties": {"first": {"type": "string"}, "choice": {keyword: variants, "ui:help": "pick one"}},
        }

        json_schema, _ = SchemaSplitter.split(schema)

        assert json_schema == {
            "$defs": {"Box": {"type": "object"}},
            "properties": {
                "first": {"type": "string"},
                "choice": {
                    keyword: [
                        {"type": "integer"},
                        {"$ref": "#/$defs/Box"},
                        {"type": "object", "properties": {"text": {"type": "string"}}},
                        {"type": "array", "items": {"type": "string"}},
                    ]
                },
            },
        }


@pytest.mark.edge_case
class TestSplitLeavesDataAndNamesAlone:
    """Only schema keywords are ``ui:*`` keywords: data and property names that look like them are not."""

    def test_a_ui_key_inside_data_is_data(self) -> None:
        """``default``, ``examples``, ``const`` and ``enum`` hold values, which no split may edit."""
        data = {"ui:theme": "dark", "properties": {"q": {"ui:y": 2}}, "items": {"ui:z": 3}}
        schema = {
            "default": data,
            "examples": [data],
            "$defs": {"Box": {"default": data, "properties": {"a": {"const": data, "ui:widget": "w"}}}},
            "properties": {
                "settings": {"type": "object", "default": data, "enum": [data], "ui:widget": "json"},
                "box": {"$ref": "#/$defs/Box"},
            },
        }

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert json_schema == {
            "default": data,
            "examples": [data],
            "$defs": {"Box": {"default": data, "properties": {"a": {"const": data}}}},
            "properties": {
                "settings": {"type": "object", "default": data, "enum": [data]},
                "box": {"$ref": "#/$defs/Box"},
            },
        }
        assert ui_schema == {"settings": {"ui:widget": "json"}, "box": {"a": {"ui:widget": "w"}}}

    def test_a_property_named_like_a_keyword_is_a_property(self) -> None:
        """A field called ``items``, ``properties``, ``oneOf`` or ``ui:mode`` is split like any other field."""
        schema = {
            "type": "object",
            "properties": {
                "items": {"type": "string", "ui:widget": "a"},
                "properties": {"type": "object", "properties": {"properties": {"type": "string", "ui:widget": "b"}}},
                "oneOf": {"type": "string", "ui:widget": "c"},
                "$ref": {"type": "string", "ui:widget": "d"},
                "ui:mode": {"type": "string", "ui:widget": "e"},
            },
        }

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert json_schema == {
            "type": "object",
            "properties": {
                "items": {"type": "string"},
                "properties": {"type": "object", "properties": {"properties": {"type": "string"}}},
                "oneOf": {"type": "string"},
                "$ref": {"type": "string"},
                "ui:mode": {"type": "string"},
            },
        }
        assert ui_schema == {
            "items": {"ui:widget": "a"},
            "properties": {"properties": {"ui:widget": "b"}},
            "oneOf": {"ui:widget": "c"},
            "$ref": {"ui:widget": "d"},
            "ui:mode": {"ui:widget": "e"},
        }


@pytest.mark.property
@pytest.mark.timeout(60)
class TestSplitProperties:
    """The two invariants over generated schemas.

    Generating nested schemas is the slow part, so these two carry their own timeout and no per-example
    deadline: on a loaded runner the second one alone passes the suite's default of ten seconds.
    """

    @given(schema=Schemas.nodes())
    @settings(max_examples=300, deadline=None)
    def test_nested_properties_and_items_split_exactly(self, schema: dict[str, Any]) -> None:
        """Compared with an independent reading: strip every ``ui:*`` for one half, collect them by name for the other."""
        before = copy.deepcopy(schema)

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert json_schema == Schemas.without_ui(schema)
        assert ui_schema == Schemas.ui_of(schema)
        assert schema == before

    @given(
        root=Schemas.nodes(),
        definitions=st.dictionaries(st.sampled_from(["A", "B", "C"]), Schemas.nodes(), max_size=3),
        variants=st.lists(Schemas.nodes(), max_size=3),
        keyword=st.sampled_from(["allOf", "oneOf", "anyOf"]),
        branches=st.dictionaries(st.sampled_from(["if", "then", "else"]), Schemas.nodes(), max_size=3),
    )
    @settings(max_examples=200, deadline=None)
    def test_the_json_schema_is_the_input_minus_every_ui_keyword(
        self,
        root: dict[str, Any],
        definitions: dict[str, Any],
        variants: list[dict[str, Any]],
        keyword: str,
        branches: dict[str, Any],
    ) -> None:
        """Definitions, combinators and conditionals at the root: nothing but ``ui:*`` is lost, and no ``ui:*`` is left."""
        schema = {**root, "$defs": definitions, keyword: variants, **branches}

        json_schema, _ = SchemaSplitter.split(schema)

        assert json_schema == Schemas.without_ui(schema)


@pytest.mark.regression
class TestSplitKnownGaps:
    """Schemas pydantic and module authors really write, which the split got wrong; the ``xfail`` ones still do."""

    def test_a_self_referencing_model_is_split(self) -> None:
        schema = Tree.model_json_schema()

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert json_schema == Schemas.without_ui(schema)
        assert ui_schema["root"]["label"] == {"ui:widget": "text"}

    def test_a_self_referencing_root_model_is_split(self) -> None:
        """A setup model that refers to itself is emitted as a root ``$ref`` to its own definition."""
        schema = TreeNode.model_json_schema()

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert schema["$ref"] == "#/$defs/TreeNode"
        assert json_schema == Schemas.without_ui(schema)
        assert ui_schema["label"] == {"ui:widget": "text"}

    @pytest.mark.parametrize("keyword", ["oneOf", "anyOf"])
    def test_an_inline_variant_of_a_property_keeps_its_ui_keywords(self, keyword: str) -> None:
        """The same variants at the root are mirrored with their keywords (``TestSplit``)."""
        schema = {
            "properties": {"choice": {keyword: [{"type": "integer"}, {"type": "string", "ui:widget": "textarea"}]}}
        }

        _, ui_schema = SchemaSplitter.split(schema)

        assert ui_schema == {"choice": {keyword: [{}, {"ui:widget": "textarea"}]}}

    @pytest.mark.parametrize(
        ("schema", "ui_schema"),
        [
            (
                {"oneOf": [{"type": "string"}, False, {"type": "integer", "ui:widget": "updown"}]},
                {"oneOf": [{}, {}, {"ui:widget": "updown"}]},
            ),
            (
                {
                    "$defs": {"Box": {"ui:field": "box"}},
                    "properties": {"either": {"anyOf": [{"type": "string"}, True, {"$ref": "#/$defs/Box"}]}},
                },
                {"either": {"anyOf": [{}, {}, {"ui:field": "box"}]}},
            ),
        ],
        ids=["root", "property"],
    )
    def test_a_variant_keeps_its_position_behind_a_boolean_schema(
        self, schema: dict[str, Any], ui_schema: dict[str, Any]
    ) -> None:
        """react-jsonschema-form reads the uiSchema of variant ``n`` at index ``n`` of the mirrored list."""
        assert SchemaSplitter.split(schema)[1] == ui_schema

    @pytest.mark.parametrize(
        "prop",
        [
            {"type": "object", "allOf": [{"properties": {"deep": {"type": "string", "ui:widget": "text"}}}]},
            {
                "type": "object",
                "if": {"properties": {"mode": {"const": 1}}},
                "then": {"properties": {"deep": {"type": "string", "ui:widget": "text"}}},
            },
            {"type": "object", "additionalProperties": {"type": "string", "ui:widget": "text"}},
            {"type": "array", "prefixItems": [{"type": "integer"}, {"type": "string", "ui:widget": "text"}]},
        ],
        ids=["allOf", "if-then", "additionalProperties", "prefixItems"],
    )
    def test_no_ui_keyword_is_left_in_the_json_schema_below_a_property(self, prop: dict[str, Any]) -> None:
        schema = {"type": "object", "properties": {"first": {"type": "string"}, "section": prop}}

        json_schema, _ = SchemaSplitter.split(schema)

        assert Schemas.ui_keys(json_schema) == []
        assert json_schema == Schemas.without_ui(schema)

    @pytest.mark.parametrize(
        "keyword",
        [
            {"additionalProperties": {"type": "string", "ui:widget": "text"}},
            {"patternProperties": {"^x-": {"type": "string", "ui:widget": "text"}}},
            {"prefixItems": [{"type": "integer"}, {"type": "string", "ui:widget": "text"}]},
        ],
        ids=["additionalProperties", "patternProperties", "prefixItems"],
    )
    def test_no_ui_keyword_is_left_in_the_json_schema_under_a_root_keyword(self, keyword: dict[str, Any]) -> None:
        schema = {"type": "object", "properties": {"first": {"type": "string"}}, **keyword}

        json_schema, _ = SchemaSplitter.split(schema)

        assert Schemas.ui_keys(json_schema) == []

    def test_the_ui_of_additional_properties_and_prefix_items_is_mirrored_at_the_root(self) -> None:
        schema = {
            "type": "object",
            "additionalProperties": {"type": "string", "ui:widget": "text"},
            "prefixItems": [{"type": "integer"}, True, {"type": "string", "ui:widget": "text"}],
        }

        json_schema, ui_schema = SchemaSplitter.split(schema)

        assert ui_schema == {
            "additionalProperties": {"ui:widget": "text"},
            "prefixItems": [{}, {}, {"ui:widget": "text"}],
        }
        assert json_schema == Schemas.without_ui(schema)

    def test_pattern_properties_are_stripped_below_a_property_and_inside_a_definition(self) -> None:
        pattern = {"patternProperties": {"^x-": {"type": "string", "ui:widget": "text"}}}
        schema = {"$defs": {"Bag": {"type": "object", **pattern}}, "properties": {"bag": {"type": "object", **pattern}}}

        json_schema, _ = SchemaSplitter.split(schema)

        assert Schemas.ui_keys(json_schema) == []
        assert json_schema == Schemas.without_ui(schema)

    def test_a_property_wrapping_its_reference_in_allof_gets_the_definition_ui(self) -> None:
        """``allOf: [{"$ref": ...}]`` is how a described reference is written by pydantic before 2.9 and by hand."""
        schema = {
            "$defs": {"Box": {"ui:order": ["a"], "properties": {"a": {"type": "string", "ui:widget": "w"}}}},
            "properties": {
                "direct": {"$ref": "#/$defs/Box"},
                "wrapped": {"allOf": [{"$ref": "#/$defs/Box"}], "description": "A box"},
            },
        }

        _, ui_schema = SchemaSplitter.split(schema)

        assert ui_schema["direct"] == {"ui:order": ["a"], "a": {"ui:widget": "w"}}
        assert ui_schema["wrapped"] == ui_schema["direct"]
