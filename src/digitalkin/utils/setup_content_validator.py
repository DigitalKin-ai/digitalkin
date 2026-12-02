"""Validate a setup's ``content`` against a module's config-setup JSON schema.

The archetype/module owns the schema (its ``SetupModel``); over the wire we only get the JSON
schema. This compiles a throwaway Pydantic model from that schema — resolving ``$ref``/``$defs``,
nesting objects, typing array elements, closing enumerations and honouring nullability/constraints
— and validates the content, so a caller (e.g. an LLM driving ``kins_manager.update``) that forgets
a required field, sends a wrong-typed one, an out-of-enum value, a null on a typed field or an
undeclared key gets a correctable error *before* the write instead of breaking the setup.
"""

from __future__ import annotations

import re
from typing import Annotated, Any, ClassVar, Literal, Union, get_origin

from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field, ValidationError, create_model

from digitalkin.logger import logger


class SetupContentValidator:
    """Compile a Pydantic model from a config-setup JSON schema and validate content against it.

    Mirrors the schema's own strictness rather than a loose superset: objects reject non-objects,
    arrays type their elements, ``enum``/``const`` become closed ``Literal`` choices, a field is
    nullable only when the schema says so, undeclared keys are forbidden unless
    ``additionalProperties`` is ``true``, scalars are validated in strict mode (no ``"2"``→number or
    ``true``→number coercion), strings reject control characters, and numeric/array/string
    constraints are enforced. An empty schema is a no-op; the module's own ``ConfigSetupModule``
    stays the authoritative check.
    """

    _JSON_TO_PY: ClassVar[dict[str, Any]] = {
        "string": str,
        "integer": int,
        "number": float,
        "boolean": bool,
        "array": list,
        "object": dict,
        "null": type(None),
    }
    _STRICT_SCALARS: ClassVar[tuple[type, ...]] = (int, float, bool)
    _FIRST_PRINTABLE: ClassVar[int] = 0x20  # code points below this are C0 control characters.
    _LAST_BMP: ClassVar[int] = 0xFFFF  # code points above this are astral (non-BMP, e.g. emoji).
    _OUTPUT_FORMAT_SPEC_KEY: ClassVar[str] = "output_format_spec"
    _OUTPUT_FORMAT_SPEC_MAX: ClassVar[int] = 4096  # at or past this the written setup is unusable.
    _DOCUMENTATION_MAX: ClassVar[int] = 300  # the protocol's max_len on setup documentation.
    _NUMERIC_CONSTRAINTS: ClassVar[dict[str, str]] = {
        "minimum": "ge",
        "maximum": "le",
        "exclusiveMinimum": "gt",
        "exclusiveMaximum": "lt",
        "multipleOf": "multiple_of",
    }
    _STRING_CONSTRAINTS: ClassVar[dict[str, str]] = {
        "minLength": "min_length",
        "maxLength": "max_length",
        "pattern": "pattern",
    }
    _ARRAY_CONSTRAINTS: ClassVar[dict[str, str]] = {
        "minItems": "min_length",
        "maxItems": "max_length",
    }
    _OBJECT_CONSTRAINTS: ClassVar[dict[str, str]] = {
        "minProperties": "min_length",
        "maxProperties": "max_length",
    }

    @classmethod
    def reject_control_chars(cls, value: str) -> str:
        """Refuse C0 control characters (except tab/newline/carriage-return) in a string.

        Returns:
            The value unchanged when clean.

        Raises:
            ValueError: The string carries a control character (e.g. a NUL byte or ANSI escape),
                which downstream consumers persist verbatim and mis-render.
        """
        if any(ord(char) < cls._FIRST_PRINTABLE and char not in "\t\n\r" for char in value):
            msg = "string must not contain control characters (e.g. NUL, ANSI escape)"
            raise ValueError(msg)
        return value

    @classmethod
    def whole_float_to_int(cls, value: Any) -> Any:
        """Read a whole float as the integer it stands for; any other value is left to the strict check.

        A module's model accepts ``5.0`` for an integer field, so the check does too.

        Returns:
            ``int(value)`` for a whole float, else the value unchanged.
        """
        if isinstance(value, float) and value.is_integer():
            # TODO(validate): SETUP-CONTENT-WHOLE-FLOAT an update writing 5.0 in an integer field is accepted
            logger.debug("[VALIDATE SETUP-CONTENT-WHOLE-FLOAT] %r read as an integer", value)
            return int(value)
        return value

    @classmethod
    def reject_unsafe_keys(cls, content: dict[str, Any]) -> dict[str, Any]:
        """Refuse content keys carrying characters persistence silently drops or mangles.

        The schema check validates values, but object KEYS bypass it and reach storage verbatim,
        where a non-BMP character (astral plane, e.g. the emoji U+1F525) or a C0 control character
        is stripped — so the key read back differs from the key written, with ``success:true`` and
        no diagnostic. Reject up front, naming the offending key, rather than mutate in silence.
        Recurses through nested objects and arrays.

        Args:
            content: The setup ``content`` about to be written.

        Returns:
            The content unchanged when every key (at any depth) is safe.

        Raises:
            ValueError: A key carries a C0 control character or a non-BMP character.
        """
        stack: list[tuple[str, Any]] = [("", content)]
        while stack:
            path, node = stack.pop()
            if isinstance(node, dict):
                for key, value in node.items():
                    where = f"{path}.{key}" if path else key
                    if any(
                        ord(ch) > cls._LAST_BMP or (ord(ch) < cls._FIRST_PRINTABLE and ch not in "\t\n\r") for ch in key
                    ):
                        msg = (
                            f"content key {where!r} must not contain control or non-BMP characters "
                            "(e.g. emoji): they are silently dropped on write"
                        )
                        raise ValueError(msg)
                    stack.append((where, value))
            elif isinstance(node, list):
                stack.extend((path, item) for item in node)
        return content

    @classmethod
    def reject_escaped_text(cls, value: Any) -> Any:
        r"""Refuse a text whose line breaks and accents were written out as escape sequences.

        A model sometimes escapes a text a second time inside its tool call: the value then holds
        the characters ``\\n`` and ``\\u00e9`` instead of a line break and an ``é``, and is stored
        that way with ``success:true``. Such a text is all ASCII, has no real line break, and holds
        a ``\\uXXXX`` sequence or at least two ``\\n``; one ``\\n`` (a Windows path, a regex) is left
        alone. Recurses through nested objects and arrays.

        Args:
            value: A text, or the content (or part of it) about to be written.

        Returns:
            The value unchanged when no text looks escaped twice.

        Raises:
            ValueError: A text looks escaped twice; the message names its path.
        """
        stack: list[tuple[str, Any]] = [("", value)]
        while stack:
            path, node = stack.pop()
            if isinstance(node, dict):
                stack.extend((f"{path}.{key}" if path else key, item) for key, item in node.items())
            elif isinstance(node, list):
                stack.extend((f"{path}[{index}]", item) for index, item in enumerate(node))
            elif (
                isinstance(node, str)
                and node.isascii()
                and "\n" not in node
                and (re.search(r"\\u[0-9a-fA-F]{4}", node) or node.count("\\n") > 1)
            ):
                # TODO(validate): ESCAPED-TEXT-REFUSED a model that escaped a text twice resends it as plain text
                logger.warning("[VALIDATE ESCAPED-TEXT-REFUSED] Escaped text refused at %r: %s", path, node[:200])
                msg = (
                    f"the text at {path!r} holds escape sequences written out as characters (\\n, \\u00e9) "
                    "instead of real line breaks and accents: send the text itself, not an escaped copy of it; if the "
                    "backslashes are meant (code, a Windows path, a regex), resend with literal_escapes=true"
                    if path
                    else "the text holds escape sequences written out as characters (\\n, \\u00e9) instead of "
                    "real line breaks and accents: send the text itself, not an escaped copy of it; if the backslashes "
                    "are meant (code, a Windows path, a regex), resend with literal_escapes=true"
                )
                raise ValueError(msg)
        return value

    @classmethod
    def reject_oversized_output_format_spec(cls, content: dict[str, Any]) -> dict[str, Any]:
        """Refuse an ``output_format_spec`` that reaches the length the setup cannot carry.

        The write itself succeeds, so the breakage surfaces later as an unusable setup with no
        diagnostic pointing back at the field. Reject up front, naming the path and the actual
        size. Recurses through nested objects and arrays; a non-string value is left to the
        schema check, which owns typing.

        Args:
            content: The setup ``content`` about to be written.

        Returns:
            The content unchanged when every ``output_format_spec`` fits.

        Raises:
            ValueError: An ``output_format_spec`` string is at or over the limit.
        """
        stack: list[tuple[str, Any]] = [("", content)]
        while stack:
            path, node = stack.pop()
            if isinstance(node, dict):
                for key, value in node.items():
                    where = f"{path}.{key}" if path else key
                    if (
                        key == cls._OUTPUT_FORMAT_SPEC_KEY
                        and isinstance(value, str)
                        and len(value) >= cls._OUTPUT_FORMAT_SPEC_MAX
                    ):
                        msg = (
                            f"content field {where!r} is {len(value)} characters; it must stay under "
                            f"{cls._OUTPUT_FORMAT_SPEC_MAX} or the setup breaks"
                        )
                        raise ValueError(msg)
                    stack.append((where, value))
            elif isinstance(node, list):
                stack.extend((path, item) for item in node)
        return content

    @classmethod
    def reject_oversized_documentation(cls, documentation: str) -> None:
        """Refuse a setup documentation longer than the protocol carries.

        ``documentation`` is ``max_len: 300`` on the setup requests, versions and registry
        summaries. Reject before the write, with the actual size, rather than leave the backend
        to refuse it with an error that names neither the field nor the limit.

        Args:
            documentation: The documentation about to be written.

        Raises:
            ValueError: It is over 300 characters.
        """
        if len(documentation) > cls._DOCUMENTATION_MAX:
            logger.info("oversized documentation refused: %d characters", len(documentation))
            msg = f"documentation is {len(documentation)} characters; the protocol caps it at {cls._DOCUMENTATION_MAX}"
            raise ValueError(msg)

    @classmethod
    def validate(cls, content: dict[str, Any], schema: dict[str, Any]) -> None:
        """Validate ``content`` against ``schema``.

        Args:
            content: The setup ``content`` the caller wants to write.
            schema: The module's config-setup JSON schema (``{}`` / no ``properties`` skips).

        Raises:
            ValueError: The content violates the schema (missing/wrong-typed/out-of-enum/null/extra
                field), with a concise per-field message the caller can act on.
        """
        raw_defs = schema.get("$defs")
        defs: dict[str, Any] = raw_defs if isinstance(raw_defs, dict) else {}
        model = cls._build_model(schema, defs, frozenset())
        if model is None:
            return
        try:
            model.model_validate(content)
        except ValidationError as error:
            detail = "; ".join(f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in error.errors())
            msg = f"invalid content for this setup's schema: {detail}"
            raise ValueError(msg) from error

    @classmethod
    def _build_model(
        cls, obj_schema: dict[str, Any], defs: dict[str, Any], seen: frozenset[str]
    ) -> type[BaseModel] | None:
        """Build a Pydantic model from an object schema's ``properties`` (``None`` if it has none).

        Returns:
            The compiled model, or ``None`` when the schema declares no usable properties.
        """
        properties = obj_schema.get("properties")
        if not isinstance(properties, dict) or not properties:
            return None
        required = set(obj_schema.get("required", []))
        fields: dict[str, Any] = {}
        for index, (name, prop) in enumerate(properties.items()):
            # create_model cannot name a key such as ``ui-theme``, ``_private`` or ``model_config``: alias it.
            plain = name.isidentifier() and not name.startswith(("_", "model_"))
            if not plain:
                # TODO(validate): SETUP-CONTENT-ALIASED-KEY a key create_model cannot name is validated, not refused
                logger.info("[VALIDATE SETUP-CONTENT-ALIASED-KEY] key %r validated through an alias", name)
            fields[name if plain else f"aliased_{index}"] = cls._field(
                prop if isinstance(prop, dict) else {},
                defs,
                seen,
                required=name in required,
                alias=None if plain else name,
            )
        # Undeclared keys are refused unless the schema explicitly opts in with additionalProperties.
        extra: Literal["forbid", "ignore"] = "ignore" if obj_schema.get("additionalProperties") is True else "forbid"
        return create_model("SetupContent", __config__=ConfigDict(extra=extra), **fields)

    @classmethod
    def _field(
        cls, prop: dict[str, Any], defs: dict[str, Any], seen: frozenset[str], *, required: bool, alias: str | None
    ) -> Any:
        """Build one ``create_model`` field spec (annotation + default/constraints) from a property.

        Returns:
            A ``(annotation, default)`` or ``(annotation, FieldInfo)`` tuple for ``create_model``.
        """
        py, nullable = cls._py_type(prop, defs, seen)
        annotation = cls._decorate(py)
        # Only accept an explicit null when the schema declares the field nullable; an optional
        # field keeps default None (absence tolerated) but rejects a null value on a typed field.
        if nullable and py is not Any:
            annotation |= None
        default: Any = ... if required else None
        constraints = cls._constraints(prop)
        if alias is not None:
            constraints["alias"] = alias
        if constraints:
            return (annotation, Field(default, **constraints))
        return (annotation, default)

    @classmethod
    def _decorate(cls, py: Any) -> Any:
        """Wrap a leaf type with strict validation and control-char rejection for strings.

        Returns:
            ``Annotated`` strict scalars (str additionally control-char checked); other types verbatim.
        """
        if py is str:
            return Annotated[str, Field(strict=True), AfterValidator(cls.reject_control_chars)]
        if py is int:
            return Annotated[int, Field(strict=True), BeforeValidator(cls.whole_float_to_int)]
        if py in cls._STRICT_SCALARS:
            return Annotated[py, Field(strict=True)]
        return py

    @classmethod
    def _py_type(cls, prop: dict[str, Any], defs: dict[str, Any], seen: frozenset[str]) -> tuple[Any, bool]:
        """Map a JSON-schema property to a ``(python_type, nullable)`` pair.

        Resolves ``$ref``, closes ``enum``/``const`` to a ``Literal``, types array elements and
        nests objects and unions; ``nullable`` is true only when the schema explicitly allows null.

        Returns:
            The mapped type and whether null is an accepted value.
        """
        ref = prop.get("$ref")
        if isinstance(ref, str):
            name = ref.rsplit("/", maxsplit=1)[-1]
            if name in seen:  # break reference cycles — enforce the container type only.
                return dict, False
            target = defs.get(name)
            return cls._py_type(target, defs, seen | {name}) if isinstance(target, dict) else (Any, False)
        literal = cls._literal_type(prop)  # enum/const → closed choice.
        if literal is not None:
            return literal
        for combinator in ("anyOf", "oneOf"):
            branches = prop.get(combinator)
            if isinstance(branches, list):
                return cls._union_type(prop, branches, defs, seen)
        json_type = prop.get("type")
        nullable = False
        if isinstance(json_type, list):
            nullable = "null" in json_type
            json_type = next((candidate for candidate in json_type if candidate != "null"), None)
        if json_type == "object":
            base: Any = cls._build_model(prop, defs, seen) or cls._mapping_type(prop, defs, seen)
        elif json_type == "array":
            base = cls._list_type(prop, defs, seen)
        else:
            base = cls._JSON_TO_PY.get(json_type, Any) if isinstance(json_type, str) else Any
        return base, nullable

    @classmethod
    def _union_type(
        cls, prop: dict[str, Any], branches: list[Any], defs: dict[str, Any], seen: frozenset[str]
    ) -> tuple[Any, bool]:
        """Type an ``anyOf``/``oneOf`` by every non-null branch, a ``null`` branch making it nullable.

        With a ``discriminator`` whose tag every branch declares as a ``const``, the content is
        validated against the branch its tag names only (an unknown or missing tag is refused);
        otherwise against every branch, the first that fits winning.

        Returns:
            The branch type (a union when several) and whether null is an accepted value.
        """
        typed = [cls._py_type(b, defs, seen) for b in branches if isinstance(b, dict) and b.get("type") != "null"]
        nullable = any(isinstance(b, dict) and b.get("type") == "null" for b in branches)
        nullable = nullable or any(inner_null for _, inner_null in typed)
        if len(typed) <= 1:
            return (typed[0][0] if typed else Any), nullable
        members = tuple(cls._decorate(inner) for inner, _ in typed)
        discriminator = prop.get("discriminator")
        tag = discriminator.get("propertyName") if isinstance(discriminator, dict) else None
        tagged = isinstance(tag, str) and all(
            isinstance(m, type)
            and issubclass(m, BaseModel)
            and tag in m.model_fields
            and get_origin(m.model_fields[tag].annotation) is Literal
            for m in members
        )
        # TODO(validate): SETUP-CONTENT-UNION an update enabling workflow/team passes, a wrong branch is refused
        logger.info(
            "[VALIDATE SETUP-CONTENT-UNION] %d-branch union validated %s",
            len(members),
            f"by its {tag!r} tag" if tagged else "against every branch",
        )
        union = Union[members]  # type: ignore[valid-type]  # ruff: ignore[non-pep604-annotation-union]
        return (Annotated[union, Field(discriminator=tag)] if tagged else union), nullable

    @classmethod
    def _mapping_type(cls, prop: dict[str, Any], defs: dict[str, Any], seen: frozenset[str]) -> Any:
        """Type a property-less object by its ``additionalProperties`` value schema; else ``dict``.

        A ``{"type": "object", "additionalProperties": {"type": "boolean"}}`` (e.g. tool ``triggers``)
        becomes ``dict[str, bool]`` so a string value is refused, instead of a bare ``dict`` that lets
        anything through.

        Returns:
            ``dict[str, value]`` when ``additionalProperties`` types the values, else ``dict``.
        """
        additional = prop.get("additionalProperties")
        if not isinstance(additional, dict) or not additional:
            return dict
        value, value_nullable = cls._py_type(additional, defs, seen)
        if value is Any:
            return dict
        value = cls._decorate(value)
        if value_nullable:
            value |= None
        return dict[str, value]  # type: ignore[valid-type]

    @classmethod
    def _literal_type(cls, prop: dict[str, Any]) -> tuple[Any, bool] | None:
        """Turn an ``enum``/``const`` property into a ``(Literal[...], nullable)`` pair.

        Returns:
            The ``Literal`` of the hashable non-null values and whether null is allowed, or ``None``
            when the property is not an enumeration (or carries no usable literal values).
        """
        enum = prop.get("enum")
        values = enum if isinstance(enum, list) else ([prop["const"]] if "const" in prop else None)
        if not values:
            return None
        nullable = None in values
        # The Struct carrying the schema turns every number into a float: 1.0 stands for 1.
        usable = [int(v) if isinstance(v, float) and v.is_integer() else v for v in values if v is not None]
        # Keeping only part of the values would refuse the others: close the choice only when all fit a Literal.
        if not usable or not all(isinstance(v, (str, int)) for v in usable):  # bool ⊂ int; all hashable.
            return None
        return Literal[tuple(usable)], nullable

    @classmethod
    def _list_type(cls, prop: dict[str, Any], defs: dict[str, Any], seen: frozenset[str]) -> Any:
        """Parameterise an array by its declared element type; bare ``list`` when unknown.

        Returns:
            ``list[element]`` when ``items`` types the element, else ``list``.
        """
        items = prop.get("items")
        if not isinstance(items, dict) or not items:
            return list
        element, element_nullable = cls._py_type(items, defs, seen)
        if element is Any:
            return list
        element = cls._decorate(element)  # array elements are strict and control-char checked too.
        return list[element | None] if element_nullable else list[element]  # type: ignore[valid-type]

    @classmethod
    def _constraints(cls, prop: dict[str, Any]) -> dict[str, Any]:
        """Extract enforceable numeric/string/array constraints declared on a property.

        Covers numeric bounds (once a ``maximum`` is declared), array/object cardinality (once
        ``minItems``/``minProperties`` is declared) and string length/pattern (once a
        ``pattern`` is declared).

        Returns:
            ``Field`` keyword arguments for the constraints the schema declares (empty if none).
        """
        constraints: dict[str, Any] = {}
        for schema_key, field_key in cls._NUMERIC_CONSTRAINTS.items():
            value = prop.get(schema_key)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                constraints[field_key] = value
        length_constraints = {**cls._STRING_CONSTRAINTS, **cls._ARRAY_CONSTRAINTS, **cls._OBJECT_CONSTRAINTS}
        for schema_key, field_key in length_constraints.items():
            value = prop.get(schema_key)
            if isinstance(value, float) and value.is_integer():
                # TODO(validate): SETUP-CONTENT-WIRE-BOUNDS a bound shipped as a float (maxItems 1.0) is enforced
                logger.debug("[VALIDATE SETUP-CONTENT-WIRE-BOUNDS] %s %r read as an integer", schema_key, value)
                value = int(value)  # the Struct carrying the schema turns every number into a float.
            expected = str if field_key == "pattern" else int
            if isinstance(value, expected) and not isinstance(value, bool):
                constraints[field_key] = value
        return constraints
