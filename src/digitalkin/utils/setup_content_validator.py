"""Validate a setup's ``content`` against a module's config-setup JSON schema.

The archetype/module owns the schema (its ``SetupModel``); over the wire we only get the JSON
schema. This compiles a throwaway Pydantic model from that schema — resolving ``$ref``/``$defs``,
nesting objects, typing array elements, closing enumerations and honouring nullability/constraints
— and validates the content, so a caller (e.g. an LLM driving ``kins_manager.update``) that forgets
a required field, sends a wrong-typed one, an out-of-enum value, a null on a typed field or an
undeclared key gets a correctable error *before* the write instead of breaking the setup.
"""

from __future__ import annotations

import math
import re
from functools import partial
from typing import Annotated, Any, ClassVar, Literal, Union, cast, get_args, get_origin

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    Tag,
    ValidationError,
    create_model,
    model_validator,
)
from pydantic_core import PydanticCustomError, SchemaError, SchemaValidator, core_schema

from digitalkin.logger import logger


class SetupContentValidator:
    """Compile a Pydantic model from a config-setup JSON schema and validate content against it.

    Mirrors the schema's own strictness rather than a loose superset: objects reject non-objects,
    arrays type their elements, ``enum``/``const`` become closed ``Literal`` choices (a boolean and a
    number never stand for each other), every ``anyOf``/``oneOf`` branch and every listed type is
    accepted, a field is nullable only when the schema says so, undeclared keys are forbidden unless
    ``additionalProperties`` is ``true`` or a schema they must match, scalars are validated in strict
    mode (no ``"2"``→number or ``true``→number coercion), strings reject control characters, and
    numeric/array/string constraints are enforced on the type they apply to, wherever the schema
    declares them (property, union branch, ``items``, ``$ref`` target, ``additionalProperties``). An
    empty schema is a no-op; the module's own ``ConfigSetupModule`` stays the authoritative check.
    """

    _JSON_TO_PY: ClassVar[dict[str, Any]] = {
        "string": str,
        "integer": int,
        "number": float,
        "boolean": bool,
        "null": type(None),
    }
    _STRICT_SCALARS: ClassVar[tuple[type, ...]] = (int, float, bool)
    _FIRST_PRINTABLE: ClassVar[int] = 0x20  # code points below this are C0 control characters.
    _LAST_BMP: ClassVar[int] = 0xFFFF  # code points above this are astral (non-BMP, e.g. emoji).
    _OUTPUT_FORMAT_SPEC_KEY: ClassVar[str] = "output_format_spec"
    _OUTPUT_FORMAT_SPEC_MAX: ClassVar[int] = 4096  # at or past this the written setup is unusable.
    _DOCUMENTATION_MAX: ClassVar[int] = 300  # the protocol's max_len on setup documentation.
    # The JSON-schema keywords each JSON type enforces, as pydantic ``Field`` keywords.
    _CONSTRAINTS: ClassVar[dict[str, dict[str, str]]] = {
        "integer": {
            "minimum": "ge",
            "maximum": "le",
            "exclusiveMinimum": "gt",
            "exclusiveMaximum": "lt",
            "multipleOf": "multiple_of",
        },
        "number": {
            "minimum": "ge",
            "maximum": "le",
            "exclusiveMinimum": "gt",
            "exclusiveMaximum": "lt",
            "multipleOf": "multiple_of",
        },
        "string": {"minLength": "min_length", "maxLength": "max_length", "pattern": "pattern"},
        "array": {"minItems": "min_length", "maxItems": "max_length"},
        "object": {"minProperties": "min_length", "maxProperties": "max_length"},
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
                    # Tab, LF and CR are refused too: the value rule's exemption does not hold for a key.
                    if any(ord(ch) > cls._LAST_BMP or ord(ch) < cls._FIRST_PRINTABLE for ch in key):
                        # TODO(validate): UNSAFE-KEY-REFUSED a key holding a tab, LF or CR is refused, not stored
                        logger.warning("[VALIDATE UNSAFE-KEY-REFUSED] Unsafe content key refused: %r", where)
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
                logger.warning("[VALIDATE ESCAPED-TEXT-REFUSED] Escaped text refused at %r (%d chars)", path, len(node))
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
    def reject_non_finite_numbers(cls, content: dict[str, Any]) -> dict[str, Any]:
        """Refuse a NaN or infinite number, which JSON cannot hold.

        A protobuf Struct carries one, so the backend stores the write, but the answer cannot be
        read back (``MessageToDict`` refuses it): the caller is told a stored write failed, and a
        retry stores it twice. Recurses through nested objects and arrays.

        Args:
            content: The setup ``content`` about to be written.

        Returns:
            The content unchanged when every number is finite.

        Raises:
            ValueError: A number is NaN or infinite; the message names its path.
        """
        stack: list[tuple[str, Any]] = [("", content)]
        while stack:
            path, node = stack.pop()
            if isinstance(node, dict):
                stack.extend((f"{path}.{key}" if path else str(key), item) for key, item in node.items())
            elif isinstance(node, (list, tuple)):
                stack.extend((f"{path}[{index}]", item) for index, item in enumerate(node))
            elif isinstance(node, float) and not math.isfinite(node):
                # TODO(validate): SETUP-NON-FINITE-REFUSED a NaN/infinite content number is refused before the write
                logger.warning("[VALIDATE SETUP-NON-FINITE-REFUSED] Non-finite number refused at %r: %s", path, node)
                msg = f"content value {path!r} is {node}: JSON has no NaN or infinite number"
                raise ValueError(msg)
        return content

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
            ValueError: An ``output_format_spec`` string is 4096 characters or longer.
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
                field, a bound, a pattern, a control character), with a concise per-field message the caller can
                act on.
        """
        raw_defs = schema.get("$defs")
        defs: dict[str, Any] = raw_defs if isinstance(raw_defs, dict) else {}
        model = cls._build_model(schema, defs, frozenset(), "")
        if model is None:
            return
        try:
            model.model_validate(content)
        except ValidationError as error:
            detail = "; ".join(
                f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" if e["loc"] else e["msg"] for e in error.errors()
            )
            msg = f"invalid content for this setup's schema: {detail}"
            raise ValueError(msg) from error

    @classmethod
    def _build_model(  # ruff: ignore[complex-structure]
        cls, obj_schema: dict[str, Any], defs: dict[str, Any], seen: frozenset[str], field: str
    ) -> type[BaseModel] | None:
        """Build a Pydantic model from an object schema's ``properties`` (``None`` if it has none).

        Each property is a field read by its JSON key (an alias), so a key that is no identifier or
        that pydantic reserves (``api-key``, ``model_config``, ``_internal``) is declared like any
        other. An optional field defaults to ``None``: absence is tolerated, an explicit null only
        where the schema allows it. Undeclared keys are refused unless ``additionalProperties`` is
        ``true`` or a schema, which then types them.

        Args:
            obj_schema: The object schema.
            defs: The schema's ``$defs``.
            seen: The ``$defs`` names being resolved, to break reference cycles.
            field: Dotted path of the object in the content (``""`` for the root), named in logs.

        Returns:
            The compiled model, or ``None`` when the schema declares no properties.
        """
        properties = obj_schema.get("properties")
        if not isinstance(properties, dict) or not properties:
            return None
        required = set(obj_schema.get("required", []))
        # Conditional fields live under allOf[].then (ConditionalSchemaMixin): declared as optional typed fields, the
        # first definition winning, like the back does. An SDK-shaped clause also checks its ``then.required``.
        checks: list[tuple[str, list[Any], list[str]]] = []
        unchecked: list[Any] = []
        shown: dict[str, Any] = {}
        for clause in obj_schema.get("allOf") or ():
            if not isinstance(clause, dict) or not {"if", "then", "else"} & clause.keys():
                continue
            sdk = cls._sdk_condition(clause)
            if sdk is not None:
                checks.append((sdk[0], sdk[1], sdk[2].get("required", [])))
            else:
                unchecked.append(clause)
            for branch in (clause.get("then"), clause.get("else")) if sdk is None else (clause["then"],):
                branch_props = branch.get("properties") if isinstance(branch, dict) else None
                if isinstance(branch_props, dict):
                    shown |= {n: p for n, p in branch_props.items() if n not in properties and n not in shown}
        if unchecked:
            # TODO(validate): SETUP-SCHEMA-CONDITIONAL-FALLBACK a hand-written if/then/else: fields optional
            logger.info(
                "[VALIDATE SETUP-SCHEMA-CONDITIONAL-FALLBACK] %s: conditional clause not checked, its fields accepted "
                "as optional: %s",
                field or "root",
                unchecked,
            )
        if checks:
            # TODO(validate): SETUP-SCHEMA-CONDITIONAL-EXACT a then.required field is refused when missing
            logger.debug("[VALIDATE SETUP-SCHEMA-CONDITIONAL-EXACT] %s: conditions %s", field or "root", checks)
        properties = {**properties, **shown}
        fields: dict[str, Any] = {
            f"f{index}": (
                cls._py_type(prop if isinstance(prop, dict) else {}, defs, seen, f"{field}.{name}" if field else name),
                Field(... if name in required else None, alias=name),
            )
            for index, (name, prop) in enumerate(properties.items())
        }
        # TODO(validate): SETUP-SCHEMA-UNION-KEYS a declared key of any spelling (api-key, model_config) is accepted
        logger.debug("[VALIDATE SETUP-SCHEMA-UNION-KEYS] object compiled with keys %s", list(properties))
        additional = obj_schema.get("additionalProperties")
        mapping = cls._mapping_type(obj_schema, defs, seen, field)
        if mapping is not dict:
            # TODO(validate): SETUP-SCHEMA-TYPED-EXTRAS an undeclared key its additionalProperties types is accepted
            logger.debug("[VALIDATE SETUP-SCHEMA-TYPED-EXTRAS] undeclared keys typed by %s", additional)
            fields["__pydantic_extra__"] = (mapping, Field(init=False))
        extra: Literal["allow", "ignore", "forbid"] = (
            "allow"
            if mapping is not dict
            else "ignore"
            if additional is True or isinstance(additional, dict)
            else "forbid"
        )

        def _require_when_shown(_cls: Any, data: Any) -> Any:
            """Refuse a content missing a field its trigger value makes required.

            Returns:
                The content, unchanged.

            Raises:
                PydanticCustomError: A ``then.required`` field is absent.
            """
            if not isinstance(data, dict):
                return data
            missing = [
                f"'{name}' is required when '{trigger}' is {data[trigger]!r}"
                for trigger, values, names in checks
                if trigger in data and any(type(data[trigger]) is type(v) and data[trigger] == v for v in values)
                for name in names
                if name not in data
            ]
            if missing:
                code = "conditional_required"
                raise PydanticCustomError(code, "{detail}", {"detail": "; ".join(missing)})
            return data

        validators: Any = (
            {"conditional": model_validator(mode="before")(cast("Any", classmethod(_require_when_shown)))}
            if checks
            else None
        )
        return create_model(
            "SetupContent",
            __config__=ConfigDict(extra=extra),
            __validators__=validators,
            **fields,
        )

    @classmethod
    def _sdk_condition(cls, clause: dict[str, Any]) -> tuple[str, list[Any], dict[str, Any]] | None:
        """Read an ``allOf`` clause in the exact shape ``ConditionalSchemaMixin`` emits.

        Args:
            clause: An ``allOf`` member.

        Returns:
            ``(trigger, matching values, then)``, or ``None`` for any other shape (an ``else``, several triggers,
            nested conditions, ``$ref``).
        """
        cond, then = clause.get("if"), clause.get("then")
        if clause.keys() != {"if", "then"} or not isinstance(cond, dict) or not isinstance(then, dict):
            return None
        props = cond.get("properties")
        if cond.keys() != {"properties", "required"} or not isinstance(props, dict) or len(props) != 1:
            return None
        trigger, test = next(iter(props.items()))
        if cond["required"] != [trigger] or not isinstance(test, dict) or len(test) != 1:
            return None
        if "const" in test:
            values = [test["const"]]
        elif isinstance(test.get("enum"), list):
            values = test["enum"]
        else:
            return None
        then_required = then.get("required", [])
        if (
            not {"properties", "required"} >= then.keys()
            or not isinstance(then.get("properties"), dict)
            or not isinstance(then_required, list)
            or not set(then_required) <= then["properties"].keys()
        ):
            return None
        return trigger, values, then

    @classmethod
    def _py_type(  # ruff: ignore[complex-structure, too-many-return-statements, too-many-branches]
        cls, prop: dict[str, Any], defs: dict[str, Any], seen: frozenset[str], field: str
    ) -> Any:
        """Map a JSON-schema property to the type that validates it, constraints included.

        Resolves ``$ref`` and a one-member ``allOf``, closes ``enum``/``const`` to a ``Literal``, turns
        ``anyOf``/``oneOf`` and a type list into a ``Union`` of every branch (each with the property's
        own keywords), types array elements and nests objects. Scalars are strict, strings refuse
        control characters, and a constraint applies only to the JSON type it belongs to.

        Args:
            prop: The property schema.
            defs: The schema's ``$defs``.
            seen: The ``$defs`` names being resolved, to break reference cycles.
            field: Dotted path of the property in the content, named in logs.

        Returns:
            The type, admitting null only where the schema does; ``Any`` when the schema types nothing.
        """
        ref = prop.get("$ref")
        if isinstance(ref, str):
            name = ref.rsplit("/", maxsplit=1)[-1]
            if name in seen:  # break reference cycles — enforce the container type only.
                return dict
            target = defs.get(name)
            return cls._py_type(target, defs, seen | {name}, field) if isinstance(target, dict) else Any
        all_of = prop.get("allOf")
        if isinstance(all_of, list) and len(all_of) == 1 and isinstance(all_of[0], dict):
            # TODO(validate): SETUP-SCHEMA-ALLOF-REF a property written allOf: [{$ref}] is held to the referenced one
            logger.debug("[VALIDATE SETUP-SCHEMA-ALLOF-REF] allOf member %s compiled", all_of[0])
            return cls._py_type({**prop, "allOf": None, **all_of[0]}, defs, seen, field)
        literal = cls._literal_type(prop)  # enum/const → closed choice.
        if literal is not None:
            return literal
        for combinator in ("anyOf", "oneOf"):
            branches = prop.get(combinator)
            if isinstance(branches, list):
                members = tuple(
                    cls._py_type({**prop, combinator: None, **branch}, defs, seen, field)
                    for branch in branches
                    if isinstance(branch, dict)
                )
                # TODO(validate): SETUP-SCHEMA-UNION-KEYS a value of a later anyOf/oneOf branch or type is accepted
                logger.debug("[VALIDATE SETUP-SCHEMA-UNION-KEYS] %s of %d branches compiled", combinator, len(members))
                tag = prop["discriminator"].get("propertyName") if isinstance(prop.get("discriminator"), dict) else None
                models = tuple(member for member in members if member is not type(None))
                # A branch is tagged when its field read by ``tag`` is a one-string Literal (fields are keyed f<n>).
                tags = [
                    next(
                        (
                            args[0]
                            for info in model.model_fields.values()
                            if info.alias == tag and get_origin(info.annotation) is Literal
                            for args in (get_args(info.annotation),)
                            if len(args) == 1 and isinstance(args[0], str)
                        ),
                        None,
                    )
                    for model in models
                    if isinstance(tag, str) and isinstance(model, type) and issubclass(model, BaseModel)
                ]
                if len(models) > 1 and len(tags) == len(models) and None not in tags:
                    # TODO(validate): SETUP-CONTENT-UNION a tagged union is held to the branch its tag names
                    logger.debug("[VALIDATE SETUP-CONTENT-UNION] %s %s validated by its %r tag", combinator, field, tag)
                    tagged: Any = Annotated[
                        Union[  # ruff: ignore[non-pep604-annotation-union]
                            tuple(
                                Annotated[model, Tag(value)]
                                for model, value in zip(models, cast("list[str]", tags), strict=True)
                            )
                        ],
                        Discriminator(
                            lambda value: value.get(tag) if isinstance(value, dict) else None,
                            custom_error_type="union_tag",
                            custom_error_message=f"{tag!r} must be one of {', '.join(map(repr, tags))}",
                        ),
                    ]
                    return tagged if len(models) == len(members) else Union[tagged, None]  # ruff: ignore[non-pep604-annotation-union]
                return Any if not members or Any in members else Union[members]  # ruff: ignore[non-pep604-annotation-union]
        json_type = prop.get("type")
        if isinstance(json_type, list):  # a type list is the union of its types.
            branches = [{"type": listed} for listed in json_type]
            return cls._py_type({**prop, "type": None, "anyOf": branches}, defs, seen, field)
        if not isinstance(json_type, str):
            return Any
        if json_type == "object":
            model = cls._build_model(prop, defs, seen, field)
            if model is not None:
                return model
            base: Any = cls._mapping_type(prop, defs, seen, field)
        elif json_type == "array":
            base = cls._list_type(prop, defs, seen, field)
        else:
            base = cls._JSON_TO_PY.get(json_type, Any)
        constraints = cls._constraints(prop, json_type, field)
        if base is str:
            return Annotated[str, Field(strict=True, **constraints), AfterValidator(cls.reject_control_chars)]
        if base is int:
            return Annotated[int, Field(strict=True, **constraints), BeforeValidator(cls.whole_float_to_int)]
        if base in cls._STRICT_SCALARS:
            return Annotated[base, Field(strict=True, **constraints)]
        return Annotated[base, Field(**constraints)] if constraints else base

    @classmethod
    def _mapping_type(cls, prop: dict[str, Any], defs: dict[str, Any], seen: frozenset[str], field: str) -> Any:
        """Type an object's values by its ``additionalProperties`` value schema; else ``dict``.

        A ``{"type": "object", "additionalProperties": {"type": "boolean"}}`` (e.g. tool ``triggers``)
        becomes ``dict[str, bool]`` so a string value is refused, instead of a bare ``dict`` that lets
        anything through.

        Returns:
            ``dict[str, value]`` when ``additionalProperties`` types the values, else ``dict``.
        """
        additional = prop.get("additionalProperties")
        if not isinstance(additional, dict) or not additional:
            return dict
        value = cls._py_type(additional, defs, seen, field)
        return dict if value is Any else dict[str, value]  # type: ignore[valid-type]

    @classmethod
    def _literal_type(cls, prop: dict[str, Any]) -> Any:
        """Turn an ``enum``/``const`` property into a closed ``Literal`` choice.

        A whole float (a Struct carries ``1`` as ``1.0``) is read back as an int, a fractional one
        is kept, and null is a member when listed. Python holds ``True == 1``, so a guard keeps a
        boolean from matching a number member and a number from matching a boolean one.

        Returns:
            The guarded ``Literal`` of the members, or ``None`` when the property is not an enumeration
            or lists a member that is no scalar.
        """
        enum = prop.get("enum")
        values = enum if isinstance(enum, list) else ([prop["const"]] if "const" in prop else None)
        # Keeping only part of the values would refuse the others: close the choice only when all are scalars.
        if not values or not all(v is None or isinstance(v, (str, int, float)) for v in values):  # all hashable.
            return None
        usable = tuple(int(v) if isinstance(v, float) and v.is_integer() else v for v in values)
        # TODO(validate): SETUP-SCHEMA-NUMBER-ENUM a numeric enum stays closed past a Struct, fractional members kept
        logger.debug("[VALIDATE SETUP-SCHEMA-NUMBER-ENUM] closed choice %r compiled", usable)
        return Annotated[Literal[usable], BeforeValidator(partial(cls._same_json_type, usable))]

    @classmethod
    def _same_json_type(cls, members: tuple[Any, ...], value: Any) -> Any:
        """Refuse a boolean equal only to a number member, or a number equal only to a boolean one.

        Args:
            members: The closed choice's members.
            value: The value being validated.

        Returns:
            The value unchanged; the ``Literal`` then checks membership.

        Raises:
            ValueError: The value equals a member of the other JSON type only (``true`` for ``1``).
        """
        if (
            isinstance(value, (int, float))
            and value in members
            and not any(member == value and isinstance(member, bool) is isinstance(value, bool) for member in members)
        ):
            # TODO(validate): SETUP-ENUM-BOOL-NUMBER a closed choice refuses true for 1 and 1 for true
            logger.info("[VALIDATE SETUP-ENUM-BOOL-NUMBER] %r refused for the choice %r", value, members)
            msg = f"Input should be one of {list(members)!r}, not {value!r}"
            raise ValueError(msg)
        return value

    @classmethod
    def _list_type(cls, prop: dict[str, Any], defs: dict[str, Any], seen: frozenset[str], field: str) -> Any:
        """Parameterise an array by its declared element type; bare ``list`` when unknown.

        Returns:
            ``list[element]`` when ``items`` types the element, else ``list``.
        """
        items = prop.get("items")
        if not isinstance(items, dict) or not items:
            return list
        element = cls._py_type(items, defs, seen, field)
        return list if element is Any else list[element]  # type: ignore[valid-type]

    @classmethod
    def _constraints(cls, prop: dict[str, Any], json_type: str, field: str) -> dict[str, Any]:
        """Extract the constraints a property declares for its JSON type.

        A bound that is no number (a boolean, a string, null) bounds nothing. A count bound
        (length, items, properties) is a whole number; a Struct carries it as a float (``8.0``),
        which is read back as an int. A ``pattern`` the Rust regex engine cannot compile (lookaround,
        backreference) is applied with Python's ``re``; one neither engine compiles is not enforced
        here, and the module's own check still applies it.

        Args:
            prop: The property schema.
            json_type: The JSON type the property resolved to.
            field: Dotted path of the property in the content, named in logs.

        Returns:
            ``Field`` keyword arguments for the constraints the schema declares (empty if none).
        """
        constraints: dict[str, Any] = {}
        for schema_key, field_key in cls._CONSTRAINTS.get(json_type, {}).items():
            value = prop.get(schema_key)
            if field_key == "pattern":
                if not isinstance(value, str):
                    continue
                try:
                    SchemaValidator(core_schema.str_schema(pattern=value))
                except SchemaError as error:
                    try:
                        # A compiled pattern makes pydantic match with Python's re (search, as JSON Schema).
                        value = re.compile(value)
                    except re.error:
                        # TODO(validate): SETUP-SCHEMA-RUST-PATTERN a pattern Rust regex refuses no longer fails updates
                        logger.info(
                            "[VALIDATE SETUP-SCHEMA-RUST-PATTERN] pattern %r of field %s not enforced: %s",
                            value,
                            field,
                            str(error).splitlines()[-1].strip(),
                        )
                        continue
                    # TODO(validate): SETUP-SCHEMA-PY-PATTERN a lookahead or backreference pattern is enforced
                    logger.info(
                        "[VALIDATE SETUP-SCHEMA-PY-PATTERN] pattern %r of field %s enforced with Python re",
                        value.pattern,
                        field,
                    )
                constraints[field_key] = value
            elif not isinstance(value, (int, float)) or isinstance(value, bool):
                continue
            elif not field_key.endswith("_length") or isinstance(value, int):
                constraints[field_key] = value
            elif value.is_integer():
                # TODO(validate): SETUP-SCHEMA-STRUCT-BOUNDS a length/item bound carried by a Struct (8.0) is enforced
                logger.debug("[VALIDATE SETUP-SCHEMA-STRUCT-BOUNDS] %s %s enforced as %d", schema_key, value, value)
                constraints[field_key] = int(value)
        if constraints:
            # TODO(validate): SETUP-SCHEMA-NESTED-CONSTRAINTS a bound in anyOf/items/$ref/additionalProperties holds
            logger.debug(
                "[VALIDATE SETUP-SCHEMA-NESTED-CONSTRAINTS] %s constraints %s enforced", json_type, constraints
            )
        return constraints
