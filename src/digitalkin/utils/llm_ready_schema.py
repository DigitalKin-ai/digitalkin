"""LLM-ready JSON schema generation for Pydantic models."""

import copy
from typing import Any

from pydantic import BaseModel
from pydantic.json_schema import GenerateJsonSchema, JsonSchemaValue

from digitalkin.logger import logger


class CustomOrderSchema(GenerateJsonSchema):
    """Custom schema generator to sort keys in a specific order."""

    def sort(
        self,
        value: JsonSchemaValue,
        parent_key: str | None = None,
    ) -> JsonSchemaValue:  # Overrides Pydantic GenerateJsonSchema.sort signature
        """Sort the keys of the schema in a specific order.

        The field names under ``properties`` keep their declared order.

        Args:
            value: The schema value to sort.
            parent_key: The parent key of the schema value.

        Returns:
            The sorted schema value.
        """
        if isinstance(value, dict):
            preferred = ["title", "description", "type", "examples", "properties"]
            if parent_key == "properties":
                if not value.keys().isdisjoint(preferred):
                    # TODO(validate): LLM-SCHEMA-FIELD-ORDER fields named like schema keywords keep their declared order
                    logger.debug("[VALIDATE LLM-SCHEMA-FIELD-ORDER] llm schema: fields kept in order %s", list(value))
                return {k: self.sort(v) for k, v in value.items()}
            keys = preferred + [k for k in value if k not in preferred]
            return {k: self.sort(value[k], k) for k in keys if k in value}
        if isinstance(value, list):
            return [self.sort(v) for v in value]
        return value


class LlmReadySchema:
    """Generate and inline JSON schemas for LLM consumption."""

    @staticmethod
    def inline_refs(schema: dict, max_chars: int | None = None) -> dict:  # ruff: ignore[complex-structure]
        """Recursively resolve and inline all $ref in the schema.

        A ``$ref`` is read only where a subschema is expected (``properties`` values, ``items``, ``anyOf``
        entries, ``$defs``...), never inside ``default``, ``const``, ``enum`` or ``examples``, and never as a
        property name.
        The keys beside a ``$ref`` (a field's description, default) are kept over the definition's.
        A ``true`` definition leaves only those keys; a ``false`` one stays ``false``, or adds ``not: {}`` to them.
        A definition met again inside itself is not inlined: only the keys beside that ``$ref`` remain.

        Args:
            schema: The JSON schema to inline.
            max_chars: Characters the inlined definitions may add up to, for a schema from a third party: definitions
                that each hold two ``$ref`` to the next double the result at every level. ``None``: no bound.

        Returns:
            The inlined JSON schema.

        Raises:
            ValueError: When the inlined definitions exceed ``max_chars``.
        """
        schema = copy.deepcopy(schema)
        defs = schema.pop("$defs", {})
        sizes = {} if max_chars is None else {name: len(str(definition)) for name, definition in defs.items()}
        inlined = 0

        def _resolve(  # ruff: ignore[complex-structure, too-many-branches]
            obj: Any, seen: frozenset[str]
        ) -> Any:
            """Resolve the ``$ref`` of a subschema; data keywords (default, const, examples...) are left alone.

            Returns:
                The subschema with its references inlined.

            Raises:
                ValueError: When the inlined definitions exceed ``max_chars``.
            """
            nonlocal inlined
            if isinstance(obj, list):
                return [_resolve(item, seen) for item in obj]
            if not isinstance(obj, dict):
                return obj
            ref = obj.get("$ref")
            ref_key = ref.split("/")[-1] if isinstance(ref, str) and ref.startswith("#/$defs/") else None
            walked: dict[str, Any] = {}
            for keyword, value in obj.items():
                if keyword == "$ref" and ref_key is not None:
                    continue
                if keyword in {"properties", "patternProperties", "$defs", "definitions", "dependentSchemas"}:
                    # Keys are names, never keywords: only the values are subschemas.
                    walked[keyword] = (
                        {name: _resolve(sub, seen) for name, sub in value.items()} if isinstance(value, dict) else value
                    )
                elif keyword in {
                    "items",
                    "prefixItems",
                    "additionalItems",
                    "additionalProperties",
                    "unevaluatedItems",
                    "unevaluatedProperties",
                    "contains",
                    "propertyNames",
                    "contentSchema",
                    "not",
                    "if",
                    "then",
                    "else",
                    "allOf",
                    "anyOf",
                    "oneOf",
                }:
                    walked[keyword] = _resolve(value, seen)
                else:
                    walked[keyword] = value
            if ref_key is None:
                return walked
            # Before the cycle check: a self-reference is not inlined, but the log below holds its whole definition.
            if max_chars is not None:
                inlined += sizes[ref_key]
                if inlined > max_chars:
                    msg = f"inlined definitions exceed {max_chars} characters"
                    raise ValueError(msg)
            if ref_key in seen:
                # TODO(validate): LLM-SCHEMA-REF-CYCLE a self-referencing model gets a schema
                logger.info(
                    "[VALIDATE LLM-SCHEMA-REF-CYCLE] llm schema: %s not inlined inside itself, dropped %s",
                    ref,
                    defs[ref_key],
                )
                return walked
            resolved = _resolve(defs[ref_key], seen | {ref_key})
            if isinstance(resolved, bool):
                # TODO(validate): LLM-SCHEMA-BOOL-DEF a $ref to a boolean definition no longer fails the schema
                logger.info(
                    "[VALIDATE LLM-SCHEMA-BOOL-DEF] llm schema: %s is %r beside %s", ref, resolved, list(walked)
                )
                return walked if resolved else ({**walked, "not": {}} if walked else False)
            if walked:
                # TODO(validate): LLM-SCHEMA-REF-SIBLINGS a field description/default by its $ref is kept
                logger.debug(
                    "[VALIDATE LLM-SCHEMA-REF-SIBLINGS] llm schema: %s inlined with %s, replacing %s",
                    ref,
                    walked,
                    {k: resolved[k] for k in walked if k in resolved},
                )
                resolved.update(walked)
            return resolved

        return _resolve(schema, frozenset())

    @staticmethod
    def llm_ready_schema(model: type[BaseModel]) -> dict:
        """Convert a Pydantic model to a JSON schema ready for LLMs.

        Args:
            model: The Pydantic model to convert.

        Returns:
            The JSON schema as a dictionary.
        """
        schema = model.model_json_schema(schema_generator=CustomOrderSchema)
        return LlmReadySchema.inline_refs(schema)
