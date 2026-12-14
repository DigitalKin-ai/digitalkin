"""Schema splitter for react-jsonschema-form."""

from typing import Any

from digitalkin.logger import logger


class SchemaSplitter:
    """Splits a combined JSON schema into jsonschema and uischema for react-jsonschema-form."""

    @classmethod
    def split(cls, combined_schema: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        """Split schema into (jsonschema, uischema).

        Args:
            combined_schema: Combined JSON schema with ui:* properties.

        Returns:
            Tuple of (jsonschema, uischema).
        """
        defs_ui: dict[str, dict[str, Any]] = {}
        if schema_defs := combined_schema.get("$defs", {}):
            for def_name, def_value in schema_defs.items():
                if isinstance(def_value, dict):
                    defs_ui[def_name] = {}
                    cls._extract_ui_properties(def_value, defs_ui[def_name], schema_defs, (def_name,))

        json_schema: dict[str, Any] = {}
        ui_schema: dict[str, Any] = {}
        cls._process_object(combined_schema, json_schema, ui_schema, defs_ui, schema_defs)
        return json_schema, ui_schema

    @classmethod
    def _extract_ui_properties(  # Complex: recursive traversal of nested JSON schema structures # ruff: ignore[complex-structure, too-many-branches]
        cls,
        source: dict[str, Any],
        ui_target: dict[str, Any],
        defs: dict[str, Any] | None = None,
        seen: tuple[str, ...] = (),
    ) -> None:
        """Extract ui:* properties from source into ui_target recursively.

        Args:
            source: Source dict to extract from.
            ui_target: Target dict for ui properties.
            defs: The $defs dictionary to resolve $ref references.
            seen: Definitions being read, outermost first; a $ref back to one of them is not followed again.
        """
        for key, value in source.items():
            if key.startswith("ui:"):
                ui_target[key] = value
            elif key == "properties" and isinstance(value, dict):
                for prop_name, prop_value in value.items():
                    if isinstance(prop_value, dict):
                        prop_ui: dict[str, Any] = {}
                        cls._extract_ui_properties(prop_value, prop_ui, defs, seen)
                        if prop_ui:
                            ui_target[prop_name] = prop_ui
            elif key in {"items", "additionalProperties"} and isinstance(value, dict):
                items_ui: dict[str, Any] = {}
                cls._extract_ui_properties(value, items_ui, defs, seen)
                if items_ui:
                    ui_target[key] = items_ui
            elif key in {"allOf", "oneOf", "anyOf", "prefixItems"} and isinstance(value, list):
                # For oneOf/anyOf/prefixItems, create a mirrored structure in ui_target
                if key != "allOf":
                    ui_target[key] = []
                    for item in value:
                        item_ui: dict[str, Any] = {}
                        if isinstance(item, dict):
                            cls._extract_ui_properties(item, item_ui, defs, seen)
                        # A boolean variant keeps its slot: the ui of the later ones stays at their own index.
                        ui_target[key].append(item_ui)
                else:  # allOf - merge into parent
                    for item in value:
                        if isinstance(item, dict):
                            cls._extract_ui_properties(item, ui_target, defs, seen)
            elif key in {"if", "then", "else"} and isinstance(value, dict):
                cls._extract_ui_properties(value, ui_target, defs, seen)
            elif key == "$ref" and isinstance(value, str) and defs is not None and value.startswith("#/$defs/"):
                # Resolve $ref and extract UI properties from the referenced definition
                def_name = value[8:]
                if def_name in seen:
                    # TODO(validate): SCHEMA-SPLIT-SELF-REF a recursive setup/input model (root or nested) publishes its
                    # schema with its widgets; its uiSchema stops at the reference back to itself
                    logger.debug(
                        "[VALIDATE SCHEMA-SPLIT-SELF-REF] %s reached again through %s: its ui:* keywords are not "
                        "repeated below it",
                        value,
                        " > ".join(seen),
                    )
                elif def_name in defs:
                    cls._extract_ui_properties(defs[def_name], ui_target, defs, (*seen, def_name))

    @classmethod
    def _process_object(  # Complex: JSON schema node splitting into json/ui # ruff: ignore[complex-structure, too-many-branches, too-many-statements]
        cls,
        source: dict[str, Any],
        json_target: dict[str, Any],
        ui_target: dict[str, Any],
        defs_ui: dict[str, dict[str, Any]],
        schema_defs: dict[str, Any] | None = None,
    ) -> None:
        """Process an object, splitting json and ui properties.

        Args:
            source: Source object to process.
            json_target: Target dict for json schema.
            ui_target: Target dict for ui schema.
            defs_ui: Pre-extracted UI properties from $defs.
            schema_defs: The original $defs dictionary to resolve $ref in _extract_ui_properties.
        """
        for key, value in source.items():
            if key.startswith("ui:"):
                ui_target[key] = value
            elif key == "properties" and isinstance(value, dict):
                json_target["properties"] = {}
                for prop_name, prop_value in value.items():
                    if isinstance(prop_value, dict):
                        json_target["properties"][prop_name] = {}
                        prop_ui: dict[str, Any] = {}
                        cls._process_property(prop_value, json_target["properties"][prop_name], prop_ui, defs_ui)
                        if prop_ui:
                            ui_target[prop_name] = prop_ui
                    else:
                        json_target["properties"][prop_name] = prop_value
            elif key == "$defs" and isinstance(value, dict):
                json_target["$defs"] = {}
                for def_name, def_value in value.items():
                    if isinstance(def_value, dict):
                        json_target["$defs"][def_name] = {}
                        cls._strip_ui_properties(def_value, json_target["$defs"][def_name])
                    else:
                        json_target["$defs"][def_name] = def_value
            elif key in {"items", "additionalProperties"} and isinstance(value, dict):
                json_target[key] = {}
                items_ui: dict[str, Any] = {}
                cls._process_property(value, json_target[key], items_ui, defs_ui)
                if items_ui:
                    ui_target[key] = items_ui
            elif key == "patternProperties" and isinstance(value, dict):
                # TODO(validate): SCHEMA-SPLIT-ROOT-KEYWORDS no ui:* left under additionalProperties, patternProperties
                logger.debug("[VALIDATE SCHEMA-SPLIT-ROOT-KEYWORDS] patternProperties stripped of ui:* at the root")
                cls._strip_ui_properties({key: value}, json_target)
            elif key == "allOf" and isinstance(value, list):
                json_target["allOf"] = []
                for item in value:
                    if isinstance(item, dict):
                        item_json_all_of: dict[str, Any] = {}
                        cls._strip_ui_properties(item, item_json_all_of)
                        json_target["allOf"].append(item_json_all_of)
                        # Extract UI properties from allOf item
                        cls._extract_ui_properties(item, ui_target, schema_defs)
                    else:
                        json_target["allOf"].append(item)
            elif key in {"oneOf", "anyOf", "prefixItems"} and isinstance(value, list):
                json_target[key] = []
                ui_target[key] = []  # Mirror structure in ui_schema
                for item in value:
                    # Extract UI properties into a separate dict for this variant; a boolean one keeps an empty slot.
                    item_ui_oneof_anyof: dict[str, Any] = {}
                    if isinstance(item, dict):
                        item_json_oneof_anyof: dict[str, Any] = {}
                        cls._strip_ui_properties(item, item_json_oneof_anyof)
                        json_target[key].append(item_json_oneof_anyof)
                        cls._extract_ui_properties(item, item_ui_oneof_anyof, schema_defs)
                    else:
                        # TODO(validate): SCHEMA-SPLIT-BOOL-SLOT a true/false variant keeps its slot in the ui list
                        logger.debug(
                            "[VALIDATE SCHEMA-SPLIT-BOOL-SLOT] %s variant %r keeps an empty ui slot", key, item
                        )
                        json_target[key].append(item)
                    ui_target[key].append(item_ui_oneof_anyof)
            elif key in {"if", "then", "else"} and isinstance(value, dict):
                json_target[key] = {}
                cls._strip_ui_properties(value, json_target[key])
                # Extract UI properties from conditional
                cls._extract_ui_properties(value, ui_target, schema_defs)
            elif key == "$ref" and isinstance(value, str) and value.startswith("#/$defs/") and value[8:] in defs_ui:
                # A recursive root model is emitted as a $ref to its own definition
                json_target[key] = value
                ui_target.update(defs_ui[value[8:]])
            else:
                json_target[key] = value

    @classmethod
    def _process_property(  # Complex: recursive property splitting with $ref resolution # ruff: ignore[complex-structure, too-many-branches, too-many-statements]
        cls,
        source: dict[str, Any],
        json_target: dict[str, Any],
        ui_target: dict[str, Any],
        defs_ui: dict[str, dict[str, Any]],
    ) -> None:
        """Process a property, resolving $ref for UI properties.

        allOf items and if/then/else branches merge their UI into the property's own; oneOf, anyOf and
        prefixItems variants are mirrored by position; items and additionalProperties nest under their keyword.

        Args:
            source: Source property dict.
            json_target: Target dict for json schema.
            ui_target: Target dict for ui schema.
            defs_ui: Pre-extracted UI properties from $defs.
        """
        if "$ref" in source:
            ref_path = source["$ref"]
            if ref_path.startswith("#/$defs/"):
                def_name = ref_path[8:]
                if def_name in defs_ui:
                    ui_target.update(defs_ui[def_name])

        for key, value in source.items():
            if key.startswith("ui:"):
                ui_target[key] = value
            elif key == "properties" and isinstance(value, dict):
                json_target["properties"] = {}
                for prop_name, prop_value in value.items():
                    if isinstance(prop_value, dict):
                        json_target["properties"][prop_name] = {}
                        prop_ui: dict[str, Any] = {}
                        cls._process_property(prop_value, json_target["properties"][prop_name], prop_ui, defs_ui)
                        if prop_ui:
                            ui_target[prop_name] = prop_ui
                    else:
                        json_target["properties"][prop_name] = prop_value
            elif key in {"items", "additionalProperties"} and isinstance(value, dict):
                json_target[key] = {}
                items_ui: dict[str, Any] = {}
                cls._process_property(value, json_target[key], items_ui, defs_ui)
                if items_ui:
                    ui_target[key] = items_ui
                    # TODO(validate): SCHEMA-SPLIT-PROPERTY-SUBSCHEMA a dict[str, Model] field gets the model's ui under
                    # additionalProperties, with no ui:* left in its JSON schema
                    logger.debug("[VALIDATE SCHEMA-SPLIT-PROPERTY-SUBSCHEMA] %s below a property: ui %s", key, items_ui)
            elif key == "patternProperties" and isinstance(value, dict):
                cls._strip_ui_properties({key: value}, json_target)
            elif key in {"if", "then", "else"} and isinstance(value, dict):
                json_target[key] = {}
                cls._process_property(value, json_target[key], ui_target, defs_ui)
            elif key == "allOf" and isinstance(value, list):
                json_target[key] = []
                for item in value:
                    if isinstance(item, dict):
                        json_target[key].append({})
                        cls._process_property(item, json_target[key][-1], ui_target, defs_ui)
                    else:
                        json_target[key].append(item)
                # TODO(validate): SCHEMA-SPLIT-PROPERTY-SUBSCHEMA a field written allOf:[{$ref}] gets its definition's
                # ui; no ui:* is left under its allOf, if/then/else
                logger.debug("[VALIDATE SCHEMA-SPLIT-PROPERTY-SUBSCHEMA] allOf below a property: ui %s", ui_target)
            elif key in {"oneOf", "anyOf", "prefixItems"} and isinstance(value, list):
                json_target[key] = []
                ui_target[key] = []  # Mirror structure in ui_schema
                for item in value:
                    ui_target[key].append({})  # A boolean variant keeps its slot.
                    if isinstance(item, dict):
                        json_target[key].append({})
                        cls._process_property(item, json_target[key][-1], ui_target[key][-1], defs_ui)
                        if ui_target[key][-1]:
                            # TODO(validate): SCHEMA-SPLIT-VARIANT-UI an inline oneOf/anyOf variant below a property
                            # keeps its ui:* in the uiSchema
                            logger.debug(
                                "[VALIDATE SCHEMA-SPLIT-VARIANT-UI] %s variant %d: ui %s",
                                key,
                                len(ui_target[key]) - 1,
                                ui_target[key][-1],
                            )
                    else:
                        json_target[key].append(item)
            else:
                json_target[key] = value

    @classmethod
    def _strip_ui_properties(  # ruff: ignore[complex-structure, too-many-branches]
        cls, source: dict[str, Any], json_target: dict[str, Any]
    ) -> None:  # Complex: recursive traversal of nested JSON schema structures
        """Copy source to json_target, stripping ui:* properties.

        Args:
            source: Source dict.
            json_target: Target dict without ui:* properties.
        """
        for key, value in source.items():
            if key.startswith("ui:"):
                continue
            if key == "properties" and isinstance(value, dict):
                json_target["properties"] = {}
                for prop_name, prop_value in value.items():
                    if isinstance(prop_value, dict):
                        json_target["properties"][prop_name] = {}
                        cls._strip_ui_properties(prop_value, json_target["properties"][prop_name])
                    else:
                        json_target["properties"][prop_name] = prop_value
            elif key in {"$defs", "patternProperties"} and isinstance(value, dict):
                json_target[key] = {}
                for def_name, def_value in value.items():
                    if isinstance(def_value, dict):
                        json_target[key][def_name] = {}
                        cls._strip_ui_properties(def_value, json_target[key][def_name])
                    else:
                        json_target[key][def_name] = def_value
            elif key in {"items", "additionalProperties"} and isinstance(value, dict):
                json_target[key] = {}
                cls._strip_ui_properties(value, json_target[key])
            elif key == "allOf" and isinstance(value, list):
                json_target["allOf"] = []
                for item in value:
                    if isinstance(item, dict):
                        item_json_all_of: dict[str, Any] = {}
                        cls._strip_ui_properties(item, item_json_all_of)
                        json_target["allOf"].append(item_json_all_of)
                    else:
                        json_target["allOf"].append(item)
            elif key in {"oneOf", "anyOf", "prefixItems"} and isinstance(value, list):
                json_target[key] = []
                for item in value:
                    if isinstance(item, dict):
                        item_json_oneof_anyof: dict[str, Any] = {}
                        cls._strip_ui_properties(item, item_json_oneof_anyof)
                        json_target[key].append(item_json_oneof_anyof)
                    else:
                        json_target[key].append(item)
            elif key in {"if", "then", "else"} and isinstance(value, dict):
                json_target[key] = {}
                cls._strip_ui_properties(value, json_target[key])
            else:
                json_target[key] = value
