"""How a tool is declared, and how its declaration becomes what a client lists.

A tool is one declaration: its name, description and annotations, a model of
its arguments, a shallow output schema, and the service call it makes. The
input schema is generated from the arguments model, carrying only the
keywords its fields declare (type, enum, minimum, maximum, default, format,
required) and the descriptions written on its fields. Titles, class
docstrings and enum docstrings never reach the schema.
"""

from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
import json
from typing import Any, Self, cast

import mcp_types as types
from pydantic import BaseModel, ConfigDict
from pydantic.json_schema import GenerateJsonSchema, JsonSchemaValue
from pydantic_core import core_schema

from ...operations import Operations


class Arguments(BaseModel):
    """Base for a tool's arguments, validated as JSON against exactly the listed types.

    Arguments a tool does not declare are refused, and so is a value of
    another type, such as ``"20"`` for an integer.
    """

    model_config = ConfigDict(extra="forbid", strict=True)

    @classmethod
    def from_call(cls, arguments: Mapping[str, Any]) -> Self:
        """Validate the arguments of one call.

        A null for an optional argument counts as omitting it, since some
        hosts send null for every argument left unset; a null for a required
        argument is refused like any other wrong type.

        Args:
            arguments: The arguments as the client sent them.

        Returns:
            The validated arguments.

        Raises:
            ValidationError: If the arguments do not match the tool's.
        """
        given = {
            name: value
            for name, value in arguments.items()
            if value is not None
            or name not in cls.model_fields
            or cls.model_fields[name].is_required()
        }
        return cls.model_validate_json(json.dumps(given))


class _InputSchema(GenerateJsonSchema):
    """Generate a tool's input schema with only the keywords its fields declare."""

    def field_title_should_be_set(self, schema: Any) -> bool:
        """Never title a field; its name is the title."""
        return False

    def model_schema(self, schema: core_schema.ModelSchema) -> JsonSchemaValue:
        """Drop the model's title and docstring."""
        json_schema = super().model_schema(schema)
        json_schema.pop("title", None)
        json_schema.pop("description", None)
        return json_schema

    def nullable_schema(self, schema: core_schema.NullableSchema) -> JsonSchemaValue:
        """Describe a required argument that takes null with null among its types."""
        json_schema = self.generate_inner(schema["schema"])
        kind = json_schema.get("type")
        if isinstance(kind, str):
            return json_schema | {"type": [kind, "null"]}
        return {"anyOf": [json_schema, {"type": "null"}]}

    def default_schema(self, schema: core_schema.WithDefaultSchema) -> JsonSchemaValue:
        """Describe an optional argument by its value's type, since omitting it means none.

        A default is kept only when it is a value, not the absence of one.
        """
        inner = schema["schema"]
        if inner["type"] == "nullable":
            schema = schema.copy()
            schema["schema"] = cast(core_schema.NullableSchema, inner)["schema"]
        json_schema = super().default_schema(schema)
        if "default" in json_schema and json_schema["default"] is None:
            del json_schema["default"]
        return json_schema


def _inline_definitions(value: Any, definitions: Mapping[str, Any]) -> Any:
    """Replace every ``$ref`` with the definition it points to.

    A definition's own title and docstring are dropped; a description written
    on the field that refers to it is kept.
    """
    if isinstance(value, dict):
        node = cast(dict[str, Any], value)
        if "$ref" in node:
            name = cast(str, node["$ref"]).removeprefix("#/$defs/")
            definition = {
                k: v
                for k, v in cast(dict[str, Any], definitions[name]).items()
                if k not in ("title", "description")
            }
            siblings = {k: v for k, v in node.items() if k != "$ref"}
            return _inline_definitions(definition, definitions) | siblings
        return {k: _inline_definitions(v, definitions) for k, v in node.items()}
    if isinstance(value, list):
        return [
            _inline_definitions(item, definitions) for item in cast(list[Any], value)
        ]
    return value


def input_schema(arguments: type[Arguments]) -> dict[str, Any]:
    """Build the input schema a client lists for a tool's arguments.

    Args:
        arguments: The tool's arguments model.

    Returns:
        A JSON Schema object with no ``$defs``, titles or docstrings.
    """
    schema = arguments.model_json_schema(
        schema_generator=_InputSchema, mode="validation"
    )
    definitions = schema.pop("$defs", {})
    return _inline_definitions(schema, definitions)


# Output schemas are written by hand and stay shallow: they name only the
# fields a caller passes to another call or decides by, and leave every
# object open to the fields they do not name.

STRING: dict[str, Any] = {"type": "string"}
NULLABLE_STRING: dict[str, Any] = {"type": ["string", "null"]}
INTEGER: dict[str, Any] = {"type": "integer"}
NUMBER: dict[str, Any] = {"type": "number"}
NULLABLE_NUMBER: dict[str, Any] = {"type": ["number", "null"]}
BOOLEAN: dict[str, Any] = {"type": "boolean"}


def enum_of(enum: Iterable[StrEnum], *, nullable: bool) -> dict[str, Any]:
    """Return the schema of a string drawn from an enum's values.

    Args:
        enum: The enum, or the members of one or more enums.
        nullable: Whether the value may also be null.

    Returns:
        The schema, listing every value.
    """
    values: list[str | None] = [member.value for member in enum]
    if nullable:
        return {"type": ["string", "null"], "enum": [*values, None]}
    return {"type": "string", "enum": values}


def object_of(*, nullable: bool, **properties: dict[str, Any]) -> dict[str, Any]:
    """Return the schema of an object that declares some of its properties.

    Args:
        nullable: Whether the value may also be null.
        **properties: The declared properties' schemas, by name.

    Returns:
        The schema; properties it does not declare are still allowed.
    """
    return {
        "type": ["object", "null"] if nullable else "object",
        "properties": properties,
    }


def array_of(items: dict[str, Any]) -> dict[str, Any]:
    """Return the schema of a list of one kind of item.

    Args:
        items: The schema of each item.

    Returns:
        The schema.
    """
    return {"type": "array", "items": items}


# Annotations follow the labels beside each tool in the agent surface:
# "writes" without "additive" or "destructive" leaves destructiveHint unset.

READ_ONLY = types.ToolAnnotations(read_only_hint=True, open_world_hint=False)
READ_ONLY_ONLINE = types.ToolAnnotations(read_only_hint=True, open_world_hint=True)
WRITES_ADDITIVE_ONLINE = types.ToolAnnotations(
    read_only_hint=False, destructive_hint=False, open_world_hint=True
)
WRITES = types.ToolAnnotations(read_only_hint=False, open_world_hint=False)
WRITES_ONLINE = types.ToolAnnotations(read_only_hint=False, open_world_hint=True)
WRITES_ADDITIVE_IDEMPOTENT = types.ToolAnnotations(
    read_only_hint=False,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=False,
)
WRITES_DESTRUCTIVE = types.ToolAnnotations(
    read_only_hint=False, destructive_hint=True, open_world_hint=False
)
WRITES_DESTRUCTIVE_IDEMPOTENT_ONLINE = types.ToolAnnotations(
    read_only_hint=False,
    destructive_hint=True,
    idempotent_hint=True,
    open_world_hint=True,
)


@dataclass(frozen=True, slots=True)
class Tool[A: Arguments]:
    """One MCP tool: what a client lists for it and the service call it makes.

    Attributes:
        name: The tool name.
        description: What the tool is for, as the agent surface words it.
        annotations: The tool's risk hints.
        arguments: The model its arguments are validated against.
        output_schema: The fields of its result a client is told about up front.
        call: Calls the service with validated arguments and returns its result.
        text_field: The result's field whose text is the call's text content,
            for a result that is a document, such as Markdown; None sends the
            result's JSON as the text content.
    """

    name: str
    description: str
    annotations: types.ToolAnnotations
    arguments: type[A]
    output_schema: dict[str, Any]
    call: Callable[[Operations, A], Awaitable[BaseModel]]
    text_field: str | None = None

    def definition(self) -> types.Tool:
        """Return the tool as ``tools/list`` lists it.

        Returns:
            The tool's name, description, schemas and annotations.
        """
        return types.Tool(
            name=self.name,
            description=self.description,
            input_schema=input_schema(self.arguments),
            output_schema=self.output_schema,
            annotations=self.annotations,
        )
