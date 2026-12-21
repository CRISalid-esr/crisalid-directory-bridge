"""
JSON Schema of the projects_event messages (contracts/projects_event/schema.json).
"""
import json
from functools import cache
from pathlib import Path

from jsonschema import Draft202012Validator

CONTRACT_DIR = Path(__file__).resolve().parent.parent / "contracts" / "projects_event"
SCHEMA_PATH = CONTRACT_DIR / "schema.json"
EXAMPLES_DIR = CONTRACT_DIR / "examples"


@cache
def load_schema() -> dict:
    """
    :return: the projects_event JSON Schema
    """
    with SCHEMA_PATH.open(encoding="utf-8") as schema_file:
        return json.load(schema_file)


def format_version() -> str:
    """
    :return: the format version carried by the schema
    """
    return load_schema()["x-format-version"]


@cache
def _message_validator() -> Draft202012Validator:
    return Draft202012Validator(load_schema())


@cache
def _project_validator() -> Draft202012Validator:
    schema = dict(load_schema())
    schema["$ref"] = "#/$defs/project"
    for key in ("required", "properties", "additionalProperties", "type"):
        schema.pop(key, None)
    return Draft202012Validator(schema)


def validate_message(message: dict) -> None:
    """
    Validate a whole projects_event message.

    :param message: the message, with its envelope
    :raises jsonschema.ValidationError: when the message is invalid
    """
    _message_validator().validate(message)


def validate_project(document: dict) -> None:
    """
    Validate a project document, the data of a projects_event message.

    :param document: the project document
    :raises jsonschema.ValidationError: when the document is invalid
    """
    _project_validator().validate(document)
