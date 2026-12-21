import copy
import json

import pytest
from jsonschema import Draft202012Validator, ValidationError

from utils.projects_contract import EXAMPLES_DIR, format_version, load_schema, validate_message

EXAMPLES = sorted(EXAMPLES_DIR.glob("*.json"))


def _example(name: str) -> dict:
    with (EXAMPLES_DIR / f"{name}.json").open(encoding="utf-8") as example_file:
        return json.load(example_file)


def test_schema_is_a_valid_json_schema():
    Draft202012Validator.check_schema(load_schema())


def test_schema_carries_format_version():
    assert format_version() == "0.1.0"
    assert "/0.1.0/" in load_schema()["$id"]


def test_there_are_examples():
    assert len(EXAMPLES) >= 5


@pytest.mark.parametrize("path", EXAMPLES, ids=lambda path: path.stem)
def test_example_is_valid(path):
    with path.open(encoding="utf-8") as example_file:
        validate_message(json.load(example_file))


def test_missing_oscar_identifier_is_rejected():
    message = _example("created_tides")
    message["projects_event"]["data"]["identifiers"] = [{"type": "local", "value": "1042"}]
    with pytest.raises(ValidationError):
        validate_message(message)


def test_two_oscar_identifiers_are_rejected():
    message = _example("created_tides")
    message["projects_event"]["data"]["identifiers"].append(
        {"type": "oscar", "value": "oscar:project:9999"})
    with pytest.raises(ValidationError):
        validate_message(message)


def test_unknown_application_status_is_rejected():
    message = _example("created_tides")
    message["projects_event"]["data"]["fundings"][0]["application"]["status"] = "abandoned"
    with pytest.raises(ValidationError):
        validate_message(message)


@pytest.mark.parametrize("field", ["description", "source_status_label", "extraction_model"])
def test_dropped_project_fields_are_rejected(field):
    message = _example("created_tides")
    message["projects_event"]["data"][field] = "anything"
    with pytest.raises(ValidationError):
        validate_message(message)


def test_planned_hours_is_rejected():
    message = _example("updated_work_packages")
    part = message["projects_event"]["data"]["parts"][0]
    part["contributions"][0]["planned_hours"] = "12.00"
    with pytest.raises(ValidationError):
        validate_message(message)


def test_organisation_parent_key_is_rejected():
    message = _example("created_tides")
    contributor = message["projects_event"]["data"]["contributions"][2]["contributor"]
    contributor["parent_key"] = "oscar:organization:1"
    with pytest.raises(ValidationError):
        validate_message(message)


def test_part_cannot_be_a_project():
    message = _example("updated_work_packages")
    message["projects_event"]["data"]["parts"][0]["kind"] = "project"
    with pytest.raises(ValidationError):
        validate_message(message)


def test_top_level_must_be_a_project():
    message = _example("updated_work_packages")
    data = message["projects_event"]["data"]
    message["projects_event"]["data"] = copy.deepcopy(data["parts"][0])
    with pytest.raises(ValidationError):
        validate_message(message)


def test_amount_must_be_a_decimal_string():
    message = _example("created_tides")
    message["projects_event"]["data"]["fundings"][0]["monetary_amount"]["value"] = 184300
    with pytest.raises(ValidationError):
        validate_message(message)
