import copy
import json
import re
from pathlib import Path

import pytest

from tasks.oscar.convert_coa_projects import (EmptySourceError, InvalidProjectError,
                                              convert_projects)
from utils.projects_contract import validate_message

FIXTURE = Path(__file__).resolve().parents[2] / "data" / "oscar" / "coa_tables.json"
TIDES = "oscar:project:1042"
ABORTED = "oscar:project:2003"


@pytest.fixture(name="tables")
def tables_fixture() -> dict:
    with FIXTURE.open(encoding="utf-8") as fixture_file:
        return json.load(fixture_file)


@pytest.fixture(name="projects")
def projects_fixture(tables) -> dict:
    return convert_projects(tables)


def _oscar(entity: dict) -> str:
    return next(i["value"] for i in entity["identifiers"] if i["type"] == "oscar")


def _by_key(entities: list[dict]) -> dict[str, dict]:
    return {_oscar(entity): entity for entity in entities}


def _funding(projects: dict, key: str, project: str = TIDES) -> dict:
    return _by_key(projects[project]["fundings"])[key]


def _contributions(node: dict) -> dict[str, dict]:
    return _by_key(node["contributions"])


# --- envelope, tree and identity ---

def test_one_document_per_top_level_project(projects):
    assert set(projects) == {TIDES, ABORTED}


@pytest.mark.parametrize("status", ["created", "updated", "unchanged", "deleted"])
def test_every_document_is_a_valid_message(projects, status):
    for document in projects.values():
        validate_message({"projects_event": {"type": status, "data": document}})


def test_parts_are_nested_recursively(projects):
    work_package = _by_key(projects[TIDES]["parts"])["oscar:workpackage:12"]
    assert work_package["kind"] == "work_package"
    assert work_package["code"] == "WP1"
    task = _by_key(work_package["parts"])["oscar:workpackage:13"]
    assert task["kind"] == "task"


def test_part_of_a_non_live_project_is_skipped(projects):
    assert "oscar:workpackage:40" not in json.dumps(projects)


def test_rows_of_a_non_live_project_are_skipped(projects):
    serialized = json.dumps(projects)
    assert "oscar:activity:9999" not in serialized
    assert "oscar:participation:9000" not in serialized


def test_project_identity_is_the_oscar_identifier_only(projects):
    assert projects[TIDES]["identifiers"] == [{"type": "oscar", "value": TIDES}]


def test_no_source_system_nor_id(tables):
    for row in tables["project"]:
        row["source_system"] = "oscar-example"
        row["id"] = 987654321
    serialized = json.dumps(convert_projects(tables))
    assert "oscar-example" not in serialized
    assert "987654321" not in serialized


# --- project fields ---

def test_name_is_tagged_undetermined(projects):
    assert projects[TIDES]["names"] == [
        {"value": "Trade, Identity and Exchange on the Southern Shores", "language": "und"}]


@pytest.mark.parametrize("name, acronym, code, expected", [
    ("", "TIDES", "C1", "TIDES"),
    ("   ", None, "C1", "C1"),
    ("", "", None, TIDES),
])
def test_blank_name_falls_back(tables, name, acronym, code, expected):
    tables["project"][0].update({"name": name, "acronym": acronym, "code": code})
    assert convert_projects(tables)[TIDES]["names"] == [{"value": expected, "language": "und"}]


def test_blank_strings_are_omitted(tables):
    tables["organisation"][0].update({"short_name": "", "city": "  "})
    tables["organisation"][0]["identifiers"].append({"type": "ror", "value": ""})
    tables["project"][0]["subjects"] = [{"scheme": "keyword", "code": "", "label": "harbours"}]
    tables["project"][0]["public_description"] = {"en": " ", "fr": "Texte"}
    project = convert_projects(tables)[TIDES]
    host = _contributions(project)["oscar:activityorganization:5521"]["contributor"]
    assert "short_name" not in host and "city" not in host
    assert all(i["type"] != "ror" for i in host["identifiers"])
    assert project["subjects"] == [{"scheme": "keyword", "label": "harbours"}]
    assert project["public_description"] == [{"value": "Texte", "language": "fr"}]


def test_project_without_acronym_has_no_acronym_key(projects):
    assert "acronym" not in projects[ABORTED]
    assert "code" not in projects[TIDES]


def test_subjects_are_passed_through(projects):
    assert projects[TIDES]["subjects"] == [
        {"scheme": "erc", "code": "SH6_3",
         "label": "Archéologie générale, archéométrie, archéologie des paysages"}]


def test_descriptions_are_literal_lists(projects):
    project = projects[TIDES]
    assert project["generated_description"] == [
        {"value": "The project studies the harbours of southern Gaul.", "language": "en"},
        {"value": "Le projet étudie les ports du sud de la Gaule.", "language": "fr"}]
    assert project["public_description"][0]["language"] == "en"
    assert "internal_description" not in project


def test_collections_are_always_present(projects):
    project = projects[ABORTED]
    assert project["subjects"] == [] and project["parts"] == []


def test_dropped_fields_never_appear(tables):
    for row in tables["project"]:
        row.update({"description": "Oscar text", "source_status_label": "Actif",
                    "extraction_model": "some-model",
                    "extraction_source_keys": ["oscar:contractdocument:931"]})
    for row in tables["participation"]:
        row.update({"source_role_label": "Responsable scientifique", "planned_hours": "12.00"})
    for row in tables["organisation"]:
        row["parent_key"] = "oscar:organization:1"
    serialized = json.dumps(convert_projects(tables))
    for value in ("Oscar text", "Actif", "some-model", "contractdocument",
                  "Responsable scientifique", "planned_hours", "parent_key",
                  "oscar:organization:1\""):
        assert value not in serialized


# --- embedded persons and organisations ---

def test_person_identifiers_are_passed_through(projects):
    requester = _funding(projects, "oscar:activity:2087")["application"]["requesters"][0]
    assert requester["agent"] == {
        "entity": "person",
        "identifiers": [{"type": "oscar", "value": "oscar:person:9311"},
                        {"type": "local", "value": "ckervella"},
                        {"type": "eppn", "value": "ckervella@univ-example.fr"}],
        "given_name": "Claire",
        "family_name": "Kervella",
    }


def test_organisation_with_country_and_without_url(projects):
    host = _contributions(projects[TIDES])["oscar:activityorganization:5521"]["contributor"]
    assert host["entity"] == "organisation"
    assert host["country_code"] == "FR"
    assert "url" not in host


def test_vat_identifier_is_passed_through(projects):
    addressees = _funding(projects, "oscar:activity:2087")["application"]["addressees"]
    co_funder = next(a for a in addressees if a["position"] == "co_funder")
    assert {"type": "vat", "value": "DE000000000"} in co_funder["organisation"]["identifiers"]


def test_contributor_soft_deleted_in_coa_is_kept(projects):
    member = _contributions(projects[TIDES])["oscar:participation:1042:9500:project_member"]
    assert member["contributor"]["family_name"] == "Exemple"


# --- participations ---

def test_participation_on_a_work_package(projects):
    work_package = _by_key(projects[TIDES]["parts"])["oscar:workpackage:12"]
    assert "oscar:workpackageperson:77" in _contributions(work_package)
    assert "oscar:workpackageperson:77" not in _contributions(projects[TIDES])


def test_requester_differs_from_current_principal_investigator(projects):
    requesters = _funding(projects, "oscar:activity:2087")["application"]["requesters"]
    persons = [r for r in requesters if r["agent"]["entity"] == "person"]
    assert [(_oscar(r["agent"]), r["position"]) for r in persons] == [
        ("oscar:person:9311", "principal_investigator")]
    pi = _contributions(projects[TIDES])["oscar:participation:1042:9412:principal_investigator"]
    assert pi["role"] == "principal_investigator"
    assert _oscar(pi["contributor"]) == "oscar:person:9412"
    assert pi["start_date"] == "2026-01-01" and pi["end_date"] == "2028-12-31"


def test_requester_rows_are_not_contributions(projects):
    assert "oscar:participation:1042:9311:requester:2087" not in _contributions(projects[TIDES])


def test_application_without_person_requester(projects):
    requesters = _funding(projects, "oscar:activity:2088")["application"]["requesters"]
    assert all(r["agent"]["entity"] == "organisation" for r in requesters)


# --- organisation roles ---

def test_funder_of_a_requested_funding(projects):
    funding = _funding(projects, "oscar:activity:2088")
    assert [(_oscar(a["organisation"]), a["position"])
            for a in funding["application"]["addressees"]] == [
        ("oscar:organization:6415", "funder")]
    assert funding["providers"] == []


def test_funders_of_an_ongoing_funding_are_providers(projects):
    funding = _funding(projects, "oscar:activity:2087")
    assert sorted(p["position"] for p in funding["providers"]) == ["co_funder", "funder"]
    assert sorted(a["position"] for a in funding["application"]["addressees"]) == [
        "co_funder", "funder"]


def test_host_structure_on_two_fundings(projects):
    contributions = _contributions(projects[TIDES])
    first = contributions["oscar:activityorganization:5521"]
    second = contributions["oscar:activityorganization:5531"]
    assert (first["role"], first["funding"]) == ("host_structure", "oscar:activity:2087")
    assert (second["role"], second["funding"]) == ("host_structure", "oscar:activity:2088")


def test_beneficiary_of_an_ongoing_funding(projects):
    requesters = _funding(projects, "oscar:activity:2087")["application"]["requesters"]
    assert ("oscar:organization:6412", "beneficiary") in [
        (_oscar(r["agent"]), r["position"]) for r in requesters]
    contribution = _contributions(projects[TIDES])["oscar:activityorganization:5523"]
    assert (contribution["role"], contribution["funding"]) == ("beneficiary",
                                                               "oscar:activity:2087")


def test_beneficiary_of_a_not_granted_funding(projects):
    requesters = _funding(projects, "oscar:activity:2089")["application"]["requesters"]
    assert [(_oscar(r["agent"]), r["position"]) for r in requesters] == [
        ("oscar:organization:6412", "beneficiary")]
    assert "oscar:activityorganization:5541" not in _contributions(projects[TIDES])


# --- fundings and applications ---

def test_funding_amount_and_identifiers(projects):
    funding = _funding(projects, "oscar:activity:2087")
    assert funding["monetary_amount"] == {"value": "184300.00", "currency": "EUR"}
    assert funding["identifiers"] == [{"type": "oscar", "value": "oscar:activity:2087"},
                                      {"type": "local", "value": "2025DRI01234"}]
    assert "monetary_amount" not in _funding(projects, "oscar:activity:2089")


def test_application_identifier(projects):
    application = _funding(projects, "oscar:activity:2087")["application"]
    assert application["identifiers"] == [
        {"type": "oscar", "value": "oscar:activity:2087:application"}]


@pytest.mark.parametrize("funding_status, application_status, has_providers", [
    ("planned", "in_preparation", False),
    ("requested", "submitted", False),
    ("not_granted", "rejected", False),
    ("granted", "accepted", True),
    ("ongoing", "accepted", True),
    ("completed", "accepted", True),
    ("terminated", "accepted", True),
])
def test_application_status_mapping(tables, funding_status, application_status, has_providers):
    for row in tables["funding"]:
        if row["source_key"] == "oscar:activity:2087":
            row["status"] = funding_status
    funding = _funding(convert_projects(tables), "oscar:activity:2087")
    assert funding["status"] == funding_status
    assert funding["application"]["status"] == application_status
    assert bool(funding["providers"]) is has_providers


def test_funding_without_status(tables):
    for row in tables["funding"]:
        row["status"] = None
    funding = _funding(convert_projects(tables), "oscar:activity:2087")
    assert "status" not in funding and "status" not in funding["application"]
    assert funding["providers"] == []


def test_aborted_project_with_completed_funding(projects):
    project = projects[ABORTED]
    assert project["status"] == "aborted"
    funding = _funding(projects, "oscar:activity:3002", project=ABORTED)
    assert funding["application"]["status"] == "accepted"
    assert {"type": "grant_number", "value": "101000000"} in funding["identifiers"]
    coordinator = _contributions(project)["oscar:activityorganization:6001"]
    assert coordinator["role"] == "coordinator"


# --- failure cases ---

def test_empty_source_raises():
    with pytest.raises(EmptySourceError):
        convert_projects({"project": [], "funding": [], "participation": [],
                          "organisation_role": [], "person": [], "organisation": []})


def test_only_parts_left_raises(tables):
    tables["project"] = [row for row in tables["project"] if row["kind"] != "project"]
    with pytest.raises(EmptySourceError):
        convert_projects(tables)


def test_invalid_document_raises_with_project_key(tables):
    tables = copy.deepcopy(tables)
    tables["organisation"][0]["country_code"] = "France"
    with pytest.raises(InvalidProjectError, match=re.escape(TIDES)):
        convert_projects(tables)
