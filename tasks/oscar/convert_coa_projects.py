"""
Conversion of the COA tables into projects_event documents, one per top-level project.

The pure function convert_projects has no Airflow dependency; convert_coa_projects is
the Airflow task wrapping it.
"""
import logging
from typing import Any

from airflow.sdk import task
from jsonschema import ValidationError

from utils.projects_contract import validate_project

logger = logging.getLogger(__name__)

Row = dict[str, Any]

OSCAR = "oscar"
UNDETERMINED_LANGUAGE = "und"

PERSON_CONTRIBUTION_ROLES = frozenset({"principal_investigator", "project_member",
                                       "project_manager"})
REQUESTER_ROLE = "requester"
FUNDER_ROLES = frozenset({"funder", "co_funder"})
CONSORTIUM_ROLES = frozenset({"coordinator", "beneficiary", "associated_partner",
                              "affiliated_entity", "subcontractor"})
STRUCTURE_ROLES = frozenset({"host_structure", "managing_structure"})

EFFECTIVE_FUNDING_STATUSES = frozenset({"granted", "ongoing", "completed", "terminated"})
APPLICATION_STATUSES = {
    "planned": "in_preparation",
    "requested": "submitted",
    "not_granted": "rejected",
    "granted": "accepted",
    "ongoing": "accepted",
    "completed": "accepted",
    "terminated": "accepted",
}

DESCRIPTION_FIELDS = ("public_description", "internal_description", "generated_description")


class EmptySourceError(RuntimeError):
    """COA holds no live top-level project."""


class InvalidProjectError(ValueError):
    """A converted project does not validate against the projects_event schema."""


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def _compact(document: dict) -> dict:
    """Drop the keys whose value is None or a blank string (collections are kept, even empty)."""
    return {key: value for key, value in document.items() if not _blank(value)}


def _identifiers(source_key: str, coa_identifiers: list[dict] | None = None) -> list[dict]:
    return [{"type": OSCAR, "value": source_key}] + [
        {"type": identifier["type"], "value": identifier["value"]}
        for identifier in coa_identifiers or []
        if identifier.get("type") != OSCAR and not _blank(identifier.get("value"))
    ]


def _literals(language_map: dict[str, str] | None) -> list[dict] | None:
    literals = [{"value": text, "language": language}
                for language, text in sorted((language_map or {}).items()) if not _blank(text)]
    return literals or None


def _subject(subject: dict) -> dict:
    return _compact({key: subject.get(key) for key in ("scheme", "code", "label")})


def _person(row: Row) -> dict:
    return _compact({
        "entity": "person",
        "identifiers": _identifiers(row["source_key"], row.get("identifiers")),
        "given_name": row.get("given_name"),
        "family_name": row.get("family_name"),
    })


def _organisation(row: Row) -> dict:
    return _compact({
        "entity": "organisation",
        "identifiers": _identifiers(row["source_key"], row.get("identifiers")),
        **{key: row.get(key) for key in ("name", "short_name", "type_label", "country_code",
                                         "city", "url")},
    })


def _name(row: Row) -> str:
    """The project name; when blank in COA, the acronym, the code, then the oscar key."""
    for candidate in (row.get("name"), row.get("acronym"), row.get("code")):
        if not _blank(candidate):
            return candidate
    logger.warning("Project %s has no name, acronym nor code: named by its key",
                   row["source_key"])
    return row["source_key"]


def _node(row: Row) -> dict:
    node = {
        "identifiers": _identifiers(row["source_key"]),
        "kind": row["kind"],
        "code": row.get("code"),
        "names": [{"value": _name(row), "language": UNDETERMINED_LANGUAGE}],
        "acronym": row.get("acronym"),
        "status": row.get("status"),
        "start_date": row.get("start_date"),
        "end_date": row.get("end_date"),
        "subjects": [_subject(subject) for subject in row.get("subjects") or []],
    }
    for field in DESCRIPTION_FIELDS:
        node[field] = _literals(row.get(field))
    node.update({"parts": [], "contributions": [], "fundings": []})
    return _compact(node)


def _funding(row: Row) -> dict:
    status = row.get("status")
    monetary_amount = None
    if row.get("amount") is not None:
        monetary_amount = {"value": row["amount"], "currency": row["currency"]}
    return _compact({
        "identifiers": _identifiers(row["source_key"], row.get("identifiers")),
        "name": row.get("name"),
        "status": status,
        "start_date": row.get("start_date"),
        "end_date": row.get("end_date"),
        "monetary_amount": monetary_amount,
        "providers": [],
        "application": _compact({
            "identifiers": _identifiers(f"{row['source_key']}:application"),
            "status": APPLICATION_STATUSES.get(status),
            "addressees": [],
            "requesters": [],
        }),
    })


def _contribution(row: Row, contributor: dict, funding_key: str | None = None) -> dict:
    return _compact({
        "identifiers": _identifiers(row["source_key"]),
        "contributor": contributor,
        "role": row["role"],
        "start_date": row.get("start_date"),
        "end_date": row.get("end_date"),
        "funding": funding_key,
    })


class _Builder:  # pylint: disable=too-few-public-methods
    """Assembles the project trees from the COA rows."""

    def __init__(self, tables: dict[str, list[Row]]):
        self.tables = tables
        self.persons = {row["source_key"]: row for row in tables.get("person", [])}
        self.organisations = {row["source_key"]: row for row in tables.get("organisation", [])}
        self.nodes: dict[str, dict] = {}
        self.fundings: dict[str, tuple[dict, Row]] = {}

    def build(self) -> dict[str, dict]:
        """
        :return: {oscar key: project document} for every live top-level project
        """
        projects = self._build_tree()
        self._attach_fundings()
        self._attach_participations()
        self._attach_organisation_roles()
        return projects

    def _node_of(self, row: Row, what: str) -> dict | None:
        node = self.nodes.get(row["project_key"])
        if node is None:
            logger.warning("Skipping %s %s: project %s is not live", what, row["source_key"],
                           row["project_key"])
        return node

    def _build_tree(self) -> dict[str, dict]:
        rows = self.tables.get("project", [])
        self.nodes = {row["source_key"]: _node(row) for row in rows}
        projects = {}
        for row in rows:
            node = self.nodes[row["source_key"]]
            parent_key = row.get("parent_key")
            if parent_key is None:
                if row["kind"] == "project":
                    projects[row["source_key"]] = node
                else:
                    logger.warning("Skipping %s %s: it has no parent project", row["kind"],
                                   row["source_key"])
            elif parent_key in self.nodes:
                self.nodes[parent_key]["parts"].append(node)
            else:
                logger.warning("Skipping part %s: parent %s is not live", row["source_key"],
                               parent_key)
        return projects

    def _attach_fundings(self) -> None:
        for row in self.tables.get("funding", []):
            node = self._node_of(row, "funding")
            if node is not None:
                funding = _funding(row)
                node["fundings"].append(funding)
                self.fundings[row["source_key"]] = (funding, row)

    def _funding_of(self, row: Row) -> tuple[dict, Row] | None:
        funding_key = row.get("funding_key")
        if funding_key is None:
            return None
        if funding_key not in self.fundings:
            logger.warning("Funding %s of %s is not live", funding_key, row["source_key"])
            return None
        return self.fundings[funding_key]

    def _attach_participations(self) -> None:
        for row in self.tables.get("participation", []):
            node = self._node_of(row, "participation")
            person_row = self.persons.get(row["person_key"])
            if node is None:
                continue
            if person_row is None:
                logger.warning("Skipping participation %s: unknown person %s",
                               row["source_key"], row["person_key"])
                continue
            if row["role"] == REQUESTER_ROLE:
                entry = self._funding_of(row)
                if entry is None:
                    logger.warning("Skipping requester %s: no live funding", row["source_key"])
                    continue
                entry[0]["application"]["requesters"].append(
                    {"agent": _person(person_row), "position": "principal_investigator"})
            elif row["role"] in PERSON_CONTRIBUTION_ROLES:
                node["contributions"].append(_contribution(row, _person(person_row)))
            else:
                logger.warning("Skipping participation %s: unknown role %s",
                               row["source_key"], row["role"])

    def _attach_organisation_roles(self) -> None:
        for row in self.tables.get("organisation_role", []):
            node = self._node_of(row, "organisation role")
            organisation_row = self.organisations.get(row["organisation_key"])
            if node is None:
                continue
            if organisation_row is None:
                logger.warning("Skipping organisation role %s: unknown organisation %s",
                               row["source_key"], row["organisation_key"])
                continue
            self._attach_organisation_role(node, row, organisation_row)

    def _attach_organisation_role(self, node: dict, row: Row, organisation_row: Row) -> None:
        role = row["role"]
        entry = self._funding_of(row)
        funding: dict = entry[0] if entry is not None else {}
        effective = entry is not None and entry[1].get("status") in EFFECTIVE_FUNDING_STATUSES
        if role in STRUCTURE_ROLES:
            node["contributions"].append(
                _contribution(row, _organisation(organisation_row), row.get("funding_key")))
        elif role in FUNDER_ROLES:
            if not funding:
                logger.warning("Skipping %s %s: no live funding", role, row["source_key"])
                return
            funding["application"]["addressees"].append(
                {"organisation": _organisation(organisation_row), "position": role})
            if effective:
                funding["providers"].append(
                    {"organisation": _organisation(organisation_row), "position": role})
        elif role in CONSORTIUM_ROLES:
            if funding:
                funding["application"]["requesters"].append(
                    {"agent": _organisation(organisation_row), "position": role})
            if not funding or effective:
                node["contributions"].append(
                    _contribution(row, _organisation(organisation_row),
                                  row.get("funding_key") if funding else None))
        else:
            logger.warning("Skipping organisation role %s: unknown role %s",
                           row["source_key"], role)


def convert_projects(tables: dict[str, list[Row]]) -> dict[str, dict]:
    """
    Build one projects_event document per live top-level project.

    :param tables: the COA rows, as returned by fetch_coa_tables
    :return: {oscar key of the project: project document}
    :raises EmptySourceError: when there is no live top-level project
    :raises InvalidProjectError: when a document does not validate against the schema
    """
    projects = _Builder(tables).build()
    if not projects:
        raise EmptySourceError("COA holds no live top-level project: nothing is stored, "
                               "so that no project is reported as deleted")
    for key, document in projects.items():
        try:
            validate_project(document)
        except ValidationError as error:
            raise InvalidProjectError(
                f"Project {key} does not match the projects_event schema: {error.message} "
                f"at {'/'.join(str(part) for part in error.absolute_path)}") from error
    logger.info("Converted %d projects", len(projects))
    return projects


@task
def convert_coa_projects(tables: dict[str, list[Row]]) -> dict[str, dict]:
    """
    Airflow task: convert the COA tables into project documents.

    :param tables: the COA rows, as returned by fetch_coa_tables
    :return: {oscar key of the project: project document}
    """
    return convert_projects(tables)
