"""
Read-only access to the crisalid-oscar-adapter (COA) database, schema `coa`.

Only the columns the projects_event format needs are read: never table `file_version`,
schema `coa_internal`, nor Oscar's own description, labels or extraction bookkeeping.
"""
import logging
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook  # pylint: disable=import-error
from airflow.sdk import task

from utils.config import get_env_variable

logger = logging.getLogger(__name__)

SUPPORTED_MODEL_VERSION = "0.3"
"""Major.minor of the COA target model this code was written for; any patch is accepted."""

MODEL_VERSION_QUERY = "SELECT model_version FROM coa.coa_meta"

_LIVE = "WHERE deleted_at IS NULL"

QUERIES: dict[str, str] = {
    "project": (
        "SELECT source_key, parent_key, kind, code, name, acronym, status, "
        "start_date::text AS start_date, end_date::text AS end_date, subjects, "
        "public_description, internal_description, generated_description "
        f"FROM coa.project {_LIVE} ORDER BY source_key"
    ),
    "funding": (
        "SELECT source_key, project_key, name, status, "
        "start_date::text AS start_date, end_date::text AS end_date, "
        "amount::text AS amount, currency, identifiers "
        f"FROM coa.funding {_LIVE} ORDER BY source_key"
    ),
    "participation": (
        "SELECT source_key, project_key, funding_key, person_key, role, "
        "start_date::text AS start_date, end_date::text AS end_date "
        f"FROM coa.participation {_LIVE} ORDER BY source_key"
    ),
    "organisation_role": (
        "SELECT source_key, project_key, funding_key, organisation_key, role, "
        "start_date::text AS start_date, end_date::text AS end_date "
        f"FROM coa.organisation_role {_LIVE} ORDER BY source_key"
    ),
    # Persons and organisations are read whatever their deleted_at: a live contribution
    # keeps its contributor, IKG manages the people and structures lifecycle.
    "person": (
        "SELECT source_key, given_name, family_name, identifiers "
        "FROM coa.person ORDER BY source_key"
    ),
    "organisation": (
        "SELECT source_key, name, short_name, type_label, country_code, city, url, identifiers "
        "FROM coa.organisation ORDER BY source_key"
    ),
}


class UnsupportedModelVersionError(RuntimeError):
    """The COA database holds a target model version this code was not written for."""


def get_coa_conn_id() -> str:
    """
    :return: the Airflow connection id of the COA database (COA_POSTGRES_CONN_ID)
    """
    return get_env_variable("COA_POSTGRES_CONN_ID")


def check_model_version(version: str | None) -> str:
    """
    Check that the COA target model version is supported.

    :param version: the value of coa.coa_meta.model_version
    :return: the version, when supported
    :raises UnsupportedModelVersionError: otherwise
    """
    expected = f"{SUPPORTED_MODEL_VERSION}.x"
    if version is None or version.split(".")[:2] != SUPPORTED_MODEL_VERSION.split("."):
        raise UnsupportedModelVersionError(
            f"COA target model version {version} is not supported, expected {expected}")
    return version


def _query(hook: PostgresHook, sql: str) -> list[dict[str, Any]]:
    conn = hook.get_conn()
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql)
            columns = [column[0] for column in cursor.description]
            return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        conn.close()


@task
def check_coa_model_version() -> str:
    """
    Read coa.coa_meta.model_version and fail the run when it is not supported.

    :return: the model version
    """
    hook = PostgresHook(postgres_conn_id=get_coa_conn_id())
    rows = _query(hook, MODEL_VERSION_QUERY)
    version = check_model_version(rows[0]["model_version"] if rows else None)
    logger.info("COA target model version %s", version)
    return version


@task
def fetch_coa_tables() -> dict[str, list[dict[str, Any]]]:
    """
    Read the COA tables needed to build the project documents.

    :return: {table name: list of rows as dicts}
    """
    hook = PostgresHook(postgres_conn_id=get_coa_conn_id())
    tables = {}
    for table, sql in QUERIES.items():
        tables[table] = _query(hook, sql)
        logger.info("Fetched %d rows from coa.%s", len(tables[table]), table)
    return tables
