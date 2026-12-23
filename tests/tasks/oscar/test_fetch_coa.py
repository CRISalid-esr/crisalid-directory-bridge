import re
from unittest.mock import MagicMock

import pytest

from tasks.oscar import fetch_coa
from tasks.oscar.fetch_coa import (QUERIES, UnsupportedModelVersionError, check_coa_model_version,
                                   check_model_version, fetch_coa_tables)


class FakeHook:
    """PostgresHook stand-in: answers each SQL statement with the rows of its table."""

    def __init__(self, rows_by_table: dict, fail: bool = False):
        self.rows_by_table = rows_by_table
        self.fail = fail
        self.statements: list[str] = []

    def get_conn(self):
        if self.fail:
            raise ConnectionError("connection refused")
        conn = MagicMock()
        cursor = conn.cursor.return_value.__enter__.return_value

        def execute(sql):
            self.statements.append(sql)
            table = re.search(r"FROM coa\.(\w+)", sql).group(1)
            rows = self.rows_by_table.get(table, [])
            columns = list(rows[0]) if rows else ["model_version"]
            cursor.description = [(column,) for column in columns]
            cursor.fetchall.return_value = [tuple(row.values()) for row in rows]

        cursor.execute.side_effect = execute
        return conn


@pytest.fixture(name="hook")
def hook_fixture(monkeypatch):
    holder = {}

    def factory(postgres_conn_id):
        holder["conn_id"] = postgres_conn_id
        return holder["hook"]

    monkeypatch.setattr(fetch_coa, "PostgresHook", factory)
    monkeypatch.setenv("COA_POSTGRES_CONN_ID", "coa_database")
    return holder


@pytest.mark.parametrize("version", ["0.3.0", "0.3.2"])
def test_supported_versions(version):
    assert check_model_version(version) == version


@pytest.mark.parametrize("version", ["0.4.0", "0.2.9", "1.3.0", None])
def test_unsupported_versions(version):
    with pytest.raises(UnsupportedModelVersionError, match=r"expected 0\.3\.x"):
        check_model_version(version)


def test_check_task_reads_coa_meta(hook):
    hook["hook"] = FakeHook({"coa_meta": [{"model_version": "0.3.0"}]})
    assert check_coa_model_version.function() == "0.3.0"
    assert hook["conn_id"] == "coa_database"


def test_check_task_fails_on_unsupported_version(hook):
    hook["hook"] = FakeHook({"coa_meta": [{"model_version": "0.4.0"}]})
    with pytest.raises(UnsupportedModelVersionError, match="0.4.0"):
        check_coa_model_version.function()


def test_check_task_fails_when_database_is_unreachable(hook):
    hook["hook"] = FakeHook({}, fail=True)
    with pytest.raises(ConnectionError):
        check_coa_model_version.function()


def test_fetch_returns_rows_by_table(hook):
    hook["hook"] = FakeHook({"project": [{"source_key": "oscar:project:1", "kind": "project"}]})
    tables = fetch_coa_tables.function()
    assert set(tables) == {"project", "funding", "participation", "organisation_role",
                           "person", "organisation"}
    assert tables["project"] == [{"source_key": "oscar:project:1", "kind": "project"}]


def test_fetch_never_reads_forbidden_data(hook):
    hook["hook"] = FakeHook({})
    fetch_coa_tables.function()
    statements = " ".join(hook["hook"].statements)
    assert all(sql.lstrip().upper().startswith("SELECT ") for sql in hook["hook"].statements)
    assert "*" not in statements
    for forbidden in (r"file_version", r"coa_internal", r"\bdescription\b", r"extraction_",
                      r"source_status_label", r"source_role_label", r"planned_hours",
                      r"parent_key FROM coa\.organisation"):
        assert not re.search(forbidden, statements), forbidden


@pytest.mark.parametrize("table", ["project", "funding", "participation", "organisation_role"])
def test_soft_deleted_rows_are_filtered(table):
    assert "WHERE deleted_at IS NULL" in QUERIES[table]


@pytest.mark.parametrize("table", ["person", "organisation"])
def test_persons_and_organisations_are_read_whole(table):
    assert "deleted_at" not in QUERIES[table]


def test_fetch_fails_when_database_is_unreachable(hook):
    hook["hook"] = FakeHook({}, fail=True)
    with pytest.raises(ConnectionError):
        fetch_coa_tables.function()
