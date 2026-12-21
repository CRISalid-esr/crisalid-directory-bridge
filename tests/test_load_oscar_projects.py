import copy
import fnmatch
import json
from pathlib import Path
from types import SimpleNamespace

import pendulum
import pytest
from airflow.models import DagBag

from tasks.compute_status import compute_entity_statuses
from tasks.database import (read_entities_with_scores_from_redis, read_entity_keys_from_redis,
                            update_database)
from tasks.oscar.convert_coa_projects import convert_projects
from test_utils.dags import assert_dag_dict_equal

ROOT = Path(__file__).resolve().parent.parent
FIXTURE = ROOT / "tests" / "data" / "oscar" / "coa_tables.json"
TIDES = "oscar:project:1042"
ABORTED = "oscar:project:2003"


def test_dag_structure():
    dagbag = DagBag(dag_folder=str(ROOT / "load_oscar_projects.py"))
    assert not dagbag.import_errors
    dag = dagbag.get_dag("load_oscar_projects")
    assert_dag_dict_equal({
        "create_redis_connection": ["update_database"],
        "check_coa_model_version": ["fetch_coa_tables"],
        "fetch_coa_tables": ["convert_coa_projects"],
        "convert_coa_projects": ["update_database"],
        "update_database": ["trigger_broadcast"],
        "trigger_broadcast": [],
    }, dag)
    trigger = dag.get_task("trigger_broadcast")
    assert trigger.trigger_dag_id == "broadcast_entities"
    assert trigger.conf["entity_type"] == "projects"
    assert trigger.conf["entity_source"] == "oscar"


class FakeRedis:
    """Sorted sets in memory, enough for update_database and broadcast_entities reads."""

    def __init__(self):
        self.sets: dict[str, dict[bytes, float]] = {}

    def zremrangebyscore(self, key, low, high):
        members = self.sets.get(key, {})
        for member, score in list(members.items()):
            if float(low) <= score <= float(high):
                del members[member]

    def zadd(self, key, mapping):
        self.sets.setdefault(key, {}).update(
            {member.encode(): float(score) for member, score in mapping.items()})

    def keys(self, pattern):
        return [key.encode() for key in self.sets if fnmatch.fnmatch(key, pattern)]

    def zrevrangebyscore(self, key, high, low, start, num, withscores):  # pylint: disable=too-many-arguments
        assert low == '-inf' and withscores
        members = [(m, s) for m, s in self.sets.get(key, {}).items() if s <= float(high)]
        return sorted(members, key=lambda item: -item[1])[start:start + num]


@pytest.fixture(name="redis")
def redis_fixture(monkeypatch):
    fake = FakeRedis()
    monkeypatch.setattr("tasks.database.get_redis_client", lambda: fake)
    return fake


@pytest.fixture(name="tables")
def tables_fixture() -> dict:
    with FIXTURE.open(encoding="utf-8") as fixture_file:
        return json.load(fixture_file)


def _run(tables: dict, day: int) -> dict[str, str]:
    """Store the converted projects as a run of that day, then compute the statuses."""
    date = pendulum.datetime(2026, 12, day, tz="UTC")
    timestamp = str(int(date.timestamp()))
    update_database.function(convert_projects(tables), prefix="projects:oscar:",
                             identifier_type="oscar",
                             dag_run=SimpleNamespace(logical_date=date, run_after=date))
    keys = read_entity_keys_from_redis.function(entity_type="projects", entity_source="oscar")
    states = read_entities_with_scores_from_redis.function(entity_keys=keys, timestamp=timestamp)
    statuses = compute_entity_statuses.function(entities_with_scores=states, timestamp=timestamp)
    return {next(i["value"] for i in s["data"]["identifiers"] if i["type"] == "oscar"):
            s["status"] for s in statuses}


def test_statuses_over_runs(redis, tables):
    assert _run(tables, 1) == {TIDES: "created", ABORTED: "created"}
    assert set(redis.sets) == {f"projects:oscar:{TIDES}", f"projects:oscar:{ABORTED}"}

    assert _run(tables, 2) == {TIDES: "unchanged", ABORTED: "unchanged"}

    renamed = copy.deepcopy(tables)
    for row in renamed["organisation"]:
        if row["source_key"] == "oscar:organization:6412":
            row["name"] = "Université Exemple (renamed)"
    assert _run(renamed, 3) == {TIDES: "updated", ABORTED: "updated"}

    soft_deleted = copy.deepcopy(renamed)
    soft_deleted["project"] = [row for row in soft_deleted["project"]
                               if row["source_key"] != ABORTED]
    assert _run(soft_deleted, 4) == {TIDES: "unchanged", ABORTED: "deleted"}


def test_removed_funding_updates_the_project(redis, tables):
    _run(tables, 1)
    tables["funding"] = [row for row in tables["funding"]
                         if row["source_key"] != "oscar:activity:2089"]
    assert _run(tables, 2)[TIDES] == "updated"
