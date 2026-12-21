from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pendulum
import pytest
from airflow.sdk.execution_time import macros
from airflow.utils.state import TaskInstanceState

from test_utils.dags import run_task
from utils.run_date import run_timestamp

LOAD_DAG_IDS = [
    "load_ldap_people",
    "load_ldap_structures",
    "load_oscar_projects",
    "load_pg_people",
    "load_spreadsheet_people",
    "load_spreadsheet_structures",
]
LOGICAL_DATE = pendulum.datetime(2026, 3, 1, 8, 30, 15, tz="UTC")
# The task context gives run_after as a standard datetime
RUN_AFTER = datetime(2026, 3, 2, 9, 45, 30, 500000, tzinfo=timezone.utc)
RUN_AFTER_TIMESTAMP = 1772444730


class FakeRedis:  # pylint: disable=too-few-public-methods
    """Record the scores written by update_database."""

    def __init__(self):
        self.scores = {}

    def zremrangebyscore(self, *_args):
        """Nothing to remove in an empty fake."""

    def zadd(self, key, mapping):
        """Record the score of each written entry."""
        self.scores[key] = list(mapping.values())


def test_run_timestamp_is_logical_date():
    """A run with a logical date is versioned by its logical date."""
    context = {"logical_date": LOGICAL_DATE,
               "dag_run": SimpleNamespace(logical_date=LOGICAL_DATE, run_after=RUN_AFTER)}
    assert run_timestamp(context) == LOGICAL_DATE.int_timestamp


def test_run_timestamp_falls_back_to_run_after():
    """A run without logical date is versioned by its trigger time."""
    context = {"dag_run": SimpleNamespace(logical_date=None, run_after=RUN_AFTER)}
    assert run_timestamp(context) == RUN_AFTER_TIMESTAMP


@pytest.mark.parametrize("dag", [{
    "task_name": "tasks.database.update_database",
    "param_names": ["result", "prefix"],
    "result": {"u1": {"identifiers": [{"type": "local", "value": "U1"}]}},
    "prefix": "structures:test:",
}], indirect=True)
def test_update_database_without_logical_date(dag, monkeypatch):
    """update_database runs without logical date and versions the data by the trigger time."""
    fake_redis = FakeRedis()
    monkeypatch.setattr("tasks.database.get_redis_client", lambda: fake_redis)
    ti = run_task(dag, "update_database", logical_date=None, run_after=RUN_AFTER)
    assert ti.state == TaskInstanceState.SUCCESS
    assert fake_redis.scores == {"structures:test:U1": [RUN_AFTER_TIMESTAMP]}


@pytest.mark.parametrize("dag_id", LOAD_DAG_IDS)
@pytest.mark.parametrize("logical_date", [LOGICAL_DATE, None],
                         ids=["logical_date", "no_logical_date"])
def test_trigger_broadcast_templates(dagbag, dag_id, logical_date):
    """
    The broadcast_entities run is triggered with the timestamp used by update_database,
    with or without logical date.
    """
    trigger = dagbag.get_dag(dag_id).get_task("trigger_broadcast")
    # As in the task context, logical_date is left out for a run without logical date
    context = {
        "dag_run": SimpleNamespace(logical_date=logical_date, run_after=RUN_AFTER),
        "macros": macros,
    }
    if logical_date is not None:
        context["logical_date"] = logical_date
    expected = str(run_timestamp(context))
    run_date = logical_date or RUN_AFTER

    assert trigger.render_template(trigger.conf["timestamp"], context) == expected
    assert trigger.render_template(trigger.trigger_run_id, context).endswith(f"_run_{expected}")
    triggered = datetime.fromisoformat(trigger.render_template(trigger.logical_date, context))
    assert run_date < triggered <= run_date + timedelta(seconds=30)
