import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pendulum

from tasks.database import update_database

LOGICAL_DATE = pendulum.datetime(2026, 12, 1, tz="UTC")


def _run(monkeypatch, result: dict, **arguments) -> tuple[list[str], MagicMock]:
    client = MagicMock()
    monkeypatch.setattr("tasks.database.get_redis_client", lambda: client)
    dag_run = SimpleNamespace(logical_date=LOGICAL_DATE, run_after=LOGICAL_DATE)
    keys = update_database.function(result, dag_run=dag_run, **arguments)
    return keys, client


def test_key_uses_local_identifier_by_default(monkeypatch):
    entry = {"identifiers": [{"type": "orcid", "value": "0000"}, {"type": "local", "value": "U01"}]}
    keys, client = _run(monkeypatch, {"U01": entry}, prefix="structures:ldap:")
    assert keys == ["structures:ldap:U01"]
    stored = client.zadd.call_args.args
    assert stored[0] == "structures:ldap:U01"
    assert json.loads(next(iter(stored[1]))) == {"data": entry,
                                                  "timestamp": int(LOGICAL_DATE.timestamp())}


def test_key_uses_given_identifier_type(monkeypatch):
    entry = {"identifiers": [{"type": "oscar", "value": "oscar:project:1042"}]}
    keys, _ = _run(monkeypatch, {"oscar:project:1042": entry},
                   prefix="projects:oscar:", identifier_type="oscar")
    assert keys == ["projects:oscar:oscar:project:1042"]
