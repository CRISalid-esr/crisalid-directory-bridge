import pytest
from airflow.sdk.exceptions import AirflowNotFoundException
from airflow.utils.state import TaskInstanceState

from test_utils.dags import run_task
from utils.redis import get_redis_client, get_redis_connection

CONN_ENV_VAR = "AIRFLOW_CONN_DATA_VERSIONING_REDIS"


@pytest.fixture(autouse=True)
def redis_conn_id(monkeypatch) -> None:
    """Use the connection id of .env.test, whatever the environment of the test run."""
    monkeypatch.setenv("CDB_REDIS_CONN_ID", "data_versioning_redis")


def test_connection_is_read_from_environment(monkeypatch):
    """The Redis connection comes from the AIRFLOW_CONN_* environment variable."""
    monkeypatch.setenv(CONN_ENV_VAR, "redis://:s3cret@redis-host:6380/0")
    connection = get_redis_connection()
    assert (connection.host, connection.port, connection.password) == ("redis-host", 6380, "s3cret")


def test_client_uses_connection_parameters(monkeypatch):
    """The Redis client is built from the connection host, port and password."""
    monkeypatch.setenv(CONN_ENV_VAR, "redis://:s3cret@redis-host:6380/0")
    kwargs = get_redis_client().connection_pool.connection_kwargs
    assert (kwargs["host"], kwargs["port"], kwargs["password"]) == ("redis-host", 6380, "s3cret")


def test_missing_connection_raises(monkeypatch):
    """An undeclared connection raises AirflowNotFoundException."""
    monkeypatch.delenv(CONN_ENV_VAR, raising=False)
    with pytest.raises(AirflowNotFoundException):
        get_redis_connection()


@pytest.mark.parametrize("dag", [{
    "task_name": "tasks.database.create_redis_connection",
    "param_names": [],
}], indirect=True)
def test_create_redis_connection_checks_server(dag, unique_logical_date, monkeypatch):
    """The task succeeds when Redis answers and returns the connection id."""
    monkeypatch.setenv(CONN_ENV_VAR, "redis://redis-host:6379/0")
    monkeypatch.setattr("redis.StrictRedis.ping", lambda self: True)
    ti = run_task(dag, "create_redis_connection", unique_logical_date)
    assert ti.state == TaskInstanceState.SUCCESS
    assert ti.xcom_pull(task_ids="create_redis_connection") == {"conn_id": "data_versioning_redis"}
