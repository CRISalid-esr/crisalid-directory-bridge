import logging

import redis
from airflow.sdk import BaseHook, Connection

from utils.config import get_env_variable

logger = logging.getLogger(__name__)


def get_redis_conn_id() -> str:
    """
    Get the Redis connection ID from the environment variables.
    :return: The Redis connection ID
    """
    redis_conn_id = get_env_variable("CDB_REDIS_CONN_ID")
    assert redis_conn_id is not None, "No Redis connection ID found"
    return redis_conn_id


def get_redis_connection() -> Connection:
    """
    Get the Redis connection, declared by the AIRFLOW_CONN_<CDB_REDIS_CONN_ID> environment variable
    (e.g. AIRFLOW_CONN_DATA_VERSIONING_REDIS=redis://host:6379/0).
    :return: the Airflow connection
    :raises AirflowNotFoundException: if the connection is not declared
    """
    return BaseHook.get_connection(get_redis_conn_id())


def get_redis_client() -> redis.StrictRedis:
    """
    Get a Redis client from the Airflow Redis connection.
    :return: the Redis client
    """
    connection = get_redis_connection()
    client_params = {
        'host': connection.host,
        'port': connection.port,
    }
    if connection.password:
        client_params['password'] = connection.password
    return redis.StrictRedis(**client_params)
