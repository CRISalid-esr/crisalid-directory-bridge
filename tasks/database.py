import json
import logging

from airflow.sdk import task

from utils.redis import get_redis_client, get_redis_conn_id
from utils.run_date import run_timestamp

logger = logging.getLogger(__name__)


@task(task_id="read_entity_keys_from_redis")
def read_entity_keys_from_redis(entity_type: str, entity_source: str) -> list[str]:
    """
    Read structures from Redis.

    :param entity_type: the type of the entity e.g. 'structures'
    :param entity_source: the source of the entity e.g 'ldap'
    :return: List of keys of the sorted sets in Redis
    """
    prefix = f"{entity_type}:{entity_source}:"
    client = get_redis_client()
    logger.info("Reading keys from Redis with prefix: %s", prefix)
    keys = client.keys(f"{prefix}*")
    return [key.decode('utf-8') for key in keys]


@task
def read_entities_with_scores_from_redis(entity_keys: list[str], timestamp: str) -> list[dict]:
    """
    Read structures from Redis.

    :param entity_keys: list of keys of the sorted set in Redis
    :param arguments: dict with the timenstand and entity type and source
    :return: List of dictionaries of the 2 most recent records of the structure with the scores
    """
    client = get_redis_client()
    entities_with_scores: list[dict] = []
    for redis_key in entity_keys:
        data = client.zrevrangebyscore(
            redis_key, timestamp, '-inf', start=0, num=2, withscores=True
        )
        entities_with_scores.append(
            {str(int(d[1])): json.loads(d[0].decode('utf-8')) for d in data}
        )
    return entities_with_scores


@task
def update_database(result: dict, prefix: str, identifier_type: str = "local",
                    **kwargs) -> list[str]:
    """
    Update the database with the result of a task.

    :param result: the converted result
    :param prefix: the prefix to use for the Redis key
    :param identifier_type: type of the identifier whose value ends the Redis key
    :param kwargs:
    :return:
    """
    redis_keys = []
    client = get_redis_client()
    for entry in result.values():
        logger.debug(">>> Updating database with entry: %s", entry)
        timestamp = run_timestamp(kwargs)
        logger.debug("> Timestamp: %s", timestamp)
        identifier = next(
            (i['value'] for i in entry.get('identifiers', []) if i.get('type') == identifier_type),
            None
        )
        assert identifier is not None, f"Identifier is None in {entry}"
        redis_key = f"{prefix}{identifier}"
        logger.debug("> Redis key: %s", redis_key)
        serialized_entry = json.dumps({"data": entry, "timestamp": timestamp})
        client.zremrangebyscore(redis_key, timestamp, timestamp)
        client.zadd(redis_key, {serialized_entry: timestamp})
        redis_keys.append(redis_key)
        logger.debug(">Database updated for key: %s", redis_key)
    return redis_keys


@task
def create_redis_connection() -> dict:
    """
    Check that the Redis connection is declared (AIRFLOW_CONN_<CDB_REDIS_CONN_ID> environment
    variable) and that the Redis server answers.
    :return: the connection id
    """
    conn_id = get_redis_conn_id()
    assert get_redis_client().ping(), f"Redis server of connection {conn_id} does not answer"
    logger.info("Redis connection %s is available", conn_id)
    return {"conn_id": conn_id}
