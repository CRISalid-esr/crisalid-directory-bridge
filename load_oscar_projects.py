"""
DAG to load research projects from the crisalid-oscar-adapter (COA) database
and broadcast them to IKG as projects_event messages.

This DAG:
1. Checks the COA target model version (coa.coa_meta.model_version)
2. Fetches the COA tables, read-only, schema coa only
3. Converts them into one document per top-level project, in a single task
   (the output is a tree: no per-field tasks, no combine step)
4. Stores the documents in Redis under 'projects:oscar:<oscar identifier>'
5. Triggers the broadcast_entities DAG
"""
import logging

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator  # pylint: disable=import-error
from airflow.sdk import dag

from tasks.database import create_redis_connection, update_database
from tasks.oscar.convert_coa_projects import convert_coa_projects
from tasks.oscar.fetch_coa import check_coa_model_version, fetch_coa_tables
from utils.run_date import RUN_TIMESTAMP, triggered_logical_date

logger = logging.getLogger(__name__)


@dag(
    dag_id="load_oscar_projects",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["projects", "oscar", "postgresql"],
    max_active_tasks=10,
    default_args={
        "depends_on_past": False,
    }
)
def load_oscar_projects():
    """
    Load research projects from the COA database and convert them to projects_event documents.
    """
    entity_source = "oscar"
    entity_type = "projects"

    connexion = create_redis_connection()
    model_version = check_coa_model_version()
    tables = fetch_coa_tables()
    projects = convert_coa_projects(tables)
    redis_keys = update_database(
        result=projects,
        prefix=f"{entity_type}:{entity_source}:",  # projects:oscar:
        identifier_type="oscar",
    )

    # pylint: disable=duplicate-code
    trigger_broadcast = TriggerDagRunOperator(
        task_id='trigger_broadcast',
        trigger_dag_id='broadcast_entities',
        logical_date=triggered_logical_date(30),
        trigger_run_id=f'oscar_projects_run_{RUN_TIMESTAMP}',
        conf={
            "timestamp": RUN_TIMESTAMP,
            "entity_type": entity_type,
            "entity_source": entity_source,
        },
        wait_for_completion=False,
    )

    model_version >> tables  # pylint: disable=pointless-statement
    connexion >> redis_keys >> trigger_broadcast  # pylint: disable=pointless-statement


load_oscar_projects()
