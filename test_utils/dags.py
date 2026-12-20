import pendulum
from airflow import DAG
from airflow.models import DagModel, TaskInstance
from airflow.models.dagbundle import DagBundleModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.serialization.serialized_objects import LazyDeserializedDAG
from airflow.utils.session import NEW_SESSION, provide_session
from sqlalchemy import select
from sqlalchemy.orm import Session

BUNDLE_NAME = "tests"
TEST_DAG_ID = "fixture_dag_id"
DATA_INTERVAL_START = pendulum.datetime(2024, 1, 1, tz="UTC")


def assert_dag_dict_equal(structure: dict, dag: DAG) -> None:
    """
    Controls the internal structure of the DAG by comparing the task_dict
    to a provided dictionary
    :param structure: Dictionary containing the structure of the DAG
    :param dag: DAG object to compare
    :return: None
    """
    assert dag.task_dict.keys() == structure.keys()
    for task_id, downstream_list in structure.items():
        assert dag.has_task(task_id)
        task = dag.get_task(task_id)
        assert task.downstream_task_ids == set(downstream_list)


@provide_session
def serialize_dag(dag: DAG, *, session: Session = NEW_SESSION) -> None:
    """
    Register the DAG (bundle, DagModel, serialized DAG) in the metadata database,
    as the DAG processor would do. Required before running it with dag.test().
    :param dag: DAG to register
    :param session: SQLAlchemy session (provided)
    :return: None
    """
    if session.scalar(select(DagBundleModel).where(DagBundleModel.name == BUNDLE_NAME)) is None:
        session.add(DagBundleModel(name=BUNDLE_NAME))
        session.flush()

    dag_model = session.scalar(select(DagModel).where(DagModel.dag_id == dag.dag_id))
    if dag_model is None:
        dag_model = DagModel(dag_id=dag.dag_id, bundle_name=BUNDLE_NAME)
        dag_model.is_active = True
        dag_model.is_paused = False
        session.add(dag_model)
    else:
        dag_model.bundle_name = BUNDLE_NAME
    session.flush()

    SerializedDagModel.write_dag(dag=LazyDeserializedDAG.from_dag(dag),
                                 bundle_name=BUNDLE_NAME, session=session)


def run_task(dag: DAG, task_id: str, logical_date: pendulum.DateTime | None,
             run_after: pendulum.DateTime | None = None) -> TaskInstance:
    """
    Run the test DAG in-process with dag.test() and return the task instance of task_id.
    The task outcome is reported by ti.state, its result by ti.xcom_pull(task_ids=task_id).
    :param dag: DAG to run
    :param task_id: id of the task instance to return
    :param logical_date: logical date of the DAG run, None for a run without logical date
    :param run_after: trigger time of the DAG run (default: now)
    :return: the finished task instance
    """
    serialize_dag(dag)
    dag_run = dag.test(logical_date=logical_date, run_after=run_after)
    return dag_run.get_task_instance(task_id)
