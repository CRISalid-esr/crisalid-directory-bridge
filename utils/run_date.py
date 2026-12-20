"""
Version timestamp of a DAG run, shared by the load DAGs and broadcast_entities.

It is the logical date of the run or, for runs triggered without a logical date
(allowed by Airflow 3 from the CLI or the REST API), the time the run was triggered.
"""

# Jinja expression of the run date, for templated operator fields. Read from dag_run:
# the logical_date context variable is undefined for a run without logical date.
_RUN_DATE = "(dag_run.logical_date or dag_run.run_after)"

# Templated run timestamp in seconds, equal to run_timestamp() of the tasks of the same run
RUN_TIMESTAMP = "{{ " + _RUN_DATE + ".timestamp() | int }}"


def run_timestamp(context: dict) -> int:
    """
    Version timestamp of the DAG run, for task code.

    :param context: the task context
    :return: the timestamp in seconds
    """
    dag_run = context['dag_run']
    date = dag_run.logical_date or dag_run.run_after
    return int(date.timestamp())


def triggered_logical_date(delay_seconds: int) -> str:
    """
    Templated logical date of a DAG run triggered by this run: the run date plus a delay.

    :param delay_seconds: the delay in seconds
    :return: the Jinja template
    """
    return "{{ (" + _RUN_DATE + f" + macros.timedelta(seconds={delay_seconds})).isoformat() }}}}"
