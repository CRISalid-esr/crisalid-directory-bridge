import json

import pytest
from airflow.utils.state import TaskInstanceState

from test_utils.dags import run_task

TEST_TASK_ID = "fetch_from_spreadsheet"

TESTED_TASK_NAME = 'tasks.fetch_from_spreadsheet.fetch_from_spreadsheet'


@pytest.mark.parametrize("dag, expected_result_path", [
    (
            {
                "task_name": TESTED_TASK_NAME,
                "param_names": ["entity_source", "entity_type"],
                "entity_source": "ldap",
                "entity_type": "people",
            },
            "./tests/data/test_data_from_people_identifiers.json"
    ),
],
                         indirect=["dag"],
                         ids=[
                             "test_fetch_from_spread_sheet"
                         ]
                         )
def test_fetch_from_spread_sheet(dag, expected_result_path, unique_logical_date, monkeypatch):
    """
    Test that data is fetched from a spreadsheet and returned as a list of dictionaries.
    """
    monkeypatch.setenv("PEOPLE_SPREADSHEET_PATH", "./tests/data/csv/people_identifiers.csv")
    ti = run_task(dag, TEST_TASK_ID, unique_logical_date)
    with open(expected_result_path, 'r', encoding='utf-8') as f:
        expected_result = json.load(f)
    assert ti.state == TaskInstanceState.SUCCESS
    assert ti.xcom_pull(task_ids=TEST_TASK_ID) == expected_result
