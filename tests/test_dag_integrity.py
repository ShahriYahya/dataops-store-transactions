"""The DAG files import without errors and have the expected structure.

Needs Apache Airflow with the amazon, postgres, ssh and sftp providers (see the CI workflow).
The tests read the parsed DAGs from DagBag.dags. They do not need an Airflow database:
in Airflow 3, DagBag.get_dag() reads the database.
"""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_FOLDER))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_exist(dagbag):
    assert {
        "dirty_store_transactions_pipeline",
        "main_branch_change_trigger",
        "upload_raw_dataset",
    } <= set(dagbag.dag_ids)


def test_pipeline_runs_app_with_ssh_operator(dagbag):
    dag = dagbag.dags.get("dirty_store_transactions_pipeline")
    task = dag.get_task("clean_and_load")
    assert type(task).__name__ == "SSHOperator"
    assert "clean_transactions.py" in task.command


def test_pipeline_task_order(dagbag):
    dag = dagbag.dags.get("dirty_store_transactions_pipeline")
    order = ["wait_for_raw_file", "deploy_app", "install_requirements",
             "write_runtime_config", "clean_and_load", "check_target_table"]
    for upstream, downstream in zip(order, order[1:]):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_deployed_files_exist_in_repository(dagbag):
    dag = dagbag.dags.get("dirty_store_transactions_pipeline")
    for path in dag.get_task("deploy_app").local_filepath:
        assert Path(path).is_file(), path


def test_trigger_points_to_pipeline(dagbag):
    dag = dagbag.dags.get("main_branch_change_trigger")
    assert dag.get_task("trigger_pipeline").trigger_dag_id == "dirty_store_transactions_pipeline"
