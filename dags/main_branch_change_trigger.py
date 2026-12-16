"""Start the pipeline after every new commit on the main branch.

How it works:
1. The GitDagBundle follows the main branch and fetches new commits every 30 seconds.
   A new commit makes Airflow parse the DAGs again; new runs use the new commit.
2. This DAG runs every 2 minutes. It reads the commit of its own run and compares it with
   the commit that started the pipeline last time (Airflow Variable).
3. If the commit is new, it starts dirty_store_transactions_pipeline and saves the commit.
   If not, the run ends and the other tasks are skipped.

So a merge of a pull request into main starts the pipeline within about 2.5 minutes,
without a webhook from GitHub to the local Airflow.
"""

from __future__ import annotations

import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG, Variable, task

PIPELINE_DAG_ID = "dirty_store_transactions_pipeline"
LAST_COMMIT_VARIABLE = "dirty_store_transactions_last_triggered_commit"


def _commit_of_this_run(context) -> str:
    """Return the Git commit (bundle version) that this task runs from."""
    # A task started by the scheduler has the bundle of its run. "airflow dags test" runs the
    # task in-process without it, and the bundle has no version when versioning is off.
    bundle = getattr(context["ti"], "bundle_instance", None)
    version = getattr(bundle, "version", None)
    if version:
        return version
    # The checkout of the bundle is a Git clone, so ask Git directly.
    return subprocess.run(
        ["git", "-C", str(Path(__file__).resolve().parent), "rev-parse", "HEAD"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


with DAG(
    dag_id="main_branch_change_trigger",
    description=f"Starts {PIPELINE_DAG_ID} when a new commit arrives on the main branch",
    start_date=datetime(2026, 12, 1),
    schedule=timedelta(minutes=2),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "dataops", "retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["dataops", "cicd"],
) as dag:

    @task.short_circuit
    def is_new_commit(**context) -> str | None:
        commit = _commit_of_this_run(context)
        last_commit = Variable.get(LAST_COMMIT_VARIABLE, default=None)
        print(f"Commit of this run: {commit}. Commit of the last trigger: {last_commit}")
        if commit == last_commit:
            print("No new commit on main. Nothing to do.")
            return None
        return commit

    commit = is_new_commit()

    trigger_pipeline = TriggerDagRunOperator(
        task_id="trigger_pipeline",
        trigger_dag_id=PIPELINE_DAG_ID,
        # One pipeline run per commit. A retry with the same commit does not start a second run.
        trigger_run_id="git_main__{{ ti.xcom_pull(task_ids='is_new_commit')[:12] }}",
        skip_when_already_exists=True,
        conf={"git_commit": "{{ ti.xcom_pull(task_ids='is_new_commit') }}"},
        wait_for_completion=False,
    )

    @task(trigger_rule="none_failed_min_one_success")
    def remember_commit(commit: str) -> None:
        Variable.set(LAST_COMMIT_VARIABLE, commit)
        print(f"Saved {commit} as the last triggered commit")

    commit >> trigger_pipeline >> remember_commit(commit)
