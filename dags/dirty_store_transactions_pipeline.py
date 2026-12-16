"""Clean dirty_store_transactions.csv from RustFS and load it into PostgreSQL.

Airflow reads this file from the main branch of the Git repository (GitDagBundle).
The pandas application is in the app/ folder of the same repository. Each run copies the
app from the Git checkout of the run to the spark_client container, so the code that runs
is always the code of the main branch. Nobody copies files by hand.

Tasks:
    wait_for_raw_file      the raw file is in s3://dataops-bronze/raw/
    deploy_app             SFTP: app/*.py and requirements.txt -> spark_client
    install_requirements   SSH: pip install -r requirements.txt in spark_client
    write_runtime_config   SFTP: a private .env file with the connection settings
    clean_and_load         SSH: python clean_transactions.py (full load)
    check_target_table     the target table has rows

Connections (Admin -> Connections):
    rustfs_conn        Amazon Web Services, endpoint_url http://rustfs:9000
    spark_client_ssh   SSH, host spark_client, login ssh_train
    postgres_traindb   Postgres, host postgres, database traindb
"""

from __future__ import annotations

import shlex
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.sftp.operators.sftp import SFTPOperator
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG, task

DAG_ID = "dirty_store_transactions_pipeline"

S3_CONN_ID = "rustfs_conn"
SSH_CONN_ID = "spark_client_ssh"
POSTGRES_CONN_ID = "postgres_traindb"

SOURCE_BUCKET = "dataops-bronze"
SOURCE_KEY = "raw/dirty_store_transactions.csv"
TARGET_SCHEMA = "public"
TARGET_TABLE = "clean_data_transactions"

# Used when rustfs_conn has no endpoint_url. spark_client and rustfs share one Docker network.
S3_ENDPOINT_FOR_APP = "http://rustfs:9000"

# The repository root of the Git checkout that this run uses: <repo>/dags/<this file>.
REPO_ROOT = Path(__file__).resolve().parents[1]
APP_FILES = ["clean_transactions.py", "requirements.txt"]
REMOTE_APP_DIR = "/home/ssh_train/dataops_app"
REMOTE_ENV_FILE = f"{REMOTE_APP_DIR}/.env"

default_args = {
    "owner": "dataops",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id=DAG_ID,
    description="RustFS dataops-bronze -> pandas cleaning in spark_client -> traindb (full load)",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    # Daily run for the daily file. The main_branch_change_trigger DAG also starts this DAG
    # after every new commit on the main branch.
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "pandas", "rustfs", "postgres"],
) as dag:
    wait_for_raw_file = S3KeySensor(
        task_id="wait_for_raw_file",
        aws_conn_id=S3_CONN_ID,
        bucket_name=SOURCE_BUCKET,
        bucket_key=SOURCE_KEY,
        mode="reschedule",
        poke_interval=60,
        timeout=60 * 60,
    )

    deploy_app = SFTPOperator(
        task_id="deploy_app",
        ssh_conn_id=SSH_CONN_ID,
        operation="put",
        local_filepath=[str(REPO_ROOT / "app" / name) for name in APP_FILES],
        remote_filepath=[f"{REMOTE_APP_DIR}/{name}" for name in APP_FILES],
        create_intermediate_dirs=True,
    )

    # pip may refuse a system Python (PEP 668). Then install with --break-system-packages
    # into the user site of ssh_train; this does not change the packages of other users.
    install_requirements = SSHOperator(
        task_id="install_requirements",
        ssh_conn_id=SSH_CONN_ID,
        command=(
            f"cd {REMOTE_APP_DIR} && "
            "(python3 -m pip install --user --quiet --disable-pip-version-check -r requirements.txt "
            "|| python3 -m pip install --user --quiet --disable-pip-version-check "
            "--break-system-packages -r requirements.txt)"
        ),
        cmd_timeout=30 * 60,
    )

    @task
    def write_runtime_config() -> None:
        """Write the settings of the app to a .env file that only ssh_train can read.

        The values come from Airflow connections. They are sent over SFTP and not in an SSH
        command, because SSHOperator writes its command to the task log.
        """
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from airflow.providers.ssh.hooks.ssh import SSHHook

        s3_hook = S3Hook(aws_conn_id=S3_CONN_ID)
        credentials = s3_hook.get_credentials()
        pg = PostgresHook.get_connection(POSTGRES_CONN_ID)
        settings = {
            "S3_ENDPOINT_URL": s3_hook.conn_config.endpoint_url or S3_ENDPOINT_FOR_APP,
            "AWS_ACCESS_KEY_ID": credentials.access_key,
            "AWS_SECRET_ACCESS_KEY": credentials.secret_key,
            "AWS_DEFAULT_REGION": s3_hook.conn_config.region_name or "us-east-1",
            "SOURCE_BUCKET": SOURCE_BUCKET,
            "SOURCE_KEY": SOURCE_KEY,
            "PG_HOST": pg.host,
            "PG_PORT": str(pg.port or 5432),
            "PG_DB": pg.schema or "traindb",
            "PG_USER": pg.login,
            "PG_PASSWORD": pg.password,
            "TARGET_SCHEMA": TARGET_SCHEMA,
            "TARGET_TABLE": TARGET_TABLE,
        }
        content = "".join(f"{key}={shlex.quote(str(value))}\n" for key, value in settings.items())

        with SSHHook(ssh_conn_id=SSH_CONN_ID).get_conn() as client:
            sftp = client.open_sftp()
            try:
                with sftp.open(REMOTE_ENV_FILE, "w") as remote_file:
                    remote_file.chmod(0o600)
                    remote_file.write(content)
            finally:
                sftp.close()
        print(f"Wrote {len(settings)} settings to {REMOTE_ENV_FILE} (values not logged)")

    # The .env file is deleted when the command ends, also after an error.
    clean_and_load = SSHOperator(
        task_id="clean_and_load",
        ssh_conn_id=SSH_CONN_ID,
        command=(
            f"cd {REMOTE_APP_DIR} && trap 'rm -f .env' EXIT && "
            "set -a && . ./.env && set +a && python3 clean_transactions.py"
        ),
        cmd_timeout=30 * 60,
    )

    @task
    def check_target_table() -> int:
        """Fail the run if the target table is empty after the load."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        rows = hook.get_first(f'SELECT count(*) FROM "{TARGET_SCHEMA}"."{TARGET_TABLE}"')[0]
        if rows == 0:
            raise ValueError(f"{TARGET_SCHEMA}.{TARGET_TABLE} is empty after the load")
        print(f"{TARGET_SCHEMA}.{TARGET_TABLE} has {rows} rows")
        return rows

    (
        wait_for_raw_file
        >> deploy_app
        >> install_requirements
        >> write_runtime_config()
        >> clean_and_load
        >> check_target_table()
    )
