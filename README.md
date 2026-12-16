# DataOps assignment: dirty store transactions pipeline

This project cleans `dirty_store_transactions.csv` and loads it into PostgreSQL.
Airflow 3.4 reads the DAGs from the `main` branch of this repository (Git DAG bundle).
A merge into `main` starts the pipeline automatically. Nobody copies code to the containers by hand.

Result of the last run: `traindb.public.clean_data_transactions` has **5,941 rows** from **155 stores**.

## How it works

```text
 laptop (VS Code)          GitHub                              Airflow 3.4 (docker compose)
 commit + push to dev  ->  PR dev -> main                  ->  GitDagBundle reads dags/ of main (every 30 s)
                           1 approval + "tests" check          main_branch_change_trigger sees the new commit
                           required (protected branch)         and starts dirty_store_transactions_pipeline

 dirty_store_transactions_pipeline
   wait_for_raw_file      RustFS  s3://dataops-bronze/raw/dirty_store_transactions.csv exists
   deploy_app             SFTP    app/ of this commit -> spark_client:/home/ssh_train/dataops_app
   install_requirements   SSH     pip install -r requirements.txt       (in spark_client)
   write_runtime_config   SFTP    private .env with the connection settings (deleted after the run)
   clean_and_load         SSH     python3 clean_transactions.py          (SSHOperator, in spark_client)
   check_target_table     SQL     traindb.public.clean_data_transactions has rows
```

| Requirement of the assignment | Where it is done |
|:---|:---|
| Raw data in RustFS `dataops-bronze`, object `raw/dirty_store_transactions.csv` | Step 6 below, or the `upload_raw_dataset` DAG |
| Development on `dev`, merge to `main` with a reviewed and approved PR | Branch protection on `main` (step 9) |
| A merge to `main` starts the Airflow workflow | `dags/main_branch_change_trigger.py` |
| Cleaning with Pandas | `app/clean_transactions.py` |
| Run in `spark_client` with `SSHOperator` | Task `clean_and_load` |
| Write to `traindb.public.clean_data_transactions`, full load | `TRUNCATE` and `INSERT` in one transaction |
| No manual transfer of code | Task `deploy_app` copies `app/` from the Git commit of the run |
| CI with Git and `GitDagBundle`, CD with Airflow | Bundle `dataops_repo` follows `main`; the trigger DAG starts the pipeline |

## Repository layout

| Path | Content |
|:---|:---|
| `app/clean_transactions.py` | Pandas application: read from RustFS, clean, full load to PostgreSQL |
| `app/requirements.txt` | Python packages of the application, installed in `spark_client` |
| `dags/dirty_store_transactions_pipeline.py` | The pipeline DAG (`@daily`, and after every new commit on `main`) |
| `dags/main_branch_change_trigger.py` | Starts the pipeline once for each new commit on `main` (every 2 minutes) |
| `dags/upload_raw_dataset.py` | Optional data generator: uploads the dataset to RustFS (manual trigger) |
| `tests/test_clean_transactions.py` | 17 unit tests of the cleaning rules |
| `tests/test_dag_integrity.py` | 6 tests: the DAGs import, task order, `SSHOperator`, deployed files exist |
| `.github/workflows/ci.yml` | Runs the tests on every push to `dev` and every PR to `main` |

## Data cleaning

| Problem in the raw file | Rule |
|:---|:---|
| Special characters in `STORE_LOCATION` (`New York(`, `Miami*`, `Washington#`) | Keep only letters and spaces, title case |
| Special characters in `PRODUCT_ID` (`90774230]`, `12345678^`) | Keep only letters and digits; must be 8 digits + an optional letter |
| `$` in `MRP`, `CP`, `DISCOUNT`, `SP` | Remove `$` and `,`, convert to numbers; negative values are invalid |
| Missing values | Location: from the same store. Category: from the same product, else `Unknown`. `MRP`, `DISCOUNT`, `SP`: calculated from the other two (`SP = MRP - DISCOUNT`). Rows that still miss a value are removed |
| Invalid values | Invalid store ID, product ID or date, or prices that do not match `SP = MRP - DISCOUNT`: the row is removed |
| Duplicates | Exact duplicates are removed, then duplicates on (`store_id`, `product_id`, `transaction_date`) |

Result: 37,853 rows read, 31,912 duplicates removed, 5,941 rows written. Each transaction is in the
file 6 or 7 times, often with a different special character in the location. The file has no empty
cells, but the rules for missing values are covered by the unit tests.

**Target table** `traindb.public.clean_data_transactions`

| Column | Type |
|:---|:---|
| `store_id`, `store_location`, `product_category`, `product_id` | VARCHAR |
| `mrp`, `cp`, `discount`, `sp` | NUMERIC(12,2) |
| `transaction_date` | DATE |
| `loaded_at` | TIMESTAMPTZ (load time) |

Primary key: (`store_id`, `product_id`, `transaction_date`).
**Full load:** each run does `TRUNCATE` and `INSERT` in one transaction, so readers see the old rows
until the new rows are committed. If no row is valid, the table is not changed and the run fails.

## Environment

The course `docker compose` project (`airflow3`, project name `airflow3-dataops`):

| Service | Role |
|:---|:---|
| `airflow-apiserver`, `-scheduler`, `-dag-processor`, `-triggerer` | Airflow 3.4.0, UI on https://localhost:8080 |
| `postgres` | Airflow metadata database and the `traindb` database |
| `rustfs` | S3 compatible object storage. API http://localhost:9000, console http://localhost:9001 |
| `spark_client` | Python 3.12 with pandas and an SSH server (user `ssh_train`) |

The official Airflow image already has the `ssh`, `sftp`, `amazon`, `postgres` and `git` providers.

## One-time setup

The commands are for Windows PowerShell 5.1. Run them in the course folder (`airflow3`) unless a step
says otherwise. `<...>` means "put your own value here, without `<` and `>`".

### 1. Trust public certificates in the Airflow containers

The containers must trust github.com and Airflow's self-signed certificate. Build a CA bundle with both:

```powershell
docker run --rm --user root --entrypoint sh -v "${PWD}\config\certs:/certs" apache/airflow:3.4.0 -c "cat /etc/ssl/certs/ca-certificates.crt /certs/airflow.crt > /certs/ca-bundle.crt"
```

In `docker-compose.yaml`, under `&airflow-common-env`:

```yaml
    REQUESTS_CA_BUNDLE: /opt/airflow/config/certs/ca-bundle.crt
    SSL_CERT_FILE: /opt/airflow/config/certs/ca-bundle.crt
```

With `airflow.crt` alone, Git cannot clone from github.com.

### 2. Point the Git DAG bundle to this repository

In `docker-compose.yaml`, under `&airflow-common-env`:

```yaml
    AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST: >-
      [
        {"name": "dataops_repo",
         "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
         "kwargs": {"tracking_ref": "main", "git_conn_id": "github_conn",
                    "repo_url": "https://github.com/ShahriYahya/dataops-store-transactions.git",
                    "subdir": "dags", "refresh_interval": 30}}
      ]
```

`tracking_ref: main` means that only merged code runs. The `app/` folder is in the same clone, so
the pipeline deploys the application of the same commit as the DAG.

### 3. Start the containers

```powershell
docker compose config --quiet
docker compose up --build -d
docker compose ps
```

Wait about 2 minutes: `spark_client` installs its SSH server at start-up.

### 4. Create the `traindb` database

```powershell
docker compose exec postgres psql -U airflow -c "CREATE USER train WITH PASSWORD '<train-password>';" -c "CREATE DATABASE traindb OWNER train;"
```

The application creates the table on its first run.

### 5. Airflow connections

Three connections with the CLI (URI format, so PowerShell does not break JSON quotes):

```powershell
docker compose exec airflow-scheduler airflow connections add rustfs_conn --conn-uri "aws://<rustfs-access-key>:<rustfs-secret-key>@/?endpoint_url=http%3A%2F%2Frustfs%3A9000&region_name=us-east-1"

docker compose exec airflow-scheduler airflow connections add spark_client_ssh --conn-uri "ssh://ssh_train:<ssh_train-password>@spark_client:22/?no_host_key_check=true"

docker compose exec airflow-scheduler airflow connections add postgres_traindb --conn-uri "postgres://train:<train-password>@postgres:5432/traindb"
```

The GitHub connection in the UI, so that the token is not saved in the shell history:
**Admin -> Connections -> +**

| Field | Value |
|:---|:---|
| Connection ID | `github_conn` |
| Connection Type | `Git` |
| Repository URL | `https://github.com/ShahriYahya/dataops-store-transactions.git` |
| Login | GitHub username |
| Password / Token | Fine-grained token with *Contents: Read-only* for this repository |

Then restart the components that read the bundle and check the log:

```powershell
docker compose restart airflow-dag-processor airflow-scheduler
docker compose logs airflow-dag-processor --since 2m | Select-String -Pattern "dataops_repo|fatal"
```

`Version changed for dataops_repo, new version: <commit>` means that the clone works.

### 6. Upload the dataset to RustFS

Option A: trigger the `upload_raw_dataset` DAG (after the first merge). It creates the bucket if it
is missing.

Option B: upload by hand. The object name must be exactly `raw/dirty_store_transactions.csv`:

```powershell
Invoke-WebRequest -Uri "https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/dirty_store_transactions.csv" -OutFile "$env:USERPROFILE\Downloads\dirty_store_transactions.csv"
docker compose cp "$env:USERPROFILE\Downloads\dirty_store_transactions.csv" airflow-scheduler:/tmp/dirty_store_transactions.csv
docker compose exec airflow-scheduler python -c "import boto3; c=boto3.client('s3', endpoint_url='http://rustfs:9000', aws_access_key_id='<rustfs-access-key>', aws_secret_access_key='<rustfs-secret-key>', region_name='us-east-1'); b='dataops-bronze'; c.create_bucket(Bucket=b) if b not in [x['Name'] for x in c.list_buckets()['Buckets']] else None; c.upload_file('/tmp/dirty_store_transactions.csv', b, 'raw/dirty_store_transactions.csv'); print('uploaded')"
```

### 7. Protect `main` on GitHub

Branch protection for private repositories needs GitHub Pro or Team, so this repository is public.
It contains no passwords or tokens.

**Settings -> Branches -> Add classic branch protection rule** for `main`:

- Require a pull request before merging, with **1** required approval
- Require status checks to pass before merging: `tests`
- Do not allow bypassing the above settings

GitHub does not let you approve your own PR, so a collaborator reviews it
(**Settings -> Collaborators**).

### 8. First merge and unpause

After the first PR from `dev` to `main` is merged, the DAGs appear within 30 seconds.
They are paused at creation. Unpause the pipeline first, then the trigger:

```powershell
docker compose exec airflow-scheduler airflow dags unpause dirty_store_transactions_pipeline
docker compose exec airflow-scheduler airflow dags unpause main_branch_change_trigger
```

## Daily work (CI/CD flow)

1. Change code on `dev`, commit and push. GitHub Actions runs the 23 tests.
2. Open a PR from `dev` to `main`. A reviewer approves it, and the `tests` check must be green.
3. Merge. Do not delete the `dev` branch.
4. **CI:** within 30 seconds the Git DAG bundle fetches the new commit of `main`.
5. **CD:** within 2 minutes `main_branch_change_trigger` starts the pipeline with the run ID
   `git_main__<commit>`. The pipeline copies `app/` of this commit to `spark_client` and runs it.

Keep the local branches up to date after a merge:

```powershell
git checkout main
git pull
git checkout dev
git merge main
git push
```

### Why a trigger DAG starts the pipeline

GitHub cannot call the Airflow API on `localhost`, so a webhook or a GitHub Action cannot start
the DAG. `main_branch_change_trigger` runs every 2 minutes. It compares the commit of its run
(the bundle version) with the Airflow Variable `dirty_store_transactions_last_triggered_commit`.
For a new commit it starts the pipeline once and saves the commit. For the same commit it does
nothing. To run the pipeline again for the same commit, trigger it in the UI.

## Check the result

```powershell
docker compose exec airflow-scheduler airflow dags list-runs dirty_store_transactions_pipeline
docker compose exec postgres psql -U train -d traindb -c "SELECT count(*), count(DISTINCT store_id), min(transaction_date) FROM public.clean_data_transactions;"
```

Expected:

```text
 count | count |    min
-------+-------+------------
  5941 |   155 | 2019-11-26
```

## Run the tests locally

No local Python is needed; the tests run in the Airflow image (run this in the repository folder):

```powershell
docker run --rm -v "${PWD}:/repo" -w /repo --entrypoint bash apache/airflow:3.4.0 -c "pip install -q pytest && python -m pytest -q tests"
```

Expected: `23 passed`.

## Security notes

- No password or token is in the repository. All secrets are in Airflow connections, encrypted
  with the Fernet key from `.env` (which is not committed).
- `SSHOperator` writes its command to the task log. So the settings go to `spark_client` in a
  `.env` file over SFTP (mode 600), and `clean_and_load` deletes the file when it ends.
- `no_host_key_check` is acceptable for this local Docker network only.

## Troubleshooting

| Symptom | Cause and fix |
|:---|:---|
| `Conflict. The container name "/rustfs" is already in use` | An older compose project uses the same container names. Find it with `docker inspect rustfs \| Select-String compose.project`, then `docker compose -p <old-project> down` (without `-v`, so the volumes stay) |
| dag-processor log: `could not read Username for 'https://github.com'` | `github_conn` is missing or wrong. Fix it, then `docker compose restart airflow-dag-processor` |
| dag-processor log: SSL certificate error for github.com | `SSL_CERT_FILE` points to `airflow.crt` only. Use `ca-bundle.crt` (setup step 1) |
| DAGs do not appear in Airflow | They are only on `dev`, or the `dags/` folder was not committed (`git status` shows it as untracked). Commit it and merge the PR |
| CI: DAG tests fail, `set()` has no DAGs | The `dags/` folder is not in the repository. `git add dags`, commit and push |
| `wait_for_raw_file` waits | The object is not at `raw/dirty_store_transactions.csv` (for example it is at the bucket root). Upload it again with the correct name |
| `deploy_app` fails with `Authentication failed` | Check `spark_client_ssh`. Test: `docker compose exec airflow-scheduler sshpass -p <ssh_train-password> ssh -o StrictHostKeyChecking=no ssh_train@spark_client "echo ok"` |
| `clean_and_load`: `database "traindb" does not exist` | Do setup step 4 |
| PowerShell breaks a command with `\"` | PowerShell 5.1 handles nested quotes differently from bash. Use commands without inner double quotes, or connection URIs instead of JSON |
