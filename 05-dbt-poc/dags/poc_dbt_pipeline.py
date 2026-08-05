from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ExecutionMode, ProfileConfig, ProjectConfig

DBT_PROJECT_PATH = Path("/opt/airflow/dbt")

# apache/airflow:2.9.3's own base image pulls in a wide set of google-cloud-*
# provider packages that pin protobuf<5/<6. dbt-core (needed for this project's
# dbt version) needs protobuf>=6. There is no single protobuf version that
# satisfies both, so installing dbt-postgres directly into Airflow's own
# site-packages (the original approach) makes Cosmos's `dbt ls` call fail at
# DAG-parse time with "MessageToJson() got an unexpected keyword argument
# 'always_print_fields_with_no_presence'" — confirmed by reproducing it live.
#
# Two changes fix this:
# 1. manifest_path: at DAG-parse time, Cosmos reads a pre-generated
#    dbt/target/manifest.json instead of shelling out to `dbt ls` in
#    Airflow's own (protobuf-conflicted) environment. This means
#    `make dbt-run` (or `uv run dbt parse`) must be run at least once on the
#    host BEFORE `make airflow-up`/`make dag-test`, so a manifest.json exists
#    for Cosmos to read — dbt/target/ is gitignored (it's a build artifact),
#    so a fresh clone needs this step. Re-run it whenever the dbt models
#    change; a stale manifest means the Airflow DAG won't reflect new models.
# 2. ExecutionMode.VIRTUALENV: at actual task-run time (not just DAG parse),
#    Cosmos builds and reuses an isolated venv (via the `virtualenv` package,
#    already a Cosmos dependency) just for dbt, completely separate from
#    Airflow's own protobuf/dependencies.
project_config = ProjectConfig(
    dbt_project_path=DBT_PROJECT_PATH,
    manifest_path=DBT_PROJECT_PATH / "target" / "manifest.json",
)

profile_config = ProfileConfig(
    profile_name="goorm_mart",
    target_name="dev",
    profiles_yml_filepath=DBT_PROJECT_PATH / "profiles.yml",
)

execution_config = ExecutionConfig(
    execution_mode=ExecutionMode.VIRTUALENV,
    virtualenv_dir=Path("/tmp/dbt_venv"),
)

with DAG(
    dag_id="poc_dbt_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 8, 1),
    catchup=False,
    default_args={"retries": 0},
) as dag:
    # Ensure staging + pipeline_state tables exist before extract runs.
    migrate = BashOperator(
        task_id="migrate",
        bash_command="cd /opt/airflow && alembic -c mart/alembic.ini upgrade head",
    )

    extract_pay_logs = BashOperator(
        task_id="extract_pay_logs",
        bash_command="cd /opt/airflow && python -m extract.extract_pay_logs",
    )

    extract_products = BashOperator(
        task_id="extract_products",
        bash_command="cd /opt/airflow && python -m extract.extract_products",
    )

    # Cosmos expands each dbt model into its own Airflow task.
    # Execution order is derived from ref()/source() in the dbt project:
    #   stg_pay_logs ──→ fact_purchase
    #   stg_products ──→ dim_product
    # stg_* and the two mart models each run in parallel where possible.
    dbt_transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        operator_args={"py_requirements": ["dbt-postgres==1.11.0"]},
    )

    migrate >> [extract_pay_logs, extract_products] >> dbt_transform
