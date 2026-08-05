from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from cosmos import DbtTaskGroup, ExecutionConfig, ExecutionMode, ProfileConfig, ProjectConfig, RenderConfig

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

# virtualenv_dir을 고정 경로로 지정해서 여러 task가 venv를 재사용(캐싱)하게 했더니, 서로
# 의존관계 없는 stg_pay_logs/stg_products가 병렬로 돌면서 같은 venv에 동시에 pip install을
# 시도해 pip 자체가 깨졌다("ModuleNotFoundError: No module named
# 'pip._internal.models.installation_report'" — 실제 트리거로 재현 확인). Cosmos의 잠금장치가
# 이걸 완전히 막아주지 못했다. virtualenv_dir을 지정하지 않으면 Cosmos가 task마다 독립된
# 임시 venv를 만들어서 이 경합 자체가 없어진다 — 매번 pip install을 새로 하니 느려지지만
# (모델 4개 규모에서는 몇 초 차이), 이 POC은 속도보다 정확성을 택한다.
execution_config = ExecutionConfig(
    execution_mode=ExecutionMode.VIRTUALENV,
)

# Cosmos normally auto-registers each model as an Airflow Dataset (so other DAGs could depend on
# "this table changed"). For Airflow <2.10 (we're on 2.9.3), Cosmos's own code says this has to
# fall back to a legacy path that writes directly to Airflow's metadata DB per task
# (cosmos/operators/local.py's register_dataset(), citing astronomer-cosmos issue #522) instead of
# the safer DatasetAlias mechanism 2.10+ gets. That legacy path isn't safe under real parallel
# execution: stg_pay_logs and stg_products run at the same time and both hit
# `psycopg2.errors.UniqueViolation: duplicate key value violates unique constraint "todr_pkey"`
# writing to the same dataset-reference row — reproduced live via a real DAG trigger (not just
# `airflow dags test`, which is single-threaded enough to not hit this). This POC has no other DAG
# depending on these datasets anyway, so emit_datasets=False just turns the feature off entirely.
render_config = RenderConfig(emit_datasets=False)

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
        render_config=render_config,
        operator_args={"py_requirements": ["dbt-postgres==1.11.0"]},
    )

    migrate >> [extract_pay_logs, extract_products] >> dbt_transform
