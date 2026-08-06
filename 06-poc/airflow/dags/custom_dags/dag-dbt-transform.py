"""dbt 변환 DAG — Cosmos `ExecutionMode.KUBERNETES`(스펙 3-3-4, 6-3, 3-4-1).

extract DAG 4개가 모두 끝나 Dataset 4개가 갖춰져야 트리거된다(스펙 3-4-1). 모델마다
별도 Pod을 `poc06-dbt` 이미지로 띄우되(스펙 6-3: dbt-postgres를 Airflow 이미지에서
분리해 protobuf 충돌을 구조적으로 없앤다), 테스트는 `TestBehavior.AFTER_ALL`로 묶어
26개가 아니라 14개 Pod만 뜨게 한다(스펙 3-3-4).
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from airflow.datasets import Dataset
from kubernetes.client import models as k8s

from cosmos import (
    DbtDag,
    ExecutionConfig,
    ExecutionMode,
    LoadMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
)

# 로컬 리포 레이아웃(06-poc/dbt)과 배포 이미지 레이아웃(/opt/airflow/dbt — Task 14
# Dockerfile.airflow의 COPY 대상)이 서로 다르므로 env override를 우선한다.
_DEFAULT_DBT_PROJECT_DIR = Path(__file__).resolve().parents[3] / "dbt"
DBT_PROJECT_DIR = Path(os.getenv("DBT_PROJECT_DIR", str(_DEFAULT_DBT_PROJECT_DIR)))

NAMESPACE = "poc06"
DBT_IMAGE = "poc06-dbt:latest"
SECRET_NAME = "poc06-secrets"

# 스펙 3-4-1: extract 4개가 모두 끝나야 dbt가 트리거된다 — custom_dags/dag-mongo-*.py
# 의 outlet_dataset과 정확히 일치해야 한다.
STAGING_DATASETS = [
    Dataset("postgres://staging/raw_pay_logs"),
    Dataset("postgres://staging/raw_products"),
    Dataset("postgres://staging/raw_users"),
    Dataset("postgres://staging/raw_lectures"),
]

# dbt_project_path를 안 주므로(아래 설명) project_name을 자동 유추 못 한다 — 명시.
# Cosmos는 project_name과 manifest_path를 "둘 다 없거나 둘 다 있거나"로 강제한다.
# LoadMode.CUSTOM은 manifest를 실제로 읽지 않으므로 존재하지 않는 경로라도 무방하다.
project_config = ProjectConfig(project_name="dbt", manifest_path=DBT_PROJECT_DIR / "target/manifest.json")

profile_config = ProfileConfig(
    profile_name="poc06",
    target_name="prod",
    # dbt_project.yml 의 profile: "poc06" 과 이름을 맞춘 클러스터용 프로파일.
    # KUBERNETES 모드에서 Cosmos는 이 파일의 실제 접속정보를 pod에 주입하지 않는다 —
    # `--profile/--target` 플래그만 붙이고, 값 채우기는 poc06-dbt 이미지가 이미 같은
    # 파일을 /root/.dbt/profiles.yml 에 baked-in 해 둔 것(Dockerfile.dbt)에 의존한다.
    # 여기 경로는 DAG 파싱 시점(스케줄러)에서 adapter type을 읽는 용도일 뿐이다.
    profiles_yml_filepath=DBT_PROJECT_DIR / "profiles.k8s.yml",
)

# 파싱 경로(스케줄러 로컬, RenderConfig)와 실행 경로(dbt가 실제로 도는 poc06-dbt
# 이미지 안, Dockerfile.dbt의 WORKDIR /dbt)가 다르다 — ProjectConfig.dbt_project_path
# 하나로 통일하면 그 값이 그대로 --project-dir로 흘러가 실행 쪽이 깨진다(실측:
# "/opt/airflow/dbt does not exist" — 그 경로는 스케줄러 파드에만 있다).
# ProjectConfig.dbt_project_path와 RenderConfig/ExecutionConfig.dbt_project_path는
# 상호 배타적이라(Cosmos 자체 검증) ProjectConfig는 비워두고 이 둘로 분리한다.
execution_config = ExecutionConfig(execution_mode=ExecutionMode.KUBERNETES, dbt_project_path="/dbt")

render_config = RenderConfig(
    dbt_project_path=DBT_PROJECT_DIR,
    test_behavior=TestBehavior.AFTER_ALL,
    # 배포 이미지(poc06-airflow)엔 dbt가 없다(스펙 6-3) — dbt ls를 셸아웃하는
    # AUTOMATIC/DBT_LS 대신, 프로젝트 파일을 직접 파싱하는 CUSTOM으로 고정해
    # "로컬엔 dbt가 있어서 통과, 클러스터엔 없어서 파싱 실패"를 원천 차단한다.
    # Cosmos 2.0에서 CUSTOM이 제거될 예정 — 대안은 DBT_MANIFEST(dbt 이미지 빌드 시
    # manifest.json을 생성해 Airflow 쪽과 동기화)인데, POC 규모(13개 모델)에는
    # 이미지 2개를 매번 맞춰야 하는 비용이 이 경고보다 크다고 판단해 보류.
    load_method=LoadMode.CUSTOM,
)

operator_args = {
    "image": DBT_IMAGE,
    "image_pull_policy": "Never",
    "namespace": NAMESPACE,
    "get_logs": True,
    "is_delete_operator_pod": True,
    # poc06-dbt 이미지의 ENTRYPOINT가 이미 ["dbt"]다 — cmds를 안 주면 Cosmos가
    # arguments에도 "dbt"를 앞에 붙여 실제 실행 커맨드가 "dbt dbt run ..."이 되어
    # "Error: No such command 'dbt'"로 깨진다(실측 — _k8s_common.py가 문서화한
    # 바로 그 pitfall). cmds를 명시하면 Cosmos가 겹치는 부분을 알아서 벗겨낸다.
    "cmds": ["dbt"],
    # DBT_HOST/PORT/USER/DBNAME은 profiles.k8s.yml에 기본값이 있다 —
    # 비밀번호(MART_WRITER_PASSWORD)만 Secret에서 주입하면 된다.
    "env_from": [k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=SECRET_NAME))],
}

dag = DbtDag(
    dag_id="dbt-transform",
    schedule=STAGING_DATASETS,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dbt", "transform"],
    project_config=project_config,
    profile_config=profile_config,
    execution_config=execution_config,
    render_config=render_config,
    operator_args=operator_args,
)
