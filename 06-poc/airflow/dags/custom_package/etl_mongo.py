"""Mongo → staging 추출 DAG 팩토리(스펙 3-4-1, 3-4-4).

컬렉션마다 8줄 선언(custom_dags/dag-mongo-*.py)이 이 팩토리를 호출해 동일한
KubernetesPodOperator 구조를 재사용한다 — 컬렉션 4개를 위해 스크립트 4벌을
복사하는 대신 팩토리 1개 + 선언 4개로 코드를 줄인다.
"""

from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.datasets import Dataset
from airflow.models.param import Param
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

from custom_package.slack_alarm import SlackAlarm

EXTRACT_IMAGE = "poc06-extract:latest"
NAMESPACE = "poc06"
SECRET_NAME = "poc06-secrets"


def create_dag_etl_mongo(
    *,
    source: str,
    mongo_db: str,
    collection: str,
    dag_owner: str,
    outlet_dataset: Dataset,
) -> DAG:
    """컬렉션 하나를 Mongo에서 Postgres staging으로 추출하는 DAG 하나를 만든다.

    Args:
        source: 추출 출처 라벨(현재는 "mongo" 고정, 태그로만 쓰인다).
        mongo_db: dev Mongo DB명(goorm_pay | goorm_ide) —
            extract.config.CollectionSpec.mongo_db 와 일치해야 한다.
        collection: extract.config.COLLECTIONS 의 키(pay_logs 등).
        dag_owner: Airflow DAG owner 태그.
        outlet_dataset: 이 DAG이 방출할 Dataset. dbt DAG의 schedule에 걸린다(스펙 3-4-1).
    """
    slack = SlackAlarm(os.getenv("SLACK_WEBHOOK_URL"))

    with DAG(
        dag_id=f"etl-mongo-{mongo_db}-{collection}",
        description=f"{mongo_db}.{collection} → staging.raw_{collection} 추출",
        schedule=None,  # 수동/API 트리거 전용(스펙 3-4-1: dbt 만 Dataset 으로 자동 트리거)
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=[source, mongo_db, "extract"],
        params={
            "etl_mode": Param(
                "incremental",
                type="string",
                enum=["full_refresh", "incremental", "backfill"],
            ),
            # 빈 문자열이 기본값 — backfill 이 아니면 extract CLI가 미제공으로 취급한다
            # (extract/__main__.py._parse_date). 실제 backfill 트리거 시 UI에서 override.
            "backfill_start_date": Param("", type="string"),
            "backfill_end_date": Param("", type="string"),
        },
        default_args={
            "owner": dag_owner,
            "on_failure_callback": slack.fail_msg,
        },
    ) as dag:
        KubernetesPodOperator(
            task_id=f"extract-{collection}",
            name=f"extract-{collection}",
            namespace=NAMESPACE,
            image=EXTRACT_IMAGE,
            image_pull_policy="Never",
            arguments=[
                "--collection", collection,
                "--etl-mode", "{{ params.etl_mode }}",
                "--start-date", "{{ params.backfill_start_date }}",
                "--end-date", "{{ params.backfill_end_date }}",
            ],
            env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=SECRET_NAME))],
            outlets=[outlet_dataset],
            is_delete_operator_pod=True,
            get_logs=True,
        )

    return dag
