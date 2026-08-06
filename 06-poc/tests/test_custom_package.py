"""custom_package/custom_dags 테스트 (스펙 8): DAG 팩토리, Slack no-op/전송, dbt Dataset 연결.

custom_dags/*.py 는 파일명에 하이픈이 있어(Airflow 컨벤션) 일반 import가 안 되므로
importlib로 경로 기준 로드한다.
"""

import importlib.util
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from custom_package.etl_mongo import create_dag_etl_mongo
from custom_package.slack_alarm import SlackAlarm

REPO_ROOT = Path(__file__).resolve().parent.parent
CUSTOM_DAGS_DIR = REPO_ROOT / "airflow" / "dags" / "custom_dags"


def _load_dag_module(filename: str):
    module_name = f"_custom_dags_{filename.replace('-', '_').replace('.py', '')}"
    spec = importlib.util.spec_from_file_location(module_name, CUSTOM_DAGS_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


# --- 1) DAG 팩토리: 선언 하나로 DAG 객체가 생기고 dag_id가 규칙대로 ---

def test_factory_creates_dag() -> None:
    from airflow.datasets import Dataset

    dag = create_dag_etl_mongo(
        source="mongo",
        mongo_db="goorm_pay",
        collection="pay_logs",
        dag_owner="poc06",
        outlet_dataset=Dataset("postgres://staging/raw_pay_logs"),
    )

    assert dag.dag_id == "etl-mongo-goorm_pay-pay_logs"
    task = dag.task_dict["extract-pay_logs"]
    assert task.image == "poc06-extract:latest"
    assert [o.uri for o in task.outlets] == ["postgres://staging/raw_pay_logs"]


# --- 2) Slack: 웹훅 미설정 시 no-op(스펙 3-4-3 (b)) ---

def test_slack_noop_without_webhook() -> None:
    slack = SlackAlarm(webhook_url=None)
    context = {"task_instance": MagicMock(dag_id="d", task_id="t", log_url="http://x")}

    with patch("custom_package.slack_alarm.requests.post") as mock_post:
        slack.fail_msg(context)

    mock_post.assert_not_called()


# --- 3) Slack: 웹훅 있으면 POST(스펙 3-4-3 (a)) ---

def test_slack_posts_with_webhook() -> None:
    slack = SlackAlarm(webhook_url="https://hooks.slack.example/T000/B000/xxx")
    ti = MagicMock(dag_id="my-dag", task_id="my-task", log_url="http://airflow/log")
    context = {"task_instance": ti, "execution_date": "2026-08-06T00:00:00Z"}

    with patch("custom_package.slack_alarm.requests.post") as mock_post:
        slack.fail_msg(context)

    mock_post.assert_called_once()
    args, kwargs = mock_post.call_args
    assert args[0] == "https://hooks.slack.example/T000/B000/xxx"
    assert "blocks" in kwargs["json"]


# --- 4) dbt DAG의 schedule에 Dataset 4개가 다 걸려있는지(스펙 3-4-1) ---

def test_dbt_dag_requires_all_four_datasets() -> None:
    module = _load_dag_module("dag-dbt-transform.py")
    dag = module.dag

    dataset_uris = {d.uri for d in dag.timetable.dataset_condition.objects}
    assert dataset_uris == {
        "postgres://staging/raw_pay_logs",
        "postgres://staging/raw_products",
        "postgres://staging/raw_users",
        "postgres://staging/raw_lectures",
    }
