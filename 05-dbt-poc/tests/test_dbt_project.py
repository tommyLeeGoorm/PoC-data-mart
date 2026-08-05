import shutil
from pathlib import Path

import pytest
import yaml

DBT_DIR = Path(__file__).resolve().parent.parent / "dbt"


def test_dbt_project_exists():
    assert (DBT_DIR / "dbt_project.yml").is_file()
    assert (DBT_DIR / "profiles.yml").is_file()


def test_dbt_project_config():
    cfg = yaml.safe_load((DBT_DIR / "dbt_project.yml").read_text())
    assert cfg["profile"] == "goorm_mart"
    assert cfg["models"]["goorm_mart"]["staging"]["+materialized"] == "view"
    assert cfg["models"]["goorm_mart"]["mart"]["+materialized"] == "table"


def test_all_models_present():
    models = DBT_DIR / "models"
    for rel in [
        "staging/stg_pay_logs.sql",
        "staging/stg_products.sql",
        "mart/fact_purchase.sql",
        "mart/dim_product.sql",
        "sources.yml",
    ]:
        assert (models / rel).is_file(), f"missing model: {rel}"


def test_fact_purchase_is_incremental():
    sql = (DBT_DIR / "models" / "mart" / "fact_purchase.sql").read_text()
    assert "materialized='incremental'" in sql
    assert "is_incremental()" in sql
    assert "{{ ref('stg_pay_logs') }}" in sql


def test_staging_models_use_source():
    stg = (DBT_DIR / "models" / "staging" / "stg_pay_logs.sql").read_text()
    assert "{{ source('staging', 'raw_pay_logs') }}" in stg


def test_sources_declared():
    src = yaml.safe_load((DBT_DIR / "models" / "sources.yml").read_text())
    tables = {t["name"] for s in src["sources"] for t in s["tables"]}
    assert {"raw_pay_logs", "raw_products"} <= tables


@pytest.mark.skipif(shutil.which("dbt") is None, reason="dbt not installed")
def test_dbt_parse():
    """dbt가 설치돼 있으면 프로젝트가 파싱되는지 검증한다 (DB 연결 불필요)."""
    import subprocess

    result = subprocess.run(
        ["dbt", "parse", "--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
