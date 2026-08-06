from airflow.datasets import Dataset

from custom_package.etl_mongo import create_dag_etl_mongo

dag = create_dag_etl_mongo(
    source="mongo", mongo_db="goorm_pay", collection="pay_logs",
    dag_owner="poc06",
    outlet_dataset=Dataset("postgres://staging/raw_pay_logs"),
)
