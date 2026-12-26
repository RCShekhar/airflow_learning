from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

with DAG(
    dag_id="run_pyspark_cluster_job",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    submit_spark_job = SparkSubmitOperator(
        task_id="process_data_on_spark",
        conn_id="spark_default",
        application="/opt/airflow/dags/scripts/etl_job.py",
        conf={
            "spark.executor.memory": "1g",
            "spark.driver.memory": "1g",
        },
        verbose=True,
    )
