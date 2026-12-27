from datetime import datetime
from airflow import DAG
from airflow.sdk import Param
from airflow.task.trigger_rule import TriggerRule
from custom_operators.spark_cluster import (
    DropSparkClusterOperator,
    StartSparkClusterOperator,
    SubmitSparkJobOperator,
)
from utils import SPARK_SCRIPT_PATH

with DAG(
    dag_id="run_pyspark_cluster_job",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    params={
        "number_of_nodes": Param(
            2,
            type="integer",
            minimum=2,
            title="Spark cluster nodes (including master)",
        )
    },
) as dag:

    start_spark_cluster = StartSparkClusterOperator(
        task_id="start_spark_cluster",
        cluster_name="pyspark-{{ ts_nodash }}",
        number_of_nodes="{{ params.number_of_nodes }}",
    )

    submit_spark_job = SubmitSparkJobOperator(
        task_id="process_data_on_spark",
        cluster_task_id="start_spark_cluster",
        application=f"{SPARK_SCRIPT_PATH}/etl_job.py",
        conf={
            "spark.executor.memory": "1g",
            "spark.driver.memory": "1g",
        },
    )

    drop_spark_cluster = DropSparkClusterOperator(
        task_id="drop_spark_cluster",
        cluster_task_id="start_spark_cluster",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    start_spark_cluster.set_downstream(submit_spark_job)
    submit_spark_job.set_downstream(drop_spark_cluster)
