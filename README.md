# Airflow and on-demand Spark

`spinup_cluster.sh` starts the Airflow services and creates the shared Docker
network; it does not start Spark. The Spark image is started only when
`run_pyspark_cluster_job` runs.

The DAG starts a uniquely named Spark cluster with two nodes by default (one
master and one worker), returns its cluster name through XCom, and submits
`src/spark_jobs/etl_job.py` to that master. It removes the cluster containers
even if submission fails. The `src/` directory is mounted into all Airflow
services at `/opt/airflow/src`, so DAGs can reference shared Python and Spark
scripts there. The Airflow worker needs access to `/var/run/docker.sock` to
manage the containers. On Linux, set `DOCKER_GID` in `.env` to the host Docker
socket's group ID if it is not `0`.

When triggering the DAG, set `number_of_nodes` to the total node count,
including the master; it must be at least 2. The remaining nodes run as workers,
and the teardown task removes every container belonging to the cluster.

Spark job data is organized under `spark_data/inputs`,
`spark_data/outputs`, and `spark_data/distributed_storage`. The startup script
creates these directories and mounts the same host directory into all Airflow
services and each on-demand Spark master/worker at `/opt/spark-data`. This is a
shared host bind mount for the local Docker cluster, not HDFS or cloud storage.
Use `/opt/spark-data/inputs`, `/opt/spark-data/outputs`, and
`/opt/spark-data/distributed_storage` as paths in jobs.

Run `drop_cluster.sh` to stop Airflow. To stop a Spark cluster manually, remove
the corresponding `<cluster-name>-worker` and `<cluster-name>-master`
containers with Docker.
