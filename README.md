# Airflow and on-demand Spark

`spinup_cluster.sh` starts the Airflow services and creates the shared Docker
network; it does not start Spark. The Spark image is started only when
`run_pyspark_cluster_job` runs.

The DAG starts a uniquely named Spark master/worker pair, returns its cluster
name through XCom, submits `dags/scripts/etl_job.py` to that master, and removes
the Spark containers even if submission fails. The Airflow worker needs access
to `/var/run/docker.sock` to manage the containers. On Linux, set `DOCKER_GID`
in `.env` to the host Docker socket's group ID if it is not `0`.

Run `drop_cluster.sh` to stop Airflow. To stop a Spark cluster manually, remove
the corresponding `<cluster-name>-worker` and `<cluster-name>-master`
containers with Docker.
