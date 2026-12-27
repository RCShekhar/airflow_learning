import json
import logging
import os
import re
import subprocess
import time
from typing import Any
from urllib.error import URLError
from urllib.request import urlopen

import docker
from airflow.models import BaseOperator
from docker.errors import ImageNotFound, NotFound

logger = logging.getLogger(__name__)

SPARK_NETWORK = "spark-network"
SPARK_IMAGE = "apache/spark:3.5.3"
SPARK_DATA_CONTAINER_PATH = "/opt/spark-data"
CLUSTER_NAME_PATTERN = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}\Z")


def _cluster_name_from_xcom(context: dict[str, Any], task_id: str) -> str:
    cluster_name = context["ti"].xcom_pull(
        task_ids=task_id,
        key="return_value",
    )
    if not isinstance(cluster_name, str) or not CLUSTER_NAME_PATTERN.fullmatch(
        cluster_name
    ):
        raise ValueError(f"Invalid or missing Spark cluster name from task {task_id!r}")
    return cluster_name


class StartSparkClusterOperator(BaseOperator):
    template_fields = ("cluster_name",)

    def __init__(
        self,
        *,
        cluster_name: str,
        spark_image: str = SPARK_IMAGE,
        startup_timeout: int = 180,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.cluster_name = cluster_name
        self.spark_image = spark_image
        self.startup_timeout = startup_timeout

    def execute(self, context: dict[str, Any]) -> str:
        if not CLUSTER_NAME_PATTERN.fullmatch(self.cluster_name):
            raise ValueError(
                "cluster_name must start with an alphanumeric character and "
                "contain only letters, numbers, '.', '_' or '-'."
            )

        spark_data_host_path = os.environ.get("SPARK_DATA_HOST_PATH")
        if not spark_data_host_path or not os.path.isabs(spark_data_host_path):
            raise RuntimeError(
                "SPARK_DATA_HOST_PATH must be set to the absolute host path "
                "of the shared Spark data directory."
            )

        client = docker.from_env()
        created_containers = []
        master_name = f"{self.cluster_name}-master"
        worker_name = f"{self.cluster_name}-worker"
        labels = {
            "airflow.spark.cluster": self.cluster_name,
            "airflow.spark.managed": "true",
        }

        try:
            logger.info(
                "Starting Spark cluster %s for DAG run %s",
                self.cluster_name,
                context["run_id"],
            )
            try:
                client.images.get(self.spark_image)
            except ImageNotFound:
                logger.info("Pulling Spark image %s", self.spark_image)
                client.images.pull(self.spark_image)

            master = client.containers.create(
                self.spark_image,
                name=master_name,
                command=[
                    "/opt/spark/bin/spark-class",
                    "org.apache.spark.deploy.master.Master",
                    "--host",
                    master_name,
                ],
                network=SPARK_NETWORK,
                volumes={
                    spark_data_host_path: {
                        "bind": SPARK_DATA_CONTAINER_PATH,
                        "mode": "rw",
                    }
                },
                ports={
                    "7077/tcp": ("127.0.0.1", 0),
                    "8080/tcp": ("127.0.0.1", 0),
                },
                labels=labels,
            )
            created_containers.append(master)
            master.start()

            worker = client.containers.create(
                self.spark_image,
                name=worker_name,
                command=[
                    "/opt/spark/bin/spark-class",
                    "org.apache.spark.deploy.worker.Worker",
                    f"spark://{master_name}:7077",
                ],
                network=SPARK_NETWORK,
                volumes={
                    spark_data_host_path: {
                        "bind": SPARK_DATA_CONTAINER_PATH,
                        "mode": "rw",
                    }
                },
                ports={"8081/tcp": ("127.0.0.1", 0)},
                labels=labels,
            )
            created_containers.append(worker)
            worker.start()

            self._wait_until_ready(master_name)
            self._log_cluster_urls(master, worker, master_name, worker_name)
            logger.info("Spark cluster %s is ready", self.cluster_name)
            return self.cluster_name
        except Exception:
            for container in reversed(created_containers):
                try:
                    container.remove(force=True)
                except NotFound:
                    pass
                except Exception:
                    logger.exception(
                        "Could not remove partially created Spark container %s",
                        container.name,
                    )
            raise
        finally:
            client.close()

    def _wait_until_ready(self, master_name: str) -> None:
        deadline = time.monotonic() + self.startup_timeout
        status_url = f"http://{master_name}:8080/json/"

        while time.monotonic() < deadline:
            try:
                with urlopen(status_url, timeout=5) as response:
                    status = json.load(response)
                if status.get("status") == "ALIVE" and status.get("aliveworkers", 0) > 0:
                    return
            except (OSError, URLError, ValueError):
                logger.debug("Spark cluster %s is not ready yet", self.cluster_name)
            time.sleep(2)

        raise TimeoutError(
            f"Spark cluster {self.cluster_name!r} did not become ready "
            f"within {self.startup_timeout} seconds."
        )

    def _log_cluster_urls(
        self,
        master: Any,
        worker: Any,
        master_name: str,
        worker_name: str,
    ) -> None:
        master_rpc_port = _published_port(master, 7077)
        master_ui_port = _published_port(master, 8080)
        worker_ui_port = _published_port(worker, 8081)

        logger.info("Spark master URL (Docker network): spark://%s:7077", master_name)
        logger.info("Spark master URL (host): spark://localhost:%s", master_rpc_port)
        logger.info("Spark master UI: http://localhost:%s", master_ui_port)
        logger.info(
            "Spark master UI (Docker network): http://%s:8080",
            master_name,
        )
        logger.info("Spark worker UI: http://localhost:%s", worker_ui_port)
        logger.info(
            "Spark worker UI (Docker network): http://%s:8081",
            worker_name,
        )


def _published_port(container: Any, container_port: int) -> str:
    container.reload()
    port_key = f"{container_port}/tcp"
    try:
        host_port = container.attrs["NetworkSettings"]["Ports"][port_key][0][
            "HostPort"
        ]
    except (IndexError, KeyError, TypeError) as error:
        raise RuntimeError(
            f"Docker did not publish container port {port_key} for {container.name}"
        ) from error
    if not host_port:
        raise RuntimeError(f"Docker returned no host port for container port {port_key}")
    return host_port


class SubmitSparkJobOperator(BaseOperator):
    template_fields = ("application", "application_args", "conf")

    def __init__(
        self,
        *,
        cluster_task_id: str,
        application: str,
        application_args: list[str] | None = None,
        conf: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.cluster_task_id = cluster_task_id
        self.application = application
        self.application_args = application_args or []
        self.conf = conf or {}

    def execute(self, context: dict[str, Any]) -> None:
        cluster_name = _cluster_name_from_xcom(context, self.cluster_task_id)
        command = [
            "spark-submit",
            "--master",
            f"spark://{cluster_name}-master:7077",
        ]
        for key, value in self.conf.items():
            command.extend(["--conf", f"{key}={value}"])
        command.extend([self.application, *self.application_args])

        logger.info("Submitting %s to Spark cluster %s", self.application, cluster_name)
        subprocess.run(command, check=True, stderr=subprocess.STDOUT)


class DropSparkClusterOperator(BaseOperator):
    def __init__(
        self,
        *,
        cluster_task_id: str,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.cluster_task_id = cluster_task_id

    def execute(self, context: dict[str, Any]) -> None:
        cluster_name = _cluster_name_from_xcom(context, self.cluster_task_id)
        client = docker.from_env()
        errors = []

        try:
            for suffix in ("worker", "master"):
                container_name = f"{cluster_name}-{suffix}"
                try:
                    client.containers.get(container_name).remove(force=True)
                    logger.info("Removed Spark container %s", container_name)
                except NotFound:
                    logger.info("Spark container %s is already absent", container_name)
                except Exception as error:
                    errors.append(error)
                    logger.exception("Failed to remove Spark container %s", container_name)
        finally:
            client.close()

        if errors:
            raise RuntimeError(
                f"Failed to remove one or more containers for Spark cluster "
                f"{cluster_name!r}"
            ) from errors[0]
