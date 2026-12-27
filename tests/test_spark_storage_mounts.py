import os
import unittest
from unittest.mock import MagicMock, patch

from custom_operators.spark_cluster import (
    DropSparkClusterOperator,
    StartSparkClusterOperator,
)


class SparkStorageMountTests(unittest.TestCase):
    @patch.dict(os.environ, {"SPARK_DATA_HOST_PATH": "/host/spark_data"})
    @patch("custom_operators.spark_cluster.docker.from_env")
    def test_start_mounts_shared_storage_into_master_and_worker(
        self,
        from_env: MagicMock,
    ) -> None:
        client = from_env.return_value
        client.containers.create.side_effect = [MagicMock(), MagicMock()]
        operator = StartSparkClusterOperator(
            task_id="start",
            cluster_name="test-cluster",
        )

        with (
            patch.object(operator, "_wait_until_ready"),
            patch.object(operator, "_log_cluster_urls"),
        ):
            operator.execute({"run_id": "test-run"})

        expected_volume = {
            "/host/spark_data": {
                "bind": "/opt/spark-data",
                "mode": "rw",
            }
        }
        for create_call in client.containers.create.call_args_list:
            self.assertEqual(create_call.kwargs["volumes"], expected_volume)
        self.assertEqual(client.containers.create.call_count, 2)

    @patch.dict(os.environ, {"SPARK_DATA_HOST_PATH": "/host/spark_data"})
    @patch("custom_operators.spark_cluster.docker.from_env")
    def test_start_creates_requested_total_number_of_nodes(
        self,
        from_env: MagicMock,
    ) -> None:
        client = from_env.return_value
        client.containers.create.side_effect = [
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
        ]
        operator = StartSparkClusterOperator(
            task_id="start",
            cluster_name="test-cluster",
            number_of_nodes="4",
        )

        with (
            patch.object(operator, "_wait_until_ready") as wait_until_ready,
            patch.object(operator, "_log_cluster_urls"),
        ):
            operator.execute({"run_id": "test-run"})

        self.assertEqual(client.containers.create.call_count, 4)
        self.assertEqual(
            [
                create_call.kwargs["name"]
                for create_call in client.containers.create.call_args_list
            ],
            [
                "test-cluster-master",
                "test-cluster-worker",
                "test-cluster-worker-2",
                "test-cluster-worker-3",
            ],
        )
        wait_until_ready.assert_called_once_with("test-cluster-master", 3)

    @patch("custom_operators.spark_cluster.docker.from_env")
    def test_start_rejects_fewer_than_two_nodes_before_connecting(
        self,
        from_env: MagicMock,
    ) -> None:
        operator = StartSparkClusterOperator(
            task_id="start",
            cluster_name="test-cluster",
            number_of_nodes=1,
        )

        with self.assertRaisesRegex(ValueError, "at least 2"):
            operator.execute({"run_id": "test-run"})

        from_env.assert_not_called()

    @patch("custom_operators.spark_cluster.docker.from_env")
    def test_drop_removes_every_labeled_cluster_container(
        self,
        from_env: MagicMock,
    ) -> None:
        client = from_env.return_value
        worker = MagicMock(name="worker")
        worker.name = "test-cluster-worker"
        extra_worker = MagicMock(name="extra-worker")
        extra_worker.name = "test-cluster-worker-2"
        master = MagicMock(name="master")
        master.name = "test-cluster-master"
        client.containers.list.return_value = [master, extra_worker, worker]
        operator = DropSparkClusterOperator(
            task_id="drop",
            cluster_task_id="start",
        )
        context = {"ti": MagicMock()}
        context["ti"].xcom_pull.return_value = "test-cluster"

        operator.execute(context)

        for container in (worker, extra_worker, master):
            container.remove.assert_called_once_with(force=True)
        client.containers.list.assert_called_once_with(
            all=True,
            filters={
                "label": [
                    "airflow.spark.cluster=test-cluster",
                    "airflow.spark.managed=true",
                ]
            },
        )

    @patch.dict(os.environ, {}, clear=True)
    @patch("custom_operators.spark_cluster.docker.from_env")
    def test_start_fails_if_host_storage_path_is_not_configured(
        self,
        from_env: MagicMock,
    ) -> None:
        operator = StartSparkClusterOperator(
            task_id="start",
            cluster_name="test-cluster",
        )

        with self.assertRaisesRegex(RuntimeError, "SPARK_DATA_HOST_PATH"):
            operator.execute({"run_id": "test-run"})

        from_env.assert_not_called()


if __name__ == "__main__":
    unittest.main()
