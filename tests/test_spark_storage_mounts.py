import os
import unittest
from unittest.mock import MagicMock, patch

from custom_operators.spark_cluster import StartSparkClusterOperator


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
