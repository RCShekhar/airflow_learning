docker compose -f $(pwd)/spark-compose.yaml down
docker compose -f $(pwd)/airflow-compose.yaml down

docker exec -it airflow-worker-1 spark-submit --version
