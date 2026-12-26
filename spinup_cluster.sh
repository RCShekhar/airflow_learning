docker compose -f $(pwd)/spark-compose.yml up -d
docker compose -f $(pwd)/airflow-compose.yml up -d --build
