#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AIRFLOW_COMPOSE="$SCRIPT_DIR/airflow-compose.yaml"

SPARK_DATA_HOST_PATH="${SPARK_DATA_HOST_PATH:-$SCRIPT_DIR/spark_data}"
mkdir -p \
    "$SPARK_DATA_HOST_PATH/inputs" \
    "$SPARK_DATA_HOST_PATH/outputs" \
    "$SPARK_DATA_HOST_PATH/distributed_storage"
SPARK_DATA_HOST_PATH="$(cd "$SPARK_DATA_HOST_PATH" && pwd)"
export SPARK_DATA_HOST_PATH

if ! docker network inspect spark-network >/dev/null 2>&1; then
    docker network create spark-network >/dev/null
fi

docker compose -f "$AIRFLOW_COMPOSE" up -d --build

AIRFLOW_WORKER_ID="$(docker compose -f "$AIRFLOW_COMPOSE" ps -q airflow-worker)"

wait_for() {
    local description="$1"
    local check="$2"
    local deadline=$((SECONDS + 180))

    printf 'Waiting for %s...\n' "$description"
    until "$check"; do
        if (( SECONDS >= deadline )); then
            printf 'Timed out waiting for %s.\n' "$description" >&2
            return 1
        fi
        sleep 5
    done
    printf '%s is healthy.\n' "$description"
}

airflow_api_healthy() {
    local response
    response="$(curl --silent --fail http://localhost:8080/api/v2/monitor/health)" || return 1
    python3 -c '
import json, sys
health = json.load(sys.stdin)
components = ("metadatabase", "scheduler", "triggerer", "dag_processor")
sys.exit(not all(health.get(component, {}).get("status") == "healthy" for component in components))
' <<<"$response" 2>/dev/null
}

airflow_worker_healthy() {
    [[ -n "$AIRFLOW_WORKER_ID" ]] &&
        [[ "$(docker inspect --format '{{.State.Health.Status}}' "$AIRFLOW_WORKER_ID" 2>/dev/null)" == "healthy" ]]
}

wait_for "Airflow API and core services" airflow_api_healthy
wait_for "Airflow worker" airflow_worker_healthy

printf 'Checking Spark client in the Airflow worker...\n'
docker compose -f "$AIRFLOW_COMPOSE" exec -T airflow-worker spark-submit --version

printf '\nCluster is ready. Service URLs and ports:\n'
printf '  Airflow UI/API:       http://localhost:8080\n'
printf '  Airflow health:       http://localhost:8080/api/v2/monitor/health\n'
printf '  Spark clusters:       started per DAG run and removed after submission\n'
printf '  PostgreSQL:           localhost:5432\n'
printf '  Redis (Docker only):  redis://redis:6379/0\n'
printf '  Flower (optional):    http://localhost:5555 (enable with --profile flower)\n'
