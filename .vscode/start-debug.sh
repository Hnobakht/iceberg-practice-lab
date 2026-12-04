#!/usr/bin/env bash
set -euo pipefail

run=(docker compose -f docker-compose.yaml -f docker-compose.mtn.yaml run --rm --no-deps -T
     -v "${VSCODE_DEBUG_LIBS:?Python Debugger extension path required}:/opt/vscode-debugger:ro"
     -v "$PWD/.vscode/debug-python:/opt/debug-python:ro")
echo "Starting MTN debugger for $1"
case "$1" in
  airflow)
    dag_id=${2:?DAG ID required}
    task_id=${3:?Task ID required}
    exec "${run[@]}" -p 127.0.0.1:5678:5678 --name mtn-debug-airflow \
      airflow-cli python -Xfrozen_modules=off /opt/debug-python /home/airflow/.local/bin/airflow \
      tasks test -B mtn-airflow "$dag_id" "$task_id"
    ;;
  dag)
    exec bash .vscode/start-dag-debug.sh "${2:?DAG ID required}"
    ;;
  spark)
    shift
    if (( $# == 0 )); then
      set -- --dag-config '{}' \
        --source-config '{"path":"file:///opt/spark/examples/src/main/resources/people.csv","options":{"sep":";","header":"true"},"schema":[{"name":"name","type":"string"},{"name":"age","type":"int"},{"name":"job","type":"string"}]}' \
        --target-config '{"namespace":"mtn_debug","table":"people","columns":[{"name":"name","type":"string"},{"name":"age","type":"int"},{"name":"job","type":"string"}]}'
    fi
    exec "${run[@]}" -p 127.0.0.1:5679:5678 --name mtn-debug-driver \
      --entrypoint /opt/spark/bin/spark-submit spark-worker \
      --master spark://spark-master:7077 --deploy-mode client --name mtn-debug \
      --conf spark.driver.host=mtn-debug-driver --conf spark.driver.bindAddress=0.0.0.0 \
      --conf spark.pyspark.driver.python=/opt/debug-python --total-executor-cores 1 \
      /opt/mtn-spark/entrypoint/spark_controller.py "$@"
    ;;
  *) echo "Expected airflow, dag or spark" >&2; exit 2 ;;
esac
