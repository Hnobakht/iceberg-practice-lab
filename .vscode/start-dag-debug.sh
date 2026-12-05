#!/usr/bin/env bash
set -euo pipefail

dc() { docker compose -f docker-compose.yaml -f docker-compose.mtn.yaml "$@"; }

container=mtn-debug-dag
if [[ ${1:?DAG ID required} == --stop ]]; then
  if [[ $(docker inspect --format '{{.State.Running}}' "$container" 2>/dev/null) == true ]]; then
    docker stop -t 2 "$container" >/dev/null
  fi
  exit
fi
dag_id=$1
image=spark:3.5.8-scala2.12-java17-python3-ubuntu
debug_libs=${VSCODE_DEBUG_LIBS:?Python Debugger extension path required}
test -f "$debug_libs/debugpy/__init__.py"

mkdir -p custom_ignore
exec 9>custom_ignore/mtn-dag-debug.lock
flock -n 9 || { echo "An MTN DAG debug session is already running." >&2; exit 1; }

node_dir=
client_container=
client_cache="$PWD/custom_ignore/spark-submit-3.5.8"
client_tmp=
cleanup() {
  if [[ -n $node_dir ]]; then
    dc exec -T k3s kubectl -n default delete pod \
      -l "mtn-debug-run=${node_dir##*/}" \
      --field-selector 'status.phase!=Succeeded,status.phase!=Failed' --wait=false >/dev/null || true
    dc exec -T k3s rm -rf -- "$node_dir" || true
  fi
  if [[ -n $client_container ]]; then
    docker rm "$client_container" >/dev/null || true
  fi
  if [[ -n $client_tmp ]]; then
    rm -rf -- "$client_tmp"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if ! dc exec -T k3s ctr -n k8s.io images ls -q | grep -Fx "docker.io/library/$image" >/dev/null; then
  docker image save "$image" | dc exec -T k3s ctr -n k8s.io images import -
fi

# Keep the submit client and the driver image on the same Spark release.
if [[ ! -x $client_cache/bin/spark-submit ]]; then
  client_tmp=$(mktemp -d "$PWD/custom_ignore/spark-submit.XXXXXX")
  client_container=$(docker create --pull never "$image")
  docker cp "$client_container:/opt/spark/bin" "$client_tmp/bin"
  docker cp "$client_container:/opt/spark/jars" "$client_tmp/jars"
  chmod 755 "$client_tmp"
  mv -T "$client_tmp" "$client_cache"
  client_tmp=
fi

node_dir=$(dc exec -T k3s mktemp -d /tmp/mtn-debug.XXXXXX)
dc cp "$debug_libs/debugpy" "k3s:$node_dir/debugpy"
dc cp .vscode/debug-python "k3s:$node_dir/debug-python"
dc exec -T k3s chmod 755 "$node_dir" "$node_dir/debug-python"

dc run --rm --no-deps -T --name "$container" \
  -p 127.0.0.1:5678:5678 -p 127.0.0.1:5680:5680 \
  -v "$debug_libs:/opt/vscode-debugger:ro" \
  -v "$PWD/.vscode/debug-python:/opt/debug-python:ro" \
  -v "$PWD/.vscode/dag-debug.py:/opt/lab-dag-debug.py:ro" \
  -v "$client_cache:/opt/lab-spark:ro" \
  -e "MTN_DAG_DEBUG_DIR=$node_dir" -e "MTN_DAG_DEBUG_IMAGE=$image" \
  airflow-cli python -Xfrozen_modules=off /opt/debug-python /home/airflow/.local/bin/airflow \
  dags test -B mtn-airflow "$dag_id"
  # dags test -B mtn-airflow --mark-success-pattern '^CONTINUE_INGESTION$' "$dag_id"
