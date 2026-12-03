#!/usr/bin/env bash
# Run from any directory; source paths are local checkouts, not remote clones.
set -euo pipefail
cd "$(dirname "$0")/.."
airflow_src="$(cd "${1:-../mtn-airflow}" && pwd)"
spark_src="$(cd "${2:-../mtn-spark}" && pwd)"
compose() { docker compose -f docker-compose.yaml -f debug/compose.yaml "$@"; }
kube() { compose exec -T k3s kubectl -n default "$@"; }

# Build from local source, without modifying or uploading either checkout.
docker build --target airflow --build-context "airflow_src=$airflow_src" \
  --build-context "spark_src=$spark_src" -t mtn-debug-airflow:local debug
docker build --target spark --build-context "airflow_src=$airflow_src" \
  --build-context "spark_src=$spark_src" -t mtn-debug-spark:local debug

compose up -d --wait --build postgres hdfs-namenode hdfs-datanode hdfs-init \
  postgres-driver-downloader hive-metastore k3s k3s-init mtn-gateway

# Dedicated local DBs; apply the actual upstream migration on every launch.
for database in mtn_airflow mtn_ingestion; do
  if [[ "$(compose exec -T postgres psql -U airflow -d postgres -Atc \
      "SELECT 1 FROM pg_database WHERE datname='$database'")" != 1 ]]; then
    compose exec -T postgres createdb -U airflow "$database"
  fi
done
compose exec -T postgres psql -v ON_ERROR_STOP=1 -U airflow -d mtn_ingestion \
  < "$airflow_src/sql/ingestion_ledger.sql"

# Wait for Docker service endpoints and Spark RBAC created by k3s-init.
for service in postgres hive-metastore hdfs-namenode hdfs-datanode mtn-gateway; do
  until [[ -n "$(kube get endpoints "$service" -o jsonpath='{.subsets[0].addresses[0].ip}' 2>/dev/null || true)" ]]; do sleep 2; done
done
kube apply -f - < configs/k8s/spark-rbac.yaml
compose exec -T k3s mkdir -p /var/lib/mtn-debug/logs
compose exec -T k3s chmod 0777 /var/lib/mtn-debug/logs
compose exec -T mtn-gateway mkdir -p /mnt/sftp/DEBUG_CSV
compose exec -T mtn-gateway chown lab:lab /mnt/sftp/DEBUG_CSV
compose exec -T hdfs-namenode hdfs dfs -mkdir -p /mtn-debug/staging

docker save mtn-debug-airflow:local mtn-debug-spark:local | compose exec -T k3s ctr images import -
kube apply -f - < debug/airflow-rbac.yaml
kube apply -f - < debug/airflow-env.yaml
if ! kube get secret mtn-airflow-fernet --ignore-not-found -o name | grep -q .; then
  head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '\n' \
    | kube create secret generic mtn-airflow-fernet --from-file=AIRFLOW__CORE__FERNET_KEY=/dev/stdin
fi

# Stop old lab control-plane deployments before migration. Do not run this
# script while any ingestion task/driver is still active.
kube delete deployment mtn-airflow-api mtn-airflow-scheduler mtn-airflow-dag-processor --ignore-not-found --wait=true
kube delete job mtn-airflow-init --ignore-not-found --wait=true
kube apply -f - <<'YAML'
apiVersion: batch/v1
kind: Job
metadata:
  name: mtn-airflow-init
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      serviceAccountName: mtn-airflow
      containers:
        - name: init
          image: docker.io/library/mtn-debug-airflow:local
          imagePullPolicy: Never
          envFrom:
            - configMapRef:
                name: mtn-airflow-env
            - secretRef:
                name: mtn-airflow-fernet
          command: ["/bin/bash", "-ec"]
          args:
            - |
              airflow db migrate
              if ! AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR airflow users list --output json | python -c 'import json,sys; sys.exit(not any(u["username"] == "airflow" for u in json.load(sys.stdin)))'; then
                airflow users create --username airflow --password airflow --firstname Lab --lastname Admin --role Admin --email lab@example.invalid
              fi
              if ! airflow variables get ingestion_cutover_DEBUG_CSV >/dev/null 2>&1; then
                airflow variables set ingestion_cutover_DEBUG_CSV 2024-01-01T00:00:00Z
              fi
YAML
kube wait --for=condition=complete job/mtn-airflow-init --timeout=300s

# Deploy the Airflow components in K3s; KubernetesExecutor creates task pods.
for entry in "api:api-server" "scheduler:scheduler" "dag-processor:dag-processor"; do
  component="${entry%%:*}"
  command="${entry#*:}"
  kube apply -f - <<YAML
apiVersion: apps/v1
kind: Deployment
metadata:
  name: mtn-airflow-$component
spec:
  replicas: 1
  selector:
    matchLabels:
      app: mtn-airflow-$component
  template:
    metadata:
      labels:
        app: mtn-airflow-$component
    spec:
      serviceAccountName: mtn-airflow
      containers:
        - name: airflow
          image: docker.io/library/mtn-debug-airflow:local
          imagePullPolicy: Never
          args: ["$command"]
          envFrom:
            - configMapRef:
                name: mtn-airflow-env
            - secretRef:
                name: mtn-airflow-fernet
          volumeMounts:
            - name: logs
              mountPath: /opt/airflow/logs
      volumes:
        - name: logs
          hostPath:
            path: /var/lib/mtn-debug/logs
            type: Directory
YAML
done
printf '%s\n' 'MTN debug deployments created. See debug/README.md for UI access and debugging.'
