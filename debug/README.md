# MTN ingestion debug environment

This is an opt-in extension of the practice lab. It runs the real upstream Airflow ingestion factory and Spark controller from **local checkouts**, without editing them or publishing their contents to this repository. Start with the matching `feature/ingestion-idempotency-taskflow` branches of both projects. The normal Compose lab is unchanged.

## Start

Use a Docker host with Docker Compose v2, BuildKit, kubectl and preferably 32 GB RAM; the 8 GB K3s limit is too small for Airflow plus Spark. Set up the root `.env` using the 32 GB sample. Stop the normal Airflow/standalone Spark services if they are running, and drain any previous MTN runs before rebuilding.

From the lab root, with the two already cloned repositories alongside it (or pass their paths):

```bash
bash debug/start.sh ../mtn-airflow ../mtn-spark
```

The script builds/imports local images, starts the existing HDFS/Hive/Postgres/K3s stack plus an SSH gateway, applies the upstream ledger SQL to `mtn_ingestion`, creates a separate `mtn_airflow` metadata database, and deploys Airflow into K3s using KubernetesExecutor. The source gateway supplies GNU ls/stat and the HDFS CLI; all ingestion Python runs on task pods. Spark 4.1.2 uses Iceberg 1.11.0, Scala 2.13, and the local image, not a corporate registry. Only the CSV ingestion path is configured; production Kerberos/HA/Kafka settings are intentionally absent.

Export the lab kubeconfig (admin access; do not commit it):

```bash
docker compose exec -T k3s cat /etc/rancher/k3s/k3s.yaml | sed 's#https://k3s:6443#https://127.0.0.1:6443#' > /tmp/mtn-lab-kubeconfig
chmod 600 /tmp/mtn-lab-kubeconfig
export KUBECONFIG=/tmp/mtn-lab-kubeconfig
kubectl port-forward svc/mtn-airflow-api 8088:8080
```

Open http://localhost:8088 (airflow / airflow). All credentials and privileged debugging settings are intentionally local-only. Never expose this stack to other hosts.

## Ingest local data

Use a new filename for each immutable source file. For example, prepare a pipe-delimited CSV without a header containing event ID and message:

```bash
printf '1|local debug record\n2|another local record\n' > /tmp/events-001.csv
sftp -P 2222 lab@localhost
# password: lab
# sftp> put /tmp/events-001.csv /mnt/sftp/DEBUG_CSV/events-001.csv
# sftp> bye
```

Unpause and trigger `DEBUG_CSV` in the UI. The lab uses the actual upstream TaskGroups, batch ledger, append-intent, receipt and cleanup flow. Only the local DAG's Spark configuration and three synthetic metadata files differ. Minimum age is one second; cutover is 2024-01-01 UTC for this isolated source. Max two files per batch, no automatic continuation by default. The target is `hive.mtn_debug.events`.

## Inspect and debug

```bash
kubectl get pods -w
kubectl logs -f <task-or-driver-pod>
docker compose exec postgres psql -U airflow -d mtn_ingestion
```

Useful SQL in psql:

```sql
SELECT batch_id, status, attempt_count, iceberg_snapshot_id, cleaned_at, error_message
FROM ingestion.batches ORDER BY created_at DESC;
SELECT file_name, status, batch_id FROM ingestion.files ORDER BY discovered_at DESC;
SELECT * FROM ingestion.runs;
```

Inspect staging and receipts without changing them:

```bash
docker compose exec hdfs-namenode hdfs dfs -ls -R /mtn-debug/staging
```

A successful cleanup removes the batch staging directory. Use the ledger and Iceberg metadata to inspect successful commits. If desired start the existing Trino service with `docker compose up -d trino` and query `hms.mtn_debug.events` and `hms.mtn_debug."events$snapshots"`.

### Spark driver breakpoints

In the Airflow UI set Variable `mtn_spark_debug_wait` to `true` and allow the DAG processor to reparse before triggering the DAG. The lab wrapper waits before calling the unchanged Spark controller. When the driver appears:

```bash
kubectl port-forward pod/<spark-driver-pod> 5678:5678
```

Attach your IDE's debugpy client to localhost:5678; map your local mtn-spark/engine directory to /opt/spark/engine. Set the Variable back to `false` after debugging. This pauses the driver, not executors.

### Airflow task breakpoints

The task image includes debugpy and gdb. For a running worker, identify its Python task-runner PID using `kubectl exec <worker-pod> -- ps -ef`. Attach inside that pod (only while the Python process is still alive):

```bash
kubectl exec <worker-pod> -- python -m debugpy --listen 0.0.0.0:5678 --pid <python-pid>
kubectl port-forward pod/<worker-pod> 5678:5678
```

Use a second terminal for port-forwarding; IDE path mapping is local mtn-airflow to /opt/mtn-airflow. PID attachment depends on the host's ptrace restrictions and timing; short tasks may exit before attachment. Task logs also persist in the single K3s node at /var/lib/mtn-debug/logs. Rebuild with start.sh after local code edits, only with no active tasks or drivers. Never commit upstream source or credentials to the public lab.

## Recovery caveat

KubernetesExecutor gives each task a separate pod, but the lab does not reproduce the corporate guarantee that killing a worker also terminates its Spark driver. Before retrying a failed Spark task, ensure its previous driver and submitter are terminated. Do not delete append.intent, reset the ledger, or remove published staging to force a retry; follow the upstream ingestion recovery documentation.

## Stop

After draining runs, delete only the lab Airflow deployments and gateway (the databases and files are preserved):

```bash
kubectl delete deployment mtn-airflow-api mtn-airflow-scheduler mtn-airflow-dag-processor
docker compose -f docker-compose.yaml -f debug/compose.yaml stop mtn-gateway k3s-init
docker compose up -d k3s-init
```

The existing lab infrastructure and its ordinary examples remain available. The lab uses the existing shared Hive Metastore but a distinct namespace and staging root.
