# Debug MTN Airflow and Spark with VS Code and K3s

Choose the process that owns the breakpoint. The first two workflows work with the checked-in F5 profiles. Use the third to see Kubernetes scheduling, driver logs, and executor pods.

| What you want to inspect | Start here | Where to watch |
|---|---|---|
| A Python task, its arguments, or its PostgreSQL ledger calls | Step 2, **MTN Airflow cleanup** | VS Code and the Airflow CLI task terminal |
| The Spark controller, transformations, or Iceberg write on the running standalone cluster | Step 3, **MTN Spark driver** | VS Code and the standalone Spark master UI |
| The same controller inside a K3s driver pod | Steps 4–8, direct lab submission | Airflow scheduler's `kubectl`, driver and executor logs, Spark application UI |
| A specific Airflow run, its HDFS batch, and the Spark job that consumes it | Steps 4–8, Airflow submission | Airflow Grid and task logs, then the pods belonging to that application |

## 1. Open the workspace and check the running services

From the lab root on the Docker host, run `code iceberg-practice-lab.code-workspace`. Enable Microsoft's **Python Debugger** extension (`ms-python.debugpy`). In each Bash terminal used below, start in the lab root and define these two functions. The second uses the scheduler's existing kubeconfig. Host-side `kubectl` is optional.

```bash
dc() { docker compose -f docker-compose.yaml -f docker-compose.mtn.yaml "$@"; }
k()  { dc exec -T airflow-scheduler kubectl "$@"; }

dc ps
k get nodes -o wide
k get pods -n kube-system -o wide
k get pods -A -l spark-role=driver -L spark-app-selector
```

Expect a `Ready` node. An empty driver list is normal before a Kubernetes submission. The two F5 profiles start temporary Docker clients and reuse the running services. Neither creates Kubernetes pods. Profile definitions, the commands they run, and source mappings are in [launch.json](launch.json), [tasks.json](tasks.json), and [start-debug.sh](start-debug.sh).

For the K3s workflows, also look for CoreDNS `1/1 Running`. If it is still `ContainerCreating`, start with the cluster events in step 4. You can use steps 2 and 3 while investigating K3s.

## 2. Break inside an Airflow task

1. Open **MTN Airflow → airflow_utils → tasks.py**. Set a breakpoint on `service = IngestionService(spec)` inside `recover_pending_cleanup_task`. [Task source](../airflow/mtn-airflow/airflow_utils/tasks.py)
2. Select **Run and Debug → MTN Airflow cleanup**, press **F5**, and accept `sample-json` or enter another ingestion DAG ID. The client runs `airflow tasks test -B mtn-airflow <dag-id> RECOVER_PENDING_CLEANUP`. Allow time for bundle parsing. VS Code attaches on localhost port 5678.
3. Inspect `spec` in **Variables**. Use **F10** to step over service construction or **F11** at `service.recover_pending_cleanup()` to follow the ledger lookup. If the ledger returns zero batches, the loop body is skipped. Continuing with pending committed batches can remove their HDFS staging and update PostgreSQL.
4. To debug a different callable, list its exact task ID, then change the final task ID in the Airflow branch of [start-debug.sh](start-debug.sh). The F5 prompt selects the DAG. Tasks such as `LOAD_TO_ICEBERG` require an upstream batch ID in XCom and a matching ledger state. Follow a full lab DAG run in step 5 for those dependencies.

```bash
dc exec -T airflow-worker airflow tasks list -B mtn-airflow sample-json
```

In a scheduled run, the Celery worker executes this Python operator. The F5 client executes the single task in-process using the same DAG arguments and connections. It supplies an empty JSON object if `ingestion_settings` is absent because the callable expects a mapping. This fallback applies only to the debug client.

## 3. Break inside a real standalone Spark driver

1. Open **MTN Spark → entrypoint → spark_controller.py**. Set one breakpoint on `args = parse_args(argv)` in `main` and another on `receipt = IngestionService(spark, config).run(`. There is another file named `spark_controller.py` under `engine/`. The profile submits the **entrypoint** copy. [Controller source](../spark/mtn-spark/entrypoint/spark_controller.py)
2. Choose **MTN Spark driver** and press **F5**. Its client uses `spark-submit --master spark://spark-master:7077 --deploy-mode client`. VS Code attaches on localhost port 5679. At the first breakpoint, inspect `sys.argv` for the three JSON configuration arguments.
3. Press **F5** again. At the second breakpoint the Spark session exists. Evaluate `spark.sparkContext.master` and `spark.sparkContext.applicationId` in **Debug Console**. Find that application under **Running Applications** in the [standalone master UI](http://localhost:8081).
4. Press **F11** to trace the Python code that constructs a DataFrame or initiates a write. Python UDF bodies execute in executor-side Python workers and need their own debugger. A completed example run reads two rows from Spark's bundled CSV and appends them to `hms.mtn_debug.people`. Repeating it appends the two rows again.

To supply different data, add arguments after `"spark"` in **Submit MTN Spark driver** in [tasks.json](tasks.json). Supply `--dag-config`, `--source-config`, and `--target-config`, each followed by a JSON string. Choose a lab table and an input path visible to the executors.

## 4. Prepare to observe or debug a Kubernetes driver

**Check whether K3s can start pods.** When this guide was prepared, the node was Ready but every system pod was stuck in `ContainerCreating`. The CoreDNS event was `FailedCreatePodSandBox`: the registry returned HTTP 403 for `rancher/mirrored-pause:3.6`. That image was also absent from the host Docker cache. K3s needs it to create a pod sandbox before it can start the application container. Recheck the current events first.

```bash
k get events -n kube-system --field-selector reason=FailedCreatePodSandBox
k describe pod -n kube-system -l k8s-app=kube-dns
k get deploy -n kube-system coredns -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
```

If you see the same 403, restore registry access for K3s or obtain the matching K3s v1.31.2+k3s1 air-gap image archive for the node architecture from your trusted image source. Importing that archive into the existing node also supplies CoreDNS and other system images. An existing Spark image alone cannot resolve this error. After the images become available, kubelet retries automatically.

```bash
# For an uncompressed, matching image tar already on the Docker host:
read -erp 'Path to K3s system image tar: ' system_images
dc exec -T k3s ctr -n k8s.io images import - < "$system_images"
k rollout status -n kube-system deployment/coredns --timeout=120s
```

Check the namespace, the driver's ability to create executors, and the Kubernetes endpoints that route to Compose. The lab creates service account `spark` in `default`. If following an existing deployment, use its namespace and account in the permission check.

```bash
k get namespaces
k get serviceaccount spark -n default
k auth can-i create pods -n default --as=system:serviceaccount:default:spark
k get endpoints -n default hive-metastore hdfs-namenode hdfs-datanode postgres
dc exec -T k3s ls /opt/mtn-spark/entrypoint/spark_controller.py
```

Expect `yes` and populated endpoint addresses. If an endpoint is empty, inspect `dc logs --tail=40 k3s-init`. It refreshes the Compose addresses in `default`. From other namespaces use service names such as `hive-metastore.default.svc`. The final command checks the **K3s node** filesystem. A pod needs its own volume mount to read that file.

**For a breakpoint in the pod**, make the existing [debug-python](debug-python) launcher available to the driver. The following commands assume the Linux Docker host and VS Code extension used by this lab. They stage the debugger in a fresh temporary directory on the single K3s node. Run step 5A in this same terminal to retain `debug_dir`. For monitoring an existing job, skip this staging step and go to 5B.

```bash
debug_libs="$(code --locate-extension ms-python.debugpy)/bundled/libs"
ls "$debug_libs/debugpy/__init__.py"
```

Once the file is listed, copy the debugger and launcher. If the extension is installed on a different VS Code host, set `debug_libs` to the Linux installation's `bundled/libs` directory accessible from this terminal.

```bash
debug_dir=$(dc exec -T k3s mktemp -d /tmp/mtn-vscode.XXXXXX)
dc cp "$debug_libs/debugpy" "k3s:$debug_dir/debugpy"
dc cp .vscode/debug-python "k3s:$debug_dir/debug-python"
dc exec -T k3s chmod 755 "$debug_dir" "$debug_dir/debug-python"
```

Add the following object to the `configurations` array in the lab-root [launch.json](launch.json) for cluster breakpoint sessions. It uses host port **5680**, leaving both existing F5 ports available. The path mapping matches the mounted checkout used in 5A.

```json
{
  "name": "MTN Spark driver (K3s pod)",
  "type": "debugpy",
  "request": "attach",
  "connect": { "host": "127.0.0.1", "port": 5680 },
  "pathMappings": [
    { "localRoot": "${workspaceFolder}/spark/mtn-spark", "remoteRoot": "/opt/mtn-spark" }
  ]
}
```

## 5. Start the watch, then choose one submission

In a **second terminal**, define `dc` and `k` from step 1 and start the watch **before** submission. It shows the namespace, pod names, and application selector even for short-lived runs. Leave it open.

```bash
k get pods -A -l 'spark-role in (driver,executor)' -L spark-role,spark-app-selector -w
```

### 5A. Submit the MTN controller directly to the lab K3s cluster

Use this for a repeatable cluster breakpoint independent of Airflow batch preparation. It uses the lab's Spark 3.5.8 image, matching submission binary and Iceberg JAR, standalone example CSV, and a separate target `hms.mtn_debug.people_k3s`. A successful run appends two rows.

In the **staging terminal**, confirm the image is available to K3s. The node uses containerd and has its own image cache. If a registry pull is unavailable, import the existing Docker image once.

```bash
image=spark:3.5.8-scala2.12-java17-python3-ubuntu
dc exec -T k3s ctr -n k8s.io images ls -q
# Only if the image is missing and you want to reuse the local Docker image:
docker image save "$image" | dc exec -T k3s ctr -n k8s.io images import -
```

Run the submission below. The submitter uses the running lab's kubeconfig volume and Spark defaults for Hive/HDFS. The volume settings give the driver and executors the MTN modules and Iceberg JAR at matching paths. Only the driver mounts the debugger. Keep this terminal open while `spark-submit` follows the application.

```bash
kube_volume=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/opt/labs/conf/kubeconfig"}}{{.Name}}{{end}}{{end}}' airflow-scheduler)
mounts=()
for role in driver executor; do
  for path in /opt/mtn-spark /opt/spark/extra-jars; do
    volume="spark.kubernetes.$role.volumes.hostPath.${path##*/}"
    mounts+=(--conf "$volume.options.path=$path" --conf "$volume.mount.path=$path" --conf "$volume.mount.readOnly=true")
  done
done

dc run --rm --no-deps -T -v "$kube_volume:/opt/lab-kube:ro" \
  -e KUBECONFIG=/opt/lab-kube/k3s.yaml --entrypoint /opt/spark/bin/spark-submit spark-worker \
  --master k8s://https://k3s:6443 --deploy-mode cluster --name mtn-k3s-debug \
  --conf spark.kubernetes.namespace=default \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf "spark.kubernetes.container.image=$image" \
  --conf spark.kubernetes.container.image.pullPolicy=IfNotPresent \
  --conf spark.executor.instances=1 "${mounts[@]}" \
  --conf "spark.kubernetes.driver.volumes.hostPath.debug.options.path=$debug_dir" \
  --conf spark.kubernetes.driver.volumes.hostPath.debug.mount.path=/opt/vscode-debugger \
  --conf spark.kubernetes.driver.volumes.hostPath.debug.mount.readOnly=true \
  --conf spark.pyspark.driver.python=/opt/vscode-debugger/debug-python \
  --conf spark.kubernetes.driverEnv.PYTHONPATH=/opt/mtn-spark/engine:/opt/mtn-spark/suit \
  --conf spark.executorEnv.PYTHONPATH=/opt/mtn-spark/engine:/opt/mtn-spark/suit \
  local:///opt/mtn-spark/entrypoint/spark_controller.py \
  --dag-config '{}' \
  --source-config '{"path":"file:///opt/spark/examples/src/main/resources/people.csv","options":{"sep":";","header":"true"},"schema":[{"name":"name","type":"string"},{"name":"age","type":"int"},{"name":"job","type":"string"}]}' \
  --target-config '{"namespace":"mtn_debug","table":"people_k3s","columns":[{"name":"name","type":"string"},{"name":"age","type":"int"},{"name":"job","type":"string"}]}'
```

### 5B. Follow a real Airflow DAG submission

1. In the [Airflow UI](http://localhost:8080), open a **lab-configured** ingestion DAG. Record the DAG ID and run ID. Follow an existing run or trigger one with an eligible test file and an intended test target. A scheduled run needs the source cutover, ledger connection, and source gateway used by that DAG. If `ingestion_settings` is missing and cleanup fails with a string/lookup error, configure the Airflow variable as a JSON object (`{}` uses defaults). [Ingestion configuration](../airflow/mtn-airflow/docs/ingestion_idempotency.md)
2. Follow `RECOVER_PENDING_CLEANUP → LOAD_TO_HDFS` in **Grid → Task → Log**. `PREPARE_BATCH` yields the batch UUID. Upload, verify and publish run before Spark submission. During these stages look in Airflow and HDFS. K3s receives a workload only when `LOAD_TO_ICEBERG` actually submits one. Empty input, a skipped upstream task, or an already committed batch can explain an empty pod watch.
3. Open the **LOAD_TO_ICEBERG** task log and compare its namespace, application URI, driver name, image, resources and storage endpoints with the pod watch. The operator retrieves the batch reference via XCom, uses persisted controller arguments and waits for driver completion. For a driver breakpoint, add the debug interpreter, read-only driver debugger mount and checkout paths from 5A to a **lab-only** submission before triggering it. Monitoring alone requires no debugger changes.
4. Check the **effective** configuration. This checkout's `get_spark_conf()` copies the Python `SPARK_K8S_CONF` and applies per-DAG `spark.extra_conf` last. Its defaults reference namespace `spark`, account `spark-driver-sa`, a private image, pod templates, Kerberos and internal HDFS/Hive services. Editing only `conf/develop/spark/spark_k8s.yaml` will not change this call. The lab reference uses `default/spark`. Align the submitter, driver, executors and Iceberg runtime versions with your chosen deployment. [Spark config loader](../airflow/mtn-airflow/airflow_utils/common/spark.py) · [Lab K3s submission example](../airflow/dags/spark_k8s_example.py)
5. The MTN DAG normally submits `hdfs:///mnt/entrypoint/spark_controller.py`. For the source mapping in step 4, a lab DAG can select `local:///opt/mtn-spark/entrypoint/spark_controller.py` with the checkout mounted as in 5A. If debugging a localized HDFS copy, use the matching local revision and map the local `entrypoint` directory to the actual directory containing that script in the pod. A debugger paused in Airflow's submit operator cannot step across the process boundary into this driver.

## 6. Identify the driver and inspect its startup

In a third terminal, define the step 1 functions. Use the driver name reported by the submitter or Airflow task log and confirm its namespace against the watch. Select the specific run even if other drivers exist.

```bash
read -rp 'Driver namespace: ' ns
read -rp 'Driver pod name: ' driver
app=$(k get pod -n "$ns" "$driver" -o jsonpath='{.metadata.labels.spark-app-selector}')
k get pods -n "$ns" -l "spark-app-selector=$app" -o wide -L spark-role
k describe pod -n "$ns" "$driver"
k get events -n "$ns" --field-selector "involvedObject.name=$driver" --sort-by=.metadata.creationTimestamp
k logs -n "$ns" "$driver" --timestamps --tail=80
```

A driver typically moves from `Pending` to `Running`. With the step 4 launcher, look for **MTN debugger ready**. It waits before entering `main`, so executor pods and the Spark UI can still be absent. For a running driver you can inspect just the mounted files and Python imports. With a sidecar, specify the Spark container using `-c <container-name>` in `logs` and `exec`.

```bash
k get pod -n "$ns" "$driver" -o jsonpath='{.spec.containers[*].name}{"\n"}'
k exec -n "$ns" "$driver" -- ls -l /opt/mtn-spark/entrypoint/spark_controller.py /opt/vscode-debugger/debug-python
k exec -n "$ns" "$driver" -- python3 -c 'import engine; print(engine.__file__)'
```

## 7. Attach VS Code, then follow executor work

1. In the terminal containing `ns` and `driver`, start a forward to that particular pod. The Compose version works with the supplied kubeconfig even when the host has no `kubectl`. It publishes both host ports on loopback. Leave it running during the session.

   ```bash
   dc run --rm --no-deps -T -p 127.0.0.1:5680:5680 -p 127.0.0.1:4041:4041 \
     --entrypoint kubectl airflow-cli -n "$ns" port-forward --address=0.0.0.0 \
     "pod/$driver" 5680:5678 4041:4040
   ```

   With a host `kubectl` already configured for this K3s cluster, the equivalent is `kubectl -n "$ns" port-forward "pod/$driver" 5680:5678 4041:4040`. Both methods terminate when the selected pod exits. [Kubernetes port-forward reference](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_port-forward/)

2. Set the two controller breakpoints from step 3. Select **MTN Spark driver (K3s pod)** and press **F5**. At the first stop, inspect `sys.argv`. A batch-aware Airflow run includes `--batch-id` and a receipt path. The direct example uses only the three config arguments.
3. Continue to the breakpoint after `SparkSessionFactory.create()`. Inspect `spark.sparkContext.applicationId`. The pod watch should now show executor creation. Open the [forwarded Spark application UI](http://127.0.0.1:4041) and inspect **Jobs**, **Stages**, and **Executors** as you step through ingestion. Wait for the session before opening that URL.
4. In another terminal, restore `dc`, `k`, `ns`, `driver`, and `app` from steps 1 and 6. Inspect the executor belonging to the same application. Spark can remove executor pods as soon as the job finishes, so capture failures while the application is active. [Spark on Kubernetes debugging](https://spark.apache.org/docs/3.5.8/running-on-kubernetes.html#introspection-and-debugging)

   ```bash
   k get pods -n "$ns" -l "spark-app-selector=$app,spark-role=executor" -o wide
   read -rp 'Executor pod name: ' executor
   k describe pod -n "$ns" "$executor"
   k logs -n "$ns" "$executor" --timestamps --tail=80
   k logs -n "$ns" "$driver" --timestamps -f
   ```

## 8. Confirm the outcome and end the session

- **K3s** — Continue the driver and check `k get pod -n "$ns" "$driver"` and `k logs -n "$ns" "$driver" --tail=80`. A successful terminated driver shows `Completed` in the table and phase `Succeeded`. Use `Ctrl+C` to stop watches and forwarding. This closes the connection and does not cancel the submitted job.
- **Iceberg** — After 5A completes, run `dc exec -T trino trino --execute 'SELECT count(*) FROM hms.mtn_debug.people_k3s'`. For the standalone example use `hms.mtn_debug.people`. A fresh table has two rows after one successful run.
- **Airflow batch** — Check the same run in Grid. After the driver succeeds, `CLEAR_HDFS_STAGING.VALIDATE_COMMIT` validates the receipt, `FINALIZE_BATCH` records the commit, and `REMOVE_STAGING` and `MARK_CLEANED` finish cleanup. Inspect the batch UUID and receipt path before cleanup if you need them. Driver success alone does not establish DAG success.
- **Temporary resources** — The F5 clients remove themselves on exit. To abort a local run before a write, keep it paused and use `docker stop mtn-debug-airflow` or `docker stop mtn-debug-driver`. VS Code disconnect may let the target continue. After all pods using the staged debugger have finished, you can delete only the directory created in step 4. In the terminal that created it, run `[[ ${debug_dir:-} == /tmp/mtn-vscode.?????? ]] && dc exec -T k3s rm -r "$debug_dir"`. For a debug-enabled lab DAG, remove the per-run debugger settings before its next unattended run.

## If a stage does not advance

| Symptom | First check |
|---|---|
| Airflow is running, but there is no driver | Look at the selected DAG run's upstream task states and `LOAD_TO_ICEBERG` log. Search all namespaces with `k get pods -A -l spark-role=driver`. A submission can fail in the worker before pod creation. |
| Driver stays Pending or shows ImagePullBackOff | Read the pod's **Events** in `k describe pod`. Distinguish insufficient memory/CPU, missing mount/template, and an inaccessible image. A host Docker image must be pulled or imported into K3s. |
| Driver runs, but the breakpoint is hollow or attachment is refused | Check the ready message, chosen pod, host port 5680 and path mapping. Compare the pod's controller file with the local entrypoint. A fresh pod needs a fresh forward. |
| Driver starts, but executors fail to appear | Continue past the pre-session breakpoint, check driver logs and verify the driver's service account can create pods in that namespace. Inspect executor scheduling events if a pod exists. |
| Executor exits or a data read fails | Check `describe` for `OOMKilled`, its logs for the exception, and the driver's HDFS/Hive endpoints and JAR versions. For a container that *restarted in the same pod*, use `k logs -n "$ns" "$executor" --previous`. |
| Spark succeeded, but the DAG failed or retried | Inspect receipt validation and batch state for that run ID. A retry can take the reconciliation path. Replaying an append against the original target can change data. |
