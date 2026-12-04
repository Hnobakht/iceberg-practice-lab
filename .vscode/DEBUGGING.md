# Debug MTN Airflow and Spark with VS Code and K3s

Use **MTN DAG + Spark** to follow one ingestion run from Airflow into the Spark driver and back. The other profiles let you debug a single task or submit the controller independently.

| What you want to inspect | Start here | Where to watch |
|---|---|---|
| An entire MTN ingestion DAG and the K3s driver it submits | [One F5 for the DAG and driver](#one-f5-for-the-dag-and-driver) | VS Code Call Stack, debug task terminal and K3s pods |
| A Python task, its arguments, or its PostgreSQL ledger calls | Step 2, **MTN Airflow task** | VS Code and the Airflow CLI task terminal |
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
k get endpoints -n kube-system kube-dns
k get pods -A -l spark-role=driver -L spark-app-selector
```

Expect a `Ready` node. An empty driver list is normal before a Kubernetes submission. All F5 profiles reuse the running services. **MTN DAG + Spark** creates a driver pod when the selected DAG submits a batch. Profile definitions, the commands they run, and source mappings are in [launch.json](launch.json), [tasks.json](tasks.json), and [start-debug.sh](start-debug.sh).

For the K3s workflows, check that `kube-dns` lists a ready endpoint on port 53. After a Compose restart, a CoreDNS pod can still show `Running` on an old `NotReady` node while the service has no endpoints. If that happens, run `k rollout restart -n kube-system deployment/coredns` and check the endpoints again. If the new pod stays `ContainerCreating`, inspect its events in step 4. You can use steps 2 and 3 while investigating K3s.

## One F5 for the DAG and driver

1. Open the lab workspace on the Linux Docker host. Check the services and CoreDNS with the commands above. For HCBS, verify the [SSH gateway](#verify-the-hcbs-ssh-gateway). Choose a lab ingestion DAG with an initialized PostgreSQL ledger, its Airflow connection, a timezone-aware cutover, and eligible input. Use a target you intend to write to. This workflow can stage files, append to Iceberg, write receipts and clean up HDFS.
2. In the Airflow checkout, set a breakpoint in `recover_pending_cleanup_task` and another on `self.submit_with_args(args, context)` inside `IdempotentSparkSubmitOperator.submit_batch`. In the Spark checkout, set a breakpoint on `args = parse_args(argv)` in **entrypoint/spark_controller.py** and one inside the engine method you want to inspect. To see control return to Airflow, add a breakpoint inside `validate_commit_task`. [Airflow operator](../airflow/mtn-airflow/airflow_utils/operators.py) · [Airflow tasks](../airflow/mtn-airflow/airflow_utils/tasks.py) · [Spark entrypoint](../spark/mtn-spark/entrypoint/spark_controller.py)
3. Select **Run and Debug → MTN DAG + Spark**, press **F5** once to launch, and enter the DAG ID, for example `TZ_HCBS_FILE_SRC_DATA`. The launcher runs `airflow dags test` in one temporary CLI container. Tasks run in dependency order with real XComs and lab connections. The launcher marks `CONTINUE_INGESTION` successful to keep a self-triggering DAG within one run.
4. At the submit breakpoint, inspect `args` and choose **Continue**. The existing operator starts the real `spark-submit` and waits. The lab supplies its Spark 3.5.8 client and image, K3s service account, read-only Spark checkout and Iceberg JAR, and local HDFS/Hive settings. It uses one executor. On first launch it caches the matching submit client under `custom_ignore/`. If K3s lacks the Spark image, the launcher imports it from host Docker. See [image preparation](#cache-the-lab-images-once-on-the-docker-host) for the images needed after a volume reset.
5. When the driver is listening, VS Code opens **MTN Spark driver (DAG run)** automatically. Select that session in **Call Stack** to inspect `main`, then continue or step into the engine. Airflow waits while the driver is paused. Continue the driver to completion to reach downstream Airflow breakpoints. For this profile, the first actual submission through the MTN ingestion operator gets a Spark debug session. A skipped load or an already committed batch can complete without creating a driver. Executor-side Python UDFs run in separate processes.
6. To end early, select the **MTN DAG + Spark** parent session and stop it. The launcher stops its temporary client, closes the port forward and removes its unfinished driver. If VS Code closes during startup, run `bash .vscode/start-dag-debug.sh --stop` from the lab root. Completed writes persist. Run one combined session at a time and keep host ports 5678 and 5680 free.

**Check the HCBS cutover before first use.** Discovery uses `ingestion.cutover` in [hcbs.yaml](../airflow/mtn-airflow/conf/develop/ingestion/hcbs.yaml) as the earliest eligible file modification time. If the source has no YAML cutover, use the Airflow Variable below. Both require a timestamp with a timezone and apply to scheduled runs of this DAG.

```bash
dc exec -T airflow-worker airflow variables get ingestion_cutover_TZ_HCBS_FILE_SRC_DATA --default __missing__
# Only when the variable is missing:
read -rp 'Earliest intended source timestamp (ISO 8601 with timezone): ' cutover
dc exec -T airflow-worker airflow variables set ingestion_cutover_TZ_HCBS_FILE_SRC_DATA "$cutover"
```

**Watch the handoff in K3s.** With the `dc` and `k` functions from step 1, run the watch in a second terminal before continuing the operator. Look for a new pod when the operator submits. Completed pods from previous runs may also appear. Copy the new driver's name into the commands below. Executor pods appear after the controller creates its Spark session.

```bash
k get pods -n default -l mtn-debug-run -L mtn-debug-run -w
# In another terminal with the same shell functions:
read -rp 'Driver pod name from the watch: ' driver
k describe pod -n default "$driver"
k logs -n default "$driver" --tail=40
app=$(k get pod -n default "$driver" -o jsonpath='{.metadata.labels.spark-app-selector}')
k get pods -n default -l "spark-app-selector=$app" -L spark-role -w
```

If the Spark session does not appear, check the **Start MTN DAG** terminal for the upstream task result, then inspect the driver's events and logs. The driver prints `MTN debugger ready` before running the controller. The Airflow debug console prints `MTN Spark debugger ready on port 5680` when the forward is ready. The remaining Kubernetes sections include commands for manual submissions and scheduler-launched runs.

## 2. Break inside an Airflow task

1. Open **MTN Airflow → airflow_utils → tasks.py**. Set a breakpoint on `service = IngestionService(spec)` inside `recover_pending_cleanup_task`. [Task source](../airflow/mtn-airflow/airflow_utils/tasks.py)
2. Select **Run and Debug → MTN Airflow task**, press **F5**, and enter the DAG ID followed by the task ID. For this breakpoint, accept `sample-json` and `RECOVER_PENDING_CLEANUP`. The client runs `airflow tasks test -B mtn-airflow <dag-id> <task-id>`. Allow time for bundle parsing. VS Code attaches on localhost port 5678.
3. Inspect `spec` in **Variables**. Use **F10** to step over service construction or **F11** at `service.recover_pending_cleanup()` to follow the ledger lookup. If the ledger returns zero batches, the loop body is skipped. Continuing with pending committed batches can remove their HDFS staging and update PostgreSQL.
4. To debug a different callable, list the DAG’s tasks with the command below and enter the fully qualified ID at the task prompt (for example, `LOAD_TO_HDFS.PREPARE_BATCH`). Set a breakpoint inside that callable. Tasks such as `LOAD_TO_ICEBERG` require an upstream batch ID in XCom and a matching ledger state. Use **MTN DAG + Spark** for those dependencies.

```bash
dc exec -T airflow-worker airflow tasks list -B mtn-airflow sample-json
```

In a scheduled run, the Celery worker executes this Python operator. The F5 client executes the single task in-process using the same DAG arguments and connections. It supplies an empty JSON object if `ingestion_settings` is absent because the callable expects a mapping. This fallback applies only to the debug client.

### Verify the HCBS SSH gateway

Run these checks from the lab root after the [gateway setup](../README.md#hcbs-source-files-and-the-ssh-gateway).

**1. Test the saved Airflow connection from the worker.** The native Airflow CLI resolves the UI-created connection and the SSH provider opens an SSH session and requests `pwd`. The environment override enables connection testing for this invocation only.

```bash
dc exec -T \
  -e AIRFLOW__CORE__TEST_CONNECTION=Enabled airflow-worker airflow connections test ssh_sftp
```

Look for **Connection success!** Airflow 3.2.2 can print **Connection failed!** and still exit with status zero. If it prints **Authentication failed**, edit `ssh_sftp` under **Admin → Connections**. For the local lab gateway, set type `SSH`, host `mtn-gateway`, port `22`, **Login** `lab`, and **Password** `lab`. Save and repeat the test. A standalone Python process launched with `docker exec` in this worker uses only the environment-variable secrets backend, so calling `SSHHook` there can report a missing ID even when the connection exists in the UI.

**2. Check the source mount and HDFS access as the gateway login user.** These commands run directly inside the gateway and list the two locations the transfer task uses.

```bash
dc exec -T -u lab mtn-gateway ls /mnt/sftp/HCBS/TZ_HCBS_FILE_SRC_DATA
dc exec -T -u lab mtn-gateway hdfs dfs -ls /
```

Expect the HCBS source filenames from the first command and an HDFS directory listing from the second. Once both listings and SSH authentication succeed, choose DAG `TZ_HCBS_FILE_SRC_DATA` and task `LOAD_TO_HDFS.DISCOVER_FILES` in the F5 prompts to debug discovery. File eligibility depends on the source cutover, age and filename settings.

## 3. Break inside a real standalone Spark driver

1. Open **MTN Spark → entrypoint → spark_controller.py**. Set one breakpoint on `args = parse_args(argv)` in `main` and another on `receipt = IngestionService(spark, config).run(`. There is another file named `spark_controller.py` under `engine/`. The profile submits the **entrypoint** copy. [Controller source](../spark/mtn-spark/entrypoint/spark_controller.py)
2. Choose **MTN Spark driver** and press **F5**. Its client uses `spark-submit --master spark://spark-master:7077 --deploy-mode client`. VS Code attaches on localhost port 5679. At the first breakpoint, inspect `sys.argv` for the three JSON configuration arguments.
3. Press **F5** again. At the second breakpoint the Spark session exists. Evaluate `spark.sparkContext.master` and `spark.sparkContext.applicationId` in **Debug Console**. Find that application under **Running Applications** in the [standalone master UI](http://localhost:8081).
4. Press **F11** to trace the Python code that constructs a DataFrame or initiates a write. Python UDF bodies execute in executor-side Python workers and need their own debugger. A completed example run reads two rows from Spark's bundled CSV and appends them to `hms.mtn_debug.people`. Repeating it appends the two rows again.

To supply different data, add arguments after `"spark"` in **Submit MTN Spark driver** in [tasks.json](tasks.json). Supply `--dag-config`, `--source-config`, and `--target-config`, each followed by a JSON string. Choose a lab table and an input path visible to the executors.

## 4. Prepare to observe or debug a Kubernetes driver

### Cache the lab images once on the Docker host

Host Docker runs the Compose services. Inside the K3s container, containerd runs the Kubernetes pods and has a separate image store. `docker compose down -v` removes the named `k3s-data` volume, including containerd's cache. It also deletes the lab's PostgreSQL and HDFS named volumes, so Airflow connections, ledger data and test files may need restoring after an intentional reset. Plain `down` preserves those volumes.

For the two-file Compose workflow, the MTN overlay mounts the host directory `custom_ignore/k3s-images/` at `/var/lib/rancher/k3s/agent/images`. K3s imports the tar archives from there during startup, before starting workloads. The host directory survives a volume reset. Prepare it **before** the next reset. This K3s release reads the local archive on startup, which adds some startup time. [K3s air-gap image imports](https://docs.k3s.io/installation/airgap)

**1. Populate host Docker while online.** Run these Bash blocks from the lab root. The list covers the v1.31.2-k3s1 lab with Traefik and ServiceLB disabled. It includes the pod sandbox, DNS, metrics, storage provisioner and its on-demand BusyBox helper, plus the driver/executor image for the public Spark 3.5.8 DAGs. The outer `rancher/k3s:v1.31.2-k3s1` image and the Airflow, Hive and PostgreSQL images belong to host Docker.

```bash
platform=linux/amd64  # architecture of this lab node
lab_images=(
  rancher/mirrored-pause:3.6
  rancher/mirrored-coredns-coredns:1.11.3
  rancher/mirrored-metrics-server:v0.7.2
  rancher/local-path-provisioner:v0.0.30
  rancher/mirrored-library-busybox:1.36.1
  spark:3.5.8-scala2.12-java17-python3-ubuntu
)
for image in "${lab_images[@]}"; do
  docker image inspect "$image" >/dev/null 2>&1 || docker pull --platform "$platform" "$image" || break
done
```

**2. Save the startup archive once.** Export the six exact tags from host Docker. Publishing the finished tar with `mv` keeps a partial export out of the K3s import directory. Repeat this step when the lab image versions change.

```bash
mkdir -p custom_ignore/k3s-images
docker image save --platform "$platform" -o custom_ignore/lab.tar.tmp "${lab_images[@]}" &&
  mv custom_ignore/lab.tar.tmp custom_ignore/k3s-images/lab.tar
```

**3. Start with the two Compose files after a reset.** With the archive in place, the usual command automatically restores the images into the new K3s node. Check for the tags and wait for CoreDNS before triggering a DAG. The `dc` and `k` functions are defined in step 1 of this guide.

```bash
docker compose -f docker-compose.yaml -f docker-compose.mtn.yaml up -d
dc exec -T k3s ctr -n k8s.io images ls -q
k rollout status -n kube-system deployment/coredns --timeout=180s
k get pods -n kube-system
```

**To import immediately into an already running node**, use the same host archive as standard input. This also works with a node created before the archive mount was added. Kubelet retries pending pods automatically.

```bash
dc exec -T k3s ctr -n k8s.io images import - < custom_ignore/k3s-images/lab.tar
```

**For an MTN DAG with a different image**, check its effective `spark.kubernetes.container.image` and any driver/executor image overrides. The ingestion factory currently names the private Harbor image below. Once Harbor DNS and credentials are available, cache it under the exact reference used in the pod spec. This example adds a second archive alongside the public lab images.

```bash
mtn_image=devops-harbor.mtnirancell.ir/bigdata_edl/apache/spark-custom-4.1-json:latest
docker pull --platform linux/amd64 "$mtn_image" &&
  docker image save --platform linux/amd64 -o custom_ignore/mtn.tar.tmp "$mtn_image" &&
  mv custom_ignore/mtn.tar.tmp custom_ignore/k3s-images/mtn.tar &&
  dc exec -T k3s ctr -n k8s.io images import - < custom_ignore/k3s-images/mtn.tar
```

Use the same procedure for a lab-built image, starting at `docker image save` and using its local tag. Configure the DAG to use that exact compatible image. Set `spark.kubernetes.container.image.pullPolicy` to `IfNotPresent` to use the cached image or `Never` to require it. Some MTN tools and maintenance DAGs specify `Always`, which contacts the registry even when layers are cached. Refresh the archive explicitly when a mutable tag changes.

If a pod stalls, run `k describe pod -n <namespace> <pod>`. A `FailedCreatePodSandBox` event mentioning `mirrored-pause` points to the sandbox image. An `ImagePullBackOff` for the application points to its exact image reference, platform or pull policy. Compare the name to `dc exec -T k3s crictl images`.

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

In the **staging terminal**, select the lab Spark image imported in step 4.

```bash
image=spark:3.5.8-scala2.12-java17-python3-ubuntu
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
