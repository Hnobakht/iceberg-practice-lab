# Iceberg Practice Lab ![Version](https://img.shields.io/github/v/tag/Hnobakht/iceberg-practice-lab?label=version)

This repository provides a local infrastructure to develop and practice ETL on a Big Data stack including HDFS, Hive Metastore, Iceberg, Spark, Trino, and Airflow. It also includes a K3s Kubernetes cluster to simulate Spark-on-Kubernetes deployments.

This is a teaching and practice lab designed to give you hands-on experience with modern data engineering tools.

## MTN development workspace

From the lab root, initialize the submodules and switch each one to its feature branch before editing. The submodule URLs use GitHub SSH.

```bash
git submodule update --init --recursive
git -C airflow/mtn-airflow switch feature/ingestion-idempotency-taskflow
git -C spark/mtn-spark switch feature/ingestion-idempotency-taskflow
code iceberg-practice-lab.code-workspace
```

In VS Code, select the repo you want to work on in **Source Control → Repositories**. Commit and push changes from that repo. To share the new commit pair with other lab users, commit the updated submodule pointers in the lab after pushing the submodule commits.

Use the MTN Compose file alongside the base file to load the MTN DAGs in a separate Airflow bundle and expose the Spark checkout at `/opt/mtn-spark` in the Spark services and the K3s node.

```bash
docker compose -f docker-compose.yaml -f docker-compose.mtn.yaml config --quiet
docker compose -f docker-compose.yaml -f docker-compose.mtn.yaml up -d
```

The standalone Spark services include `engine/` and `suit/` from the checkout on `PYTHONPATH`. For Spark on K3s, driver and executor pods need their own mount to access the checkout from the node. Before triggering an MTN ingestion DAG locally, configure its Airflow connections and variables, use lab storage endpoints and test data, and configure a compatible Spark image. The MTN development configuration references internal services.

### HCBS source files and the SSH gateway

HCBS tasks connect over SSH to the Compose service `mtn-gateway`. The gateway sees the host's `spark/data/` directory read-only at `/mnt/sftp/HCBS/`. For the `TZ_HCBS_FILE_SRC_DATA` DAG, place input files under `spark/data/TZ_HCBS_FILE_SRC_DATA/`. The gateway runs the Hadoop client against the lab NameNode at `hdfs://hdfs-namenode:9000`.

With HDFS and Airflow already running, start the gateway from the lab root. The overlay requires the image `bigdata-local-mtn-gateway:latest` in host Docker.

```bash
dc() { docker compose -f docker-compose.yaml -f docker-compose.mtn.yaml "$@"; }
dc up -d --no-deps mtn-gateway
```

In Airflow **Admin → Connections**, create or update `ssh_sftp`. Select type **SSH**, host `mtn-gateway`, port `22`, and login `lab`. For the local lab image, enter `lab` in both **Login** and **Password**. Airflow reaches the gateway on the Compose network. Verify authentication and both filesystem paths before running a transfer. [Gateway checks](.vscode/DEBUGGING.md#verify-the-hcbs-ssh-gateway)

### Debug MTN with VS Code

Open `iceberg-practice-lab.code-workspace` (or the lab root folder) on the machine running Docker and install Microsoft's **Python Debugger** extension (`ms-python.debugpy`). Each F5 profile starts one temporary Compose client with the two existing Compose files and `--no-deps`. The client mounts the extension's debugger read-only and waits for VS Code before executing the first application line. The running services and database are reused.

**Airflow cleanup**

1. In **MTN Airflow**, open [airflow_utils/tasks.py](airflow/mtn-airflow/airflow_utils/tasks.py). Set a breakpoint on `service = IngestionService(spec)` inside `recover_pending_cleanup_task`.
2. Choose **MTN Airflow task** in **Run and Debug**, press **F5**, and enter the DAG ID followed by the task ID. Accept `sample-json` and `RECOVER_PENDING_CLEANUP` for this example. For a grouped task, enter its full ID, such as `LOAD_TO_HDFS.PREPARE_BATCH`. Allow time for Airflow to parse the MTN DAG bundle.
3. Inspect `spec` or use **F11** to step into the service. Continuing the task can remove staging for committed batches and mark them cleaned in the existing PostgreSQL ledger. Choose a lab source whose pending cleanup you intend to process.

In a scheduled run, Celery dispatches the Python operator to a worker. The debug profile runs `airflow tasks test -B mtn-airflow <dag-id> <task-id>` in the Airflow CLI container. Airflow 3.2.2 runs that one operator in-process, with its DAG-supplied arguments and configured connections. The debug client supplies an empty JSON object only if the optional `ingestion_settings` variable is absent, because this checkout's fallback is a string. [Airflow CLI reference](https://airflow.apache.org/docs/apache-airflow/3.2.2/cli-and-env-variables-ref.html#test)

**Spark controller**

1. In **MTN Spark**, open [entrypoint/spark_controller.py](spark/mtn-spark/entrypoint/spark_controller.py). Set a breakpoint on `args = parse_args(argv)` in `main`. There is a second controller under `engine/`. The submitted file is the one under `entrypoint/`.
2. Choose **MTN Spark driver** and press **F5**. The task runs `spark-submit --master spark://spark-master:7077 --deploy-mode client` and selects the debugger for the driver Python interpreter. The existing Spark worker executes the distributed work.
3. Set another breakpoint on `receipt = IngestionService(spark, config).run(` and press **F5** to continue. At that line, evaluate `spark.sparkContext.master` in the Debug Console or press **F11** to follow ingestion. Continuing to completion reads Spark's bundled two-row CSV and appends to the dedicated Iceberg table `hms.mtn_debug.people`. Each completed run adds the two sample rows again.

To use your own lab input, add controller arguments after `"spark"` in the **Submit MTN Spark driver** task in [.vscode/tasks.json](.vscode/tasks.json). Pass `--dag-config`, `--source-config` and `--target-config` as separate flags, each followed by one JSON string. The Airflow factory serializes the three metadata YAMLs the same way. Choose a source path reachable by the worker and a test target table.

**When the issue only occurs in an Airflow-submitted Spark job**

After cleanup, the DAG stages a batch in HDFS. `LOAD_TO_ICEBERG` reads its batch ID from XCom and submits the persisted arguments, including the batch and receipt paths, in Kubernetes **cluster** mode. In that deployment, `main` executes in the *driver pod*. The F5 example exercises the controller and Iceberg ingestion independently of that batch handoff. [Spark deployment modes](https://spark.apache.org/docs/3.5.8/submitting-applications.html)

For a cluster-only issue, use a lab submission with a debug-enabled driver image and the matching controller revision. The checkout already includes `engine/debug_utils.py`. Enable its commented call in the debug copy of the entrypoint, make `debugpy` and `debug_utils` importable in the driver, and set `spark.kubernetes.driverEnv.DEBUGPY_ENABLE=1` for that submission. The helper waits on port 5678. The DAG defaults to an HDFS entrypoint, so edits to a local file alone won't reach the pod. A driver using the checkout on the K3s node needs an explicit pod volume mount.

Once the driver log reports it is waiting, run `kubectl -n <namespace> port-forward pod/<driver-pod> 5679:5678` on the VS Code host with its K3s context. Use a copy of the Spark attach profile with the `preLaunchTask` removed. Map the local entrypoint directory to the directory containing the controller in the pod (Spark can localize HDFS files). This connects directly to that DAG run's driver.

The task terminal shows startup and application logs. If you disconnect while paused, the process can continue. To abort before a cleanup or write, stop just the temporary client **while still paused** with `docker stop mtn-debug-airflow` or `docker stop mtn-debug-driver`. Each client is removed on exit. The host attach ports are loopback-only, 5678 for Airflow and 5679 for Spark.

## 1. Config it

Before starting, you need to configure your environment. We provide two sample files based on your machine's RAM capacity:

- `.env_sample_8gb`: For machines with limited resources (~8GB RAM).
- `.env_sample_32gb`: For more powerful machines (~32GB RAM).

These files define memory limits for each service (e.g., `SPARK_WORKER_MEM_LIMIT`, `HIVE_METASTORE_MEM_LIMIT`) to ensure the lab runs smoothly without crashing your host system.

**To configure:**
Choose the appropriate file and rename it to `.env`:

```bash
# For 8GB RAM machines
cp .env_sample_8gb .env

# OR for 32GB+ RAM machines
cp .env_sample_32gb .env
```

## 2. Start it

Follow these steps in order to bring up the stack step by step.

### Step A: Build the Airflow Image
First, build the custom Airflow image that includes the necessary Spark and Kubernetes dependencies.
```bash
docker build --target base -t bigdata-airflow:3.2.2-spark ./docker/airflow/
```
Optionally build the final image.
```bash
docker build --target final -t bigdata-airflow:3.2.2-spark-kubctl ./docker/airflow/
```

### Step B: Core Services (Postgres & Redis)
Start the database and message broker.
```bash
docker compose up -d postgres redis
# Verify postgres is ready
docker compose exec postgres psql -U airflow -d airflow -c "\l"
```
*Expected output: `airflow, metastore_db`*

### Step C: Storage & Metastore (HDFS & Hive)
Start the HDFS cluster and the Hive Metastore.
```bash
# HDFS
docker compose up -d hdfs-namenode hdfs-datanode hdfs-init
docker compose logs -f hdfs-init # Wait for initialization to complete

# Hive Metastore
docker compose up -d postgres-driver-downloader hive-metastore
docker compose logs -f hive-metastore
```

### Step D: Query Engine & Processing (Trino & Spark)
Start Trino for SQL queries and Spark for distributed processing.
```bash
# Trino
docker compose up -d trino

# Spark Standalone
docker compose up -d spark-master spark-worker
```

### Step E: Kubernetes Cluster (K3s)
Start the local K3s cluster for Spark-on-K8s simulation.
```bash
docker compose up -d k3s k3s-init
```
note: `k3s-init` service runs every 30 seconds to keep k3s ip addresses sync with the docker-compose network.

### Step F: Orchestration (Airflow)
Finally, start the Airflow components.
```bash
docker compose up -d airflow-init
docker compose logs -f airflow-init # Wait for DB migrations

docker compose up -d airflow-apiserver airflow-scheduler airflow-dag-processor airflow-worker airflow-triggerer
```

### All in one step: 
Alternatively, you can start all services at the same time.
```bash
docker compose up -d
watch docker compose ps # watch and wait for all services to turn healthy
```

## 3. Access the UIs

Once everything is up, you can access the following interfaces:

- **Airflow UI:** [http://localhost:8080](http://localhost:8080) (User/Pass: `airflow` / `airflow`)
- **Spark Master UI:** [http://localhost:8081](http://localhost:8081)
- **Spark Worker UI:** [http://localhost:8082](http://localhost:8082)
- **HDFS NameNode UI:** [http://localhost:9870](http://localhost:9870)

---

## 4. Basic health checks

Verify that the main components are communicating correctly:

**Check HDFS:**
```bash
docker compose exec hdfs-namenode hdfs dfs -ls /
```

**Check Hive Metastore:**
```bash
docker compose exec hive-metastore bash -c '</dev/tcp/localhost/9083' && echo OK
```

**Check Trino connectivity to Hive Metastore:**
```bash
docker compose exec trino trino --execute "SHOW SCHEMAS FROM hms"
```

**Check K3s Cluster (from Airflow):**
```bash
docker compose exec airflow-scheduler kubectl get nodes
```

---

## 5. Spark Smoke Test (Iceberg)

Verify the integration of Spark, Iceberg, Hive Metastore, and HDFS.

Run this from the Spark master container to create an Iceberg table and insert data:
```bash
docker compose exec spark-master /opt/spark/bin/spark-sql \
    --conf spark.sql.catalog.hms=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.hms.type=hive \
    --conf spark.sql.catalog.hms.uri=thrift://hive-metastore:9083 \
    --conf spark.sql.catalog.hms.warehouse=hdfs://hdfs-namenode:9000/warehouse/iceberg \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    -e "
        CREATE NAMESPACE IF NOT EXISTS hms.demo;
        CREATE TABLE IF NOT EXISTS hms.demo.test_orders (order_id BIGINT, customer_id BIGINT, amount DOUBLE, order_date DATE) USING iceberg;
        INSERT INTO hms.demo.test_orders VALUES (1, 101, 25.50, DATE '2026-05-30'), (2, 102, 99.90, DATE '2026-05-30');
        SELECT * FROM hms.demo.test_orders;
    "
```

**Query the same Iceberg table from Trino:**
```bash
docker compose exec trino trino --execute "SELECT * from hms.demo.test_orders;"
```

---

## 6. Spark on Kubernetes (K3s) Guide

This lab includes a K3s cluster to simulate production Spark-on-K8s environments.

### Step 1: Verify Connectivity
The Airflow containers are pre-configured with `KUBECONFIG` and `kubectl`.
```bash
docker compose exec airflow-scheduler kubectl get nodes
```

### Step 2: Prepare your Spark Job
Place your Python scripts in the `./spark/jobs` directory. They will be automatically available to the Spark pods in Kubernetes at `/opt/spark/jobs`.

### Step 3: Run the Example DAG
1. Access the [Airflow UI](http://localhost:8080).
2. Unpause and trigger the `spark_submit_k8s_example` DAG.
3. This DAG uses the `SparkSubmitOperator` to submit the job to the K3s cluster.

### Step 4: Monitor the Spark Job on K8s
Watch the Spark pods being created:
```bash
docker compose exec airflow-scheduler kubectl get pods -w
```

### Step 5: Verify Integration
Check if the Spark job successfully wrote data to HDFS:
```bash
docker compose exec hdfs-namenode hdfs dfs -ls -R /warehouse/iceberg
```
