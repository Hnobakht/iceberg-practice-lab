"""Use the lab's Spark deployment for an in-process Airflow DAG debug run."""

import os
import select
import subprocess
import sys
from functools import wraps
from pathlib import Path
from threading import Event, Thread
from time import monotonic
from uuid import uuid4


KUBECTL = ("kubectl", "-n", "default")
DRIVER_PORT = 5678
FORWARD_PORT = 5680
CONTROLLER = "local:///opt/mtn-spark/entrypoint/spark_controller.py"


def forward_driver(pod, finished, output):
    """Announce readiness only after the driver's listener is forwarded."""
    forward = None
    deadline = None
    try:
        while not finished.wait(1):
            if deadline is None:
                # An Airflow breakpoint can pause submission before the pod exists.
                pod_lookup = subprocess.run(
                    [*KUBECTL, "get", f"pod/{pod}", "--ignore-not-found", "-o", "name"],
                    capture_output=True, text=True, timeout=10, check=True,
                )
                if not pod_lookup.stdout.strip():
                    continue
                deadline = monotonic() + 180
            if monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for debugpy in {pod}. Check the Spark task and pod logs.")
            logs = subprocess.run(
                [*KUBECTL, "logs", pod, "--tail=40"],
                capture_output=True, text=True, timeout=10,
            )
            if not logs.returncode and "MTN debugger ready" in logs.stdout:
                break
        else:
            return

        forward = subprocess.Popen(
            [*KUBECTL, "port-forward", "--address=0.0.0.0", f"pod/{pod}",
             f"{FORWARD_PORT}:{DRIVER_PORT}"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        while not finished.is_set():
            if select.select([forward.stdout], [], [], 0.5)[0]:
                line = forward.stdout.readline()
                if line.startswith(f"Forwarding from 0.0.0.0:{FORWARD_PORT}"):
                    print(f"MTN Spark debugger ready on port {FORWARD_PORT}", file=output, flush=True)
                    finished.wait()
                    return
                if not line:
                    raise RuntimeError(f"Port forwarding exited for {pod}")
                print(line.rstrip(), file=output, flush=True)
            if monotonic() >= deadline:
                raise TimeoutError(f"Timed out forwarding {pod}")
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        if not finished.is_set():
            print(f"MTN Spark debugger failed: {exc}", file=output, flush=True)
            # A driver waiting for a debugger would otherwise hold up spark-submit.
            subprocess.run(
                [*KUBECTL, "delete", "pod", pod, "--ignore-not-found", "--wait=false"],
                timeout=10, check=False,
            )
    finally:
        if forward is not None:
            forward.terminate()
            try:
                forward.wait(timeout=5)
            except subprocess.TimeoutExpired:
                forward.kill()
                forward.wait()
            forward.stdout.close()


def lab_conf(conf, node_dir, pod, attach):
    # The checked-in lab spark-defaults.conf supplies HDFS and the Iceberg Hive catalog.
    conf = {
        key: value for key, value in conf.items()
        if key.startswith("spark.sql.")
        and not key.startswith("spark.sql.catalog.")
        and key not in {"spark.sql.extensions", "spark.sql.defaultCatalog"}
    }
    conf.update({
        "spark.kubernetes.namespace": "default",
        "spark.kubernetes.authenticate.driver.serviceAccountName": "spark",
        "spark.kubernetes.container.image": os.environ["MTN_DAG_DEBUG_IMAGE"],
        "spark.kubernetes.container.image.pullPolicy": "IfNotPresent",
        "spark.kubernetes.driver.pod.name": pod,
        "spark.kubernetes.driver.label.mtn-debug-run": Path(node_dir).name,
        "spark.kubernetes.submission.waitAppCompletion": "true",
        "spark.kubernetes.driverEnv.PYTHONPATH": "/opt/mtn-spark/engine:/opt/mtn-spark/suit",
        "spark.executorEnv.PYTHONPATH": "/opt/mtn-spark/engine:/opt/mtn-spark/suit",
        "spark.driver.cores": "1",
    })
    for role in ("driver", "executor"):
        for name, path in (("source", "/opt/mtn-spark"), ("jars", "/opt/spark/extra-jars")):
            volume = f"spark.kubernetes.{role}.volumes.hostPath.{name}"
            conf[f"{volume}.options.path"] = path
            conf[f"{volume}.mount.path"] = path
            conf[f"{volume}.mount.readOnly"] = "true"
    if attach:
        conf.update({
            "spark.kubernetes.driver.volumes.hostPath.debug.options.path": node_dir,
            "spark.kubernetes.driver.volumes.hostPath.debug.mount.path": "/opt/vscode-debugger",
            "spark.kubernetes.driver.volumes.hostPath.debug.mount.readOnly": "true",
            "spark.pyspark.driver.python": "/opt/vscode-debugger/debug-python",
        })
    return conf


def install():
    """Wrap the actual MTN submit call only in this debug client's process."""
    from airflow_utils.operators import IdempotentSparkSubmitOperator

    # Spark 3.5's Kubernetes client needs these jars for the K3s EC client key.
    # Reuse only Bouncy Castle from the Airflow image's bundled PySpark.
    jars = Path(os.environ["SPARK_HOME"]) / "jars"
    os.environ["SPARK_DIST_CLASSPATH"] = os.pathsep.join(str(p) for p in sorted(jars.glob("bc*-jdk*.jar")))
    os.environ["SPARK_HOME"] = "/opt/lab-spark"
    node_dir = os.environ["MTN_DAG_DEBUG_DIR"]
    output = sys.stdout
    original_submit = IdempotentSparkSubmitOperator.submit_with_args
    attach_next = True

    @wraps(original_submit)
    def submit(task, args, context):
        nonlocal attach_next
        # VS Code's serverReadyAction runs once per Airflow debug session.
        attach, attach_next = attach_next, False
        pod = f"mtn-{uuid4().hex[:12]}-driver"
        task.conf = task._conf = lab_conf(task.conf or {}, node_dir, pod, attach)
        task.application = task._application = CONTROLLER
        task._spark_binary = "/opt/lab-spark/bin/spark-submit"
        task._hook = None
        task._num_executors = task._executor_cores = 1
        task._driver_memory = task._executor_memory = "1g"
        finished = Event()
        watcher = None
        if attach:
            watcher = Thread(target=forward_driver, args=(pod, finished, output), daemon=True)
            watcher.start()
        try:
            return original_submit(task, args, context)
        finally:
            finished.set()
            if watcher is not None:
                watcher.join(timeout=15)

    IdempotentSparkSubmitOperator.submit_with_args = submit
