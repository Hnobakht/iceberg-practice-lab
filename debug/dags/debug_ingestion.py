"""Register one local DAG using the unmodified upstream ingestion factory."""

from datetime import datetime, timezone

from airflow.models import Variable
from airflow_utils import create_file_to_iceberg_dag


def wait_for_task_debugger(context):
    """Pause the selected lab task before invoking its operator."""
    import debugpy

    debugpy.listen(("0.0.0.0", 5678))
    print(f"Waiting for IDE debugger on port 5678 in {context['ti'].task_id}", flush=True)
    debugpy.wait_for_client()


dag = create_file_to_iceberg_dag(
    source_name="DEBUG_CSV",
    name="debug-csv",
    domain="debug",
    main_path="/mnt/sftp",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    tags=["LOCAL_DEBUG"],
    hdfs_staging_base_path="/mtn-debug/staging",
    spark_entrypoint_base_path="local:///opt/spark/engine/spark_controller_debug.py",
    spark_num_executors=1,
    spark_executor_cores=1,
    spark_executor_memory="1g",
    spark_driver_memory="1g",
    spark_driver_cores=1,
)

# The upstream helper currently uses a hard-coded production dictionary.
# Replace (not merge) that operator configuration so no production endpoints,
# Kerberos credentials, registry secrets or pod templates reach spark-submit.
local_conf = {
    "spark.kubernetes.namespace": "default",
    "spark.kubernetes.container.image": "docker.io/library/mtn-debug-spark:local",
    "spark.kubernetes.container.image.pullPolicy": "Never",
    "spark.kubernetes.authenticate.driver.serviceAccountName": "spark",
    "spark.kubernetes.submission.waitAppCompletion": "true",
    "spark.hadoop.fs.defaultFS": "hdfs://hdfs-namenode:9000",
    "spark.hadoop.hadoop.security.authentication": "simple",
    "spark.hadoop.dfs.client.use.datanode.hostname": "false",
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.hive": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.hive.type": "hive",
    "spark.sql.catalog.hive.uri": "thrift://hive-metastore:9083",
    "spark.sql.catalog.hive.warehouse": "hdfs://hdfs-namenode:9000/warehouse/iceberg",
    "spark.sql.catalog.hive.cache-enabled": "false",
    "spark.sql.defaultCatalog": "hive",
    "spark.sql.shuffle.partitions": "4",
    "spark.sql.session.timeZone": "UTC",
    "spark.pyspark.python": "/opt/mtn-venv/bin/python",
    "spark.pyspark.driver.python": "/opt/mtn-venv/bin/python",
    "spark.kubernetes.driverEnv.MTN_SPARK_DEBUG_WAIT": Variable.get(
        "mtn_spark_debug_wait", default_var="false"
    ),
}
spark_task = dag.get_task("LOAD_TO_ICEBERG")
spark_task.conf = local_conf
spark_task._conf = local_conf

debug_task_id = Variable.get("mtn_airflow_debug_task", default_var="")
if debug_task_id in dag.task_dict:
    dag.get_task(debug_task_id)._pre_execute_hook = wait_for_task_debugger
