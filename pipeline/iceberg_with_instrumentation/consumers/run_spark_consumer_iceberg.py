#!/usr/bin/env python3
# Auto-generated runnable Iceberg consumer from spark_consumer_iceberg.ipynb.
# It starts the stream and waits until the process is stopped manually.


# --- Notebook cell 1 ---

import json
import os
import sys
import time
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

# Ensure your project modules are importable. On the Spark master, keep the
# repository at /home/ubuntu/work/spark or set SPARK_PROJECT_PATH accordingly.
SPARK_PROJECT_PATH = os.getenv("SPARK_PROJECT_PATH", "/home/ubuntu/work/spark")
SPARK_LIB_PATH = str(Path(SPARK_PROJECT_PATH) / "lib")
for module_path in (SPARK_PROJECT_PATH, SPARK_LIB_PATH):
    if module_path not in sys.path:
        sys.path.append(module_path)

import tpcds_schema_config as tpcds

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, split
from pyspark.sql import functions as F



from pyspark.sql.types import (
    StringType, IntegerType, LongType, ShortType, ByteType,
    FloatType, DoubleType, DecimalType, BooleanType, DateType, TimestampType
)

from spark_consumer_common import (
    DEFAULT_CONFIG_PATH,
    apply_pattern,
    cast_to_sink_schema,
    debug_shift,
    find_workload,
    hdfs_join,
    hdfs_uri_to_path,
    load_config,
    parse_kafka_tpcds_stream,
    stop_active_streams,
)

# --- Notebook cell 2 ---
## 1) Iceberg-specific helpers

def parse_catalog_db_table(identifier: str, default_catalog: str) -> tuple[str, str, str]:
    """
    Iceberg identifiers are 3-level: 'catalog.db.table'. If the configured identifier
    only has 'db.table', the default catalog is prepended. Returns (catalog, db, table).
    """
    parts = (identifier or "").split(".")
    if len(parts) == 3:
        return parts[0], parts[1], parts[2]
    if len(parts) == 2:
        return default_catalog, parts[0], parts[1]
    raise ValueError(f"Expected 'catalog.db.table' or 'db.table', got: {identifier}")

def create_iceberg_sink_table_sql(table_name: str, sink_table_ident: str) -> str:
    # Iceberg (Hadoop catalog) manages the physical location under the catalog warehouse,
    # so no explicit LOCATION clause is required.
    if table_name == "store_sales":
        return f"""
CREATE TABLE IF NOT EXISTS {sink_table_ident} (
    ss_sold_date_sk         INT,
    ss_sold_time_sk         INT,
    ss_item_sk              INT,
    ss_customer_sk          INT,
    ss_cdemo_sk             INT,
    ss_hdemo_sk             INT,
    ss_addr_sk              INT,
    ss_store_sk             INT,
    ss_promo_sk             INT,
    ss_ticket_number        BIGINT,
    ss_quantity             INT,
    ss_wholesale_cost       DECIMAL(7,2),
    ss_list_price           DECIMAL(7,2),
    ss_sales_price          DECIMAL(7,2),
    ss_ext_discount_amt     DECIMAL(7,2),
    ss_ext_sales_price      DECIMAL(7,2),
    ss_ext_wholesale_cost   DECIMAL(7,2),
    ss_ext_list_price       DECIMAL(7,2),
    ss_ext_tax              DECIMAL(7,2),
    ss_coupon_amt           DECIMAL(7,2),
    ss_net_paid             DECIMAL(7,2),
    ss_net_paid_inc_tax     DECIMAL(7,2),
    ss_net_profit           DECIMAL(7,2)
)
USING iceberg
TBLPROPERTIES ('write.parquet.compression-codec' = 'zstd')
""".strip()

    raise ValueError(f"No Iceberg DDL defined for table_name='{table_name}'")

def resolve_iceberg_package(iceberg_cfg: dict) -> str:
    runtime_package = iceberg_cfg.get("runtime_package")
    if runtime_package:
        return str(runtime_package)
    spark_runtime = iceberg_cfg.get("spark_runtime", "3.5_2.12")
    version = iceberg_cfg.get("version", "1.6.1")
    return f"org.apache.iceberg:iceberg-spark-runtime-{spark_runtime}:{version}"

# --- Notebook cell 3 ---
## 2) User Parameters

# --- REQUIRED ---
table_name = "store_sales"  # e.g., "store_sales"

# --- OPTIONAL: override config path ---
# If None, resolves like the script:
#   1) provided value here
#   2) env var PIPELINE_CONFIG
#   3) DEFAULT_CONFIG_PATH
pipeline_config_path: Optional[str] = None

# --- OPTIONAL: override consumer knobs for quick experiments (set to None to use config defaults) ---
override_starting_offsets: Optional[str] = None
override_max_offsets_per_trigger: Optional[int] = None
override_trigger_interval: Optional[str] = None
override_cleanup_checkpoint: Optional[bool] = None
override_cleanup_sink_table: Optional[bool] = None

# --- Iceberg-specific notebook settings ---
iceberg_catalog_type = "hadoop"   # path-based catalog over the HDFS warehouse
iceberg_smoke_test = False
enable_debug_shift = False         # keep OFF in benchmark-like runs to avoid extra overhead

# --- Monitoring / notebook convenience ---
monitor_seconds = 60
monitor_poll_s = 5

# --- Notebook cell 4 ---
## 3) Load config & resolve all runtime values

cfg_path = (
    Path(pipeline_config_path) if pipeline_config_path
    else Path(os.getenv("PIPELINE_CONFIG")) if os.getenv("PIPELINE_CONFIG")
    else DEFAULT_CONFIG_PATH
)
cfg = load_config(cfg_path)

env = cfg.get("env", {})
patterns = cfg.get("patterns", {})
run = cfg.get("run", {})
defaults = cfg.get("defaults", {})
consumer_defaults = defaults.get("consumer", {})

workload = find_workload(cfg, table_name)
overrides = workload.get("overrides", {}) or {}
topic_overrides = (overrides.get("topic") or {})  # reserved; currently not used

dataset = run.get("dataset", "tpcds")
rep = run.get("rep", "01")
scenario = run.get("scenario", "B1")
variant = str(run.get("variant", "") or "").strip()
scale_factor = int(run.get("scale_factor", 1))

# Consumer settings (config defaults, then notebook overrides)
starting_offsets = override_starting_offsets or consumer_defaults.get("startingOffsets", "earliest")
include_headers = bool(consumer_defaults.get("includeHeaders", True))
trigger_interval = override_trigger_interval or consumer_defaults.get("triggerInterval", "0 seconds")
kafka_max_offsets_per_trigger = int(
    override_max_offsets_per_trigger or consumer_defaults.get("maxOffsetsPerTrigger", 20000)
)

# Build topic / sink table / metrics table / checkpoint URI from config
topic_pattern = patterns.get("topic", "{table}")
checkpoint_pattern = patterns.get(
    "checkpoint_path",
    "hdfs://master:9000/tmp/kafka_ckpt/{dataset}/sf{scale_factor}/{table}"
)
iceberg_sink_table_pattern = patterns.get(
    "sink_table",
    "iceberg.LAKEHOUSE_{dataset_upper}_SF{scale_factor}.{table}_bronze"
)
run_id_pattern = patterns.get(
    "run_id",
    "{scenario}_r{rep}_{table_name}_sf{scale_factor}_mopt{maxOffsetsPerTrigger}_{nowUtc}"
)

topic = apply_pattern(topic_pattern, dataset=dataset, scale_factor=scale_factor, table=table_name)
checkpoint_uri = apply_pattern(checkpoint_pattern, dataset=dataset, scale_factor=scale_factor, table=table_name)

# Iceberg config
iceberg_cfg = env.get("iceberg", {}) or {}
iceberg_catalog = iceberg_cfg.get("catalog", "iceberg")
iceberg_warehouse = iceberg_cfg.get("warehouse", "hdfs://master:9000/iceberg_warehouse")
iceberg_package = resolve_iceberg_package(iceberg_cfg)

# Fully-qualified Iceberg identifiers (3-level: catalog.db.table)
sink_table = apply_pattern(
    iceberg_sink_table_pattern, dataset=dataset, scale_factor=scale_factor, table=table_name
)
metrics_table = consumer_defaults.get("metrics_table", "iceberg.LAKEHOUSE_TPCDS.metrics_ingestion")

sink_catalog, sink_db, sink_tbl = parse_catalog_db_table(sink_table, iceberg_catalog)
metrics_catalog, metrics_db, metrics_tbl = parse_catalog_db_table(metrics_table, iceberg_catalog)

# Namespaces for CREATE NAMESPACE (catalog.db)
sink_namespace = f"{sink_catalog}.{sink_db}"
metrics_namespace = f"{metrics_catalog}.{metrics_db}"

# HDFS namenode URI + physical paths (Hadoop catalog: <warehouse>/<db>/<table>)
namenode_uri = (env.get("hdfs", {}) or {}).get("namenode_uri", "hdfs://master:9000")
checkpoint_hdfs_path = hdfs_uri_to_path(checkpoint_uri, namenode_uri)
iceberg_sink_location = hdfs_join(iceberg_warehouse, sink_db, sink_tbl)
iceberg_sink_hdfs_path = hdfs_uri_to_path(iceberg_sink_location, namenode_uri)

# Kafka bootstrap servers
kafka_bootstrap_servers = ((env.get("kafka", {}) or {}).get("bootstrap_servers")) or "172.16.31.206:9092,172.16.30.106:9092,172.16.30.45:9092"

# Spark env
spark_master = ((env.get("spark", {}) or {}).get("master")) or "spark://master:7077"
spark_tz = ((env.get("spark", {}) or {}).get("timezone")) or "UTC"

# cleanup behavior (config defaults, then notebook overrides)
cleanup_checkpoint = bool(
    run.get("cleanup_checkpoint", True) if override_cleanup_checkpoint is None else override_cleanup_checkpoint
)
cleanup_sink_table = bool(
    run.get("cleanup_sink_table", True) if override_cleanup_sink_table is None else override_cleanup_sink_table
)

run_id = apply_pattern(
    run_id_pattern,
    dataset=dataset,
    scale_factor=scale_factor,
    table=table_name,
    scenario=scenario,
    variant=variant,
    rep=rep,
    table_name=table_name,
    max_offsets_per_trigger=kafka_max_offsets_per_trigger
)

print("=== Consumer Config (resolved) ===")
print(f"Config path:             {cfg_path}")
print(f"Run ID:                  {run_id}")
print(f"Variant:                 {variant or '<none>'}")
print(f"Dataset/SF:              {dataset} / sf{scale_factor}")
print(f"Table:                   {table_name}")
print(f"Topic:                   {topic}")
print(f"Kafka bootstrap:         {kafka_bootstrap_servers}")
print(f"startingOffsets:         {starting_offsets}")
print(f"maxOffsetsPerTrigger:    {kafka_max_offsets_per_trigger}")
print(f"triggerInterval:         {trigger_interval}")
print(f"includeHeaders:          {include_headers}")
print(f"Iceberg package:         {iceberg_package}")
print(f"Iceberg catalog:         {iceberg_catalog} (type={iceberg_catalog_type})")
print(f"Iceberg warehouse:       {iceberg_warehouse}")
print(f"Iceberg sink table:      {sink_table}")
print(f"Iceberg sink location:   {iceberg_sink_location}")
print(f"Iceberg metrics table:   {metrics_table}")
print(f"Sink namespace:          {sink_namespace}")
print(f"Metrics namespace:       {metrics_namespace}")
print(f"Checkpoint URI:          {checkpoint_uri}")
print(f"Checkpoint HDFS path:    {checkpoint_hdfs_path}")
print(f"Cleanup checkpoint:      {cleanup_checkpoint}")
print(f"Cleanup sink table:      {cleanup_sink_table}")
print(f"Debug shift enabled:     {enable_debug_shift}")
print("==================================")

# --- Notebook cell 5 ---
## 4) Create / reuse SparkSession (Apache Iceberg)
# Stop existing Spark session (optional)
# try:
#    spark.stop()
# except Exception:
#    pass

spark_app_name = f"kafka_spark_iceberg_ingestion_{run_id}"
spark_eventlog_dir = f"{namenode_uri.rstrip('/')}/spark-logs"

spark = (
    SparkSession.builder
        .appName(spark_app_name)
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", spark_eventlog_dir)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{iceberg_catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{iceberg_catalog}.type", iceberg_catalog_type)
        .config(f"spark.sql.catalog.{iceberg_catalog}.warehouse", iceberg_warehouse)
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.session.timeZone", spark_tz)
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.jars.packages", f"{iceberg_package},org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        .master(spark_master)
        .getOrCreate()
)

spark_conf = spark.sparkContext.getConf()
spark_application_id = spark.sparkContext.applicationId
effective_app_name = spark.sparkContext.appName
effective_eventlog_enabled = spark_conf.get("spark.eventLog.enabled", "false").lower() == "true"
effective_eventlog_dir = spark_conf.get("spark.eventLog.dir", "")

if not effective_eventlog_enabled or not effective_eventlog_dir:
    raise RuntimeError("Spark EventLog must be enabled before starting the measured ingestion")

eventlog_manifest_dir = Path(SPARK_PROJECT_PATH) / "analysis" / "iceberg_eventlog_run_manifests"
eventlog_manifest_dir.mkdir(parents=True, exist_ok=True)
eventlog_manifest_path = eventlog_manifest_dir / f"{run_id}.json"
eventlog_manifest_tmp_path = eventlog_manifest_path.with_suffix(".json.tmp")
eventlog_manifest = {
    "schema_version": 1,
    "created_at_utc": datetime.now(timezone.utc).isoformat(),
    "run_id": run_id,
    "scenario": scenario,
    "variant": variant,
    "rep": rep,
    "dataset": dataset,
    "scale_factor": scale_factor,
    "table_name": table_name,
    "max_offsets_per_trigger": kafka_max_offsets_per_trigger,
    "spark_application_id": spark_application_id,
    "spark_application_name": effective_app_name,
    "eventlog_enabled": effective_eventlog_enabled,
    "eventlog_directory": effective_eventlog_dir,
    "eventlog_expected_base_path": f"{effective_eventlog_dir.rstrip('/')}/{spark_application_id}",
}
eventlog_manifest_tmp_path.write_text(
    json.dumps(eventlog_manifest, indent=2, sort_keys=True) + "\n",
    encoding="utf-8",
)
os.replace(eventlog_manifest_tmp_path, eventlog_manifest_path)

print("Spark version:", spark.version)
print("Spark application ID:", spark_application_id)
print("Spark application name:", effective_app_name)
print("Spark EventLog enabled:", effective_eventlog_enabled)
print("Spark EventLog directory:", effective_eventlog_dir)
print("EventLog run manifest:", eventlog_manifest_path)
print("spark.sql.extensions:", spark.conf.get("spark.sql.extensions"))
print(f"spark.sql.catalog.{iceberg_catalog}:", spark.conf.get(f"spark.sql.catalog.{iceberg_catalog}"))

if iceberg_smoke_test:
    smoke_table = f"{sink_namespace}._smoke_test_{table_name}"
    print("Running Iceberg smoke test on:", smoke_table)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {sink_namespace}")
    spark.sql(f"DROP TABLE IF EXISTS {smoke_table}")
    spark.range(0, 10).writeTo(smoke_table).using("iceberg").create()
    print("Smoke test row count:", spark.table(smoke_table).count())
    spark.sql(f"DROP TABLE IF EXISTS {smoke_table}")

# --- Notebook cell 6 ---
## 6) Cleanup + create Iceberg tables

if cleanup_checkpoint:
    print("Cleanup: removing checkpoint...")
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", checkpoint_hdfs_path], check=False)

if cleanup_sink_table:
    print("Cleanup: dropping Iceberg sink table if it exists...")
    try:
        spark.sql(f"DROP TABLE IF EXISTS {sink_table} PURGE")
    except Exception as e:
        print("DROP TABLE warning:", e)

    print("Cleanup: removing Iceberg sink path...")
    subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", iceberg_sink_hdfs_path], check=False)

print("Ensuring sink namespace exists:", sink_namespace)
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {sink_namespace}")

print("Ensuring Iceberg sink table exists:", sink_table)
spark.sql(create_iceberg_sink_table_sql(table_name, sink_table))

# --- Notebook cell 7 ---
## 7) Kafka source & parsing
parsed = parse_kafka_tpcds_stream(
    spark,
    kafka_bootstrap_servers=kafka_bootstrap_servers,
    topic=topic,
    starting_offsets=starting_offsets,
    max_offsets_per_trigger=kafka_max_offsets_per_trigger,
    include_headers=include_headers,
    table_name=table_name,
    tpcds=tpcds,
)

parsed.printSchema()

# --- Notebook cell 8 ---
# debug_shift is imported from spark_consumer_common.py

# --- Notebook cell 9 ---
iceberg_sink_schema = spark.table(sink_table).schema
print("Iceberg sink schema loaded.")

# Ensure the metrics namespace exists. The metrics table itself is created either by
# metrics_table_iceberg.ipynb (full DDL with column comments) or auto-created on the
# first metrics append via saveAsTable below.
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {metrics_namespace}")

# --- Notebook cell 10 ---
from lakehouse_metrics_collector_iceberg import StreamingMetricsCollector

metrics_collector = StreamingMetricsCollector(
    spark=spark,
    source_topic=topic,
    sink_table=sink_table,
    metrics_table=metrics_table,
    kafka_max_offsets_per_trigger=kafka_max_offsets_per_trigger,
)

# --- Notebook cell 11 ---
def process_batch(batch_df: DataFrame, micro_batch_id: int):
    if enable_debug_shift:
        debug_shift(batch_df, micro_batch_id)

    t_trigger_start_perf = time.perf_counter()
    batch_start_ts = datetime.now(timezone.utc)

    print(f"\n--- Processing Batch ID: {micro_batch_id} ---")

    write_cols = tpcds.get_write_columns(table_name)
    data_to_write = batch_df.select(*write_cols)
    data_to_write = cast_to_iceberg_schema(data_to_write, iceberg_sink_schema)

    sc = batch_df.sparkSession.sparkContext
    tracker = sc.statusTracker()

    raw_bytes_row = batch_df.select(F.sum(F.length(F.col("value_raw"))).alias("b")).first()
    batch_raw_total_input_bytes = int(raw_bytes_row["b"]) if raw_bytes_row and raw_bytes_row["b"] else 0

    commit_success = False
    append_wall_time_ms = 0
    job_group_id = f"iceberg_batch_{micro_batch_id}_{int(time.time() * 1000)}"
    my_jobs = []

    t_start: Optional[float] = None
    t_append_start_ms: Optional[int] = None
    t_append_end_ms: Optional[int] = None
    jobs_before = set()

    try:
        sc.setJobGroup(job_group_id, f"Iceberg Write {micro_batch_id}", interruptOnCancel=False)
        jobs_before = set(tracker.getJobIdsForGroup(job_group_id))

        t_start = time.perf_counter()
        t_append_start_ms = int(time.time() * 1000)

        # Iceberg has no Delta-style idempotent writer (txnAppId/txnVersion);
        # exactly-once is provided by the Structured Streaming checkpoint.
        data_to_write.writeTo(sink_table).append()
        commit_success = True

    except Exception as e:
        print(f"!!! WRITE FAILED: {e}")
        commit_success = False

    finally:
        t_append_end_ms = int(time.time() * 1000)
        append_wall_time_ms = int((time.perf_counter() - t_start) * 1000) if t_start else 0

        try:
            jobs_after = set(tracker.getJobIdsForGroup(job_group_id))
            my_jobs = sorted(list(jobs_after - jobs_before))
        except Exception:
            my_jobs = []

        sc.setJobGroup(None, None)

        metrics_row = metrics_collector.record_metrics_for_batch(
            batch_df=batch_df,
            micro_batch_id=micro_batch_id,
            commit_success=commit_success,
            batch_start_ts=batch_start_ts,
            iceberg_append_wall_time_ms=append_wall_time_ms,
            file_format="parquet",
            ingestion_type="streaming",
            batch_raw_total_input_bytes=batch_raw_total_input_bytes,
            scale_factor=scale_factor,
            job_ids=my_jobs,
            t_append_start_ms=t_append_start_ms,
            t_append_end_ms=t_append_end_ms,
            trigger_start_perf=t_trigger_start_perf
        )

        if metrics_row is not None:
            metrics_row = metrics_row.withColumn("run_id", F.lit(run_id))
            metrics_row = metrics_row.withColumn("sink_table", F.lit(sink_table))

            try:
                (
                    metrics_row.write
                        .format("iceberg")
                        .mode("append")
                        .saveAsTable(metrics_table)
                )
                print(f"Metrics for batch {micro_batch_id} written to {metrics_table}.")
            except Exception as e:
                print(f"[METRICS] ERROR writing metrics for batch {micro_batch_id}: {e}")
        else:
            print(
                f"[METRICS] metrics_row is None for batch {micro_batch_id}; "
                f"pending={[c.batch_id for c in metrics_collector._pending_queue]}, "
                f"progress_keys={sorted(metrics_collector._batch_progress_map.keys())[-10:]}"
            )

    print("Commit success:          ", commit_success)
    print("Batch raw input bytes:   ", batch_raw_total_input_bytes)
    print("Iceberg append wall ms:  ", append_wall_time_ms)
    print("Spark jobs in batch:     ", my_jobs)
    print("Iceberg sink table:      ", sink_table)

# --- Notebook cell 12 ---
cast_to_iceberg_schema = cast_to_sink_schema

# --- Notebook cell 13 ---
# Stop any existing streams in this session (safety)
stop_active_streams(spark)

query = (
    parsed.writeStream
        .option("checkpointLocation", checkpoint_uri)
        .trigger(processingTime=trigger_interval)
        .foreachBatch(process_batch)
        .start()
)

print(f"Stream started. Waiting for data on topic: {topic}...", flush=True)
print("Stream query id: " + str(query.id), flush=True)
print("Awaiting termination...", flush=True)
query.awaitTermination()
