#!/usr/bin/env python3
# Iceberg ingestion consumer without internal metrics collection.
# Derived from run_spark_consumer_iceberg.py; the original consumer is unchanged.


# --- Notebook cell 1 ---

import json
import os
import sys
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



from pyspark.sql.types import (
    StringType, IntegerType, LongType, ShortType, ByteType,
    FloatType, DoubleType, DecimalType, BooleanType, DateType, TimestampType
)

from spark_consumer_common import (
    DEFAULT_CONFIG_PATH,
    apply_pattern,
    cast_to_sink_schema,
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

# Build topic / sink table / checkpoint URI from config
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
sink_catalog, sink_db, sink_tbl = parse_catalog_db_table(sink_table, iceberg_catalog)

# Namespace for CREATE NAMESPACE (catalog.db)
sink_namespace = f"{sink_catalog}.{sink_db}"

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
print(f"Sink namespace:          {sink_namespace}")
print(f"Checkpoint URI:          {checkpoint_uri}")
print(f"Checkpoint HDFS path:    {checkpoint_hdfs_path}")
print(f"Cleanup checkpoint:      {cleanup_checkpoint}")
print(f"Cleanup sink table:      {cleanup_sink_table}")
print("Internal metrics:        disabled")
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
    raise RuntimeError("Spark EventLog must be enabled before starting the ingestion")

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

# --- Notebook cell 9 ---
iceberg_sink_schema = spark.table(sink_table).schema
print("Iceberg sink schema loaded.")

# --- Notebook cell 11 ---
def process_batch(batch_df: DataFrame, micro_batch_id: int):
    print(f"\n--- Processing Batch ID: {micro_batch_id} ---")

    write_cols = tpcds.get_write_columns(table_name)
    data_to_write = batch_df.select(*write_cols)
    data_to_write = cast_to_iceberg_schema(data_to_write, iceberg_sink_schema)

    commit_success = False

    try:
        # Iceberg has no Delta-style idempotent writer (txnAppId/txnVersion);
        # exactly-once is provided by the Structured Streaming checkpoint.
        data_to_write.writeTo(sink_table).append()
        commit_success = True

    except Exception as e:
        print(f"!!! WRITE FAILED: {e}")
        raise

    print("Commit success:          ", commit_success)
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
