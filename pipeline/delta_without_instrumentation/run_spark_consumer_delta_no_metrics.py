#!/usr/bin/env python3
"""Delta Lake Structured Streaming consumer without internal metrics collection."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

# Keep project imports identical to the measured consumer.
SPARK_PROJECT_PATH = os.getenv("SPARK_PROJECT_PATH", "/home/ubuntu/work/spark")
SPARK_LIB_PATH = str(Path(SPARK_PROJECT_PATH) / "lib")
for module_path in (SPARK_PROJECT_PATH, SPARK_LIB_PATH):
    if module_path not in sys.path:
        sys.path.append(module_path)

import tpcds_schema_config as tpcds
from spark_consumer_common import (
    DEFAULT_CONFIG_PATH,
    apply_pattern,
    cast_to_sink_schema,
    debug_shift,
    find_workload,
    hdfs_uri_to_path,
    load_config,
    parse_kafka_tpcds_stream,
    stop_active_streams,
)


KAFKA_SPARK_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"


def resolve_delta_package(delta_cfg: dict) -> str:
    runtime_package = delta_cfg.get("runtime_package")
    if runtime_package:
        return str(runtime_package)
    scala_binary_version = delta_cfg.get("scala_binary_version", "2.12")
    version = delta_cfg.get("version", "3.2.0")
    return f"io.delta:delta-spark_{scala_binary_version}:{version}"


def normalize_delta_identifier(identifier: str, configured_catalog: str) -> str:
    ident = (identifier or "").strip()
    prefix = f"{configured_catalog}."
    if configured_catalog and ident.startswith(prefix):
        return ident[len(prefix):]
    return ident


def parse_db_table(identifier: str) -> tuple[str, str]:
    parts = (identifier or "").split(".")
    if len(parts) != 2:
        raise ValueError(f"Expected 'db.table', got: {identifier}")
    return parts[0], parts[1]


def create_delta_sink_table_sql(table_name: str, sink_table_ident: str, sink_location: str) -> str:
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
USING DELTA
LOCATION '{sink_location}'
""".strip()

    raise ValueError(f"No Delta DDL defined for table_name='{table_name}'")


def main() -> None:
    table_name = os.getenv("TABLE_NAME", "store_sales")
    enable_debug_shift = os.getenv("ENABLE_DEBUG_SHIFT", "false").lower() == "true"

    pipeline_config_path = os.getenv("PIPELINE_CONFIG")
    cfg_path = Path(pipeline_config_path) if pipeline_config_path else DEFAULT_CONFIG_PATH
    cfg = load_config(cfg_path)

    env = cfg.get("env", {})
    patterns = cfg.get("patterns", {})
    run = cfg.get("run", {})
    defaults = cfg.get("defaults", {})
    consumer_defaults = defaults.get("consumer", {})

    workload = find_workload(cfg, table_name)
    _ = workload.get("overrides", {}) or {}

    dataset = run.get("dataset", "tpcds")
    rep = run.get("rep", "01")
    scenario = run.get("scenario", "B1")
    scale_factor = int(run.get("scale_factor", 1))
    variant = str(run.get("variant", "") or "").strip()

    starting_offsets = consumer_defaults.get("startingOffsets", "earliest")
    include_headers = bool(consumer_defaults.get("includeHeaders", True))
    trigger_interval = consumer_defaults.get("triggerInterval", "0 seconds")
    kafka_max_offsets_per_trigger = int(consumer_defaults.get("maxOffsetsPerTrigger", 20000))

    topic = apply_pattern(
        patterns.get("topic", "{table}"),
        dataset=dataset,
        scale_factor=scale_factor,
        table=table_name,
    )
    checkpoint_uri = apply_pattern(
        patterns.get(
            "checkpoint_path",
            "hdfs://master:9000/tmp/kafka_ckpt/{dataset}/sf{scale_factor}/{table}",
        ),
        dataset=dataset,
        scale_factor=scale_factor,
        table=table_name,
    )
    delta_sink_table_raw = apply_pattern(
        patterns.get(
            "delta_sink_table",
            "LAKEHOUSE_{dataset_upper}_SF{scale_factor}.{table}_bronze",
        ),
        dataset=dataset,
        scale_factor=scale_factor,
        table=table_name,
    )
    delta_sink_location = apply_pattern(
        patterns.get(
            "delta_sink_path",
            "hdfs://master:9000/delta_warehouse/{dataset}/sf{scale_factor}/{table}_bronze",
        ),
        dataset=dataset,
        scale_factor=scale_factor,
        table=table_name,
    )
    run_id_pattern = patterns.get(
        "run_id",
        "{scenario}_{variant}_r{rep}_{table_name}_sf{scale_factor}_mopt{maxOffsetsPerTrigger}_{nowUtc}",
    )

    delta_cfg = env.get("delta", {}) or {}
    delta_catalog = delta_cfg.get("catalog", "spark_catalog")
    delta_warehouse = delta_cfg.get("warehouse", "hdfs://master:9000/delta_warehouse")
    delta_package = resolve_delta_package(delta_cfg)
    delta_sink_table = normalize_delta_identifier(delta_sink_table_raw, delta_catalog)
    sink_db, _ = parse_db_table(delta_sink_table)

    namenode_uri = (env.get("hdfs", {}) or {}).get("namenode_uri", "hdfs://master:9000")
    checkpoint_hdfs_path = hdfs_uri_to_path(checkpoint_uri, namenode_uri)
    delta_sink_hdfs_path = hdfs_uri_to_path(delta_sink_location, namenode_uri)

    kafka_bootstrap_servers = (
        (env.get("kafka", {}) or {}).get("bootstrap_servers")
        or "172.16.31.206:9092,172.16.30.106:9092,172.16.30.45:9092"
    )
    spark_cfg = env.get("spark", {}) or {}
    spark_master = spark_cfg.get("master") or "spark://master:7077"
    spark_tz = spark_cfg.get("timezone") or "UTC"
    hive_metastore_connection_url = spark_cfg.get(
        "hive_metastore_connection_url",
        "jdbc:derby:;databaseName=/home/ubuntu/work/spark/metastore_db;create=true",
    )

    cleanup_checkpoint = bool(run.get("cleanup_checkpoint", True))
    cleanup_sink_table = bool(run.get("cleanup_sink_table", True))

    run_id = apply_pattern(
        run_id_pattern,
        dataset=dataset,
        scale_factor=scale_factor,
        table=table_name,
        scenario=scenario,
        variant=variant,
        rep=rep,
        table_name=table_name,
        max_offsets_per_trigger=kafka_max_offsets_per_trigger,
    )
    txn_app_id = run_id

    print("=== Delta Consumer Config (resolved) ===", flush=True)
    print(f"Config path:             {cfg_path}", flush=True)
    print(f"Run ID:                  {run_id}", flush=True)
    print(f"Variant:                 {variant or '<none>'}", flush=True)
    print(f"Dataset/SF:              {dataset} / sf{scale_factor}", flush=True)
    print(f"Table:                   {table_name}", flush=True)
    print(f"Topic:                   {topic}", flush=True)
    print(f"Kafka bootstrap:         {kafka_bootstrap_servers}", flush=True)
    print(f"startingOffsets:         {starting_offsets}", flush=True)
    print(f"maxOffsetsPerTrigger:    {kafka_max_offsets_per_trigger}", flush=True)
    print(f"triggerInterval:         {trigger_interval}", flush=True)
    print(f"includeHeaders:          {include_headers}", flush=True)
    print(f"Delta package:           {delta_package}", flush=True)
    print(f"Delta catalog:           {delta_catalog}", flush=True)
    print(f"Delta warehouse:         {delta_warehouse}", flush=True)
    print(f"Delta sink table:        {delta_sink_table}", flush=True)
    print(f"Delta sink location:     {delta_sink_location}", flush=True)
    print(f"Checkpoint URI:          {checkpoint_uri}", flush=True)
    print(f"Checkpoint HDFS path:    {checkpoint_hdfs_path}", flush=True)
    print(f"Cleanup checkpoint:      {cleanup_checkpoint}", flush=True)
    print(f"Cleanup sink table:      {cleanup_sink_table}", flush=True)
    print(f"Debug shift enabled:     {enable_debug_shift}", flush=True)
    print("Internal metrics:        disabled", flush=True)
    print("========================================", flush=True)

    spark_app_name = f"kafka_spark_delta_ingestion_{run_id}"
    spark_eventlog_dir = f"{namenode_uri.rstrip('/')}/spark-logs"

    spark = (
        SparkSession.builder
        .appName(spark_app_name)
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", spark_eventlog_dir)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.sql.session.timeZone", spark_tz)
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.sql.warehouse.dir", delta_warehouse)
        .config("spark.hadoop.javax.jdo.option.ConnectionURL", hive_metastore_connection_url)
        .config("spark.jars.packages", f"{KAFKA_SPARK_PACKAGE},{delta_package}")
        .master(spark_master)
        .enableHiveSupport()
        .getOrCreate()
    )

    spark_conf = spark.sparkContext.getConf()
    spark_application_id = spark.sparkContext.applicationId
    effective_eventlog_enabled = spark_conf.get("spark.eventLog.enabled", "false").lower() == "true"
    effective_eventlog_dir = spark_conf.get("spark.eventLog.dir", "")
    if not effective_eventlog_enabled or not effective_eventlog_dir:
        raise RuntimeError("Spark EventLog must be enabled before starting the ingestion")

    eventlog_manifest_dir = Path(SPARK_PROJECT_PATH) / "analysis" / "delta_eventlog_run_manifests"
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
        "spark_application_name": spark.sparkContext.appName,
        "eventlog_enabled": effective_eventlog_enabled,
        "eventlog_directory": effective_eventlog_dir,
        "eventlog_expected_base_path": f"{effective_eventlog_dir.rstrip('/')}/{spark_application_id}",
    }
    eventlog_manifest_tmp_path.write_text(
        json.dumps(eventlog_manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(eventlog_manifest_tmp_path, eventlog_manifest_path)

    print("Spark version:", spark.version, flush=True)
    print("Spark application ID:", spark_application_id, flush=True)
    print("Spark application name:", spark.sparkContext.appName, flush=True)
    print("Spark EventLog enabled:", effective_eventlog_enabled, flush=True)
    print("Spark EventLog directory:", effective_eventlog_dir, flush=True)
    print("EventLog run manifest:", eventlog_manifest_path, flush=True)
    print("spark.sql.extensions:", spark.conf.get("spark.sql.extensions"), flush=True)
    print("spark.sql.catalog.spark_catalog:", spark.conf.get("spark.sql.catalog.spark_catalog"), flush=True)
    print("spark.sql.parquet.compression.codec:", spark.conf.get("spark.sql.parquet.compression.codec"), flush=True)
    print("spark.sql.streaming.metricsEnabled:", spark.conf.get("spark.sql.streaming.metricsEnabled"), flush=True)

    if cleanup_checkpoint:
        print("Cleanup: removing checkpoint...", flush=True)
        subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", checkpoint_hdfs_path], check=False)

    if cleanup_sink_table:
        print("Cleanup: dropping Delta sink table if it exists...", flush=True)
        try:
            spark.sql(f"DROP TABLE IF EXISTS {delta_sink_table}")
        except Exception as exc:
            print("DROP TABLE warning:", exc, flush=True)

        print("Cleanup: removing Delta sink path...", flush=True)
        subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", delta_sink_hdfs_path], check=False)

    print("Ensuring sink database exists:", sink_db, flush=True)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {sink_db}")

    print("Ensuring Delta sink table exists:", delta_sink_table, flush=True)
    spark.sql(create_delta_sink_table_sql(table_name, delta_sink_table, delta_sink_location))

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

    delta_sink_schema = spark.table(delta_sink_table).schema
    print("Delta sink schema loaded.", flush=True)

    def process_batch(batch_df: DataFrame, micro_batch_id: int) -> None:
        if enable_debug_shift:
            debug_shift(batch_df, micro_batch_id)

        print(f"\n--- Processing Batch ID: {micro_batch_id} ---", flush=True)

        write_cols = tpcds.get_write_columns(table_name)
        data_to_write = batch_df.select(*write_cols)
        data_to_write = cast_to_sink_schema(data_to_write, delta_sink_schema)

        try:
            (
                data_to_write.write
                .format("delta")
                .mode("append")
                .option("txnAppId", txn_app_id)
                .option("txnVersion", int(micro_batch_id))
                .saveAsTable(delta_sink_table)
            )
        except Exception as exc:
            print(f"!!! WRITE FAILED: {exc}", flush=True)
            raise

        print("Commit success:          True", flush=True)
        print("Delta sink table:       ", delta_sink_table, flush=True)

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


if __name__ == "__main__":
    main()
