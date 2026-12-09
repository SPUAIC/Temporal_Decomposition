import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import col, split
from pyspark.sql.types import DateType, StringType, TimestampType


DEFAULT_CONFIG_PATH = Path.home() / "work" / "spark" / "config" / "lakehouse_pipeline_config.json"


def load_config(path: Path) -> dict:
    if not path.exists():
        raise FileNotFoundError(f"Config not found: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def apply_pattern(
    pattern: str,
    dataset: str = "",
    scale_factor: Optional[int] = None,
    table: str = "",
    *,
    scenario: Optional[str] = None,
    variant: Optional[str] = None,
    rep: Optional[str] = None,
    table_name: Optional[str] = None,
    max_offsets_per_trigger: Optional[int] = None,
    now_utc: Optional[str] = None,
) -> str:
    if not pattern:
        return ""

    ds = dataset or ""
    tbl = table_name or table or ""
    sf = "" if scale_factor is None else str(int(scale_factor))

    out = pattern
    out = out.replace("{dataset}", ds)
    out = out.replace("{dataset_upper}", ds.upper())
    out = out.replace("{scale_factor}", sf)
    out = out.replace("{table}", tbl)
    out = out.replace("{scenario}", (str(scenario or "").strip() or "NA"))
    out = out.replace("{variant}", str(variant or "").strip())
    out = out.replace("{rep}", (str(rep or "").strip() or "00"))
    out = out.replace("{table_name}", tbl)
    out = out.replace(
        "{maxOffsetsPerTrigger}",
        "" if max_offsets_per_trigger is None else str(int(max_offsets_per_trigger)),
    )

    if "{nowUtc}" in out:
        out = out.replace(
            "{nowUtc}",
            now_utc or datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%SZ"),
        )

    return out


def find_workload(cfg: dict, table_name: str) -> dict:
    for workload in cfg.get("workloads", []):
        if workload.get("table_name") == table_name:
            return workload
    raise KeyError(f"Workload for table_name='{table_name}' not found in config")


def hdfs_uri_to_path(uri: str, namenode_uri: str) -> str:
    if uri.startswith(namenode_uri):
        return uri[len(namenode_uri):] or "/"
    return uri


def hdfs_join(base: str, *parts: str) -> str:
    b = (base or "").rstrip("/")
    p = "/".join([str(x).strip("/").strip() for x in parts if str(x).strip()])
    return f"{b}/{p}" if p else b


def parse_kafka_tpcds_stream(
    spark,
    *,
    kafka_bootstrap_servers: str,
    topic: str,
    starting_offsets: str,
    max_offsets_per_trigger: int,
    include_headers: bool,
    table_name: str,
    tpcds,
) -> DataFrame:
    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .option("includeHeaders", str(include_headers).lower())
        .option("failOnDataLoss", "true")
        .load()
    )

    raw = col("value").cast("string")
    cols = split(raw, "\\|", -1)

    meta_cols = [
        col("key").cast("string").alias("k"),
        col("value").alias("value_raw"),
        raw.alias("line"),
        col("timestamp").alias("kafka_timestamp"),
        col("headers"),
    ]
    payload_cols = tpcds.get_parsed_columns(cols, table_name)
    return df.select(*(meta_cols + payload_cols))


def debug_shift(batch_df: DataFrame, micro_batch_id: int) -> None:
    print(f"\n[DEBUG] batch={micro_batch_id}")

    (
        batch_df.selectExpr("size(split(line, '\\|', -1)) as n")
        .agg(F.min("n").alias("min_n"), F.max("n").alias("max_n"))
        .show()
    )

    (
        batch_df.select(
            "line",
            "ss_sold_date_sk",
            "ss_sold_time_sk",
            "ss_item_sk",
            "ss_ticket_number",
        )
        .show(5, truncate=False)
    )

    (
        batch_df.where(
            F.col("ss_sold_date_sk").isNotNull()
            & (~F.col("ss_sold_date_sk").rlike("^-?\\d+$"))
        )
        .select("ss_sold_date_sk", "line")
        .show(20, truncate=False)
    )


def _cast_expr(col_name: str, target_type):
    c = F.col(col_name)

    if isinstance(target_type, StringType):
        return c.cast("string").alias(col_name)

    s = F.trim(c.cast("string"))
    s = F.when((s == "") | s.isNull(), F.lit(None)).otherwise(s)

    if isinstance(target_type, DateType):
        return F.to_date(s).alias(col_name)

    if isinstance(target_type, TimestampType):
        return F.to_timestamp(s).alias(col_name)

    return s.cast(target_type).alias(col_name)


def cast_to_sink_schema(df: DataFrame, schema) -> DataFrame:
    exprs = []
    for field in schema.fields:
        if field.name in df.columns:
            exprs.append(_cast_expr(field.name, field.dataType))
    return df.select(*exprs)


def stop_active_streams(spark) -> None:
    for stream in spark.streams.active:
        try:
            stream.stop()
        except Exception:
            pass
