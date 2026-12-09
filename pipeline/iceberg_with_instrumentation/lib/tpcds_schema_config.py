# /home/ubuntu/work/spark/lib/tpcds_schema_config.py
import json
import os
from pathlib import Path
from pyspark.sql import functions as F

DEFAULT_CFG = Path.home() / "work" / "spark" / "config" / "tpcds_table_config.json"
CFG_PATH = Path(os.getenv("TPCDS_TABLE_CONFIG", str(DEFAULT_CFG)))

_cfg = json.loads(CFG_PATH.read_text(encoding="utf-8"))
TPCDS_SCHEMAS = _cfg.get("schemas", {})
TPCDS_KEYS = _cfg.get("keys", {})

def get_schema(table_name: str) -> list[str]:
    schema = TPCDS_SCHEMAS.get(table_name)
    if not schema:
        raise KeyError(f"Schema missing for table '{table_name}' in {CFG_PATH}")
    return schema

def get_keys(table_name: str) -> list[str]:
    return TPCDS_KEYS.get(table_name, [])

def get_parsed_columns(cols_array, table_name: str):
    """
    cols_array: Column of type array<string> (result of split(raw, "\\|"))
    returns: list[Column] with correct names, 0-based positions
    """
    schema = get_schema(table_name)
    out = []
    for i, col_name in enumerate(schema):
        out.append(cols_array.getItem(i).alias(col_name))
    return out

def get_write_columns(table_name: str) -> list[str]:
    """
    Columns that should be written to Iceberg sink.
    For now: 1:1 schema columns.
    """
    return get_schema(table_name)