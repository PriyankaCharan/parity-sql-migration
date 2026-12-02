# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Load the legacy sample into Databricks
# MAGIC The same rows that are loaded into Oracle (`oracle/02_load.sql`) are loaded here from
# MAGIC `data/legacy/*.csv`, with Oracle types mapped to Databricks types:
# MAGIC
# MAGIC | Oracle | Databricks | Why |
# MAGIC | --- | --- | --- |
# MAGIC | `VARCHAR2`, `CHAR` | `STRING` | |
# MAGIC | `NUMBER(p,s)` | `DECIMAL(p,s)` | keeps exact money arithmetic |
# MAGIC | `NUMBER(p)` | `DECIMAL(p,0)` / `INT` | |
# MAGIC | `DATE` | `TIMESTAMP` | an Oracle DATE carries a time of day; Databricks `DATE` would drop it |
# MAGIC
# MAGIC Empty CSV fields load as `NULL`, because Oracle stores `''` as `NULL`.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "parity_legacy")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

import os, re, sys
import pandas as pd

repo_root = os.path.dirname(os.getcwd())
sys.path.insert(0, repo_root)
from data.build_legacy_sample import SCHEMA, LOAD_ORDER

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT 'Parity: legacy Oracle EHR sample mirrored in Databricks'")

def databricks_type(oracle_type: str) -> str:
    t = oracle_type.upper()
    if t.startswith(("VARCHAR2", "CHAR")):
        return "STRING"
    if t == "DATE":
        return "TIMESTAMP"
    m = re.match(r"NUMBER\((\d+)(?:,(\d+))?\)", t)
    if m:
        p, s = int(m.group(1)), int(m.group(2) or 0)
        return "INT" if s == 0 and p <= 9 else f"DECIMAL({p},{s})"
    return "DECIMAL(38,10)"

for table in LOAD_ORDER:
    cols = SCHEMA[table]
    pdf = pd.read_csv(os.path.join(repo_root, "data", "legacy", f"{table.lower()}.csv"), dtype=str,
                      keep_default_na=False, na_values=[""])
    pdf = pdf.astype(object).where(pdf.notna(), None)
    sdf = spark.createDataFrame(pdf, schema=", ".join(f"{c} STRING" for c, _, _ in cols))
    sdf = sdf.selectExpr(*[f"CAST({c} AS {databricks_type(t)}) AS {c}" for c, t, _ in cols])
    sdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{catalog}.{schema}.{table.lower()}")
    print(f"{table:12s} {sdf.count():6d} rows")
