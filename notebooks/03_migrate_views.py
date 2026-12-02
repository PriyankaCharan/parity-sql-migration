# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Migrate the legacy reporting views
# MAGIC Reads `oracle/03_views.sql`, works out the dependency order, converts each view, creates it in
# MAGIC Databricks wave by wave and records the plan with an effort estimate.

# COMMAND ----------

# MAGIC %pip install -q sqlglot>=28 pyyaml
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("legacy_schema", "parity_legacy")
dbutils.widgets.text("results_schema", "parity")
catalog, legacy, results_schema = (dbutils.widgets.get(k) for k in ("catalog", "legacy_schema", "results_schema"))

import os, sys
import pandas as pd
repo_root = os.path.dirname(os.getcwd())
sys.path.insert(0, repo_root)
from parity.benchmark import DATE_COLUMNS
from parity.convert import OracleToDatabricks
from parity.lineage import analyse

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {legacy}")
objects = analyse(open(os.path.join(repo_root, "oracle", "03_views.sql")).read(), DATE_COLUMNS)
conv = OracleToDatabricks(DATE_COLUMNS)
rows = []
for o in objects:
    c = conv.convert(o.sql)
    status, error = "created", ""
    try:
        spark.sql(f"CREATE OR REPLACE VIEW {o.name.lower()} AS\n{c.sql}")
        spark.sql(f"SELECT * FROM {o.name.lower()} LIMIT 1").collect()
    except Exception as e:
        status, error = "failed", str(e).splitlines()[0][:300]
    rows.append({"wave": o.wave, "view": o.name, "reads": ", ".join(o.reads), "effort_hours": o.effort_hours,
                 "flags": len(c.flags), "status": status, "error": error,
                 "changes": " | ".join(ch.note for ch in c.changes)})
plan = pd.DataFrame(rows)
display(plan)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{results_schema}")
spark.createDataFrame(plan.astype(str)).write.mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.{results_schema}.migration_plan")
