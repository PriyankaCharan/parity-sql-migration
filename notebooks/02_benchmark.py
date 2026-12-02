# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Parity benchmark
# MAGIC Converts every query in `tests_suite/oracle_queries.yaml` three ways, runs each result on Databricks
# MAGIC against the legacy mirror, and compares it row by row with the Oracle result captured from Oracle
# MAGIC (`tests_suite/oracle_results/`).
# MAGIC
# MAGIC * **sqlglot**: the plain open-source transpiler (baseline)
# MAGIC * **parity**: Oracle-semantics rules
# MAGIC * **parity+ai**: rules, plus a Databricks-hosted model for what the rules leave, with one repair attempt
# MAGIC   when Databricks rejects the SQL

# COMMAND ----------

# MAGIC %pip install -q sqlglot>=28 pyyaml openai
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("legacy_schema", "parity_legacy")
dbutils.widgets.text("results_schema", "parity")
dbutils.widgets.text("endpoint", "databricks-qwen35-122b-a10b")
catalog = dbutils.widgets.get("catalog")
legacy, results_schema = dbutils.widgets.get("legacy_schema"), dbutils.widgets.get("results_schema")
endpoint = dbutils.widgets.get("endpoint")

import os, sys
from datetime import datetime, timezone
repo_root = os.path.dirname(os.getcwd())
sys.path.insert(0, repo_root)

from parity.ai import AIConverter, databricks_llm
from parity.benchmark import default_engines, evaluate, scorecard

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {legacy}")
run_sql = lambda sql: spark.sql(sql).toPandas()

ai = AIConverter(databricks_llm(endpoint))

def ai_step(oracle_sql, conv):
    out = ai.convert(oracle_sql, conv)
    if out.sql:
        try:
            spark.sql(out.sql).limit(1).collect()
        except Exception as e:
            out = ai.repair(out, str(e).splitlines()[0])
    return out

results = evaluate(run_sql, default_engines(ai=ai_step))
display(scorecard(results).reset_index())

# COMMAND ----------

display(results[["id", "title", "engine", "status", "detail", "flags"]])

# COMMAND ----------

run_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{results_schema}")
(spark.createDataFrame(results.assign(run_at=run_at, endpoint=endpoint).astype(str))
 .write.mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.{results_schema}.benchmark_results"))
print("Saved to", f"{catalog}.{results_schema}.benchmark_results")
