"""Run the benchmark on a local Spark session over data/legacy/*.csv.

Databricks SQL is Spark SQL plus extras, so local Spark is a quick first check.
The real run happens on Databricks (notebooks/02_benchmark.py).

  python tests/local_spark.py            # scorecard + per-query detail
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from pyspark.sql import SparkSession  # noqa: E402

from data.build_legacy_sample import SCHEMA  # noqa: E402
from parity.benchmark import default_engines, evaluate, scorecard  # noqa: E402

SPARK_TYPES = {"s": "STRING", "n": "DECIMAL(18,2)", "d": "TIMESTAMP", "t": "TIMESTAMP"}


def spark_session():
    spark = (SparkSession.builder.master("local[2]").appName("parity")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.ansi.enabled", "true")       # Databricks SQL default
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for table, cols in SCHEMA.items():
        ddl = ", ".join(f"{c} {SPARK_TYPES[k] if not (k == 'n' and t.startswith('NUMBER(6')) else 'INT'}"
                        for c, t, k in cols)
        df = (spark.read.option("header", True).option("timestampFormat", "yyyy-MM-dd[ HH:mm:ss]")
              .schema(ddl).csv(os.path.join(ROOT, "data", "legacy", f"{table.lower()}.csv")))
        df.createOrReplaceTempView(table)
    return spark


if __name__ == "__main__":
    import pandas as pd
    pd.set_option("display.width", 250, "display.max_colwidth", 120)
    spark = spark_session()
    run = lambda sql: spark.sql(sql).toPandas()  # noqa: E731
    res = evaluate(run, default_engines())
    res.to_csv(os.path.join(ROOT, "tests", "local_results.csv"), index=False)
    print(res[["id", "engine", "status", "detail"]].to_string(index=False))
    print()
    print(scorecard(res))
