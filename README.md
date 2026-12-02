# Parity: Oracle to Databricks SQL migration that proves the results match

Most SQL migration tools translate syntax. The expensive failures in a real migration are the queries that
**run fine on Databricks but return different numbers than Oracle did**. Parity converts Oracle SQL to
Databricks SQL, explains every change, and then proves the conversion by running both versions on the same
data and comparing the results row by row.

Built by [Priyanka Andrew Charan](https://priyankacharan.github.io) on Databricks Free Edition and Oracle FreeSQL.

## What it does

| Step | What happens |
| --- | --- |
| Convert | Rules for Oracle behaviour on top of the open-source transpiler [sqlglot](https://github.com/tobymao/sqlglot): NULL handling, `(+)` joins, ROWNUM, CONNECT BY, date arithmetic and masks, INSTR/REGEXP occurrences, LISTAGG, RATIO_TO_REPORT |
| Explain | Every rewrite is logged with a plain-English reason and a severity: info, check, or needs review |
| AI step | What the rules can't handle (PL/SQL, unusual syntax) goes to a Databricks-hosted model, with one repair attempt if Databricks rejects the SQL |
| Prove | Each converted query runs on Databricks and is compared with the result captured from Oracle on identical data |
| Plan | Legacy views are ordered into migration waves by dependency, with an effort estimate per object |

## The data

A legacy hospital reporting schema in Oracle style (`PAT_MASTER`, `ENC_FACT`, `DX_FACT`, `PROV_REF`,
`PAYER_REF`, `ORG_REF`, `GEO_HIER`) built from [Synthea](https://synthetichealth.github.io/synthea/)
synthetic patients in Massachusetts (seed 42): 200 patients, 3,583 encounters and 2,420 diagnoses since 2022.
The **same rows** are loaded into Oracle (`oracle/01_schema.sql`, `oracle/02_load.sql`) and into Databricks
(`data/legacy/*.csv`, `notebooks/01_load_legacy_mirror.py`). No real patient data is used.

## The benchmark

`tests_suite/oracle_queries.yaml` holds 36 legacy report queries, each built around a known migration trap
(for example "`||` ignores NULL in Oracle but nulls the whole string in Databricks"). Oracle's own results
are stored in `tests_suite/oracle_results/`. `notebooks/02_benchmark.py` scores three approaches on the same
queries and data:

* **sqlglot**: the plain open-source transpiler
* **parity**: Oracle-semantics rules
* **parity+ai**: rules plus the AI step

Each query ends as **match** (same answer as Oracle), **wrong** (runs but the answer differs, the dangerous
case), or **error** (does not run).

## Results (Databricks serverless, 33 queries with an Oracle result)

| Approach | Match | Silently wrong | Did not run | Match rate |
| --- | --- | --- | --- | --- |
| sqlglot (plain transpiler) | 17 | 5 | 11 | 51.5% |
| **Parity** (rules) | **33** | **0** | **0** | **100%** |
| **Parity + AI** | **33** | **0** | **0** | **100%** |

The 5 silently wrong results from the plain transpiler are the reason this project exists. Each one ran
without an error and returned a plausible-looking table:

| Query | Oracle trap | What went wrong |
| --- | --- | --- |
| Q02 | `\|\|` ignores NULL in Oracle | 54 of 200 patient full names came back NULL |
| Q06 | `(+)` outer join with a filter on the outer table | 162 rows instead of 200: patients with no 2026 visits disappeared |
| Q20 | `LAST_DAY` + `TRUNC` | 1 row instead of 11 months |
| Q24 | `INSTR` with an occurrence argument | all 37 rows had the wrong second word |
| Q31 | `GREATEST` returns NULL if any input is NULL | 88 of 136 diagnosis counts were wrong |

The 3 remaining queries (SYSDATE, MERGE, a PL/SQL procedure) are converted but not scored, because their
result depends on when they run or they change data.

## Repository

```
parity/            converter (convert.py), result comparison (compare.py), AI step (ai.py),
                   benchmark (benchmark.py), dependency order and effort (lineage.py)
oracle/            Oracle DDL, data load and the legacy reporting views
data/              sample builder and the CSVs loaded into Databricks
tests_suite/       the 36 benchmark queries and Oracle's results
notebooks/         01 load the mirror · 02 benchmark · 03 migrate the views
app/               Databricks App (Streamlit): Convert, Scorecard, Migration plan
resources/         Databricks Asset Bundle job and app
tests/             unit tests and a local Spark run
```

## Run it

```bash
pip install sqlglot pyyaml pandas pytest
pytest -q tests/test_convert.py            # rules and comparison
python tests/local_spark.py                # quick local check (needs pyspark)

databricks bundle deploy -t dev            # notebooks, job and app
databricks bundle run parity_benchmark -t dev
```

To rebuild the Oracle side: run `oracle/01_schema.sql` and `oracle/02_load.sql` in Oracle FreeSQL, then the
queries in `tests_suite/oracle_queries.yaml`.

## Limits

* Local Spark is a first check only; the real scores come from Databricks.
* `CONNECT BY` becomes a recursive CTE, which needs a recent Databricks runtime or SQL warehouse.
* The effort estimate is a starting heuristic meant to be tuned on real projects.
