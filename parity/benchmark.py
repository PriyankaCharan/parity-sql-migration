"""Benchmark: convert every Oracle query, run it on Databricks, compare with Oracle.

Scores each engine ("sqlglot" = the plain open-source transpiler, "parity" =
Oracle-semantics rules, "parity+ai" = rules with the AI step for what is left)
on the same queries and the same data.

  status per query:
    match       ran on Databricks and returned exactly the Oracle result
    wrong       ran, but the result differs from Oracle   <- the dangerous case
    error       did not run on Databricks
    not_run     conversion only (DML, PL/SQL, run-time dependent)
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional

import pandas as pd
import yaml

from .compare import compare
from .convert import Conversion, OracleToDatabricks, baseline

HERE = os.path.dirname(os.path.abspath(__file__))
SUITE = os.path.join(os.path.dirname(HERE), "tests_suite", "oracle_queries.yaml")
ORACLE_RESULTS = os.path.join(os.path.dirname(HERE), "tests_suite", "oracle_results")
DATE_COLUMNS = {"BIRTH_DT", "DEATH_DT", "START_DTTM", "STOP_DTTM", "ONSET_DT", "RESOLVED_DT"}

RunSQL = Callable[[str], pd.DataFrame]


def load_suite(path: str = SUITE) -> List[dict]:
    with open(path) as f:
        return yaml.safe_load(f)


_CACHE: Dict[str, dict] = {}


def oracle_result(qid: str, folder: str = ORACLE_RESULTS) -> Optional[pd.DataFrame]:
    """Oracle's own result for a query, captured in Oracle FreeSQL (oracle_results.json:
    {query id: {"c": [columns], "r": [[row values]]}})."""
    path = os.path.join(folder, "oracle_results.json")
    if path not in _CACHE:
        if not os.path.exists(path):
            return None
        import json
        with open(path) as f:
            _CACHE[path] = json.load(f)
    entry = _CACHE[path].get(qid)
    if entry is None:
        return None
    return pd.DataFrame(entry["r"], columns=entry["c"])


@dataclass
class Row:
    id: str
    title: str
    trap: str
    engine: str
    conversion_status: str
    status: str
    detail: str
    sql: Optional[str]
    flags: int


def evaluate(run_sql: RunSQL, engines: Dict[str, Callable[[str], Conversion]], suite=None,
             results_dir: str = ORACLE_RESULTS) -> pd.DataFrame:
    rows = []
    for q in suite or load_suite():
        truth = oracle_result(q["id"], results_dir) if q.get("compare", True) else None
        for name, convert in engines.items():
            conv = convert(q["sql"])
            status, detail = "not_run", ""
            if not q.get("compare", True):
                detail = f"conversion only ({conv.status})"
            elif conv.sql is None or conv.status in ("needs_ai", "failed"):
                status, detail = "error", conv.error or "not converted"
            elif q.get("compare", True):
                try:
                    df = run_sql(conv.sql)
                except Exception as e:  # noqa: BLE001
                    status, detail = "error", str(e).strip().splitlines()[0][:300]
                else:
                    if truth is None:
                        status, detail = "no_truth", f"{len(df)} rows (no Oracle result yet)"
                    else:
                        c = compare(truth, df, ordered=q.get("ordered", False))
                        status, detail = ("match" if c.match else "wrong"), c.detail
            rows.append(Row(q["id"], q["title"], q.get("trap", ""), name, conv.status, status, detail,
                            conv.sql, len(conv.flags)))
    return pd.DataFrame([r.__dict__ for r in rows])


def scorecard(results: pd.DataFrame) -> pd.DataFrame:
    comparable = results[results["status"] != "not_run"]
    table = comparable.pivot_table(index="engine", columns="status", values="id", aggfunc="count", fill_value=0)
    for col in ("match", "wrong", "error"):
        if col not in table.columns:
            table[col] = 0
    table["total"] = table.sum(axis=1)
    table["match_pct"] = (100 * table["match"] / table["total"]).round(1)
    return table[["match", "wrong", "error", "total", "match_pct"]]


def default_engines(ai: Optional[Callable[[str, Conversion], Conversion]] = None):
    rules = OracleToDatabricks(DATE_COLUMNS)
    engines = {"sqlglot": baseline, "parity": rules.convert}
    if ai is not None:
        def with_ai(sql: str) -> Conversion:
            conv = rules.convert(sql)
            return ai(sql, conv) if conv.status == "needs_ai" else conv
        engines["parity+ai"] = with_ai
    return engines
