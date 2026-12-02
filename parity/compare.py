"""Result comparison: does the Databricks result match the Oracle result?

Normalises the things that legitimately differ between engines (column name
case, numeric types, timestamp formatting, row order when the query has no
meaningful order) and reports exactly what does not match.
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any, List, Optional

import pandas as pd

REL_TOL = 1e-6
ABS_TOL = 1e-6


@dataclass
class Comparison:
    match: bool
    oracle_rows: int
    databricks_rows: int
    detail: str = ""
    mismatched_columns: List[str] = field(default_factory=list)
    sample: Optional[pd.DataFrame] = None


def _norm_value(v: Any):
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, (pd.Timestamp, datetime)):
        return pd.Timestamp(v).strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, date):
        return v.strftime("%Y-%m-%d 00:00:00")
    if isinstance(v, (Decimal, int, float)) and not isinstance(v, bool):
        return float(v)
    if isinstance(v, str):
        s = v.strip()
        # timestamps read back from CSV as text
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
            try:
                return datetime.strptime(s[:19], fmt).strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                pass
        try:
            if s and s.lstrip("-").replace(".", "", 1).isdigit():
                return float(s)
        except ValueError:
            pass
        return v
    return v


def normalise(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out.columns = [str(c).upper() for c in out.columns]
    for c in out.columns:
        out[c] = out[c].map(_norm_value)
    return out


def _is_null(v) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def _equal(a, b) -> bool:
    if _is_null(a) or _is_null(b):
        return _is_null(a) and _is_null(b)
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL)
    return a == b


def _sort_key(row):
    return tuple((0, "") if _is_null(v) else (1, f"{v:.6f}" if isinstance(v, float) else str(v)) for v in row)


def compare(oracle: pd.DataFrame, databricks: pd.DataFrame, ordered: bool = False) -> Comparison:
    o, d = normalise(oracle), normalise(databricks)
    if list(o.columns) != list(d.columns):
        if sorted(o.columns) == sorted(d.columns):
            d = d[list(o.columns)]
        else:
            return Comparison(False, len(o), len(d),
                              f"Columns differ: Oracle {list(o.columns)} vs Databricks {list(d.columns)}")
    if len(o) != len(d):
        return Comparison(False, len(o), len(d), f"Row count differs: Oracle {len(o)} vs Databricks {len(d)}")
    orows = [tuple(r) for r in o.itertuples(index=False)]
    drows = [tuple(r) for r in d.itertuples(index=False)]
    if not ordered:
        orows, drows = sorted(orows, key=_sort_key), sorted(drows, key=_sort_key)
    bad_cols, bad_rows = set(), []
    for i, (ro, rd) in enumerate(zip(orows, drows)):
        diff = [c for c, a, b in zip(o.columns, ro, rd) if not _equal(a, b)]
        if diff:
            bad_cols.update(diff)
            if len(bad_rows) < 5:
                bad_rows.append({"row": i, **{f"{c} (Oracle)": ro[list(o.columns).index(c)] for c in diff},
                                 **{f"{c} (Databricks)": rd[list(o.columns).index(c)] for c in diff}})
    if bad_cols:
        n_bad = sum(1 for ro, rd in zip(orows, drows) if any(not _equal(a, b) for a, b in zip(ro, rd)))
        return Comparison(False, len(o), len(d), f"{n_bad} of {len(o)} rows differ in {sorted(bad_cols)}",
                          sorted(bad_cols), pd.DataFrame(bad_rows))
    return Comparison(True, len(o), len(d), f"All {len(o)} rows match")
