"""Parity: Oracle to Databricks SQL migration that proves the results match.

Tabs
  Convert          paste Oracle SQL, see the Databricks version and every change, run it, compare with Oracle
  Scorecard        the benchmark: plain transpiler vs Parity vs Parity + AI on the same queries and data
  Migration plan   legacy views in dependency order, with an effort estimate
"""
import os
import sys
import time

import pandas as pd
import streamlit as st

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)

from parity.ai import AIConverter, databricks_llm  # noqa: E402
from parity.benchmark import DATE_COLUMNS, load_suite, oracle_result  # noqa: E402
from parity.compare import compare  # noqa: E402
from parity.convert import HIGH, REVIEW, OracleToDatabricks, baseline  # noqa: E402
from parity.lineage import analyse  # noqa: E402

CATALOG = os.getenv("PARITY_CATALOG", "workspace")
LEGACY = os.getenv("PARITY_LEGACY_SCHEMA", "parity_legacy")
RESULTS = os.getenv("PARITY_RESULTS_SCHEMA", "parity")
WAREHOUSE_ID = os.getenv("DATABRICKS_WAREHOUSE_ID", "")
ENDPOINT = os.getenv("SERVING_ENDPOINT", "")

st.set_page_config(page_title="Parity", page_icon="🟰", layout="wide")


@st.cache_resource
def client():
    from databricks.sdk import WorkspaceClient
    return WorkspaceClient()


def run_sql(sql: str, schema: str = LEGACY) -> pd.DataFrame:
    from databricks.sdk.service.sql import StatementState
    w = client()
    r = w.statement_execution.execute_statement(statement=sql, warehouse_id=WAREHOUSE_ID, catalog=CATALOG,
                                                schema=schema, wait_timeout="50s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(1)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(r.status.error.message if r.status.error else r.status.state.value)
    cols = [c.name for c in r.manifest.schema.columns]
    df = pd.DataFrame((r.result.data_array or []) if r.result else [], columns=cols)
    for c, meta in zip(cols, r.manifest.schema.columns):
        t = meta.type_name.value if meta.type_name else "STRING"
        if t in ("INT", "LONG", "SHORT", "BYTE", "BIGINT", "DOUBLE", "FLOAT", "DECIMAL"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


@st.cache_resource
def converter():
    return OracleToDatabricks(DATE_COLUMNS)


@st.cache_data
def suite():
    return {q["id"]: q for q in load_suite()}


SEVERITY = {HIGH: "🔴 needs review", REVIEW: "🟠 check", "info": "🟢 info"}

st.title("🟰 Parity")
st.caption("Oracle to Databricks SQL migration that proves the converted SQL returns the same answers. "
           "Legacy data: a Synthea patient sample loaded identically into Oracle and Databricks.")

tab_convert, tab_score, tab_plan = st.tabs(["Convert", "Scorecard", "Migration plan"])

# ---------------------------------------------------------------- convert
with tab_convert:
    queries = suite()
    pick = st.selectbox("Start from a benchmark query, or paste your own below",
                        ["(paste my own)"] + [f"{k} · {v['title']}" for k, v in queries.items()])
    qid = None if pick.startswith("(") else pick.split(" · ")[0]
    oracle_sql = st.text_area("Oracle SQL", value=queries[qid]["sql"] if qid else "", height=220)
    if qid:
        st.caption(f"Trap: {queries[qid].get('trap', '')}")

    if st.button("Convert", type="primary") and oracle_sql.strip():
        st.session_state.conv = converter().convert(oracle_sql)
        st.session_state.base = baseline(oracle_sql)
        st.session_state.qid = qid
        st.session_state.pop("ran", None)

    conv = st.session_state.get("conv")
    if conv is not None:
        if conv.status == "needs_ai" and ENDPOINT:
            st.warning(f"The rules stopped here: {conv.error or 'needs a rewrite the rules do not cover'}")
            if st.button("Convert the rest with AI"):
                with st.spinner("Asking the model..."):
                    st.session_state.conv = AIConverter(databricks_llm(ENDPOINT)).convert(oracle_sql, conv)
                st.rerun()
        left, right = st.columns(2)
        left.markdown("**Plain transpiler (sqlglot)**")
        left.code(st.session_state.base.sql or st.session_state.base.error, language="sql")
        right.markdown(f"**Parity** · status: `{conv.status}`")
        right.code(conv.sql or conv.error or "", language="sql")
        if conv.changes:
            st.markdown("**What changed and why**")
            st.dataframe(pd.DataFrame([{"severity": SEVERITY.get(c.severity, c.severity), "rule": c.rule,
                                        "why": c.note} for c in conv.changes]),
                         hide_index=True, use_container_width=True)
        if conv.sql and st.button("Run both on Databricks and compare with Oracle"):
            truth = oracle_result(st.session_state.qid) if st.session_state.qid else None
            ordered = bool(st.session_state.qid and queries[st.session_state.qid].get("ordered"))
            ran = {}
            for name, c in (("Plain transpiler", st.session_state.base), ("Parity", conv)):
                try:
                    df = run_sql(c.sql)
                    verdict = compare(truth, df, ordered) if truth is not None else None
                    ran[name] = (df, verdict, None)
                except Exception as e:  # noqa: BLE001
                    ran[name] = (None, None, str(e).splitlines()[0][:300])
            st.session_state.ran = ran
        for name, (df, verdict, err) in st.session_state.get("ran", {}).items():
            st.markdown(f"**{name}**")
            if err:
                st.error(f"Did not run on Databricks: {err}")
            elif verdict is None:
                st.info(f"Ran: {len(df)} rows (no Oracle result stored for this query)")
                st.dataframe(df.head(50), hide_index=True)
            elif verdict.match:
                st.success(f"Matches Oracle: {verdict.detail}")
            else:
                st.error(f"Does NOT match Oracle: {verdict.detail}")
                if verdict.sample is not None:
                    st.dataframe(verdict.sample, hide_index=True)

# ---------------------------------------------------------------- scorecard
with tab_score:
    try:
        res = run_sql(f"SELECT * FROM {CATALOG}.{RESULTS}.benchmark_results "
                      f"WHERE run_at = (SELECT max(run_at) FROM {CATALOG}.{RESULTS}.benchmark_results)", RESULTS)
    except Exception as e:  # noqa: BLE001
        st.info(f"No benchmark run yet ({str(e)[:120]}). Run notebooks/02_benchmark.")
        res = None
    if res is not None and len(res):
        scored = res[res["status"] != "not_run"]
        table = scored.pivot_table(index="engine", columns="status", values="id", aggfunc="count", fill_value=0)
        for col in ("match", "wrong", "error"):
            if col not in table.columns:
                table[col] = 0
        table = table[["match", "wrong", "error"]]
        table["match %"] = (100 * table["match"] / table.sum(axis=1)).round(0)
        st.caption(f"Run at {res['run_at'].iloc[0]} · {scored['id'].nunique()} Oracle queries with a stored Oracle result")
        cols = st.columns(len(table))
        for col, (engine, row) in zip(cols, table.iterrows()):
            total = int(row[["match", "wrong", "error"]].sum())
            col.metric(engine, f"{int(row['match'])} / {total} match")
            col.caption(f"{int(row['wrong'])} silently wrong · {int(row['error'])} did not run")
        # columns are drawn in alphabetical order (error, match, wrong), so colours follow that order
        st.bar_chart(table[["error", "match", "wrong"]], horizontal=True, color=["#9AA5B1", "#2E9E6B", "#D64545"])
        st.markdown("**Per query**")
        wide = scored.pivot_table(index=["id", "title"], columns="engine", values="status", aggfunc="first")
        st.dataframe(wide.reset_index(), hide_index=True, use_container_width=True)

# ---------------------------------------------------------------- plan
with tab_plan:
    views_sql = open(os.path.join(ROOT, "oracle", "03_views.sql")).read()
    objects = analyse(views_sql, DATE_COLUMNS)
    names = {o.name for o in objects}
    dot = ["digraph G { rankdir=LR; node [shape=box, style=rounded, fontname=Helvetica];"]
    for o in objects:
        dot.append(f'"{o.name}" [label="{o.name}\\nwave {o.wave} · {o.effort_hours} h"];')
        for r in o.reads:
            if r not in names:
                dot.append(f'"{r}" [shape=cylinder];')
            dot.append(f'"{r}" -> "{o.name}";')
    dot.append("}")
    st.graphviz_chart("\n".join(dot))
    plan = pd.DataFrame([{"wave": o.wave, "view": o.name, "reads": ", ".join(o.reads), "status": o.status,
                          "flags": ", ".join(f"{k}: {v}" for k, v in o.flags.items()),
                          "effort (hours)": o.effort_hours} for o in objects])
    st.dataframe(plan, hide_index=True, use_container_width=True)
    st.metric("Estimated effort for this layer", f"{plan['effort (hours)'].sum():.1f} hours")
    st.caption("Effort = 0.5 h per object + 0.25 h per info change + 1 h per change to check + 3 h per change "
               "needing review + 4 h if AI is needed. A starting heuristic, meant to be tuned on real projects.")
