"""Unit tests for the Oracle-semantics rules (no Spark needed)."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from parity.compare import compare  # noqa: E402
from parity.convert import OracleToDatabricks, baseline, oracle_mask_to_spark  # noqa: E402
from parity.lineage import analyse  # noqa: E402

C = OracleToDatabricks({"START_DTTM", "STOP_DTTM", "BIRTH_DT", "DEATH_DT"})


def conv(sql):
    return C.convert(sql)


def test_concat_is_null_safe():
    assert "COALESCE(MIDDLE_NM, '')" in conv("SELECT FIRST_NM || ' ' || MIDDLE_NM FROM PAT_MASTER").sql


def test_outer_join_plus_becomes_left_join():
    out = conv("SELECT P.PAT_ID FROM PAT_MASTER P, ENC_FACT E WHERE P.PAT_ID = E.PAT_ID(+)").sql
    assert "LEFT JOIN" in out


def test_baseline_drops_outer_join():
    assert "LEFT JOIN" not in baseline("SELECT P.PAT_ID FROM PAT_MASTER P, ENC_FACT E WHERE P.PAT_ID = E.PAT_ID(+)").sql


def test_decode_is_null_safe():
    assert "IS NOT DISTINCT FROM NULL" in conv("SELECT DECODE(DEATH_DT, NULL, 'Living', 'Dead') FROM PAT_MASTER").sql


def test_rownum_topn_keeps_order():
    out = conv("SELECT * FROM (SELECT ENC_ID FROM ENC_FACT ORDER BY TOTAL_CLAIM_COST DESC) WHERE ROWNUM <= 10").sql
    assert "LIMIT 10" in out and "ROWNUM" not in out


def test_rownum_before_order_by_is_flagged():
    c = conv("SELECT ENC_ID FROM ENC_FACT WHERE ROWNUM <= 5 ORDER BY START_DTTM")
    assert c.status == "review"


def test_date_plus_days():
    out = conv("SELECT START_DTTM + 30 FROM ENC_FACT").sql
    assert "TIMESTAMPADD" in out


def test_date_minus_date_in_days():
    assert "UNIX_TIMESTAMP" in conv("SELECT STOP_DTTM - START_DTTM FROM ENC_FACT").sql


def test_trunc_date_and_number():
    out = conv("SELECT TRUNC(START_DTTM), TRUNC(START_DTTM, 'MM') FROM ENC_FACT").sql
    assert "DATE_TRUNC('DAY', START_DTTM)" in out and "DATE_TRUNC('MONTH', START_DTTM)" in out


def test_date_mask():
    assert oracle_mask_to_spark("DD-MON-YYYY")[:2] == ("dd-MMM-yyyy", True)
    assert oracle_mask_to_spark("YYYY-MM")[0] == "yyyy-MM"


def test_instr_occurrence():
    out = conv("SELECT INSTR(ENC_DESC, ' ', 1, 2) FROM ENC_FACT").sql
    assert out.count("LOCATE") >= 3


def test_connect_by_to_recursive_cte():
    c = conv("SELECT GEO_NM, LEVEL FROM GEO_HIER START WITH PARENT_GEO_ID IS NULL CONNECT BY PRIOR GEO_ID = PARENT_GEO_ID")
    assert "WITH RECURSIVE" in c.sql and "CONNECT BY" not in c.sql


def test_plsql_goes_to_ai():
    assert conv("CREATE OR REPLACE PROCEDURE P AS BEGIN NULL; END;").status == "needs_ai"


def test_compare_ignores_order_and_case():
    import pandas as pd
    o = pd.DataFrame({"A": ["1", "2"], "B": ["x", None]})
    d = pd.DataFrame({"a": [2, 1], "b": [None, "x"]})
    assert compare(o, d).match


def test_lineage_waves():
    objs = {o.name: o for o in analyse(
        "CREATE VIEW V1 AS SELECT * FROM T;\nCREATE VIEW V2 AS SELECT * FROM V1;\n")}
    assert objs["V1"].wave == 0 and objs["V2"].wave == 1
