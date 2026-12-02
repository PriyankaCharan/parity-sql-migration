"""AI step: what the rules cannot convert, and repairs when Databricks rejects SQL.

The model only ever proposes SQL. Every proposal is then executed and compared
with the Oracle result like any other conversion, so the AI never gets the last
word on correctness.
"""
from __future__ import annotations

import logging
import re
from typing import Callable, List, Optional

from .convert import HIGH, Change, Conversion

log = logging.getLogger("parity.ai")
LLM = Callable[[List[dict]], str]

SYSTEM = """You are a senior data engineer migrating Oracle SQL to Databricks SQL (Spark SQL, ANSI mode on,
Databricks Runtime 17 or later, so WITH RECURSIVE is available).

Rules:
- Keep Oracle's results exactly: Oracle treats '' as NULL, || ignores NULLs, DECODE matches NULL to NULL,
  GREATEST/LEAST return NULL if any argument is NULL, DATE values carry a time of day, date - date is a
  number of days, date + n adds n days, NULLs sort last ascending and first descending.
- CONNECT BY -> WITH RECURSIVE. ROWNUM -> LIMIT or ROW_NUMBER() OVER (ORDER BY ...).
- PL/SQL procedures -> Databricks SQL scripting (BEGIN ... END with DECLARE, FOR loops) or set-based SQL
  when the loop only does row-by-row inserts. Prefer set-based SQL.
- Sequences -> IDENTITY columns. SYSDATE -> current_timestamp().
- Keep table and column names exactly as in the source.
Return the Databricks SQL in one ```sql block, then a short bullet list headed "Changes:" explaining each
change in plain English for a reviewer."""

REPAIR = """The Databricks SQL you wrote failed when it ran.

```sql
{sql}
```

Error:
{error}

Return a corrected version in one ```sql block, then "Changes:" bullets."""

_SQL = re.compile(r"```(?:sql)?\s*(.*?)```", re.S | re.I)


def databricks_llm(endpoint: str, max_tokens: int = 4000) -> LLM:
    """Chat function backed by a Databricks Model Serving endpoint (same pattern as the SQL agent)."""
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient().serving_endpoints.get_open_ai_client()

    def call(messages: List[dict]) -> str:
        resp = client.chat.completions.create(model=endpoint, messages=messages, temperature=0.0,
                                              max_tokens=max_tokens)
        content = resp.choices[0].message.content
        if isinstance(content, list):  # reasoning models return parts
            content = "".join(p.get("text", "") if isinstance(p, dict) else getattr(p, "text", "")
                              for p in content if (p.get("type") if isinstance(p, dict) else getattr(p, "type", "")) == "text")
        return content or ""

    return call


def _parse(reply: str):
    blocks = _SQL.findall(reply or "")
    sql = blocks[-1].strip() if blocks else None
    notes = []
    m = re.search(r"Changes:\s*(.*)", reply or "", re.S | re.I)
    if m:
        notes = [l.strip(" -*\t") for l in m.group(1).splitlines() if l.strip(" -*\t")]
    return sql, notes[:12]


class AIConverter:
    def __init__(self, llm: LLM, schema_hint: str = ""):
        self.llm, self.schema_hint = llm, schema_hint

    def _messages(self, oracle_sql: str, conv: Optional[Conversion]):
        user = f"Oracle SQL:\n```sql\n{oracle_sql}\n```"
        if self.schema_hint:
            user = f"Tables:\n{self.schema_hint}\n\n" + user
        if conv is not None and conv.error:
            user += f"\n\nThe rule-based converter stopped here: {conv.error}"
        return [{"role": "system", "content": SYSTEM}, {"role": "user", "content": user}]

    def convert(self, oracle_sql: str, conv: Optional[Conversion] = None) -> Conversion:
        out = Conversion(source=oracle_sql, engine="ai")
        if conv is not None:
            out.changes = list(conv.changes)
        try:
            sql, notes = _parse(self.llm(self._messages(oracle_sql, conv)))
        except Exception as e:  # noqa: BLE001
            out.status, out.error = "failed", f"AI call failed: {e}"
            return out
        if not sql:
            out.status, out.error = "failed", "AI returned no SQL"
            return out
        out.sql, out.status = sql, "review"
        out.changes.append(Change("ai", HIGH, "Converted by AI. Verified only by the result comparison below."))
        out.changes += [Change("ai_note", "info", n) for n in notes]
        return out

    def repair(self, conv: Conversion, error: str) -> Conversion:
        messages = self._messages(conv.source, None) + [
            {"role": "assistant", "content": f"```sql\n{conv.sql}\n```"},
            {"role": "user", "content": REPAIR.format(sql=conv.sql, error=error[:1500])}]
        sql, notes = _parse(self.llm(messages))
        fixed = Conversion(source=conv.source, sql=sql, status="review" if sql else "failed",
                           changes=list(conv.changes), engine="ai", error=None if sql else "repair failed")
        fixed.changes.append(Change("ai_repair", HIGH, f"Repaired by AI after Databricks error: {error[:160]}"))
        fixed.changes += [Change("ai_note", "info", n) for n in notes]
        return fixed
