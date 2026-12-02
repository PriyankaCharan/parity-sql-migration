"""Oracle -> Databricks SQL conversion with Oracle-semantics rules.

The open-source transpiler (sqlglot) handles syntax. On its own it leaves
queries that run but return different answers, or that do not run at all.
This module adds rules for the Oracle behaviours that matter:

  NULL semantics   '' is NULL, || ignores NULLs, DECODE matches NULLs,
                   GREATEST/LEAST return NULL when any input is NULL
  dates            date +/- number of days, date - date in days,
                   TRUNC(date), TO_CHAR date masks, LAST_DAY
  row limiting     ROWNUM top-N and pagination
  joins            (+) outer joins
  hierarchies      CONNECT BY -> WITH RECURSIVE
  functions        INSTR / REGEXP_SUBSTR occurrences, LISTAGG ordering,
                   RATIO_TO_REPORT

Every rewrite is recorded as a Change with a plain-English note and a
severity, so a reviewer sees what changed and why. Anything the rules cannot
handle is returned with status "needs_ai" for the AI step.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Set

import sqlglot
from sqlglot import exp
from sqlglot.transforms import eliminate_join_marks

# severities
INFO, REVIEW, HIGH = "info", "review", "high"

DATE_FUNCS = (exp.LastDay, exp.CurrentTimestamp, exp.CurrentDate, exp.DateStrToDate,
              exp.StrToDate, exp.StrToTime, exp.TsOrDsToDate, exp.TimeStrToTime, exp.AddMonths)

ORACLE_ONLY = re.compile(r"\b(ROWNUM|ROWID|CONNECT\s+BY|START\s+WITH|PRIOR|LEVEL|SYS_CONNECT_BY_PATH|"
                         r"CONNECT_BY_ROOT|NEXTVAL|CURRVAL|RATIO_TO_REPORT|DUAL)\b", re.I)


@dataclass
class Change:
    rule: str
    severity: str
    note: str


@dataclass
class Conversion:
    source: str
    sql: Optional[str] = None
    status: str = "converted"            # converted | review | needs_ai | failed
    changes: List[Change] = field(default_factory=list)
    error: Optional[str] = None
    engine: str = "rules"                 # rules | ai | sqlglot

    @property
    def flags(self) -> List[Change]:
        return [c for c in self.changes if c.severity in (REVIEW, HIGH)]


# ---------------------------------------------------------------------------
# type hints (which expressions are dates)
# ---------------------------------------------------------------------------
class DateKnowledge:
    """Knows which columns and aliases hold dates, from the legacy schema."""

    def __init__(self, date_columns: Set[str]):
        self.cols = {c.upper() for c in date_columns}

    def learn_aliases(self, tree: exp.Expression):
        for _ in range(3):  # aliases of aliases
            for alias in tree.find_all(exp.Alias):
                if self.is_date(alias.this):
                    self.cols.add(alias.alias.upper())

    def is_date(self, e: exp.Expression) -> bool:
        if e is None:
            return False
        if isinstance(e, exp.Paren):
            return self.is_date(e.this)
        if isinstance(e, exp.Column):
            return e.name.upper() in self.cols
        if isinstance(e, DATE_FUNCS):
            return True
        if isinstance(e, (exp.Lag, exp.Lead, exp.Max, exp.Min, exp.FirstValue, exp.LastValue)):
            return self.is_date(e.this)
        if isinstance(e, exp.Window):
            return self.is_date(e.this)
        if isinstance(e, exp.Anonymous) and e.name.upper() in ("TRUNC", "SYSDATE"):
            return e.name.upper() == "SYSDATE" or self.is_date(e.expressions[0] if e.expressions else None)
        if isinstance(e, exp.DateTrunc):
            return True
        if isinstance(e, (exp.Add, exp.Sub)):
            return self.is_date(e.this) and not self.is_date(e.expression)
        if isinstance(e, exp.Func) and e.sql_name() in ("TIMESTAMPADD", "DATE_TRUNC", "TO_TIMESTAMP"):
            return True
        if isinstance(e, exp.Anonymous) and e.name.upper() in ("TIMESTAMPADD", "DATE_TRUNC"):
            return True
        return False


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def fn(name: str, *args) -> exp.Anonymous:
    return exp.Anonymous(this=name, expressions=list(args))


def lit(v) -> exp.Expression:
    return exp.Literal.string(v) if isinstance(v, str) else exp.Literal.number(v)


def days_to_seconds(n: exp.Expression) -> exp.Expression:
    return exp.Cast(this=exp.Mul(this=exp.Paren(this=n.copy()), expression=lit(86400)),
                    to=exp.DataType.build("BIGINT"))


ORACLE_MASK = [  # longest first
    ("YYYY", "yyyy"), ("RRRR", "yyyy"), ("YY", "yy"), ("RR", "yy"),
    ("MONTH", "MMMM"), ("MON", "MMM"), ("MM", "MM"),
    ("DDD", "DDD"), ("DAY", "EEEE"), ("DY", "EEE"), ("DD", "dd"), ("D", "e"),
    ("HH24", "HH"), ("HH12", "hh"), ("HH", "hh"), ("MI", "mm"), ("SS", "ss"),
    ("AM", "a"), ("PM", "a"), ("Q", "Q"),
]
UPPER_TOKENS = {"MONTH", "MON", "DAY", "DY", "AM", "PM"}


def oracle_mask_to_spark(mask: str):
    """Translate an Oracle datetime mask to a Spark pattern.
    Returns (pattern, needs_upper, notes)."""
    out, i, upper, notes = [], 0, False, []
    if mask.upper().startswith("FM"):
        mask = mask[2:]
        notes.append("FM (no padding) prefix dropped; Spark does not pad names")
    while i < len(mask):
        if mask[i] == '"':  # quoted literal text
            j = mask.index('"', i + 1)
            out.append("'" + mask[i + 1:j].replace("'", "''") + "'")
            i = j + 1
            continue
        for ora, spark in ORACLE_MASK:
            if mask[i:i + len(ora)].upper() == ora:
                out.append(spark)
                if ora in UPPER_TOKENS and mask[i:i + len(ora)].isupper():
                    upper = True
                if ora in ("MONTH", "DAY") and "FM" not in notes:
                    notes.append(f"Oracle pads {ora} names to a fixed width unless FM is used")
                i += len(ora)
                break
        else:
            ch = mask[i]
            out.append("'" + ch + "'" if ch.isalpha() else ch)
            i += 1
    return "".join(out), upper, notes


# ---------------------------------------------------------------------------
# the converter
# ---------------------------------------------------------------------------
class OracleToDatabricks:
    def __init__(self, date_columns: Optional[Set[str]] = None):
        self.date_columns = set(date_columns or [])

    # -- public -----------------------------------------------------------
    def convert(self, oracle_sql: str) -> Conversion:
        res = Conversion(source=oracle_sql.strip())
        text = oracle_sql.strip().rstrip(";").strip()
        if re.match(r"(?is)^\s*(CREATE\s+(OR\s+REPLACE\s+)?(PROCEDURE|FUNCTION|PACKAGE|TRIGGER)|DECLARE|BEGIN)\b", text):
            res.status, res.error = "needs_ai", "PL/SQL block (procedure, function, package or trigger)"
            res.changes.append(Change("plsql", HIGH, "PL/SQL block: rewrite as Databricks SQL scripting, a SQL function or a Python job."))
            return res
        try:
            tree = sqlglot.parse_one(text, read="oracle")
        except Exception as e:  # noqa: BLE001
            res.status, res.error = "needs_ai", f"Could not parse: {str(e).splitlines()[0][:200]}"
            return res

        self.dates = DateKnowledge(self.date_columns)
        self.dates.learn_aliases(tree)
        self.changes: List[Change] = []
        for step in (self._empty_string, self._join_marks, self._connect_by, self._rownum,
                     self._date_arithmetic, self._trunc, self._to_char, self._last_day, self._sysdate,
                     self._concat, self._decode, self._greatest, self._instr, self._regexp_substr,
                     self._listagg, self._ratio_to_report, self._merge, self._sequences):
            tree = step(tree)
        res.changes = self.changes
        try:
            res.sql = tree.sql(dialect="databricks", pretty=True, unsupported_level=sqlglot.ErrorLevel.RAISE)
        except Exception as e:  # noqa: BLE001
            res.status, res.error = "needs_ai", f"Unsupported construct: {str(e).splitlines()[0][:200]}"
            return res
        leftover = ORACLE_ONLY.findall(re.sub(r"'[^']*'", "", res.sql))
        if leftover:
            res.status = "needs_ai"
            res.error = "Oracle-only syntax left: " + ", ".join(sorted({l.upper() for l in leftover}))
        elif any(c.severity == HIGH for c in self.changes):
            res.status = "review"
        return res

    def _log(self, rule, severity, note):
        if not any(c.rule == rule and c.note == note for c in self.changes):
            self.changes.append(Change(rule, severity, note))

    # -- NULL semantics ---------------------------------------------------
    def _empty_string(self, tree):
        def t(n):
            if isinstance(n, exp.Literal) and n.is_string and n.this == "":
                self._log("empty_string", REVIEW, "Oracle treats '' as NULL. Replaced '' with NULL to keep Oracle's results.")
                return exp.Null()
            return n
        return tree.transform(t)

    def _concat(self, tree):
        def parts(n):
            if isinstance(n, exp.DPipe):
                return parts(n.this) + parts(n.expression)
            return [n]

        def t(n):
            if isinstance(n, exp.DPipe) and not isinstance(n.parent, exp.DPipe):
                args = [p if (isinstance(p, exp.Literal) and p.is_string) else
                        exp.Coalesce(this=p.copy(), expressions=[lit("")]) for p in parts(n)]
                self._log("concat_null", INFO, "|| ignores NULLs in Oracle; in Databricks one NULL makes the whole string NULL. Wrapped parts in COALESCE.")
                return fn("CONCAT", *args)
            return n
        return tree.transform(t)

    def _decode(self, tree):
        def t(n):
            if isinstance(n, exp.DecodeCase):
                e = n.expressions
                subject, pairs = e[0], e[1:]
                ifs = []
                for i in range(0, len(pairs) - 1, 2):
                    ifs.append(exp.If(this=exp.NullSafeEQ(this=subject.copy(), expression=pairs[i].copy()),
                                      true=pairs[i + 1].copy()))
                default = pairs[-1].copy() if len(pairs) % 2 == 1 else None
                self._log("decode", INFO, "DECODE treats NULL = NULL as a match. Rewritten as CASE with null-safe <=>.")
                return exp.Case(ifs=ifs, default=default)
            return n
        return tree.transform(t)

    def _greatest(self, tree):
        def t(n):
            if isinstance(n, (exp.Greatest, exp.Least)):
                args = [n.this] + list(n.expressions)
                cond = None
                for a in args:
                    c = exp.Is(this=a.copy(), expression=exp.Null())
                    cond = c if cond is None else exp.Or(this=cond, expression=c)
                inner = (exp.Greatest if isinstance(n, exp.Greatest) else exp.Least)(
                    this=args[0].copy(), expressions=[a.copy() for a in args[1:]])
                self._log("greatest_null", REVIEW, "GREATEST/LEAST return NULL in Oracle if any input is NULL; Databricks skips NULLs. Added an explicit NULL check.")
                return exp.Case(ifs=[exp.If(this=cond, true=exp.Null())], default=inner)
            return n
        return tree.transform(t)

    # -- joins --------------------------------------------------------------
    def _join_marks(self, tree):
        if any(c.args.get("join_mark") for c in tree.find_all(exp.Column)):
            self._log("outer_join_plus", REVIEW, "Oracle (+) outer join rewritten as ANSI LEFT JOIN. Filters on the (+) side moved into the ON clause.")
            tree = eliminate_join_marks(tree)
        return tree

    # -- dates --------------------------------------------------------------
    def _date_arithmetic(self, tree):
        d = self.dates

        def t(n):
            if isinstance(n, exp.Sub) and d.is_date(n.this) and d.is_date(n.expression):
                self._log("date_minus_date", REVIEW, "date - date returns days in Oracle. Rewritten with UNIX_TIMESTAMP difference / 86400.")
                return exp.Paren(this=exp.Div(
                    this=exp.Paren(this=exp.Sub(this=fn("UNIX_TIMESTAMP", n.this.copy()),
                                                expression=fn("UNIX_TIMESTAMP", n.expression.copy()))),
                    expression=lit(86400.0)))
            if isinstance(n, (exp.Add, exp.Sub)):
                date_side, num_side = (n.this, n.expression) if d.is_date(n.this) else (
                    (n.expression, n.this) if isinstance(n, exp.Add) and d.is_date(n.expression) else (None, None))
                if date_side is not None:
                    secs = days_to_seconds(num_side)
                    if isinstance(n, exp.Sub):
                        secs = exp.Neg(this=secs)
                    self._log("date_plus_days", REVIEW, "date + n adds n days in Oracle. Rewritten with TIMESTAMPADD.")
                    return fn("TIMESTAMPADD", exp.var("SECOND"), secs, date_side.copy())
            return n
        return tree.transform(t)

    TRUNC_UNITS = {"": "DAY", "DD": "DAY", "DDD": "DAY", "J": "DAY", "MM": "MONTH", "MON": "MONTH",
                   "MONTH": "MONTH", "RM": "MONTH", "YYYY": "YEAR", "YEAR": "YEAR", "YY": "YEAR",
                   "Y": "YEAR", "Q": "QUARTER", "IW": "WEEK", "HH": "HOUR", "HH24": "HOUR", "MI": "MINUTE"}

    def _trunc(self, tree):
        def t(n):
            if isinstance(n, (exp.DateTrunc, exp.TimestampTrunc)) and isinstance(n.args.get("unit"), (exp.Literal, exp.Var)):
                unit = n.args["unit"].name.upper()
                unit = {"MM": "MONTH", "MON": "MONTH", "DD": "DAY", "YYYY": "YEAR", "YY": "YEAR", "IW": "WEEK"}.get(unit, unit)
                self._log("trunc_date", INFO, "TRUNC(date) rewritten as DATE_TRUNC.")
                return fn("DATE_TRUNC", lit(unit), n.this.copy())
            if isinstance(n, exp.Anonymous) and n.name.upper() == "TRUNC" and n.expressions:
                arg = n.expressions[0]
                if self.dates.is_date(arg) or (isinstance(arg, exp.Anonymous) and arg.name.upper() == "SYSDATE"):
                    unit = n.expressions[1].name.upper() if len(n.expressions) > 1 else ""
                    unit = self.TRUNC_UNITS.get(unit)
                    if unit is None:
                        self._log("trunc_date", HIGH, f"TRUNC(date) unit {n.expressions[1].sql()} has no direct mapping.")
                        return n
                    self._log("trunc_date", INFO, "TRUNC(date) rewritten as DATE_TRUNC.")
                    return fn("DATE_TRUNC", lit(unit), arg.copy())
            return n
        return tree.transform(t)

    def _to_char(self, tree):
        def t(n):
            if isinstance(n, exp.ToChar) and n.args.get("format") is not None:
                fmt = n.args["format"]
                if not (isinstance(fmt, exp.Literal) and fmt.is_string):
                    return n
                if self.dates.is_date(n.this):
                    pattern, upper, notes = oracle_mask_to_spark(fmt.this)
                    out = fn("DATE_FORMAT", n.this.copy(), lit(pattern))
                    if upper:
                        out = exp.Upper(this=out)
                    self._log("date_mask", REVIEW, f"TO_CHAR mask '{fmt.this}' translated to '{pattern}'"
                              + (" and upper-cased (Oracle prints month/day names in capitals)" if upper else "")
                              + (". " + "; ".join(notes) if notes else "."))
                    return out
                self._log("number_mask", HIGH, f"TO_CHAR number mask '{fmt.this}' needs checking.")
            return n
        return tree.transform(t)

    def _last_day(self, tree):
        if any(isinstance(n, exp.LastDay) for n in tree.walk()):
            self._log("last_day", REVIEW, "LAST_DAY keeps the time of day in Oracle but returns a DATE in Databricks.")
        return tree

    def _sysdate(self, tree):
        def t(n):
            if (isinstance(n, exp.Anonymous) and n.name.upper() == "SYSDATE") or (
                    isinstance(n, exp.Column) and n.name.upper() == "SYSDATE"):
                self._log("sysdate", REVIEW, "SYSDATE becomes CURRENT_TIMESTAMP(); results depend on run time and time zone.")
                return exp.CurrentTimestamp()
            return n
        tree = tree.transform(t)
        if any(isinstance(n, exp.CurrentTimestamp) for n in tree.walk()):
            self._log("sysdate", REVIEW, "SYSDATE becomes CURRENT_TIMESTAMP(); results depend on run time and time zone.")
        return tree

    # -- string functions ----------------------------------------------------
    def _instr(self, tree):
        def t(n):
            if isinstance(n, exp.StrPosition):
                pos, occ = n.args.get("position"), n.args.get("occurrence")
                occ_n = int(occ.this) if isinstance(occ, exp.Literal) else (1 if occ is None else None)
                if occ_n is None or (pos is not None and not (isinstance(pos, exp.Literal) and int(pos.this) > 0)):
                    self._log("instr", HIGH, "INSTR with a negative/variable position or occurrence needs manual review.")
                    return n
                s, sub = n.this, n.args["substr"]
                start = pos.copy() if pos is not None else lit(1)
                expr = fn("LOCATE", sub.copy(), s.copy(), start)
                for _ in range(occ_n - 1):
                    prev = expr
                    expr = exp.Case(ifs=[exp.If(this=exp.EQ(this=prev.copy(), expression=lit(0)), true=lit(0))],
                                    default=fn("LOCATE", sub.copy(), s.copy(), exp.Add(this=prev.copy(), expression=lit(1))))
                if occ_n > 1:
                    self._log("instr", REVIEW, "INSTR occurrence argument has no Databricks equivalent. Rewritten as nested LOCATE.")
                return expr
            return n
        return tree.transform(t)

    def _regexp_substr(self, tree):
        def t(n):
            if isinstance(n, exp.RegexpSubstr):
                pos, occ = n.args.get("position"), n.args.get("occurrence")
                s = n.this.copy()
                if pos is not None and not (isinstance(pos, exp.Literal) and pos.this == "1"):
                    s = exp.Substring(this=s, start=pos.copy())
                matches = fn("REGEXP_EXTRACT_ALL", s, n.expression.copy(), lit(0))
                self._log("regexp_substr", REVIEW, "REGEXP_SUBSTR rewritten with REGEXP_EXTRACT_ALL. Oracle uses POSIX regex, Databricks uses Java regex: check special classes.")
                return fn("TRY_ELEMENT_AT", matches, occ.copy() if occ is not None else lit(1))
            return n
        return tree.transform(t)

    # -- aggregates and windows ---------------------------------------------
    def _listagg(self, tree):
        def t(n):
            if isinstance(n, exp.GroupConcat):
                sep = n.args.get("separator") or lit("")
                inner = n.this
                if isinstance(inner, exp.Order):
                    val, keys = inner.this, inner.expressions
                else:
                    val, keys = inner, []
                if any(k.args.get("desc") for k in keys):
                    self._log("listagg", HIGH, "LISTAGG with descending order needs manual review.")
                    return n
                if not keys or (len(keys) == 1 and keys[0].this == val):
                    arr = fn("ARRAY_SORT", fn("COLLECT_LIST", val.copy())) if keys else fn("COLLECT_LIST", val.copy())
                else:
                    struct_args = []
                    for i, k in enumerate(keys):
                        struct_args += [lit(f"k{i}"), k.this.copy()]
                    struct_args += [lit("v"), val.copy()]
                    sorted_ = fn("ARRAY_SORT", fn("COLLECT_LIST", fn("NAMED_STRUCT", *struct_args)))
                    arr = exp.Transform(this=sorted_, expression=exp.Lambda(
                        this=exp.Dot(this=exp.column("x"), expression=exp.to_identifier("v")),
                        expressions=[exp.to_identifier("x")]))
                self._log("listagg", INFO, "LISTAGG ... WITHIN GROUP rewritten as ARRAY_JOIN over a sorted COLLECT_LIST so the order is guaranteed.")
                return fn("ARRAY_JOIN", arr, sep.copy())
            return n
        return tree.transform(t)

    def _ratio_to_report(self, tree):
        def t(n):
            if isinstance(n, exp.Window) and isinstance(n.this, exp.Anonymous) and n.this.name.upper() == "RATIO_TO_REPORT":
                arg = n.this.expressions[0]
                total = n.copy()
                total.set("this", exp.Sum(this=arg.copy()))
                self._log("ratio_to_report", INFO, "RATIO_TO_REPORT(x) rewritten as x / SUM(x) OVER (...).")
                return exp.Paren(this=exp.Div(this=arg.copy(), expression=total))
            return n
        return tree.transform(t)

    # -- row limiting ---------------------------------------------------------
    @staticmethod
    def _is_rownum(n):
        return isinstance(n, exp.Column) and not n.table and n.name.upper() == "ROWNUM"

    def _rownum(self, tree):
        for select in list(tree.find_all(exp.Select)):
            where = select.args.get("where")
            proj_rn = [e for e in select.expressions if any(self._is_rownum(c) for c in e.find_all(exp.Column))]
            limit_n, keep = None, []
            if where is not None:
                for cond in where.this.flatten() if isinstance(where.this, exp.And) else [where.this]:
                    if isinstance(cond, (exp.LTE, exp.LT)) and self._is_rownum(cond.this) and isinstance(cond.expression, exp.Literal):
                        limit_n = int(cond.expression.this) - (1 if isinstance(cond, exp.LT) else 0)
                    elif isinstance(cond, exp.EQ) and self._is_rownum(cond.this) and cond.expression.this == "1":
                        limit_n = 1
                    else:
                        keep.append(cond)
            if limit_n is None and not proj_rn:
                continue
            # order inherited from an ordered subquery in FROM
            src = select.args.get("from_") or select.args.get("from")
            sub = src.this if src is not None else None
            sub_order = None
            if isinstance(sub, exp.Subquery) and isinstance(sub.this, exp.Select) and sub.this.args.get("order"):
                sub_order = sub.this.args["order"].copy()
                for c in sub_order.find_all(exp.Column):
                    c.set("table", None)
            own_order = select.args.get("order")
            if own_order is not None and limit_n is not None:
                self._log("rownum", HIGH, "ROWNUM is applied BEFORE ORDER BY in Oracle, so this query returned arbitrary rows. Converted as a true top-N; confirm that is what the report meant.")
            order = own_order or sub_order
            if proj_rn:
                if order is None:
                    self._log("rownum", HIGH, "ROWNUM without an order: row numbers are arbitrary in both systems.")
                win = exp.Window(this=exp.RowNumber(), order=order.copy() if order is not None else None)
                for e in proj_rn:
                    e.replace(e.transform(lambda c: win.copy() if self._is_rownum(c) else c))
            if limit_n is not None:
                if keep:
                    select.set("where", exp.Where(this=exp.and_(*keep)))
                else:
                    select.set("where", None)
                if own_order is None and sub_order is not None:
                    select.set("order", sub_order)
                select.set("limit", exp.Limit(expression=lit(limit_n)))
            self._log("rownum", INFO, "ROWNUM rewritten as LIMIT / ROW_NUMBER() OVER (ORDER BY ...), keeping the ordering from the subquery.")
        return tree

    # -- hierarchies ----------------------------------------------------------
    def _connect_by(self, tree):
        for select in list(tree.find_all(exp.Select)):
            connect = select.args.get("connect")
            if connect is None:
                continue
            src = select.args.get("from_") or select.args.get("from")
            if src is None or not isinstance(src.this, exp.Table) or select.args.get("joins"):
                self._log("connect_by", HIGH, "CONNECT BY over joins or subqueries needs the AI step.")
                continue
            table = src.this.copy()
            cond = connect.args["connect"]
            prior = next(iter(cond.find_all(exp.Prior)), None)
            if not isinstance(cond, exp.EQ) or prior is None:
                self._log("connect_by", HIGH, "Complex CONNECT BY condition needs the AI step.")
                continue
            parent_col = prior.this.name
            child_col = (cond.expression if cond.this is prior else cond.this).name
            start = connect.args.get("start")

            # columns used by SYS_CONNECT_BY_PATH / CONNECT_BY_ROOT
            path_cols, root_cols = {}, {}
            for a in select.find_all(exp.Anonymous):
                if a.name.upper() == "SYS_CONNECT_BY_PATH":
                    key = (a.expressions[0].name, a.expressions[1].this)
                    path_cols.setdefault(key, f"__PATH{len(path_cols)}")
            for r in select.find_all(exp.ConnectByRoot):
                root_cols.setdefault(r.this.name, f"__ROOT_{r.this.name}")

            def anchor_extra():
                out = [exp.alias_(lit(1), "__LEVEL")]
                for (col, sep), name in path_cols.items():
                    out.append(exp.alias_(fn("CONCAT", lit(sep), exp.Cast(this=exp.column(col), to=exp.DataType.build("STRING"))), name))
                for col, name in root_cols.items():
                    out.append(exp.alias_(exp.column(col), name))
                return out

            def step_extra():
                out = [exp.alias_(exp.Add(this=exp.column("__LEVEL", "h"), expression=lit(1)), "__LEVEL")]
                for (col, sep), name in path_cols.items():
                    out.append(exp.alias_(fn("CONCAT", exp.column(name, "h"), lit(sep),
                                             exp.Cast(this=exp.column(col, "c"), to=exp.DataType.build("STRING"))), name))
                for col, name in root_cols.items():
                    out.append(exp.alias_(exp.column(name, "h"), name))
                return out

            anchor = exp.select(exp.Star(), *anchor_extra()).from_(table.copy())
            if start is not None:
                anchor = anchor.where(start.copy())
            step = (exp.select(exp.column("*", "c") if False else exp.Column(this=exp.Star(), table=exp.to_identifier("c")),
                               *step_extra())
                    .from_(exp.Table(this=table.this.copy(), alias=exp.TableAlias(this=exp.to_identifier("c"))))
                    .join(exp.Table(this=exp.to_identifier("__HIER"), alias=exp.TableAlias(this=exp.to_identifier("h"))),
                          on=exp.EQ(this=exp.column(child_col, "c"), expression=exp.column(parent_col, "h"))))
            union = exp.Union(this=anchor, expression=step, distinct=False)

            def t(n):
                if isinstance(n, exp.Column) and not n.table and n.name.upper() == "LEVEL":
                    return exp.column("__LEVEL")
                if isinstance(n, exp.Anonymous) and n.name.upper() == "SYS_CONNECT_BY_PATH":
                    return exp.column(path_cols[(n.expressions[0].name, n.expressions[1].this)])
                if isinstance(n, exp.ConnectByRoot):
                    return exp.column(root_cols[n.this.name])
                return n
            new = select.copy()
            new.set("connect", None)
            new.set("from_", exp.From(this=exp.Table(this=exp.to_identifier("__HIER"))))
            new = new.transform(t)
            cte = exp.CTE(this=union, alias=exp.TableAlias(this=exp.to_identifier("__HIER")))
            new.set("with_", exp.With(expressions=[cte], recursive=True))
            self._log("connect_by", REVIEW, "CONNECT BY rewritten as a recursive CTE (needs Databricks Runtime 17+ / current SQL warehouses). Oracle returns rows in depth-first order; the CTE does not.")
            if select is tree:
                tree = new
            else:
                select.replace(new)
        return tree

    # -- DML / objects -------------------------------------------------------
    def _merge(self, tree):
        if isinstance(tree, exp.Merge):
            self._log("merge", INFO, "MERGE converts to Delta Lake MERGE INTO. Target must be a Delta table.")
        return tree

    def _sequences(self, tree):
        for c in tree.find_all(exp.Column):
            if c.name.upper() in ("NEXTVAL", "CURRVAL"):
                self._log("sequence", HIGH, "Oracle sequences have no direct equivalent. Use an IDENTITY column or a generated key.")
        return tree


# ---------------------------------------------------------------------------
def baseline(oracle_sql: str) -> Conversion:
    """Plain sqlglot transpile, used as the benchmark baseline."""
    res = Conversion(source=oracle_sql.strip(), engine="sqlglot")
    try:
        res.sql = sqlglot.transpile(oracle_sql.strip().rstrip(";"), read="oracle", write="databricks", pretty=True)[0]
    except Exception as e:  # noqa: BLE001
        res.status, res.error = "failed", str(e).splitlines()[0][:200]
    return res
