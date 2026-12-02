"""Dependency order and effort estimate for a set of legacy SQL objects.

Parses CREATE VIEW statements, finds which objects each one reads, and returns a
migration order (dependencies first) with a complexity score per object. The
score turns into an effort estimate so a migration plan rests on what the code
actually contains, not on a guess.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, List

import sqlglot
from sqlglot import exp

from .convert import HIGH, REVIEW, OracleToDatabricks

# hours per object, by what the converter found (a starting heuristic; tune per team)
BASE_HOURS = 0.5
HOURS = {"info": 0.25, REVIEW: 1.0, HIGH: 3.0, "needs_ai": 4.0}


@dataclass
class ObjectInfo:
    name: str
    sql: str
    reads: List[str] = field(default_factory=list)
    flags: Dict[str, int] = field(default_factory=dict)
    status: str = ""
    effort_hours: float = 0.0
    wave: int = 0


def split_views(script: str) -> Dict[str, str]:
    out = {}
    for stmt in [s.strip() for s in re.split(r";\s*\n", script) if s.strip()]:
        body = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip()
        m = re.match(r"(?is)CREATE\s+(?:OR\s+REPLACE\s+)?VIEW\s+([\w.]+)\s+AS\s+(.*)", body)
        if m:
            out[m.group(1).upper()] = m.group(2).strip().rstrip(";")
    return out


def analyse(script: str, date_columns=None) -> List[ObjectInfo]:
    views = split_views(script)
    conv = OracleToDatabricks(date_columns)
    infos = {}
    for name, sql in views.items():
        tree = sqlglot.parse_one(sql, read="oracle")
        ctes = {c.alias.upper() for c in tree.find_all(exp.CTE)}
        reads = sorted({t.name.upper() for t in tree.find_all(exp.Table)} - ctes)
        c = conv.convert(sql)
        flags: Dict[str, int] = {}
        for ch in c.changes:
            flags[ch.severity] = flags.get(ch.severity, 0) + 1
        if c.status == "needs_ai":
            flags["needs_ai"] = 1
        hours = BASE_HOURS + sum(HOURS.get(k, 0) * v for k, v in flags.items())
        infos[name] = ObjectInfo(name, sql, reads, flags, c.status, round(hours, 2))
    # waves: an object can migrate once everything it reads (that is also being migrated) is done
    def wave(n, seen=()):
        if n in seen:
            raise ValueError(f"Circular dependency at {n}")
        deps = [r for r in infos[n].reads if r in infos]
        return 0 if not deps else 1 + max(wave(d, seen + (n,)) for d in deps)
    for n in infos:
        infos[n].wave = wave(n)
    return sorted(infos.values(), key=lambda i: (i.wave, i.name))


def mermaid(objects: List[ObjectInfo]) -> str:
    names = {o.name for o in objects}
    lines = ["graph LR"]
    for o in objects:
        for r in o.reads:
            src = r if r in names else f"{r}[({r})]"
            lines.append(f"  {src} --> {o.name}")
    return "\n".join(lines)
