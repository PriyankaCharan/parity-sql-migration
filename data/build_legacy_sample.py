"""Build the 'legacy Oracle' sample from Synthea CSVs.

Input : a folder of Synthea CSVs (raw column names, as in the Bronze layer).
Output: data/legacy/*.csv   (one file per legacy table; loaded into Databricks)
        oracle/01_schema.sql (Oracle DDL)
        oracle/02_load.sql   (Oracle INSERT ALL batches; run in Oracle FreeSQL)

The legacy schema deliberately uses old-style names (PAT_MASTER, ENC_FACT, ...),
Oracle types (VARCHAR2, NUMBER, DATE) and empty optional fields, because that is
what real migrations meet. Both platforms get exactly the same rows.

Usage: python data/build_legacy_sample.py <synthea_csv_dir> [--patients 250] [--since 2019-01-01]
"""
import argparse
import csv
import os
import random
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

# table -> list of (legacy column, oracle type, csv type)  csv type: s=str n=number d=date t=timestamp
SCHEMA = {
    "GEO_HIER": [("GEO_ID", "NUMBER(6)", "n"), ("GEO_NM", "VARCHAR2(80)", "s"),
                 ("GEO_LEVEL", "VARCHAR2(10)", "s"), ("PARENT_GEO_ID", "NUMBER(6)", "n")],
    "PAYER_REF": [("PAYER_ID", "VARCHAR2(36)", "s"), ("PAYER_NM", "VARCHAR2(100)", "s"),
                  ("OWNERSHIP_CD", "VARCHAR2(20)", "s")],
    "ORG_REF": [("ORG_ID", "VARCHAR2(36)", "s"), ("ORG_NM", "VARCHAR2(150)", "s"),
                ("CITY_NM", "VARCHAR2(60)", "s"), ("ZIP_CD", "VARCHAR2(10)", "s")],
    "PROV_REF": [("PROV_ID", "VARCHAR2(36)", "s"), ("ORG_ID", "VARCHAR2(36)", "s"),
                 ("PROV_NM", "VARCHAR2(100)", "s"), ("GENDER_CD", "CHAR(1)", "s"),
                 ("SPECIALTY_DESC", "VARCHAR2(60)", "s")],
    "PAT_MASTER": [("PAT_ID", "VARCHAR2(36)", "s"), ("FIRST_NM", "VARCHAR2(50)", "s"),
                   ("MIDDLE_NM", "VARCHAR2(50)", "s"), ("LAST_NM", "VARCHAR2(50)", "s"),
                   ("MAIDEN_NM", "VARCHAR2(50)", "s"), ("GENDER_CD", "CHAR(1)", "s"),
                   ("BIRTH_DT", "DATE", "d"), ("DEATH_DT", "DATE", "d"),
                   ("RACE_CD", "VARCHAR2(20)", "s"), ("CITY_NM", "VARCHAR2(60)", "s"),
                   ("COUNTY_NM", "VARCHAR2(60)", "s"), ("ZIP_CD", "VARCHAR2(10)", "s"),
                   ("INCOME_AMT", "NUMBER(10)", "n")],
    "ENC_FACT": [("ENC_ID", "VARCHAR2(36)", "s"), ("PAT_ID", "VARCHAR2(36)", "s"),
                 ("ORG_ID", "VARCHAR2(36)", "s"), ("PROV_ID", "VARCHAR2(36)", "s"),
                 ("PAYER_ID", "VARCHAR2(36)", "s"), ("ENC_CLASS", "VARCHAR2(20)", "s"),
                 ("ENC_CODE", "VARCHAR2(20)", "s"), ("ENC_DESC", "VARCHAR2(200)", "s"),
                 ("START_DTTM", "DATE", "t"), ("STOP_DTTM", "DATE", "t"),
                 ("BASE_COST", "NUMBER(12,2)", "n"), ("TOTAL_CLAIM_COST", "NUMBER(12,2)", "n"),
                 ("PAYER_COVERAGE", "NUMBER(12,2)", "n"), ("REASON_DESC", "VARCHAR2(200)", "s")],
    "DX_FACT": [("PAT_ID", "VARCHAR2(36)", "s"), ("ENC_ID", "VARCHAR2(36)", "s"),
                ("DX_CODE", "VARCHAR2(20)", "s"), ("DX_DESC", "VARCHAR2(200)", "s"),
                ("ONSET_DT", "DATE", "d"), ("RESOLVED_DT", "DATE", "d")],
}
LOAD_ORDER = ["GEO_HIER", "PAYER_REF", "ORG_REF", "PROV_REF", "PAT_MASTER", "ENC_FACT", "DX_FACT"]


def read(folder, name):
    with open(os.path.join(folder, f"{name}.csv"), newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def build(src, n_patients, since):
    random.seed(42)
    patients = read(src, "patients")
    sample = sorted(random.sample(patients, min(n_patients, len(patients))), key=lambda p: p["Id"])
    pids = {p["Id"] for p in sample}
    enc = [e for e in read(src, "encounters") if e["PATIENT"] in pids and e["START"][:10] >= since]
    eids = {e["Id"] for e in enc}
    dx = [c for c in read(src, "conditions") if c["ENCOUNTER"] in eids]
    org_ids = {e["ORGANIZATION"] for e in enc}
    prov_ids = {e["PROVIDER"] for e in enc}
    payer_ids = {e["PAYER"] for e in enc}

    t = {}
    t["PAYER_REF"] = [[p["Id"], p["NAME"], p["OWNERSHIP"]] for p in read(src, "payers") if p["Id"] in payer_ids]
    t["ORG_REF"] = [[o["Id"], o["NAME"], o["CITY"], o["ZIP"]] for o in read(src, "organizations") if o["Id"] in org_ids]
    t["PROV_REF"] = [[p["Id"], p["ORGANIZATION"], p["NAME"], p["GENDER"], p["SPECIALITY"]]
                     for p in read(src, "providers") if p["Id"] in prov_ids]
    t["PAT_MASTER"] = [[p["Id"], p["FIRST"], p["MIDDLE"], p["LAST"], p["MAIDEN"], p["GENDER"],
                        p["BIRTHDATE"], p["DEATHDATE"], p["RACE"], p["CITY"], p["COUNTY"], p["ZIP"],
                        p["INCOME"]] for p in sample]
    t["ENC_FACT"] = [[e["Id"], e["PATIENT"], e["ORGANIZATION"], e["PROVIDER"], e["PAYER"], e["ENCOUNTERCLASS"],
                      e["CODE"], e["DESCRIPTION"], e["START"], e["STOP"], e["BASE_ENCOUNTER_COST"],
                      e["TOTAL_CLAIM_COST"], e["PAYER_COVERAGE"], e["REASONDESCRIPTION"]]
                     for e in sorted(enc, key=lambda e: e["Id"])]
    t["DX_FACT"] = [[c["PATIENT"], c["ENCOUNTER"], c["CODE"], c["DESCRIPTION"], c["START"], c["STOP"]]
                    for c in sorted(dx, key=lambda c: (c["ENCOUNTER"], c["CODE"]))]
    # geography hierarchy: Massachusetts > county > city, from the sampled patients
    geo, gid = [[1, "Massachusetts", "STATE", ""]], 1
    counties = {}
    for county in sorted({p["COUNTY"] for p in sample}):
        gid += 1
        counties[county] = gid
        geo.append([gid, county, "COUNTY", 1])
    for county, city in sorted({(p["COUNTY"], p["CITY"]) for p in sample}):
        gid += 1
        geo.append([gid, city, "CITY", counties[county]])
    t["GEO_HIER"] = geo
    return t


def norm(v, kind):
    v = "" if v is None else str(v).strip()
    if v == "":
        return ""
    if kind == "t":  # 2015-01-26T23:30:11Z -> 2015-01-26 23:30:11
        return v.replace("T", " ").replace("Z", "")
    return v


def write_csv(tables, out_dir):
    os.makedirs(out_dir, exist_ok=True)
    for name, rows in tables.items():
        cols = SCHEMA[name]
        with open(os.path.join(out_dir, f"{name.lower()}.csv"), "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow([c[0] for c in cols])
            for r in rows:
                w.writerow([norm(v, c[2]) for v, c in zip(r, cols)])


def ora_lit(v, kind):
    v = norm(v, kind)
    if v == "":
        return "NULL"
    if kind == "n":
        return v
    if kind == "d":
        return f"DATE '{v}'"
    if kind == "t":
        return f"TIMESTAMP '{v}'"
    return "'" + v.replace("'", "''") + "'"


def write_oracle(tables, oracle_dir, batch=200):
    os.makedirs(oracle_dir, exist_ok=True)
    ddl = ["-- Legacy EHR schema (Oracle). Generated by data/build_legacy_sample.py", ""]
    for name in reversed(LOAD_ORDER):
        ddl.append(f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {name} PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;\n/")
    for name in LOAD_ORDER:
        cols = ",\n  ".join(f"{c} {t}" for c, t, _ in SCHEMA[name])
        ddl.append(f"CREATE TABLE {name} (\n  {cols}\n);")
    with open(os.path.join(oracle_dir, "01_schema.sql"), "w") as f:
        f.write("\n\n".join(ddl) + "\n")
    with open(os.path.join(oracle_dir, "02_load.sql"), "w") as f:
        f.write("-- Data load (Oracle). Same rows as data/legacy/*.csv\n\n")
        for name in LOAD_ORDER:
            cols = SCHEMA[name]
            names = ", ".join(c[0] for c in cols)
            rows = tables[name]
            for i in range(0, len(rows), batch):
                f.write("INSERT ALL\n")
                for r in rows[i:i + batch]:
                    vals = ", ".join(ora_lit(v, c[2]) for v, c in zip(r, cols))
                    f.write(f"  INTO {name} ({names}) VALUES ({vals})\n")
                f.write("SELECT 1 FROM dual;\n\n")
        f.write("COMMIT;\n")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("src")
    ap.add_argument("--patients", type=int, default=250)
    ap.add_argument("--since", default="2019-01-01")
    a = ap.parse_args()
    tables = build(a.src, a.patients, a.since)
    write_csv(tables, os.path.join(HERE, "legacy"))
    write_oracle(tables, os.path.join(ROOT, "oracle"))
    for n in LOAD_ORDER:
        print(f"{n:12s} {len(tables[n]):6d} rows")
