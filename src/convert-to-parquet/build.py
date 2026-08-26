"""Filtruje archiwa MOVER strumieniowo do Parquet+ZSTD.

gzcat (3,6 GB/s) -> tarfile(r|) -> pompowanie bajtow -> duckdb (/dev/stdin) -> Parquet.
Nic nie ladu je na dysk. Nagl owek wykrywany per plik (czesci *_FLOWSHEETSB_partN go nie maja).
"""

import os
import pathlib
import re
import subprocess
import sys
import tarfile
import time

ROOT = pathlib.Path(os.environ.get("MOVER_ROOT", ".")).resolve()
RAW, OUT, TOOLS = ROOT / "raw", ROOT / "parquet", ROOT / "tools"
HERE = pathlib.Path(__file__).resolve().parent
PY = os.environ.get("MOVER_PY", sys.executable)
WORKER = str(HERE / "to_parquet.py")

MEAS_COLS = [
    "OR_CASE_ID",
    "LOG_ID",
    "PAT_ID",
    "MRN",
    "HSP_ACCOUNT_ID",
    "OR_LINK_CSN",
    "PAT_ENC_CSN_ID",
    "ENC_TYPE_C",
    "ENC_TYPE_NM",
    "SURGERY_DATE",
    "IN_OR_DTTM",
    "OUT_OR_DTTM",
    "AN_START_DATETIME",
    "AN_STOP_DATETIME",
    "INPATIENT_DATA_ID",
    "FSD_ID",
    "FLO_MEAS_ID",
    "FLO_TEMPLATE_NAME",
    "FLO_NAME",
    "FLO_MEAS_NAME",
    "FLO_DISPLAY_NAME",
    "RECORD_TYPE",
    "RECORDED_TIME",
    "MEAS_VALUE",
    "UNITS",
    "MEAS_COMMENT",
    "LINE",
]


def src(has_header, names=None):
    o = [
        "'/dev/stdin'",
        "all_varchar=true",
        "delim=','",
        "quote='\"'",
        "escape='\"'",
        "strict_mode=false",
        "ignore_errors=true",
        "null_padding=true",
        r"nullstr='\N'",
        "compression='none'",
        "max_line_size=8000000",
    ]
    if has_header:
        o.insert(1, "header=true")
    else:
        o.insert(1, "header=false")
        o.insert(2, "names=[" + ",".join(f"'{c}'" for c in names) + "]")
    return "read_csv(" + ", ".join(o) + ")"


def log(*a):
    print(f"[{time.strftime('%H:%M:%S')}]", *a, flush=True)


def members(archive):
    p = subprocess.Popen(["gzcat", str(archive)], stdout=subprocess.PIPE, bufsize=1 << 22)
    try:
        with tarfile.open(fileobj=p.stdout, mode="r|") as t:
            for m in t:
                if m.isfile() and m.name.lower().endswith(".csv"):
                    yield m, t.extractfile(m)
    finally:
        if p.poll() is None:
            p.stdout.close()
            p.kill()
            p.wait()


def drain(f):
    n = 0
    while chunk := f.read(1 << 24):
        n += len(chunk)
    return n


def run_member(fobj, out_path, sql_for, first_col=None):
    """sql_for(src_expr) -> SQL. Naglowek wykrywany z podgladu pierwszych bajtow."""
    if out_path.exists() and out_path.stat().st_size > 0:
        drain(fobj)
        log(f"  {out_path.name}: JUZ JEST, pomijam")
        return out_path.stat().st_size
    out_path.parent.mkdir(parents=True, exist_ok=True)
    head = fobj.read(1 << 16)
    line0 = head.split(b"\n", 1)[0].decode("utf-8", "replace").lstrip("﻿")
    has_header = (
        True if first_col is None else line0.replace('"', "").upper().startswith(first_col.upper())
    )
    sql = sql_for(src(has_header, MEAS_COLS))
    sql_file = out_path.with_suffix(".sql")
    sql_file.write_text(sql)
    t0 = time.time()
    proc = subprocess.Popen(
        [PY, WORKER, str(out_path), str(sql_file)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    nb = 0
    try:
        proc.stdin.write(head)
        nb += len(head)
        while chunk := fobj.read(1 << 22):
            proc.stdin.write(chunk)
            nb += len(chunk)
        proc.stdin.close()
    except BrokenPipeError:
        pass
    so, se = proc.communicate()
    dt = time.time() - t0
    if proc.returncode != 0:
        log(f"  BLAD {out_path.name} (naglowek={has_header}): {se.decode()[:400]}")
        return 0
    rows = so.decode().strip().splitlines()[-1] if so.strip() else "?"
    osz = out_path.stat().st_size if out_path.exists() else 0
    sql_file.unlink(missing_ok=True)
    log(
        f"  {out_path.name}: {nb / 1e9:.2f} GB CSV{'' if has_header else ' (bez naglowka)'} -> "
        f"{rows} wierszy, {osz / 1e6:.1f} MB parquet, {dt:.0f}s ({nb / 1e6 / max(dt, 0.001):.0f} MB/s)"
    )
    return osz


def clean(n):
    """Nazwa pliku wyjsciowego: 'patient_procedure events.csv' -> 'patient_procedure_events'."""
    return re.sub(r"[^A-Za-z0-9_]+", "_", pathlib.Path(n).stem).strip("_").lower()


def COHORT(S):
    return f"""
WITH d AS (SELECT *, row_number() OVER (PARTITION BY LOG_ID ORDER BY IN_OR_DTTM) AS rn FROM {S})
SELECT LOG_ID, MRN, trim(PRIMARY_ANES_TYPE_NM) AS anes_type, ASA_RATING AS asa,
  TRY_CAST(ASA_RATING_C AS DOUBLE) AS asa_code, PRIMARY_PROCEDURE_NM AS procedure_nm, SEX AS sex,
  TRY_CAST(BIRTH_DATE AS DOUBLE) AS age_years,
  TRY_CAST(WEIGHT AS DOUBLE) * 0.0283495 AS weight_kg,
  CASE WHEN regexp_matches(HEIGHT, '\\d+''\\s*\\d+')
       THEN TRY_CAST(regexp_extract(HEIGHT, '(\\d+)''', 1) AS DOUBLE) * 30.48
          + TRY_CAST(regexp_extract(HEIGHT, '''\\s*(\\d+)', 1) AS DOUBLE) * 2.54 END AS height_cm,
  ICU_ADMIN_FLAG AS icu_flag, TRY_CAST(LOS AS DOUBLE) AS los_days, DISCH_DISP AS discharge_disp,
  PATIENT_CLASS_NM AS patient_class,
  try_strptime(IN_OR_DTTM,        ['%m/%d/%y %H:%M','%m/%d/%Y %H:%M','%Y-%m-%d %H:%M:%S']) AS in_or,
  try_strptime(OUT_OR_DTTM,       ['%m/%d/%y %H:%M','%m/%d/%Y %H:%M','%Y-%m-%d %H:%M:%S']) AS out_or,
  try_strptime(AN_START_DATETIME, ['%m/%d/%y %H:%M','%m/%d/%Y %H:%M','%Y-%m-%d %H:%M:%S']) AS an_start,
  try_strptime(AN_STOP_DATETIME,  ['%m/%d/%y %H:%M','%m/%d/%Y %H:%M','%Y-%m-%d %H:%M:%S']) AS an_stop,
  try_strptime(HOSP_ADMSN_TIME,   ['%m/%d/%y %H:%M','%m/%d/%Y %H:%M','%Y-%m-%d %H:%M:%S']) AS hosp_admit,
  try_strptime(HOSP_DISCH_TIME,   ['%m/%d/%y %H:%M','%m/%d/%Y %H:%M','%Y-%m-%d %H:%M:%S']) AS hosp_disch
FROM d WHERE rn = 1"""


def MEAS(S):
    return f"""
SELECT LOG_ID, MRN, FLO_NAME, FLO_MEAS_NAME, FLO_DISPLAY_NAME, RECORD_TYPE,
       TRY_CAST(RECORDED_TIME AS TIMESTAMP) AS recorded_time,
       MEAS_VALUE, TRY_CAST(MEAS_VALUE AS DOUBLE) AS meas_num, UNITS, MEAS_COMMENT
FROM {S}
WHERE TRY_CAST(RECORDED_TIME AS TIMESTAMP)
      BETWEEN TRY_CAST(AN_START_DATETIME AS TIMESTAMP) - INTERVAL 15 MINUTE
          AND TRY_CAST(AN_STOP_DATETIME  AS TIMESTAMP) + INTERVAL 15 MINUTE"""


def FLOW(S):
    return f"""
SELECT f.LOG_ID, f.MRN, f.FLO_NAME, f.FLO_DISPLAY_NAME, f.RECORD_TYPE,
       TRY_CAST(f.RECORDED_TIME AS TIMESTAMP) AS recorded_time,
       f.MEAS_VALUE, TRY_CAST(f.MEAS_VALUE AS DOUBLE) AS meas_num, f.UNITS
FROM {S} f JOIN read_parquet('{OUT}/cohort.parquet') c ON c.LOG_ID = f.LOG_ID
WHERE TRY_CAST(f.RECORDED_TIME AS TIMESTAMP)
      BETWEEN c.an_start - INTERVAL 15 MINUTE AND c.an_stop + INTERVAL 15 MINUTE"""


def ALL_(S):
    return f"SELECT * FROM {S}"


def main():
    only, total = (sys.argv[1] if len(sys.argv) > 1 else "all"), 0
    if only in ("all", "emr"):
        log("=== EPIC_EMR ===")
        for m, f in members(RAW / "EPIC_EMR.tar.gz"):
            nm = clean(m.name)
            if nm == "patient_information":
                total += run_member(f, OUT / "cohort.parquet", COHORT)
            else:
                total += run_member(f, OUT / "epic" / f"{nm}.parquet", ALL_)
    if only in ("all", "sis"):
        log("=== SIS ===")
        for m, f in members(RAW / "sis_emr.tar.gz"):
            total += run_member(f, OUT / "sis" / f"{clean(m.name)}.parquet", ALL_)
    if only in ("all", "flow"):
        log("=== Epic_flowsheets_cleaned (okno znieczulenia +/-15 min) ===")
        for m, f in members(RAW / "Epic_flowsheets_cleaned.tar.gz"):
            total += run_member(f, OUT / "intraop_flowsheets" / f"{clean(m.name)}.parquet", FLOW)
    if only in ("all", "meas"):
        log("=== EPIC_patient_measurments (okno znieczulenia +/-15 min) ===")
        for i, (_m, f) in enumerate(members(RAW / "EPIC_patient_measurments.tar.gz")):
            total += run_member(
                f, OUT / "intraop_measurements" / f"part{i:02d}.parquet", MEAS, "OR_CASE_ID"
            )
    log(f"GOTOWE. Parquet lacznie: {total / 1e9:.2f} GB")


if __name__ == "__main__":
    main()
