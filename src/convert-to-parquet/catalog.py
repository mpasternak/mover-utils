"""Generuje catalog.yaml z rzeczywistych plikow Parquet - struktura, typy, statystyki.

Uruchamiac po kazdej zmianie w parquet/. Nic nie jest wpisane na sztywno poza opisami
logicznych tabel; reszta (kolumny, typy, licznosci, nulle, zakresy) czytana z danych.
"""

import os
import pathlib
import re
import time

import duckdb
import yaml

ROOT = pathlib.Path(os.environ.get("MOVER_ROOT", ".")).resolve()
P = ROOT / "parquet"

# logiczna nazwa -> (glob, ziarno, opis)
TABLES = [
    (
        "cohort",
        "cohort.parquet",
        "jedna operacja (LOG_ID)",
        "Kohorta operacji EPIC: demografia, typ znieczulenia, ASA, zabieg, znaczniki czasu. "
        "Jednostki przeliczone na metryczne, LOG_ID zdeduplikowany.",
    ),
    (
        "epic_medications",
        "epic/patient_medications.parquet",
        "jedno zdarzenie MAR",
        "Rejestr podan lekow (MAR) z calej hospitalizacji. Faza w RECORD_TYPE, typ zdarzenia w MAR_ACTION_NM.",
    ),
    ("epic_labs", "epic/patient_labs.parquet", "jeden wynik badania", "Wyniki laboratoryjne."),
    (
        "epic_coding",
        "epic/patient_coding.parquet",
        "jeden kod",
        "Kody rozliczeniowe ICD-10-CM / rozpoznania.",
    ),
    (
        "epic_history",
        "epic/patient_history.parquet",
        "jedno rozpoznanie",
        "Historia chorob pacjenta.",
    ),
    (
        "epic_visit",
        "epic/patient_visit.parquet",
        "jedno rozpoznanie wizyty",
        "Rozpoznania powiazane z wizyta.",
    ),
    (
        "epic_lda",
        "epic/patient_lda.parquet",
        "jedna linia/dren/drogi oddechowe",
        "Linie, dreny, rurki: rodzaj, miejsce, czas zalozenia i usuniecia.",
    ),
    (
        "epic_procedure_events",
        "epic/patient_procedure_events.parquet",
        "jedno zdarzenie",
        "Zdarzenia okolooperacyjne z nazwa i czasem.",
    ),
    (
        "epic_post_op_complications",
        "epic/patient_post_op_complications.parquet",
        "jedno powiklanie",
        "Powiklania pooperacyjne.",
    ),
    (
        "intraop_measurements",
        "intraop_measurements/*.parquet",
        "jeden pomiar",
        "GLOWNY zbior srodoperacyjny (EPIC). Przefiltrowany do okna znieczulenia +/-15 min. "
        "Format dlugi/EAV: parametr w FLO_MEAS_NAME, wartosc w MEAS_VALUE/meas_num.",
    ),
    (
        "intraop_flowsheets",
        "intraop_flowsheets/*.parquet",
        "jeden pomiar",
        'Drugi, "wyczyszczony" eksport flowsheet (EPIC), przefiltrowany do okna znieczulenia +/-15 min. '
        "Ubozszy w kolumny niz intraop_measurements; zawiera duplikaty miedzy LOG_ID.",
    ),
    (
        "sis_information",
        "sis/patient_information.parquet",
        "jedna operacja (PID)",
        "SIS: dane operacji, jednostki metryczne.",
    ),
    (
        "sis_vitals",
        "sis/patient_vitals.parquet",
        "jedna minuta",
        "SIS: parametry zyciowe co 1 min (format szeroki).",
    ),
    (
        "sis_observations",
        "sis/patient_observations.parquet",
        "jedna minuta",
        "SIS: pomiary inwazyjne co 1 min (format szeroki).",
    ),
    (
        "sis_ventilator",
        "sis/patient_ventilator.parquet",
        "jedna minuta",
        "SIS: respirator i anestetyk wziewny co 1 min. Agent = S/D/I/N.",
    ),
    (
        "sis_medication",
        "sis/patient_medication.parquet",
        "jedno podanie",
        "SIS: leki srodoperacyjne. End_time => wlew.",
    ),
    (
        "sis_input_output",
        "sis/patient_input_output.parquet",
        "jedno zdarzenie",
        "SIS: plyny wejscie/wyjscie.",
    ),
    ("sis_labs", "sis/patient_labs.parquet", "jeden wynik", "SIS: badania laboratoryjne."),
    (
        "sis_a_line",
        "sis/patient_a_line.parquet",
        "jedna linia tetnicza",
        "SIS: czas, miejsce i strona zalozenia linii tetniczej.",
    ),
    (
        "sis_procedure_events",
        "sis/patient_procedure_events.parquet",
        "jedno zdarzenie",
        "SIS: zdarzenia srodoperacyjne.",
    ),
]

HERE = pathlib.Path(__file__).resolve().parent
GLOSS = yaml.safe_load((HERE / "glossary.yaml").read_text()) or {}
GCOL, GPAR = GLOSS.get("columns") or {}, GLOSS.get("parameters") or {}

con = duckdb.connect()
con.execute("SET memory_limit='8GB'")

# --- Ochrona przed wyniesieniem tresci rekordow ---------------------------------
# Zbior MOVER jest objety DUA zakazujacym redystrybucji danych. Katalog opisuje
# STRUKTURE, wiec nie wolno mu wpisac zadnej wartosci pochodzacej z rekordu pacjenta.
# Decyduje KLASYFIKACJA kolumny, nie jej licznosc - kolumna z notatkami klinicznymi
# potrafi miec malo unikalnych wartosci i przejsc przez prog licznosciowy.

ID_RE = re.compile(
    r"(^|_)(pid|log_id|mrn|pat_id|or_case_id|csn|account_id|fsd_id|"
    r"inpatient_data_id|flo_meas_id|medication_id|source_key|"
    r"or_link_csn|pat_enc_csn_id)$",
    re.I,
)
TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]|^\d{1,2}/\d{1,2}/\d{2,4}")
NUM_RE = re.compile(r"^-?\d+(\.\d+)?$")
MAX_VALUE_LEN = 40  # dluzsze = tekst swobodny
MAX_VALUE_WORDS = 8


def classify(cname, sample):
    """id | timestamp | numeric | free_text | vocabulary"""
    if ID_RE.search(cname or ""):
        return "id"
    vals = [str(v) for v, _ in sample if v is not None and str(v) != ""]
    if not vals:
        return "vocabulary"
    if any(len(v) > MAX_VALUE_LEN or len(v.split()) > MAX_VALUE_WORDS for v in vals):
        return "free_text"

    def hit(rx):
        return sum(1 for v in vals if rx.match(v)) / len(vals)

    if hit(TS_RE) > 0.5:
        return "timestamp"
    if hit(NUM_RE) > 0.8:
        return "numeric"
    return "vocabulary"


def numeric_summary(src, q):
    r = con.execute(
        f"SELECT min(TRY_CAST({q} AS DOUBLE)), quantile_cont(TRY_CAST({q} AS DOUBLE), 0.5), "
        f"max(TRY_CAST({q} AS DOUBLE)) FROM {src}"
    ).fetchone()
    return None if r[0] is None else {"min": float(r[0]), "median": float(r[1]), "max": float(r[2])}


def stats(name, glob, grain, desc):
    files = sorted(P.glob(glob))
    if not files:
        return None
    src = f"read_parquet('{P}/{glob}')"
    nrows = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    size = sum(f.stat().st_size for f in files)
    cols = con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
    out_cols = []
    for cname, ctype, *_ in cols:
        q = f'"{cname}"'
        exact = nrows <= 5_000_000
        dexpr = f"count(DISTINCT {q})" if exact else f"least(approx_count_distinct({q}), {nrows})"
        nulls, ndist = con.execute(f"SELECT count(*) - count({q}), {dexpr} FROM {src}").fetchone()
        c = {
            "name": cname,
            "type": ctype,
            "null_pct": round(100 * nulls / nrows, 2) if nrows else None,
            ("distinct" if exact else "distinct_approx"): int(ndist),
        }
        if ctype in ("DOUBLE", "BIGINT", "INTEGER", "TIMESTAMP", "DATE"):
            lo, hi = con.execute(f"SELECT min({q}), max({q}) FROM {src}").fetchone()
            trim = (lambda x: str(x)[:7]) if ctype in ("TIMESTAMP", "DATE") else str
            c["min"], c["max"] = (
                trim(lo) if lo is not None else None,
                trim(hi) if hi is not None else None,
            )
        if ctype == "VARCHAR" and 0 < ndist <= 6000:
            sample = con.execute(
                f"SELECT {q} v, count(*) n FROM {src} WHERE {q} IS NOT NULL "
                f"GROUP BY 1 ORDER BY n DESC LIMIT 25"
            ).fetchall()
            kind = classify(cname, sample)
            c["kind"] = kind
            if kind == "vocabulary":
                lim = 25 if ndist <= 60 else 15
                c["values" if ndist <= 60 else "top_values"] = [
                    {"v": str(v), "n": int(n)} for v, n in sample[:lim]
                ]
            elif kind == "numeric":
                ns = numeric_summary(src, q)
                if ns:
                    c["numeric_summary"] = ns
            elif kind == "timestamp":
                r = con.execute(f"SELECT min({q}), max({q}) FROM {src}").fetchone()
                c["range_month"] = [str(x)[:7] for x in r if x is not None]
            # 'id' i 'free_text' -> zadnych wartosci
        m = GCOL.get(f"{name}.{cname}")
        if m:
            c["meaning"] = m
        if cname in ("FLO_MEAS_NAME", "FLO_DISPLAY_NAME"):
            # pelne slownictwo - to jest klucz do tabel w formacie dlugim
            rows = con.execute(
                f"SELECT {q} v, count(*) n, count(DISTINCT LOG_ID) ops, any_value(UNITS) u, "
                f"round(median(meas_num), 2) med FROM {src} WHERE {q} IS NOT NULL "
                f"GROUP BY 1 ORDER BY n DESC"
            ).fetchall()
            c.pop("values", None)
            c.pop("top_values", None)
            voc = []
            for v, n, ops, u, med in rows:
                e = {"v": str(v), "n": int(n), "ops": int(ops)}
                # UNITS bywa skazony tekstem z notatki (17 wierszy na 221 mln) - nie wypisuj
                if u and len(str(u)) <= 20 and len(str(u).split()) <= 3:
                    e["units"] = str(u)
                if med is not None:
                    e["median"] = float(med)
                g = GPAR.get(str(v))
                if isinstance(g, dict):
                    e.update({k: str(x).strip() for k, x in g.items()})
                elif g:
                    e["meaning"] = str(g)
                voc.append(e)
            c["vocabulary_complete"] = True
            c["vocabulary"] = voc
        out_cols.append(c)
    return {
        "name": name,
        "path": glob,
        "files": len(files),
        "rows": nrows,
        "size_mb": round(size / 1e6, 1),
        "grain": grain,
        "description": desc,
        "columns": out_cols,
    }


def main():
    doc = {
        "dataset": "MOVER (Medical Informatics Operating Room Vitals and Events Repository)",
        "source": "UC Irvine Medical Center, https://mover.ics.uci.edu/",
        "root": str(ROOT),
        "format": "Apache Parquet + ZSTD",
        "generated": time.strftime("%Y-%m-%d %H:%M"),
        "engine_hint": "duckdb: SELECT * FROM read_parquet('<root>/parquet/<path>')",
        "tables": [],
    }
    for t in TABLES:
        print(f"  {t[0]} ...", flush=True)
        s = stats(*t)
        if s:
            doc["tables"].append(s)
        else:
            print(f"    POMINIETO (brak plikow: {t[1]})")

    out = ROOT / "catalog.yaml"
    out.write_text(yaml.safe_dump(doc, allow_unicode=True, sort_keys=False, width=100))
    print(f"\nzapisano {out} ({out.stat().st_size / 1024:.0f} KB), tabel: {len(doc['tables'])}")


if __name__ == "__main__":
    main()
