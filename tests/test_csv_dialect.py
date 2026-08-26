"""Testy logiki pipeline'u - nie wymagaja danych MOVER."""

import importlib.util
import pathlib
import sys

import pytest

SRC = pathlib.Path(__file__).resolve().parent.parent / "src" / "convert-to-parquet"


def load(name):
    spec = importlib.util.spec_from_file_location(name, SRC / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


build = load("build")


def test_src_z_naglowkiem_nie_podaje_nazw_kolumn():
    s = build.src(True)
    assert "header=true" in s
    assert "names=" not in s


def test_src_bez_naglowka_podaje_wszystkie_27_kolumn():
    """Czesci *_FLOWSHEETSB_partN.csv nie maja naglowka - kolumny trzeba podac jawnie."""
    s = build.src(False, build.MEAS_COLS)
    assert "header=false" in s
    assert "names=[" in s
    for col in ("LOG_ID", "RECORDED_TIME", "AN_START_DATETIME", "MEAS_VALUE"):
        assert f"'{col}'" in s
    assert len(build.MEAS_COLS) == 27


def test_src_zawsze_wylacza_sniffowanie_dialektu():
    """duckdb nie potrafi wykryc dialektu z /dev/stdin - musi dostac go jawnie."""
    for s in (build.src(True), build.src(False, build.MEAS_COLS)):
        assert "delim=','" in s
        assert r"nullstr='\N'" in s  # \N to marker NULL w eksportach MOVER
        assert "compression='none'" in s


@pytest.mark.parametrize(
    "line,expected",
    [
        ('"OR_CASE_ID","LOG_ID","PAT_ID"', True),
        ("OR_CASE_ID,LOG_ID,PAT_ID", True),  # plik 2_ jest bez cudzyslowow
        ('"ea7749db","2caacd6f","6d7486ce"', False),  # wiersz danych, nie naglowek
        ("", False),
    ],
)
def test_wykrywanie_naglowka(line, expected):
    got = line.replace('"', "").upper().startswith("OR_CASE_ID")
    assert got is expected


def test_okno_znieczulenia_ma_margines():
    """Margines +/-15 min obejmuje indukcje i wybudzanie."""
    assert "INTERVAL 15 MINUTE" in build.MEAS("X")
    assert "INTERVAL 15 MINUTE" in build.FLOW("X")


def test_clean_zamienia_spacje_w_nazwach_plikow():
    assert build.clean("patient_procedure events.csv") == "patient_procedure_events"
