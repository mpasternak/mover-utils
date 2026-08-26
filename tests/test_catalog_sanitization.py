"""MOVER jest objety DUA zakazujacym redystrybucji danych.

Katalog opisuje STRUKTURE i nie wolno mu wypisac zadnej wartosci pochodzacej
z rekordu pacjenta. Te testy pilnuja klasyfikatora, ktory o tym decyduje.

Wszystkie napisy testowe sa SYNTETYCZNE - odtwarzaja ksztalt problematycznych
wartosci (dlugosc, liczba slow, format), a nie ich tresc.
"""

import contextlib
import importlib.util
import pathlib
import sys

import pytest

SRC = pathlib.Path(__file__).resolve().parent.parent / "src" / "convert-to-parquet"


@pytest.fixture(scope="module")
def catalog():
    pytest.importorskip("duckdb")
    pytest.importorskip("yaml")
    spec = importlib.util.spec_from_file_location("catalog_mod", SRC / "catalog.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["catalog_mod"] = mod
    # catalog.py generuje katalog przy imporcie; bez danych konczy sie SystemExit,
    # a nam wystarcza zdefiniowane w nim funkcje.
    with contextlib.suppress(SystemExit):
        spec.loader.exec_module(mod)
    return mod


def sample(*vals):
    return [(v, 1) for v in vals]


@pytest.mark.parametrize("col", ["PID", "LOG_ID", "MRN", "PAT_ID", "OR_CASE_ID", "FSD_ID"])
def test_identyfikatory_nigdy_nie_trafiaja_do_katalogu(catalog, col):
    assert catalog.classify(col, sample("0123456789abcdef")) == "id"


def test_narracja_kliniczna_jest_wyciszana(catalog):
    """Kolumny z notatkami maja malo unikalnych wartosci i przechodza prog licznosciowy."""
    note = "lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor"
    assert catalog.classify("NOTE_TEXT", sample(note)) == "free_text"


def test_narracja_wepchnieta_w_kolumne_units(catalog):
    """Regresja: 17 wierszy na 221 mln ma tekst notatki w UNITS - przecinek przesunal kolumny.

    Klasyfikator patrzy na ksztalt wartosci, nie na nazwe kolumny, wiec lapie to
    mimo ze UNITS normalnie zawiera '%' albo 'mmHg'.
    """
    spill = "alpha bravo charlie delta echo foxtrot golf hotel india juliett kilo"
    assert catalog.classify("UNITS", sample(spill)) == "free_text"


def test_slownik_kontrolowany_przechodzi(catalog):
    assert catalog.classify("anes_type", sample("General", "Regional", "Epidural")) == "vocabulary"
    assert catalog.classify("UNITS", sample("%", "mmHg", "L/min")) == "vocabulary"


def test_kolumny_liczbowe_daja_podsumowanie_a_nie_liste_wartosci(catalog):
    assert catalog.classify("HRe", sample("72", "85", "90")) == "numeric"


def test_znaczniki_czasu_rozpoznane(catalog):
    assert catalog.classify("PlacementTime", sample("2018-02-25 08:45:00")) == "timestamp"
    assert catalog.classify("ORDERING_DATE", sample("12/20/18 11:20")) == "timestamp"


def test_jedno_dlugie_zdanie_dyskwalifikuje_cala_kolumne(catalog):
    """Wystarczy jedna wartosc z narracja, zeby wyciszyc kolumne - nie wiekszosc."""
    long_one = "alpha bravo charlie delta echo foxtrot golf hotel india juliett"
    assert catalog.classify("UNITS", sample("%", "mmHg", long_one)) == "free_text"


def test_dlugosc_i_liczba_slow_to_dwa_niezalezne_progi(catalog):
    """Dluga pojedyncza etykieta i krotkie zdanie - oba maja byc wyciszone."""
    assert catalog.classify("x", sample("a" * 60)) == "free_text"
    assert catalog.classify("x", sample("a b c d e f g h i")) == "free_text"
