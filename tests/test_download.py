"""Skrypt pobierania nie moze zawierac poswiadczen ani proponowac wycofanych plikow."""

import importlib.util
import pathlib
import sys

SRC = pathlib.Path(__file__).resolve().parent.parent / "src" / "download"


def load():
    spec = importlib.util.spec_from_file_location("dl", SRC / "download.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules["dl"] = mod
    spec.loader.exec_module(mod)
    return mod


dl = load()


def test_zestaw_waveformow_uzywa_wylacznie_wersji_v2():
    """Pliki bez _v2 sa wycofane - mialy bledne wartosci gain (README MOVER, 2024-05)."""
    assert dl.SETS["waves"]
    for name in dl.SETS["waves"]:
        assert "_v2" in name, f"{name} to wycofana wersja waveformow"


def test_zestaw_emr_zawiera_obie_kohorty():
    emr = dl.SETS["emr"]
    assert any("EPIC_EMR" in f for f in emr)
    assert any("sis_emr" in f for f in emr)


def test_all_to_suma_zestawow():
    assert set(dl.SETS["all"]) == set(dl.SETS["emr"]) | set(dl.SETS["waves"])


def test_poswiadczenia_wylacznie_ze_srodowiska_albo_netrc():
    src = (SRC / "download.py").read_text()
    assert "MOVER_USER" in src
    assert "netrc" in src


def test_md5_bierzemy_z_plikow_per_plik():
    """Zbiorczy all_md5sum_listing.txt na serwerze jest nieaktualny - brak w nim wpisow _v2."""
    src = (SRC / "download.py").read_text()
    assert "md5sum_{name}.txt" in src
