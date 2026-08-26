# mover-utils

Narzędzia do pracy ze zbiorem **MOVER** (Medical Informatics Operating Room Vitals and Events
Repository) z UC Irvine Medical Center: pobieranie, konwersja do Parquet i **udokumentowany schemat**.

> **To repozytorium nie zawiera żadnych danych pacjentów.** Dostęp do MOVER przyznaje UCI po
> podpisaniu Data Usage Agreement: <https://mover.ics.uci.edu/download.html>.
> Projekt niezależny, niezwiązany z UC Irvine.

## Po co to jest

MOVER rozpakowuje się do **666 GB CSV-ek**, w tym pojedynczy plik ma 171,5 GB. Rozpakowanie
całości jest niepraktyczne, a sam zbiór ma sporo pułapek, które cicho psują analizy — masa ciała
w uncjach, ciśnienia zapisane jako tekst `"107/58"`, temperatura w Fahrenheitach, kolumna faz,
która nie oznacza czasu, i pliki bez nagłówka.

Ten zestaw:

1. **pobiera** zbiór (wznawialnie, z weryfikacją md5),
2. **konwertuje** go strumieniowo do Parquet+ZSTD — **666 GB → 3,0 GB**, nic nie ląduje na dysku
   w postaci rozpakowanej,
3. **opisuje** schemat na tyle dokładnie, żeby człowiek albo agent mógł pisać zapytania bez
   otwierania plików danych.

## Szybki start

```bash
pip install duckdb pyarrow pyyaml

# 1. poswiadczenia (nigdy w kodzie)
export MOVER_USER=... MOVER_PASS=...        # albo wpis w ~/.netrc

# 2. pobranie tabel EHR (~30 GB spakowane)
python3 src/download/download.py --dest /data/mover/raw --set emr

# 3. konwersja do Parquet
export MOVER_ROOT=/data/mover
python3 src/convert-to-parquet/build.py all

# 4. odswiezenie katalogu schematu
python3 src/convert-to-parquet/catalog.py
```

Waveformy (433,8 GB) pobiera się osobno: `--set waves`. Wersje bez `_v2` są **wycofane** —
miały błędne wartości `gain`.

## Co zawierają opisy (i czego nie zawierają)

`src/descriptions/` opisuje **strukturę** zbioru, nie jego zawartość:

- **jest:** nazwy tabel i kolumn, typy, liczba wierszy, odsetek wartości pustych, liczności
  unikatów, słowniki wartości kontrolowanych (np. 11 typów znieczulenia), pełny słownik 124
  parametrów śródoperacyjnych z medianami, zakresy dat przycięte do miesiąca;
- **nie ma:** żadnej wartości pochodzącej z rekordu pacjenta — identyfikatorów przypadków,
  znaczników czasu zabiegów, notatek klinicznych, tekstu swobodnego.

Pilnuje tego klasyfikator w `catalog.py`, który dla kolumn typu `id`, `timestamp` i `free_text`
nie wypisuje żadnej wartości — decyduje kształt kolumny, nie jej liczność. Kolumna z notatkami
lekarskimi ma mało unikalnych wartości i przeszłaby przez próg licznościowy, dlatego samo
ograniczanie liczby unikatów nie wystarcza. Zabezpieczenie ma testy regresyjne
(`tests/test_catalog_sanitization.py`) i osobny job w CI.

Dostęp do samych danych wymaga podpisania DUA z UC Irvine — to repozytorium go nie zastępuje
i niczego z niego nie udostępnia.

## Zawartość

```
src/
├── download/            pobieranie z serwera UCI (tylko stdlib, wznawialne, md5)
├── convert-to-parquet/  strumieniowa konwersja .tar.gz -> Parquet+ZSTD
│   ├── build.py           pipeline: gzcat -> tar -> duckdb -> Parquet
│   ├── to_parquet.py      worker duckdb czytajacy /dev/stdin
│   ├── catalog.py         generator catalog.yaml z gotowych Parquetow
│   └── glossary.yaml      RECZNIE utrzymywane znaczenia kolumn i parametrow
└── descriptions/
    ├── SCHEMA.md          semantyka, zlaczenia, 13 pulapek, przetestowane zapytania
    ├── catalog.yaml       struktura: 20 tabel, 184 kolumny, pelne slowniki wartosci
    └── glossary.yaml      kopia slownika znaczen
```

## Jak działa konwersja

```
gzcat (3,6 GB/s) → tarfile(mode='r|') w Pythonie → duckdb czyta /dev/stdin → Parquet+ZSTD
                    ↑ tylko przepompowanie bajtów, zero parsowania
```

Python nie parsuje CSV — robi to duckdb w C++. Python zajmuje się wyłącznie rozpakowaniem
kontenera tar i przepchnięciem bajtów do potoku. Filtr (okno znieczulenia ±15 min) jest
strumieniowy: plik 171,5 GB przechodzi przy limicie pamięci 5 GB bez zrzutów na dysk.

Dwie rzeczy warte uwagi przy modyfikacji:

- **Pliki `*_FLOWSHEETSB_partN.csv` nie mają nagłówka** — ma go tylko `part0`. To kawałki jednego
  CSV pociętego przez `split`. `build.py` wykrywa to, podglądając pierwsze bajty pliku.
- **Zapytanie `flow` ma JOIN z kohortą** i potrafi wyczerpać pamięć na największej części (52 GB):
  duckdb nie umie oszacować liczby wierszy przychodzących z `/dev/stdin` i buduje tablicę
  haszującą po stronie CSV. Stąd `DUCK_MEM=11GB` dla tego przypadku.

## Najczęstsze pułapki

Pełna lista w [`src/descriptions/SCHEMA.md`](src/descriptions/SCHEMA.md). Trzy najkosztowniejsze:

| pułapka | skutek |
|---|---|
| Analizator gazów raportuje **wszystkie** kanały co minutę, także nieużywane | `WHERE ... ILIKE '%DESFLURANE%'` daje 53 511 operacji zamiast 1 877 — **28× za dużo**. Trzeba `HAVING max(meas_num) > 0.1` |
| `RECORD_TYPE` (PRE-OP/INTRA-OP/POST-OP) **nie oznacza czasu**, tylko relację do danego wpisu operacyjnego | odczyty sewofluranu oznaczone `PRE-OP`; filtrować po czasie i `LOG_ID` |
| Ciśnienia tętnicze to **tekst** `"107/58"` | `TRY_CAST(... AS DOUBLE)` daje NULL; osobno numeryczne jest tylko MAP |

## Licencja

MIT — patrz [LICENSE](LICENSE). Dotyczy wyłącznie kodu i dokumentacji schematu; dane MOVER
podlegają osobnemu DUA z UC Irvine.

## Cytowanie zbioru

Samad M. et al., *Medical Informatics Operating Room Vitals and Events Repository (MOVER):
a public-access operating room database*, JAMIA Open 6(4), 2023.
<https://doi.org/10.1093/jamiaopen/ooad084>
