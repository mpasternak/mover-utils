# MOVER — przewodnik po zbiorze

Dane operacyjne z UC Irvine Medical Center: 2017-11 → 2023-08, EHR + zapis śródoperacyjny.
Wersja przetworzona: **Parquet + ZSTD, 3,0 GB** (z 666,5 GB CSV).

- Struktura maszynowa: `catalog.yaml` — tabele, kolumny, typy, liczności, słowniki wartości. **Generowany** przez `tools/catalog.py`, nie edytować ręcznie.
- Ten plik: semantyka i pułapki, których katalog nie widzi.

```sql
-- wszystko czyta się bez ładowania i bez bazy:
SELECT * FROM read_parquet('/Volumes/SSD/MOVER/parquet/cohort.parquet') LIMIT 10;
```
Środowisko: `/Volumes/SSD/MOVER/.venv/bin/python` (duckdb, pyarrow, pyyaml).

## Układ katalogów

```
/Volumes/SSD/MOVER/
├── catalog.yaml                     ← struktura, generowana
├── SCHEMA.md                        ← ten plik
├── parquet/                3,0 GB   ← TU PRACUJESZ
│   ├── cohort.parquet               64 354 operacji, 1 wiersz = 1 operacja
│   ├── epic/                        8 tabel EHR (leki, laby, kody, historia, linie…)
│   ├── sis/                         9 tabel starszego systemu SIS
│   ├── intraop_measurements/        221 458 253 pomiarów, 19 plików ← GŁÓWNY zapis śródoperacyjny
│   └── intraop_flowsheets/          219 157 099 pomiarów, 19 plików ← drugi, uboższy eksport
├── raw/                   29,7 GB   ← oryginalne .tar.gz, md5 zweryfikowane
├── extracted/sis/EMR/               SIS w CSV (0,5 GB)
├── docs/                            README.txt + waveform_decode.py
└── tools/                           build.py, catalog.py, to_parquet.py
```

## Dwa niezależne światy: EPIC i SIS

To **nie są** dwie wersje tego samego. Inne systemy, inne kohorty, inne jednostki.

|  | EPIC | SIS |
|---|---|---|
| klucz operacji | `LOG_ID` | `PID` |
| klucz pacjenta | `MRN` | brak (PID = operacja) |
| rozmiar | 64 354 operacji | 19 114 operacji |
| format śródoperacyjny | **długi/EAV** — 1 wiersz = 1 pomiar | **szeroki** — 1 wiersz = 1 minuta |
| jednostki | uncje, stopy/cale, °F | metryczne |
| anestetyk wziewny | `intraop_measurements`, param. `…SEVOFLURANE…` | `sis_ventilator.Agent` (S/D/I/N) |
| nazwy leków | apteczne z mocą i postacią (4344) | generyczne (178) |

**Nie da się ich połączyć bez konwersji jednostek.** Nie ma też klucza łączącego pacjenta EPIC↔SIS.

## Złączenia

```sql
-- kohorta + zapis śródoperacyjny (EPIC)
FROM cohort c JOIN intraop_measurements m USING (LOG_ID)

-- kohorta + leki (EPIC)
FROM cohort c JOIN epic_medications x ON x.LOG_ID = c.LOG_ID

-- tabele „per pacjent", nie „per operacja" — łącz po MRN, nie LOG_ID:
--   epic_history, epic_coding      (MRN)
--   epic_labs, epic_lda, epic_visit, epic_medications (mają i LOG_ID, i MRN)

-- SIS: wszystko po PID
FROM sis_information i JOIN sis_vitals v USING (PID)
```

`EPIC_MRN_PAT_ID.csv` w `raw/` to mapowanie `MRN ↔ PAT_ID`, dodane przez autorów z powodu
niespójności identyfikatorów między plikami. Sięgnij po nie, jeśli złączenie po `MRN` gubi rekordy.

## Format długi (EAV) — jak z tego czytać

`intraop_measurements` i `intraop_flowsheets` mają jeden wiersz na pomiar:

```
LOG_ID | FLO_NAME ("Anesthesia Agents") | FLO_MEAS_NAME ("UC ANE R AGENTS SEVOFLURANE")
       | recorded_time | MEAS_VALUE ("1.4") | meas_num (1.4) | UNITS ("%")
```

- `FLO_MEAS_NAME` — **124 unikalne parametry**, nazwa systemowa Epica; to jest kolumna do filtrowania.
- `FLO_DISPLAY_NAME` — nazwa wyświetlana („SEV ET"), krótsza ale mniej jednoznaczna.
- `MEAS_VALUE` — **tekst**, bo w tej samej kolumnie są `96.8`, `Arm L` i `Anesthesia equipment checked`.
- `meas_num` — dodane przeze mnie `TRY_CAST(MEAS_VALUE AS DOUBLE)`; **NULL dla 4,1% wierszy** (wartości nieliczbowe). Do analiz liczbowych używaj `meas_num`, nie `MEAS_VALUE`.
- Rozdzielczość czasowa: **dokładnie 60 s**.

Do postaci szerokiej: `PIVOT` albo `max(meas_num) FILTER (WHERE FLO_MEAS_NAME = '…')` z grupowaniem po `LOG_ID, recorded_time`.

## Pułapki — każda potwierdzona na danych

**1. `meas_num` NULL ≠ brak pomiaru.** 4,1% wierszy to wartości tekstowe (pozycja cewnika, opisy).

**2. Aparat raportuje kanały nieużywane jako 0.** Izofluran i desfluran mają wiersze w >53 tys. operacji, ale **medianę 0,0%** — bo analizator gazów podaje wszystkie kanały co minutę. Żeby wykryć, którym środkiem faktycznie znieczulano:
```sql
HAVING max(meas_num) > 0.1   -- a nie: WHERE FLO_MEAS_NAME ILIKE '%DESFLURANE%'
```
Skala pomyłki: wierszy desfluranu jest w **53 511** operacjach, ale faktycznie prowadzono nim
**1 877** operacji. Naiwny filtr zawyża kohortę **28×**.

**3. Filtr okna znieczulenia jest już zastosowany.** Oba zbiory śródoperacyjne zawierają wyłącznie
`an_start − 15 min … an_stop + 15 min`. Margines 15 min celowo obejmuje indukcję i wybudzanie.
Danych spoza okna **nie ma** — jeśli potrzebujesz całego pobytu, trzeba przefiltrować archiwa na nowo
(`tools/build.py`).

**4. `RECORD_TYPE` (PRE-OP / INTRA-OP / POST-OP) NIE oznacza czasu.** Oznacza relację wpisu do
*danego* wpisu operacyjnego. Ten sam pomiar u pacjenta z kilkoma operacjami występuje pod kilkoma
`LOG_ID` z różnymi `RECORD_TYPE` — dlatego odczyty sewofluranu bywają oznaczone `PRE-OP`.
**Filtruj po czasie i `LOG_ID`, nigdy po `RECORD_TYPE`.**

**5. Duplikaty w `intraop_flowsheets`.** W surowym eksporcie 84% wierszy to kopie tego samego pomiaru
rozmnożone na wszystkie operacje pacjenta. Filtr okna usunął większość — zostało **2 873 614 kluczy**
`(LOG_ID, recorded_time, FLO_DISPLAY_NAME, MEAS_VALUE)` z >1 wystąpieniem (1,3%). Jeśli liczysz
sumy albo częstości, zrób `DISTINCT`. `intraop_measurements` jest bogatszy i czystszy — **domyślnie używaj jego.**

**6. Pokrycie zależy od typu znieczulenia i to jest poprawne.** Ogólne 91,5%, MAC 91,3%, regionalne 95,9%,
ale `Moderate Sedation – by non-anesthesia staff` **0,2%** i `Local` 0,6% — bo tam nie ma aparatu do
znieczulenia, więc nie ma zapisu. Brak danych nie jest tu błędem.

**7. `cohort.LOG_ID` był zduplikowany w źródle** (65 728 wierszy → 64 354 unikalnych). W `cohort.parquet`
jest już zdeduplikowany. Przy własnym czytaniu surowego `patient_information.csv` pamiętaj o `DISTINCT`.

**8. `an_start` jest NULL dla 7311 operacji** (11%). Te operacje nie mają zapisu śródoperacyjnego, bo filtr
okna nie miał się o co oprzeć.

**9. Jednostki EPIC w źródle** (w `cohort.parquet` już przeliczone, ale w `raw/` obowiązują):
`WEIGHT` = **uncje**, `HEIGHT` = tekst `"5' 6"`, `BIRTH_DATE` = **wiek w latach**, ucięty na 90 (HIPAA).
`\N` = NULL (`pandas.read_csv(..., na_values=['\\N'])`).

**10. Leki: `MEDICATION_ID` nie jest stabilnym kluczem** — 619 z 3960 identyfikatorów mapuje na >1 różną
`MEDICATION_NM`. Nie agreguj po ID. I **nie szukaj leków przez `LIKE '%…%'`**: `EPHEDRINE` łapie
`LORATADINE-PSEUDOEPHEDRINE`, `EPINEPHRINE` łapie `NOREPINEPHRINE`. Nie ma RxNorm/ATC/NDC — mapowanie
na standard trzeba zrobić samemu.

**11. Leki: `MAR_ACTION_NM` to nie tylko podania.** Tylko `'Given'` (48,5%) oznacza podanie. `Missed` (6,8%)
to lek **niepodany**; `Rate Verify`, `New Bag`, `Rate Change`, `Stopped` to obsługa wlewu.
Bolus vs wlew rozpoznasz po jednostce: `mg` = bolus, `mcg/kg/min` = wlew.

**12. Anestetyków wziewnych NIE MA w tabeli leków.** Zero trafień na sewofluran/desfluran/izofluran
w 27,96 mln wierszy `epic_medications` — gazy nie idą przez aptekę. Są w `intraop_measurements`
(`FLO_NAME = 'Anesthesia Agents'`) i w `sis_ventilator`.

**13. SIS: `Propofol` i `Propofol  drip` to osobne pozycje** (druga z podwójną spacją), różne jednostki
(`mg` vs `mcg`). Przy wlewie `Dose` to **dawka skumulowana za okno** `Start_time…End_time`, nie szybkość.
178 „leków" SIS zawiera 20 pozycji, które są płynami i preparatami krwi.

## Gotowe zapytania

Wszystkie poniższe zapytania są uruchomione i sprawdzone na tych danych.

```sql
-- Przebieg sewofluranu w jednej operacji
SELECT recorded_time, meas_num AS sevo_et
FROM read_parquet('parquet/intraop_measurements/*.parquet')
WHERE LOG_ID = ? AND FLO_MEAS_NAME = 'UC ANE R AGENTS SEVOFLURANE'
ORDER BY recorded_time;

-- Operacje faktycznie prowadzone desfluranem
SELECT LOG_ID FROM read_parquet('parquet/intraop_measurements/*.parquet')
WHERE FLO_MEAS_NAME ILIKE '%DESFLURANE%'
GROUP BY LOG_ID HAVING max(meas_num) > 0.1;

-- Epizody hipotensji (MAP < 65 mmHg) w znieczuleniu ogólnym
WITH map AS (
  SELECT m.LOG_ID, m.recorded_time, m.meas_num AS map_mmhg
  FROM read_parquet('parquet/intraop_measurements/*.parquet') m
  JOIN read_parquet('parquet/cohort.parquet') c USING (LOG_ID)
  WHERE c.anes_type = 'General' AND m.meas_num BETWEEN 20 AND 200
    AND m.FLO_MEAS_NAME IN ('UC ANE R ARTERIAL LINE MAP - ART','UC ANE R BLOOD PRESSURE - MAP'))
SELECT LOG_ID, count(*) FILTER (map_mmhg < 65) AS minuty_hipotensji, count(*) AS minuty_pomiaru
FROM map GROUP BY LOG_ID;

-- Do postaci szerokiej (jedna minuta = jeden wiersz)
SELECT LOG_ID, recorded_time,
       max(meas_num) FILTER (FLO_MEAS_NAME='UC ANE HEART RATE')            AS hr,
       max(meas_num) FILTER (FLO_MEAS_NAME='UC ANE R PULSE OXIMETRY')      AS spo2,
       max(meas_num) FILTER (FLO_MEAS_NAME='UC ANE R AGENTS SEVOFLURANE')  AS sevo_et,
       max(meas_num) FILTER (FLO_MEAS_NAME='UC ANE R VENT ETCO2')          AS etco2
FROM read_parquet('parquet/intraop_measurements/*.parquet')
WHERE LOG_ID = ? GROUP BY 1,2 ORDER BY 2;
```

## Czego tu nie ma

**Waveformy** — surowe przebiegi EKG, linii tętniczej i pletyzmogramu, 433,8 GB skompresowane
(`sis_wave_v2`, `epic_wave_1..3_v2` na serwerze; wersje bez `_v2` są **wycofane** — miały błędne
`gain`). Nie pobrane świadomie. Serwer wspiera wznawianie:
`https://mover-download.ics.uci.edu/` (HTTP Basic Auth). Dekoder: `docs/waveform_decode.py`
— base64 → int16 LE → `próbka * Gain + Offset`, przy czym dla `GE_ART` i `INVP1` `Gain` z XML
jest błędny i skrypt go nadpisuje (0.25 / 0.01).

Uwaga na rozmiar po rozpakowaniu: archiwa mają 10–28× kompresji, więc 433,8 GB waveformów to
kilka TB CSV. Pracować strumieniowo, nie rozpakowywać.

## Odtworzenie przetwarzania

```bash
cd /Volumes/SSD/MOVER
./.venv/bin/python tools/build.py {emr|sis|flow|meas|all}   # gotowe części są pomijane
./.venv/bin/python tools/catalog.py                          # odświeża catalog.yaml
DUCK_MEM=11GB DUCK_THREADS=8 ./.venv/bin/python tools/build.py flow   # gdy zabraknie pamięci
```

Architektura: `gzcat` (3,6 GB/s) → `tarfile(mode='r|')` w Pythonie (tylko przepompowanie bajtów,
zero parsowania) → duckdb czyta `/dev/stdin` → Parquet. Nic nie jest rozpakowywane na dysk.

Dwie rzeczy, o których trzeba wiedzieć przy modyfikacji:
- **Pliki `*_FLOWSHEETSB_partN.csv` nie mają nagłówka** — ma go tylko `part0`. `build.py` wykrywa to,
  podglądając pierwsze bajty, i podaje nazwy kolumn jawnie.
- **Zapytanie `flow` ma JOIN z kohortą i potrafi wyczerpać pamięć** na największej części (52 GB):
  duckdb nie umie oszacować liczby wierszy z `/dev/stdin` i buduje tablicę haszującą ze strony CSV.
  Stąd `DUCK_MEM=11GB` dla tego przypadku. Zapytanie `meas` nie ma JOIN-a (kolumny `AN_*` są w każdym
  wierszu) i przechodzi plik 171,5 GB przy limicie 5 GB bez spillu.
