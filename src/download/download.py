#!/usr/bin/env python3
"""Pobiera MOVER z mover-download.ics.uci.edu. Wznawialny, weryfikuje md5. Tylko stdlib.

Poswiadczenia (NIGDY w kodzie):
    ~/.netrc:  machine mover-download.ics.uci.edu login <user> password <pass>
    albo:      export MOVER_USER=... MOVER_PASS=...

Uzycie:
    python3 download.py --dest ./raw --set emr        # tabele EHR, ~30 GB
    python3 download.py --dest ./raw --set waves      # waveformy v2, ~434 GB
    python3 download.py --dest ./raw --set all
    python3 download.py --dest ./raw --list           # co jest na serwerze
"""

import argparse
import base64
import hashlib
import netrc
import os
import pathlib
import re
import sys
import time
import urllib.error
import urllib.request

HOST = "mover-download.ics.uci.edu"
BASE = f"https://{HOST}"

# Wersje _v2 (2024-04) ZASTEPUJA oryginalne waveformy - te bez _v2 mialy bledne wartosci gain.
SETS = {
    "emr": [
        "EPIC_EMR.tar.gz",
        "sis_emr.tar.gz",
        "Epic_flowsheets_cleaned.tar.gz",
        "EPIC_patient_measurments.tar.gz",
        "EPIC_MRN_PAT_ID.csv",
        "README.tar.gz",
    ],
    "waves": [
        "sis_wave_v2.tar.gz",
        "epic_wave_1_v2.tar.gz",
        "epic_wave_2_v2.tar.gz",
        "epic_wave_3_v2.tar.gz",
    ],
}
SETS["all"] = SETS["emr"] + SETS["waves"]


def credentials():
    u, p = os.environ.get("MOVER_USER"), os.environ.get("MOVER_PASS")
    if u and p:
        return u, p
    try:
        auth = netrc.netrc().authenticators(HOST)
        if auth:
            return auth[0], auth[2]
    except (FileNotFoundError, netrc.NetrcParseError):
        pass
    sys.exit(
        f"Brak poswiadczen. Ustaw MOVER_USER/MOVER_PASS albo wpis w ~/.netrc dla {HOST}.\n"
        f"Dostep przyznaje UCI po podpisaniu DUA: https://mover.ics.uci.edu/download.html"
    )


def opener(user, password):
    tok = base64.b64encode(f"{user}:{password}".encode()).decode()
    o = urllib.request.build_opener()
    o.addheaders = [("Authorization", f"Basic {tok}")]
    return o


def fetch_text(o, path):
    with o.open(f"{BASE}/{path}", timeout=60) as r:
        return r.read().decode("utf-8", "replace")


def remote_size(o, name):
    req = urllib.request.Request(f"{BASE}/{name}", method="HEAD")
    with o.open(req, timeout=60) as r:
        return int(r.headers.get("Content-Length", 0))


def expected_md5(o, name):
    """Per-plikowe md5sum_<nazwa>.txt. UWAGA: zbiorczy all_md5sum_listing.txt jest NIEAKTUALNY
    (powstal przed aktualizacja README z 2024-05 i nie zawiera wpisow _v2)."""
    try:
        return fetch_text(o, f"md5sum_{name}.txt").split()[0]
    except urllib.error.HTTPError:
        return None


def download(o, name, dest, retries=30):
    out = dest / name
    total = remote_size(o, name)
    for attempt in range(retries):
        have = out.stat().st_size if out.exists() else 0
        if have == total:
            return out
        if have > total:
            out.unlink()
            have = 0
        req = urllib.request.Request(f"{BASE}/{name}")
        if have:
            req.add_header("Range", f"bytes={have}-")
        try:
            with o.open(req, timeout=120) as r, open(out, "ab" if have else "wb") as fh:
                t0, last = time.time(), have
                while chunk := r.read(1 << 22):
                    fh.write(chunk)
                    have += len(chunk)
                    if time.time() - t0 > 5:
                        speed = (have - last) / (time.time() - t0) / 1e6
                        pct = 100 * have / total if total else 0
                        print(
                            f"\r  {name}: {have / 1e9:.2f}/{total / 1e9:.2f} GB "
                            f"({pct:.1f}%) {speed:.0f} MB/s",
                            end="",
                            flush=True,
                        )
                        t0, last = time.time(), have
            print()
        except (urllib.error.URLError, TimeoutError, ConnectionError) as e:
            print(f"\n  przerwane ({e}), wznawiam za 15 s [{attempt + 1}/{retries}]")
            time.sleep(15)
    return out


def verify(path, want):
    if not want:
        return None
    h = hashlib.md5()
    with open(path, "rb") as fh:
        while chunk := fh.read(1 << 22):
            h.update(chunk)
    return h.hexdigest() == want


def main():
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    ap.add_argument("--dest", default="./raw", type=pathlib.Path)
    ap.add_argument("--set", choices=sorted(SETS), default="emr")
    ap.add_argument("--list", action="store_true", help="wypisz zawartosc serwera i wyjdz")
    a = ap.parse_args()

    o = opener(*credentials())
    if a.list:
        idx = fetch_text(o, "")
        for f in sorted(set(re.findall(r'href="([^"?/][^"]*)"', idx))):
            try:
                print(f"{remote_size(o, f) / 1e9:9.2f} GB  {f}")
            except urllib.error.HTTPError:
                print(f"{'?':>9}     {f}")
        return

    a.dest.mkdir(parents=True, exist_ok=True)
    for name in SETS[a.set]:
        print(f"[{time.strftime('%H:%M:%S')}] {name}")
        path = download(o, name, a.dest)
        ok = verify(path, expected_md5(o, name))
        print(f"  md5: {'OK' if ok else ('BRAK SUMY' if ok is None else 'NIEZGODNA!')}")
        if ok is False:
            sys.exit(f"md5 niezgodne dla {name} - plik uszkodzony, usun go i powtorz")


if __name__ == "__main__":
    main()
