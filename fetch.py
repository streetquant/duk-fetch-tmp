#!/usr/bin/env python3
"""Fetch Dukascopy 1m/15m bid+ask candles and build notebook-ready CSVs."""
import concurrent.futures as cf
import datetime as dt
import lzma
import os
import struct
import sys
import time

import requests

BASE = "https://datafeed.dukascopy.com/datafeed"
OUT = "out"
SYMS = ["EURUSD", "GBPUSD", "XAUUSD"]
START = dt.date(2024, 1, 2)
END = dt.date(2024, 4, 30)  # inclusive

os.makedirs(OUT, exist_ok=True)
os.makedirs("raw", exist_ok=True)


def days():
    d = START
    while d <= END:
        if d.weekday() < 5:
            yield d
        d += dt.timedelta(days=1)


def url(sym, d, side, tf):
    return f"{BASE}/{sym}/{d.year}/{d.month - 1:02d}/{d.day:02d}/{side}_candles_min_{tf}.bi5"


S = requests.Session()
S.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
                  "Accept": "*/*", "Referer": "https://www.dukascopy.com/"})


def fetch(job):
    sym, d, side, tf = job
    path = f"raw/{sym}_{tf}_{side}_{d:%Y%m%d}.bi5"
    if os.path.exists(path) and os.path.getsize(path) > 0:
        return path, 0
    u = url(sym, d, side, tf)
    last = None
    for attempt in range(5):
        try:
            r = S.get(u, timeout=30)
            if r.status_code == 200 and len(r.content) > 0:
                open(path, "wb").write(r.content)
                return path, 0
            last = r.status_code
            if r.status_code == 404:
                return path, 2
        except Exception as e:
            last = type(e).__name__
        time.sleep(0.5 * (attempt + 1))
    return path, 1


def build_df(path, d):
    raw = open(path, "rb").read()
    try:
        dec = lzma.decompress(raw)
    except lzma.LZMAError:
        return None
    if len(dec) % 24:
        return None
    rows = []
    for i in range(len(dec) // 24):
        t, o, c, lo, hi, v = struct.unpack_from(">I4If", dec, i * 24)
        ts = dt.datetime(d.year, d.month, d.day) + dt.timedelta(seconds=t)
        rows.append((ts, o, hi, lo, c, v))
    return rows


def main():
    jobs = [(s, d, side, tf) for s in SYMS for d in days() for side in ("BID", "ASK") for tf in ("1", "15")]
    print("jobs", len(jobs), flush=True)
    bad = []
    with cf.ThreadPoolExecutor(max_workers=16) as ex:
        for path, status in ex.map(fetch, jobs):
            if status == 1:
                bad.append(path)
    print("hard failures", len(bad), bad[:8], flush=True)
    if len(bad) > len(jobs) * 0.05:
        sys.exit("too many failures")

    summary = {}
    for sym in SYMS:
        for tf in ("1", "15"):
            for side in ("BID", "ASK"):
                out_rows = []
                for d in days():
                    p = f"raw/{sym}_{tf}_{side}_{d:%Y%m%d}.bi5"
                    if not os.path.exists(p):
                        continue
                    rr = build_df(p, d)
                    if rr:
                        out_rows.extend(rr)
                out = os.path.join(OUT, f"{sym}_{tf}m_{side}.csv")
                with open(out, "w") as f:
                    f.write("Gmt time,Open,High,Low,Close,Volume\n")
                    for ts, o, h, lo, c, v in out_rows:
                        f.write(f"{ts:%d.%m.%Y %H:%M:%S}.000,{o},{h},{lo},{c},{v:.4f}\n")
                summary[f"{sym}_{tf}m_{side}"] = len(out_rows)
                print(sym, tf, side, len(out_rows), flush=True)
    import json
    json.dump(summary, open("out/summary.json", "w"), indent=1)


if __name__ == "__main__":
    main()
