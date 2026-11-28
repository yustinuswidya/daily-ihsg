"""Ambil data harga saham IDX30 dari Yahoo Finance (yfinance).

Pemakaian:
    pip install yfinance pandas
    python idx30_fetch.py                      # 1 tahun terakhir, interval harian
    python idx30_fetch.py --period 5y          # 5 tahun
    python idx30_fetch.py --start 2024-01-01 --end 2024-12-31
"""
import argparse
from pathlib import Path

import pandas as pd
import yfinance as yf

# Konstituen IDX30 (kode BEI). Daftar ini direvisi BEI tiap Februari & Agustus,
# jadi cek dan sesuaikan dengan pengumuman terbaru di idx.co.id.
IDX30_TICKERS = [
    "ADRO", "AKRA", "AMMN", "AMRT", "ANTM", "ASII", "BBCA", "BBNI", "BBRI", "BMRI",
    "BRIS", "BRPT", "CPIN", "EXCL", "GOTO", "ICBP", "INCO", "INDF", "INKP", "ISAT",
    "KLBF", "MBMA", "MDKA", "MEDC", "PGAS", "PTBA", "SMGR", "TLKM", "UNTR", "UNVR",
]


def to_yahoo_symbols(tickers):
    """Saham BEI di Yahoo Finance memakai akhiran .JK"""
    return [f"{t}.JK" for t in tickers]


def fetch_prices(tickers=IDX30_TICKERS, period="1y", start=None, end=None, interval="1d"):
    """Download OHLCV semua ticker sekaligus, kembalikan DataFrame format long."""
    symbols = to_yahoo_symbols(tickers)
    kwargs = dict(interval=interval, auto_adjust=False, group_by="ticker",
                  threads=True, progress=False)
    if start:
        kwargs.update(start=start, end=end)
    else:
        kwargs.update(period=period)

    raw = yf.download(symbols, **kwargs)
    if raw.empty:
        raise RuntimeError("Yahoo Finance tidak mengembalikan data.")

    frames = []
    for sym in symbols:
        if sym not in raw.columns.get_level_values(0):
            print(f"[WARN] {sym}: tidak ada di hasil download")
            continue
        df = raw[sym].dropna(how="all").copy()
        if df.empty:
            print(f"[WARN] {sym}: data kosong")
            continue
        df.insert(0, "ticker", sym.removesuffix(".JK"))
        df.index.name = "date"
        frames.append(df.reset_index())

    result = pd.concat(frames, ignore_index=True)
    result.columns = [c.lower().replace(" ", "_") for c in result.columns]
    return result


def main():
    parser = argparse.ArgumentParser(description="Ambil data saham IDX30")
    parser.add_argument("--period", default="1y", help="mis. 1mo, 6mo, 1y, 5y, max")
    parser.add_argument("--start", help="YYYY-MM-DD (menggantikan --period)")
    parser.add_argument("--end", help="YYYY-MM-DD")
    parser.add_argument("--interval", default="1d", help="1d, 1wk, 1mo")
    parser.add_argument("--out", default="output/idx30_prices.csv")
    args = parser.parse_args()

    df = fetch_prices(period=args.period, start=args.start, end=args.end,
                      interval=args.interval)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out, index=False)

    print(f"Selesai: {df['ticker'].nunique()} saham, {len(df)} baris -> {out}")
    print(df.tail())


if __name__ == "__main__":
    main()
