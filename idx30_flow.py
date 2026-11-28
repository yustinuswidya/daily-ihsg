"""Prefect flow: ambil data harga IDX30 dari Yahoo Finance."""
from pathlib import Path

import pandas as pd
from prefect import flow, task, get_run_logger
from prefect.artifacts import create_table_artifact

from idx30_fetch import IDX30_TICKERS, fetch_prices


@task(retries=3, retry_delay_seconds=30)
def download_prices(tickers: list[str], period: str, interval: str) -> pd.DataFrame:
    # Yahoo Finance kadang rate-limit/gagal sesaat, jadi di-retry otomatis.
    return fetch_prices(tickers=tickers, period=period, interval=interval)


@task
def save_prices(df: pd.DataFrame, out_path: str) -> str:
    """Simpan hasil.

    CATATAN: di work pool Prefect Managed, filesystem bersifat sementara
    (hilang setelah run selesai). Untuk produksi, ganti isi fungsi ini dengan
    penulisan ke penyimpanan eksternal (BigQuery, S3/GCS, database, dll).
    """
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out, index=False)
    return str(out)


@flow(name="idx30-prices", log_prints=True)
def idx30_prices(
    tickers: list[str] | None = None,
    period: str = "5d",
    interval: str = "1d",
    out_path: str = "output/idx30_prices.csv",
):
    logger = get_run_logger()
    tickers = tickers or IDX30_TICKERS

    df = download_prices(tickers, period, interval)
    saved = save_prices(df, out_path)
    logger.info("%d saham, %d baris, disimpan sementara di %s",
                df["ticker"].nunique(), len(df), saved)

    # Ringkasan harga terakhir per saham, tampil di tab Artifacts pada UI Prefect.
    latest = (df.sort_values("date").groupby("ticker").tail(1)
                [["ticker", "date", "close", "volume"]]
                .assign(date=lambda d: d["date"].astype(str))
                .to_dict("records"))
    create_table_artifact(key="idx30-latest", table=latest,
                          description="Harga penutupan terakhir per saham")
    return len(df)


if __name__ == "__main__":
    idx30_prices()
