"""Prefect flow: ambil data harga IDX30 dari Yahoo Finance, simpan ke Google Sheets."""
import json

import pandas as pd
from prefect import flow, task, get_run_logger
from prefect.artifacts import create_table_artifact
from prefect.blocks.system import Secret

from idx30_fetch import IDX30_TICKERS, fetch_prices

COLUMNS = ["date", "ticker", "open", "high", "low", "close", "adj_close", "volume"]
SECRET_NAME = "gsheets-service-account"  # Secret block berisi JSON service account


@task(retries=3, retry_delay_seconds=30)
def download_prices(tickers: list[str], period: str, interval: str) -> pd.DataFrame:
    # Yahoo Finance kadang rate-limit/gagal sesaat, jadi di-retry otomatis.
    return fetch_prices(tickers=tickers, period=period, interval=interval)


def _to_rows(df: pd.DataFrame) -> list[list]:
    """DataFrame -> list baris bertipe Python murni (aman untuk JSON); NaN -> ''."""
    out = df.copy()
    out["date"] = pd.to_datetime(out["date"]).dt.strftime("%Y-%m-%d")
    out = out[COLUMNS].sort_values(["date", "ticker"])
    rows = json.loads(out.to_json(orient="values"))
    return [["" if v is None else v for v in r] for r in rows]


def filter_new_rows(rows: list[list], existing_values: list[list]) -> list[list]:
    """Buang baris yang kunci (date, ticker)-nya sudah ada di sheet."""
    existing_keys = {(r[0], r[1]) for r in existing_values[1:] if len(r) >= 2}
    return [r for r in rows if (r[0], r[1]) not in existing_keys]


@task(retries=2, retry_delay_seconds=20)
def save_to_gsheet(df: pd.DataFrame, spreadsheet_id: str,
                   worksheet_name: str = "prices") -> int:
    """Tambahkan baris baru ke Google Sheets (tanpa duplikat). Return jumlah baris baru."""
    import gspread  # diimpor di sini agar run lokal tanpa gspread tetap bisa jalan

    logger = get_run_logger()
    info = json.loads(Secret.load(SECRET_NAME).get())
    gc = gspread.service_account_from_dict(info)
    sh = gc.open_by_key(spreadsheet_id)

    try:
        ws = sh.worksheet(worksheet_name)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=worksheet_name, rows=1000, cols=len(COLUMNS))

    existing = ws.get_all_values()
    if not existing:
        ws.append_row(COLUMNS, value_input_option="RAW")
        existing = [COLUMNS]

    new_rows = filter_new_rows(_to_rows(df), existing)
    if new_rows:
        # RAW: tanggal tetap string "YYYY-MM-DD", angka tetap angka.
        ws.append_rows(new_rows, value_input_option="RAW")
    logger.info("Google Sheets: %d baris baru ditambahkan (%d sudah ada)",
                len(new_rows), len(df) - len(new_rows))
    return len(new_rows)


@task
def record_artifacts(df: pd.DataFrame) -> None:
    """Catat hasil Yahoo Finance ke Prefect Artifacts.

    - idx30-latest : harga penutupan terakhir per saham (ringkas)
    - idx30-prices : seluruh data OHLCV hasil run ini
    Setiap run membuat versi baru dari key yang sama, jadi riwayatnya
    bisa dilihat di UI (Artifacts > pilih key).
    """
    d = df.copy()
    d["date"] = pd.to_datetime(d["date"]).dt.strftime("%Y-%m-%d")
    d = d[COLUMNS].sort_values(["date", "ticker"])

    latest = d.groupby("ticker").tail(1)[["ticker", "date", "close", "volume"]]
    create_table_artifact(
        key="idx30-latest",
        table=json.loads(latest.to_json(orient="records")),
        description="Harga penutupan terakhir per saham IDX30",
    )
    create_table_artifact(
        key="idx30-prices",
        table=json.loads(d.to_json(orient="records")),  # NaN -> null
        description=f"Data harga IDX30 ({d['date'].min()} s/d {d['date'].max()}, {len(d)} baris)",
    )


@flow(name="idx30-prices", log_prints=True)
def idx30_prices(
    spreadsheet_id: str | None = None,
    worksheet_name: str = "prices",
    tickers: list[str] | None = None,
    period: str = "5d",
    interval: str = "1d",
):
    logger = get_run_logger()
    tickers = tickers or IDX30_TICKERS

    df = download_prices(tickers, period, interval)
    logger.info("Download: %d saham, %d baris", df["ticker"].nunique(), len(df))

    # Sementara: hasil dicatat sebagai Artifact di Prefect (tab Artifacts).
    # Google Sheets hanya dipakai bila spreadsheet_id diisi.
    record_artifacts(df)
    if spreadsheet_id:
        save_to_gsheet(df, spreadsheet_id, worksheet_name)
    return len(df)


if __name__ == "__main__":
    idx30_prices()
