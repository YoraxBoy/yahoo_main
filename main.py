from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

import pandas as pd
import typer

from extract import get_yahoo_data
from load import DataLoader
from transform import PROPERTY_TABLES, transform_yahoo_data

app = typer.Typer(help="Yahoo Finance ETL CLI")
logger = logging.getLogger(__name__)

def _format_row_counts(row_counts: dict[str, int]) -> str:
    return ", ".join(f"{table}={rows}" for table, rows in row_counts.items())


def run_batch_iteration(
    tickers: list[str],
    period: str = "max",
    interval: str = "1d",
    output_dir: Optional[Path] = None,
    save_csv: bool = False,
    load_to_db: bool = False,
    daily_update: bool = False,
    full_refresh: bool = False,
    loader: Optional[DataLoader] = None,
    show_cli: bool = True,
) -> dict[str, pd.DataFrame]:
    """
    Run one ETL cycle for all requested tickers together.

    Steps:
    1) Extract raw data from Yahoo Finance in one batch
    2) Transform into six property tables
    3) Optionally save each property table to CSV
    4) Optionally load property tables to PostgreSQL
    """
    batch_tickers = [str(ticker).strip() for ticker in tickers if str(ticker).strip()]
    if not batch_tickers:
        raise ValueError("At least one ticker must be provided.")

    logger.info(
        "Starting Yahoo ETL batch. tickers=%s period=%s interval=%s daily_update=%s full_refresh=%s",
        batch_tickers,
        period,
        interval,
        daily_update,
        full_refresh,
    )

    if daily_update and full_refresh:
        raise ValueError("Use only one database load mode: --daily-update or --full-refresh.")

    if show_cli:
        typer.secho(
            f"Processing {len(batch_tickers)} ticker(s) together: {', '.join(batch_tickers)}",
            fg=typer.colors.CYAN,
        )

    raw_df = get_yahoo_data(
        tickers=batch_tickers,
        period=period,
        interval=interval,
    )
    logger.info("Extract finished for tickers=%s", batch_tickers)

    property_tables = transform_yahoo_data(raw_df, batch_tickers)
    logger.info(
        "Transform finished. table_shapes=%s",
        {table: (len(df), len(df.columns)) for table, df in property_tables.items()},
    )

    if save_csv:
        if output_dir is None:
            raise ValueError("output_dir must be provided when save_csv=True")

        output_dir.mkdir(parents=True, exist_ok=True)
        for table_name, table_df in property_tables.items():
            file_path = output_dir / f"{table_name}_{interval}.csv"
            table_df.to_csv(file_path, index=False)
            logger.info("CSV saved for table=%s path=%s", table_name, file_path)

            if show_cli:
                typer.secho(f"Saved {table_name} -> {file_path}", fg=typer.colors.GREEN)

    if load_to_db:
        if loader is None:
            loader = DataLoader()

        if full_refresh:
            row_counts = loader.upload_yahoo_property_tables(property_tables)
            logger.info("Full refresh database load finished. row_counts=%s", row_counts)

            if show_cli:
                typer.secho(
                    f"Full refresh loaded property tables into PostgreSQL ({_format_row_counts(row_counts)})",
                    fg=typer.colors.GREEN,
                )
        else:
            row_counts = loader.merge_yahoo_property_tables(property_tables)
            logger.info("Merge database load finished. row_counts=%s", row_counts)

            if show_cli:
                typer.secho(
                    f"Merge load added/updated property tables in PostgreSQL ({_format_row_counts(row_counts)})",
                    fg=typer.colors.GREEN,
                )

    logger.info("Yahoo ETL batch finished successfully for tickers=%s", batch_tickers)
    return property_tables


@app.command()
def run(
    tickers: list[str] = typer.Argument(
        ...,
        help="One or more ticker symbols, e.g. AAPL MSFT BTC-USD",
    ),
    period: str = typer.Option(
        "max",
        help="Yahoo period, e.g. 1mo, 1y, 5y, max",
    ),
    interval: str = typer.Option(
        "1d",
        help="Yahoo interval, e.g. 1d, 1h, 1wk",
    ),
    save_csv: bool = typer.Option(
        False,
        "--save-csv",
        help="Save transformed data to CSV",
    ),
    output_dir: Path = typer.Option(
        Path("./data"),
        "--output-dir",
        help="Directory for CSV output",
    ),
    load_to_db: bool = typer.Option(
        False,
        "--load-to-db",
        help="Load transformed data into PostgreSQL using a non-destructive merge that can add new tickers.",
    ),
    daily_update: bool = typer.Option(
        False,
        "--daily-update",
        help="Deprecated alias for the default merge load mode. Kept for backward compatibility.",
    ),
    full_refresh: bool = typer.Option(
        False,
        "--full-refresh",
        help="Drop and recreate property tables before loading. Use only when you want to replace the existing tables.",
    ),
):
    """
    Orchestrate Yahoo ETL for a list of tickers in a single batch.
    """
    logger.info(
        "Yahoo ETL run started. tickers=%s period=%s interval=%s save_csv=%s load_to_db=%s daily_update=%s full_refresh=%s",
        tickers,
        period,
        interval,
        save_csv,
        load_to_db,
        daily_update,
        full_refresh,
    )

    if daily_update and full_refresh:
        typer.secho(
            "Use only one database load mode: --daily-update or --full-refresh.",
            fg=typer.colors.RED,
            err=True,
        )
        raise typer.Exit(1)

    typer.secho(
        f"Starting Yahoo ETL for {len(tickers)} ticker(s)",
        fg=typer.colors.BLUE,
        bold=True,
    )

    if load_to_db:
        load_mode = "full refresh" if full_refresh else "merge"
        typer.secho(
            f"Database load mode: {load_mode}",
            fg=typer.colors.MAGENTA,
        )

    try:
        property_tables = run_batch_iteration(
            tickers=tickers,
            period=period,
            interval=interval,
            output_dir=output_dir,
            save_csv=save_csv,
            load_to_db=load_to_db,
            daily_update=daily_update,
            full_refresh=full_refresh,
            loader=DataLoader() if load_to_db else None,
            show_cli=True,
        )
    except Exception as exc:
        logger.exception("Yahoo ETL run failed for tickers=%s", tickers)
        typer.secho(f"Yahoo ETL failed: {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(1) from exc

    typer.secho(
        f"Yahoo ETL completed successfully. Built {len(property_tables)} property table(s): {', '.join(PROPERTY_TABLES)}.",
        fg=typer.colors.GREEN,
        bold=True,
    )


if __name__ == "__main__":
    app()
