from __future__ import annotations

import logging
from typing import Sequence

import pandas as pd

logger = logging.getLogger(__name__)

PROPERTY_TABLES = (
    "open",
    "high",
    "low",
    "close",
    "adj_close",
    "volume",
)


def _normalise_column_name(column_name: object) -> str:
    return str(column_name).strip().lower().replace(" ", "_")


def _ordered_unique_tickers(tickers: Sequence[str] | None) -> list[str]:
    unique_tickers: list[str] = []
    seen: set[str] = set()

    if not tickers:
        return unique_tickers

    for ticker in tickers:
        clean_ticker = str(ticker).strip()
        if clean_ticker and clean_ticker not in seen:
            seen.add(clean_ticker)
            unique_tickers.append(clean_ticker)

    return unique_tickers


def transform_yahoo_data(
    df: pd.DataFrame,
    tickers: Sequence[str] | None = None,
) -> dict[str, pd.DataFrame]:
    """
    Transform Yahoo Finance output into six property tables.

    Each returned dataframe has one row per date and one column per ticker:
    - open
    - high
    - low
    - close
    - adj_close
    - volume
    """
    try:
        if df is None or df.empty:
            raise ValueError("Yahoo dataframe is empty.")

        requested_tickers = _ordered_unique_tickers(tickers)
        is_multi_index = isinstance(df.columns, pd.MultiIndex)

        if is_multi_index:
            working_df = df.copy()
            working_df.columns = pd.MultiIndex.from_arrays(
                [
                    [_normalise_column_name(col) for col in df.columns.get_level_values(0)],
                    [str(col) for col in df.columns.get_level_values(1)],
                ],
                names=["field", "ticker"],
            )
            available_fields = set(working_df.columns.get_level_values("field"))
        else:
            working_df = df.copy()
            working_df.columns = [_normalise_column_name(col) for col in working_df.columns]
            available_fields = set(working_df.columns)

        missing_fields = [field for field in PROPERTY_TABLES if field not in available_fields]
        if missing_fields:
            raise ValueError(f"Missing required Yahoo columns: {missing_fields}")

        property_tables: dict[str, pd.DataFrame] = {}

        for field in PROPERTY_TABLES:
            if is_multi_index:
                field_df = working_df.xs(field, level="field", axis=1).copy()
                if isinstance(field_df, pd.Series):
                    field_df = field_df.to_frame()
            else:
                if len(requested_tickers) != 1:
                    raise ValueError(
                        "A single ticker list must be provided when Yahoo returns single-level columns."
                    )
                field_df = working_df[[field]].copy()
                field_df.columns = [requested_tickers[0]]

            field_df.columns = [str(column) for column in field_df.columns]

            if requested_tickers:
                missing_tickers = [ticker for ticker in requested_tickers if ticker not in field_df.columns]
                if missing_tickers:
                    logger.warning("Field=%s missing requested tickers=%s", field, missing_tickers)
                    for missing_ticker in missing_tickers:
                        field_df[missing_ticker] = pd.NA

                ordered_tickers = requested_tickers + [
                    column for column in field_df.columns if column not in requested_tickers
                ]
                field_df = field_df[ordered_tickers]
            else:
                ordered_tickers = list(field_df.columns)

            field_df = field_df.sort_index().reset_index()
            date_column = field_df.columns[0]
            field_df = field_df.rename(columns={date_column: "date"})
            field_df["date"] = pd.to_datetime(field_df["date"]).dt.date
            property_tables[field] = field_df[["date"] + ordered_tickers]

        return property_tables

    except Exception as exc:
        logger.exception("Transform Yahoo data failed.")
        raise ValueError(f"Transform Yahoo data failed: {exc}") from exc
