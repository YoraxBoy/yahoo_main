from __future__ import annotations

import logging
import time
from typing import Sequence

import pandas as pd
import yfinance as yf

logger = logging.getLogger(__name__)


def get_yahoo_data(
    tickers: str | Sequence[str],
    period: str = "max",
    interval: str = "1d",
) -> pd.DataFrame:
    """
    Extract OHLCV data from Yahoo Finance for one or more tickers.

    Parameters
    ----------
    tickers : str | Sequence[str]
        Single ticker or a collection of ticker symbols.
    period : str
        Yahoo Finance period, for example "1mo", "1y" or "max".
    interval : str
        Yahoo Finance interval, for example "1d", "1h" or "1wk".
    """
    requested_tickers = [tickers] if isinstance(tickers, str) else list(tickers)
    requested_tickers = [str(ticker).strip() for ticker in requested_tickers if str(ticker).strip()]

    if not requested_tickers:
        raise ValueError("At least one ticker must be provided.")

    download_target = requested_tickers[0]
    if len(requested_tickers) > 1:
        download_target = " ".join(requested_tickers)

    try:
        df = yf.download(
            download_target,
            period=period,
            interval=interval,
            auto_adjust=False,
            group_by="column",
            progress=False,
        )
        if df is None or df.empty:
            raise ValueError(f"Got empty dataframe for tickers={requested_tickers}")

        time.sleep(0.3)
        return df

    except Exception as exc:
        logger.exception("Download failed for tickers=%s", requested_tickers)
        raise ValueError(f"Download failed for tickers={requested_tickers}") from exc
