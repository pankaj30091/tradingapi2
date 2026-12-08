import datetime as dt
from typing import Optional

from .config import get_market_close_time, get_market_open_time


def session_bounds(
    as_of: dt.date | dt.datetime,
    exchange: Optional[str] = None,
    symbol: Optional[str] = None,
    market: Optional[str] = None,
) -> tuple[dt.datetime, dt.datetime]:
    session_date = as_of.date() if isinstance(as_of, dt.datetime) else as_of
    open_time = dt.time.fromisoformat(get_market_open_time(exchange, market, symbol, session_date))
    close_time = dt.time.fromisoformat(get_market_close_time(exchange, market, symbol, session_date))
    return dt.datetime.combine(session_date, open_time), dt.datetime.combine(session_date, close_time)


def expiry_datetime(symbol: str, expiry: Optional[str] = None, exchange: Optional[str] = None) -> dt.datetime:
    """When derivatives on the symbol's underlying stop trading on expiry day (yyyymmdd)."""
    expiry = expiry or symbol.split("_")[2]
    contract = f"{symbol.split('_')[0]}_FUT_{expiry}__"
    session_date = dt.datetime.strptime(expiry, "%Y%m%d").date()
    return session_bounds(session_date, exchange=exchange, symbol=contract, market="FNO")[1]


def latest_close_datetime(as_of: dt.date | dt.datetime) -> dt.datetime:
    session_date = as_of.date() if isinstance(as_of, dt.datetime) else as_of
    return max(
        session_bounds(session_date, exchange=exchange, market=market)[1]
        for exchange in ("NSE", "BSE")
        for market in ("CASH", "FNO")
    )
