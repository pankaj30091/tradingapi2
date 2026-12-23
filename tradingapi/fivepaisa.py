import datetime as dt
import copy
import inspect
import io
import json
import math
import os
import re
import secrets  # Replace `random` with `secrets` for cryptographic randomness
import sys
import threading
import time
import traceback
from typing import Any, Callable, Dict, List, Optional, Union, cast
from uuid import uuid4

import numpy as np
import pandas as pd
import pyotp
import redis
import requests
import httpx
from chameli.dateutils import format_datetime, parse_datetime


def _validate_datetime_input(date_input):
    """Helper function to validate datetime input for decorators. Returns True if valid, False if invalid."""
    try:
        parse_datetime(date_input)
        return True
    except (ValueError, TypeError):
        return False


def _filter_epoch_historical_rows(rows: List["HistoricalData"]) -> List["HistoricalData"]:
    return [row for row in rows if getattr(row, "date", None) != dt.datetime(1970, 1, 1)]
from py5paisa import FivePaisaClient


def _patch_py5paisa_for_mom(api) -> None:
    """Replace api.multi_order_Margin to bypass three upstream py5paisa bugs:

      1. self.payload = GENERIC_PAYLOAD is a reference assignment shared across
         every py5paisa method, so concurrent calls (status, balance, place_order)
         clobber the MOM body between build and POST. Build payload locally.
      2. order_request() does res["body"]["Message"] for MOM, but MOM responses
         have no "Message" key — KeyError is swallowed by a bare except and the
         function silently returns None. POST directly and read body.
      3. Default 5s read timeout is too tight for SENSEX MOM under load.
         Use a per-call 10s timeout (does not affect other API calls).
    """
    if getattr(api, "_tradingapi_patched", False):
        return

    import copy
    import httpx
    from py5paisa.const import GENERIC_PAYLOAD, HEADERS

    # Dedicated session for MOM — never shares the pool with api.session,
    # which other py5paisa calls (balance, order status, etc.) use concurrently.
    mom_session = httpx.Client(verify=False, timeout=10)

    def fixed_multi_order_Margin(**order):
        payload = copy.deepcopy(GENERIC_PAYLOAD)
        payload["body"]["ClientCode"] = api.client_code
        payload["head"]["key"] = api.USER_KEY
        for k, v in order.items():
            payload["body"][k] = v

        token = api.access_token or api.Jwt_token
        headers = dict(HEADERS)
        headers["Authorization"] = f"Bearer {token}"
        headers["5Paisa-API-Uid"] = api.APIUID
        try:
            res = mom_session.post(
                api.MULTIORDERMARGIN_ROUTE,
                json=payload,
                headers=headers,
            ).json()
            return res.get("body")
        except Exception as e:
            from . import trading_logger
            trading_logger.log_warning("py5paisa MOM request failed", {"error": repr(e)})
            return None

    api.multi_order_Margin = fixed_multi_order_Margin
    api._tradingapi_patched = True

from .broker_base import (
    BrokerBase,
    Brokers,
    HistoricalData,
    Order,
    OrderInfo,
    OrderStatus,
    Price,
    _normalize_as_of_date,
    is_broker_side_terminal_message,
    is_broker_side_terminal_order,
    is_missing_exchange_order_id,
)
from .config import (
    get_config,
    get_market_open_time,
    is_within_market_hours,
)
from .utils import (
    delete_broker_order_id,
    get_price,
    json_serializer_default,
    parse_combo_symbol,
    set_starting_internal_ids_int,
    update_order_status,
)
from .exceptions import (
    ConfigurationError,
    DataError,
    MarginError,
    RedisError,
    SymbolError,
    TradingAPIError,
    BrokerConnectionError,
    OrderError,
    MarketDataError,
    ValidationError,
    NetworkError,
    AuthenticationError,
    create_error_context,
)

try:
    from websocket import WebSocketConnectionClosedException
except ImportError:
    from websocket._exceptions import WebSocketConnectionClosedException  # type: ignore[attr-defined]

from .error_handling import retry_on_error, safe_execute, log_execution_time, handle_broker_errors, validate_inputs
from . import trading_logger
from . import globals as tradingapi_globals
from .globals import get_tradingapi_now

config = get_config()


_COMMODITY_INTERNAL_EXCHANGES = {("N", "Y"): "NCO", ("B", "Y"): "BCO"}


def _internal_exchange(exchange: str, exchange_type: str) -> str:
    """Return TradingAPI's venue key while retaining FivePaisa's raw exchange separately."""
    raw_exchange = str(exchange).strip().upper()
    raw_type = str(exchange_type).strip().upper()
    return _COMMODITY_INTERNAL_EXCHANGES.get((raw_exchange, raw_type), raw_exchange)


def _api_exchange_from_internal(exchange: str) -> str:
    return {"NCO": "N", "BCO": "B"}.get(str(exchange).upper(), str(exchange).upper())


def _mcx_lots(mapping, symbol, quantity):
    size = float(mapping.get("contractsize_map", {}).get(symbol) or 0)
    units = float(quantity)
    if not size.is_integer() or size <= 0 or units <= 0 or units % size:
        raise ValidationError(f"Invalid MCX quantity {quantity} for {symbol} (lot size {size})")
    return int(units // size)


# Enhanced exception handler with structured logging
def my_handler(typ, value, trace):
    context = create_error_context(
        exception_type=typ.__name__, exception_value=str(value), traceback="".join(traceback.format_tb(trace))
    )
    trading_logger.log_error(f"Uncaught exception: {typ.__name__}", value, context)


sys.excepthook = my_handler


@log_execution_time
@retry_on_error(max_retries=3, delay=2.0, backoff_factor=2.0)
def save_symbol_data(saveToFolder: bool = False):
    try:
        bhavcopyfolder = config.get("bhavcopy_folder")
        url = "https://openapi.5paisa.com/VendorsAPI/Service1.svc/ScripMaster/segment/All"
        dest_file = f"{bhavcopyfolder}/{dt.datetime.today().strftime('%Y%m%d')}_codes.csv"
        _proxies = None
        try:
            from .proxy_utils import get_proxies_for_broker
            _proxies = get_proxies_for_broker("FIVEPAISA", purpose="symbol_download")
        except Exception:
            pass
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Accept": "*/*",
        }

        response = requests.get(url, headers=headers, allow_redirects=True, proxies=_proxies or {}, timeout=(10,300))  # Add timeout to `requests.get` to fix Bandit issue

        if response.status_code != 200:
            raise Exception(f"Failed to fetch symbol data. Status code: {response.status_code}")

        df = pd.read_csv(io.BytesIO(response.content), low_memory=False)
        # Rename the column
        df.rename(columns={"ScripCode": "Scripcode"}, inplace=True)
        # Save the DataFrame back to CSV
        df.to_csv(dest_file, index=False)
        codes = pd.read_csv(dest_file, dtype="str")
        numeric_columns = [
            "Scripcode",
            "StrikeRate",
            "LotSize",
            "QtyLimit",
            "Multiplier",
            "TickSize",
        ]
        for col in numeric_columns:
            codes[col] = pd.to_numeric(codes[col], errors="coerce")
        codes.columns = [col.strip() for col in codes.columns]
        codes = codes.map(lambda x: x.strip() if isinstance(x, str) else x)
        codes = codes[
            (codes.Exch.isin(["N", "M", "B"]))
            & (codes.ExchType.isin(["C", "D", "Y"]))
            & (codes.Series.isin(["EQ", "BE", "XX", "BZ", "RR", "IV", ""]))
        ]
        pattern = r"\d+GS\d+"
        codes = codes[~codes["Name"].str.contains(pattern, regex=True, na=True)]
        codes["long_symbol"] = None
        # Converting specific columns to numeric
        numeric_columns = ["LotSize", "TickSize", "Scripcode"]

        for col in numeric_columns:
            codes[col] = pd.to_numeric(codes[col], errors="coerce")

        # Vectorized string splitting
        codes["symbol_vec"] = codes["Name"].str.split(" ")

        # Only treat 4/6-token names as FUT/OPT when middle token is a month (e.g. "26JAN25").
        # Equity names like "NIFTY MID LIQ 15" or "NIFTY GS 8 13YR" are skipped.
        _MONTH_ABBREV = (
            "JAN",
            "FEB",
            "MAR",
            "APR",
            "MAY",
            "JUN",
            "JUL",
            "AUG",
            "SEP",
            "OCT",
            "NOV",
            "DEC",
        )

        def process_row(row):
            symbol_vec = row["symbol_vec"]
            ticksize = row["TickSize"]

            if row["QtyLimit"] == 0 and row["LotSize"] == 2000 and row["TickSize"] == 0 and row["Exch"] in ["N"]:
                return f"{''.join(symbol_vec).replace('/', '')}_IND___".upper()
            elif (
                row["QtyLimit"] == 0
                and row["Exch"] in ["B"]
                and row["Scripcode"] >= 999900
                and row["Scripcode"] <= 999999
            ):
                return f"{''.join(symbol_vec)}_IND___".upper()
            elif len(symbol_vec) == 1 and ticksize > 0:
                return f"{symbol_vec[0]}_STK___".upper()
            elif len(symbol_vec) == 4:
                if symbol_vec[2].upper() not in _MONTH_ABBREV:
                    return None
                expiry_str = f"{symbol_vec[3]}{symbol_vec[2]}{symbol_vec[1]}"
                try:
                    expiry = dt.datetime.strptime(expiry_str, "%Y%b%d").strftime("%Y%m%d")
                    return f"{symbol_vec[0]}_FUT_{expiry}__".upper()
                except (ValueError, TypeError):
                    trading_logger.log_debug(
                        "Symbol row not parsed as FUT (expiry parse failed)",
                        context={"symbol_vec": symbol_vec, "expiry_str": expiry_str},
                    )
                    return None
            elif len(symbol_vec) == 6:
                if symbol_vec[2].upper() not in _MONTH_ABBREV:
                    return None
                expiry_str = f"{symbol_vec[3]}{symbol_vec[2]}{symbol_vec[1]}"
                try:
                    expiry = dt.datetime.strptime(expiry_str, "%Y%b%d").strftime("%Y%m%d")
                    right = "CALL" if symbol_vec[4] == "CE" else "PUT"
                    strike = ("%f" % float(symbol_vec[5])).rstrip("0").rstrip(".")
                    return f"{symbol_vec[0]}_OPT_{expiry}_{right}_{strike}".upper()
                except (ValueError, TypeError):
                    trading_logger.log_debug(
                        "Symbol row not parsed as OPT (expiry parse failed)",
                        context={"symbol_vec": symbol_vec, "expiry_str": expiry_str},
                    )
                    return None
            else:
                return None

        codes["long_symbol"] = codes.apply(process_row, axis=1)
        codes = codes.dropna(subset=["long_symbol"])
        codes = codes.drop(columns=["symbol_vec"])
        # N/Y and B/Y are commodities, not equity/F&O.  Preserve the broker
        # exchange for wire requests while giving each venue its own mapping key.
        codes["ApiExch"] = codes["Exch"]
        codes["Exch"] = codes.apply(lambda row: _internal_exchange(row["Exch"], row["ExchType"]), axis=1)
        if saveToFolder:
            dest_symbol_file = (
                f"{config.get('FIVEPAISA.SYMBOLCODES')}/{dt.datetime.today().strftime('%Y%m%d')}_symbols.csv"
            )
            filtered_codes = codes[["long_symbol", "LotSize", "Scripcode", "Exch", "ApiExch", "ExchType", "TickSize"]]

            filtered_codes.to_csv(dest_symbol_file, index=False)
        return codes
    except Exception as e:
        # Log error to both trading_logger and standard logger
        try:
            trading_logger.log_error(
                "Error in save_symbol_data",
                e,
                {"saveToFolder": saveToFolder, "dest_file": dest_file if "dest_file" in locals() else None},
            )
        except Exception:
            pass  # If trading_logger fails, continue with standard logging

        raise


def _margin_float(row: Dict, key: str, default: float = 0.0) -> float:
    try:
        value = row.get(key, default)
        if value is None or value == "":
            return float(default)
        return float(value)
    except (TypeError, ValueError):
        return float(default)


def _cash_and_collateral_from_margin(row: Dict) -> tuple:
    """Cash available plus collateral from a FivePaisa margin row.

    Cash is ledger plus pay-in. Collateral is the larger of TotalCollateralValue
    and mutual-fund collateral plus CollateralValueAfterHairCut. The total is
    the figure that matches free margin plus margin already blocked.
    """
    if "Ledgerbalance" not in row:
        raise KeyError("Ledgerbalance")
    cash = _margin_float(row, "Ledgerbalance") + _margin_float(row, "FundsPayln")
    split = _margin_float(row, "MFCollateralValueAfterHaircut") + _margin_float(
        row, "CollateralValueAfterHairCut"
    )
    collateral = max(split, _margin_float(row, "TotalCollateralValue"))
    if collateral <= 0.0:
        for field in ("Collateral", "collateral", "CollateralValue", "collateral_value"):
            collateral = _margin_float(row, field)
            if collateral > 0.0:
                break
    return cash, collateral


class FivePaisa(BrokerBase):
    """
    FivePaisa broker implementation with enhanced error handling and logging.
    """

    @log_execution_time
    def __init__(self, account: Optional[str] = None, **kwargs):
        """
        Initialize FivePaisa broker with enhanced error handling.

        Args:
            account: Optional config section name (e.g. "FIVEPAISA_ACCOUNT2").
                     Defaults to "FIVEPAISA". Use to connect multiple accounts.
            **kwargs: Configuration parameters for FivePaisa broker

        Raises:
            ValidationError: If configuration parameters are invalid
            BrokerConnectionError: If broker initialization fails
        """
        try:
            super().__init__(**kwargs)
            self.codes = pd.DataFrame()
            self.broker = Brokers.FIVEPAISA
            self.account_key: str = account if account is not None else self.broker.name
            self.api = None
            self._api_proxy_url = None
            self.subscribe_thread = None
            self.subscribed_symbols = []
            self._is_connected_cache_ttl_secs = 3.0
            self._last_is_connected_check_ts = 0.0
            self._last_is_connected_result: Optional[bool] = None
            self._quote_rate_limit_lock = threading.Lock()
            self._last_quote_api_call_ts = 0.0
            self._quote_rate_limit_interval_secs = 1.0
            self._quote_rate_limit_redis = None
            self._global_quote_rate_limit_key = "fivepaisa:quote:last_call_ts"
            self._global_quote_rate_limit_lock_key = "fivepaisa:quote:lock"
            self._historical_rate_limit_lock = threading.Lock()
            self._last_historical_api_call_ts = 0.0
            self._historical_rate_limit_interval_secs = 0.5
            self._global_historical_rate_limit_key = "fivepaisa:historical:last_call_ts"
            self._global_historical_rate_limit_lock_key = "fivepaisa:historical:lock"
            self._stream_request_rate_limit_lock = threading.Lock()
            self._last_stream_request_api_call_ts = 0.0
            self._stream_request_rate_limit_interval_secs = 0.5
            self._global_stream_request_rate_limit_key = "fivepaisa:stream:last_call_ts"
            self._global_stream_request_rate_limit_lock_key = "fivepaisa:stream:lock"
            self._market_data_rate_limit_lock = threading.Lock()
            self._last_market_data_api_call_ts = 0.0
            self._global_market_data_rate_limit_key = "fivepaisa:market_data:last_call_ts"
            self._global_market_data_rate_limit_lock_key = "fivepaisa:market_data:lock"
            # Populated in connect() for start_quotes_streaming.reconnect_stream (out of connect() locals).
            self._fp_susertoken_path: Optional[str] = None
            self._fp_restore_session_from_token: Optional[Callable[[str], bool]] = None
            self._fp_fresh_login: Optional[Callable[[str], None]] = None
            self._session_refresh_lock = threading.RLock()
            self._session_generation = 0
            self._stream_reconnect_lock = threading.Lock()
            self._stream_reconnect_serial_lock = threading.Lock()
            self._stream_subscriptions_lock = threading.Lock()
            self._stream_reconnect_active = False
            self._suppress_stream_reconnect = False
            self._last_stream_tick_ts = 0.0
            self._stream_ext_callback: Optional[Callable[[Price], Any]] = None

            trading_logger.log_info(
                "FivePaisa broker initialized", {"broker_type": "FivePaisa", "config_keys": list(kwargs.keys())}
            )
        except Exception as e:
            context = create_error_context(broker_type="FivePaisa", config_keys=list(kwargs.keys()), error=str(e))
            raise BrokerConnectionError(f"Failed to initialize FivePaisa broker: {str(e)}", context)

    def _fetch_trade_book(self, requests_list):
        """Fetch fresh executions and match the requested exchange orders."""
        from py5paisa.const import HEADERS

        api = self.api
        if api is None:
            raise BrokerConnectionError("API client not initialized")
        payload = {
            "head": {"key": api.USER_KEY},
            "body": {"ClientCode": api.client_code},
        }
        headers = dict(HEADERS)
        headers["Authorization"] = f"Bearer {api.access_token or api.Jwt_token}"
        headers["5Paisa-API-Uid"] = api.APIUID
        response = None
        try:
            response = api.session.post(api.TRADEBOOK_ROUTE, json=payload, headers=headers)
            response.raise_for_status()
            result = response.json()
            body = result.get("body") if isinstance(result, dict) else None
            if not isinstance(body, dict) or str(body.get("Status")) not in ("0", "1"):
                raise ValueError("Unsuccessful TradeBook response")
            head = result.get("head", {})
            if not isinstance(head, dict) or str(head.get("status", "0")) != "0":
                raise ValueError("Unsuccessful TradeBook response header")
            trades = body.get("TradeBookDetail")
            if not isinstance(trades, list) or any(not isinstance(trade, dict) for trade in trades):
                raise ValueError("Missing TradeBookDetail list")
            fields = ("Exch", "ExchType", "ExchOrderID", "ScripCode")
            requested = {tuple(str(req[field]).strip() for field in fields) for req in requests_list}
            return [
                trade for trade in trades
                if tuple(str(trade.get(field, "")).strip() for field in fields) in requested
            ]
        except (httpx.HTTPError, ValueError) as error:
            trading_logger.log_warning(
                "TradeBook unavailable; falling back to OrderBook",
                {"url": api.TRADEBOOK_ROUTE,
                 "http_status": response.status_code if response is not None else None,
                 "error_type": type(error).__name__},
            )
            return None

    def _configure_api_proxy_session(self, force_refresh: bool = False):
        try:
            if self.api is None or not hasattr(self.api, "session"):
                return
            from .proxy_utils import get_proxies_for_broker
            proxies = get_proxies_for_broker(self.account_key)
            proxy_url = (proxies or {}).get("https") or (proxies or {}).get("http")
            if not proxy_url or (not force_refresh and proxy_url == self._api_proxy_url):
                return

            old_session = self.api.session
            new_session = httpx.Client(verify=False, proxy=proxy_url, trust_env=True)
            try:
                new_session.cookies.update(old_session.cookies)
            except Exception:
                pass
            self.api.session = new_session
            self._api_proxy_url = proxy_url
            try:
                if old_session is not None and callable(getattr(old_session, "close", None)):
                    old_session.close()
            except Exception:
                pass
        except Exception:
            pass

    def _safe_close_streaming_ws(self) -> None:
        """py5paisa FivePaisaClient.close_data() calls self.ws.close() without checking ws is set."""
        if self.api is None:
            return
        ws = getattr(self.api, "ws", None)
        if ws is None:
            return
        try:
            self.api.close_data()
        except Exception as e:
            trading_logger.log_debug("FivePaisa stream close ignored", {"error": str(e)})

    @log_execution_time
    @validate_inputs(any_object=lambda x: x is not None)
    def log_and_return(self, any_object):
        """
        Log and return an object with enhanced error handling.

        Args:
            any_object: Object to log and return

        Returns:
            The original object

        Raises:
            ValidationError: If any_object is None
            RedisError: If Redis logging fails
        """
        try:
            trading_logger.log_debug("Logging and returning object", {"object_type": type(any_object).__name__})

            if any_object is None:
                context = create_error_context(object_type=type(any_object))
                raise ValidationError("Object cannot be None", context)

            caller_function = inspect.stack()[1].function

            try:
                if hasattr(any_object, "to_dict"):
                    # Try to get the object's __dict__
                    try:
                        log_object = any_object.to_dict()  # Use the object's attributes as a dictionary
                    except Exception as e:
                        trading_logger.log_warning(
                            "Error accessing object to_dict method",
                            {"object_type": type(any_object).__name__, "error": str(e)},
                        )
                        log_object = {"error": f"Error accessing __dict__: {str(e)}"}
                else:
                    # If no __dict__, treat the object as a simple serializable object (e.g., a dict, list, etc.)
                    log_object = any_object

                # Add the calling function name to the log
                log_entry = {
                    "caller": caller_function,
                    "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "object": log_object,
                }

                # Log the entry to Redis
                try:
                    self.redis_o.zadd(
                        "FIVEPAISA:LOG",
                        {json.dumps(log_entry, default=json_serializer_default): time.time()},
                    )
                    trading_logger.log_debug(
                        "Object logged to Redis successfully",
                        {"caller_function": caller_function, "object_type": type(any_object).__name__},
                    )
                except Exception as e:
                    context = create_error_context(
                        caller_function=caller_function, object_type=type(any_object).__name__, error=str(e)
                    )
                    raise RedisError(f"Failed to log object to Redis: {str(e)}", context)

            except Exception as e:
                trading_logger.log_error(
                    "Error processing object for logging",
                    e,
                    {"caller_function": caller_function, "object_type": type(any_object).__name__},
                )
                # Continue execution even if logging fails

            return any_object

        except (ValidationError, RedisError):
            raise
        except Exception as e:
            context = create_error_context(object_type=type(any_object).__name__, error=str(e))
            raise ValidationError(f"Unexpected error in log_and_return: {str(e)}", context)

    @log_execution_time
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def _validate_quantity(self, quantity):
        """
        Validate quantity parameter that can be int, float, or string representation.

        Args:
            quantity: Quantity value to validate

        Returns:
            bool: True if valid quantity, False otherwise
        """
        try:
            if isinstance(quantity, (int, float)):
                return quantity >= 0
            elif isinstance(quantity, str) and quantity.strip():
                # Try to convert string to float
                float_val = float(quantity.strip())
                return float_val >= 0
            else:
                return False
        except (ValueError, TypeError):
            return False

    @log_execution_time
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def update_symbology(self, **kwargs):
        """
        Update symbology mappings with enhanced error handling.

        Args:
            **kwargs: Additional keyword arguments

        Returns:
            pd.DataFrame: Updated symbology codes

        Raises:
            ConfigurationError: If configuration is invalid
            DataError: If symbology data processing fails
            FileNotFoundError: If symbol file is not found
        """
        try:
            trading_logger.log_info("Updating symbology", {"broker_name": self.broker.name})

            try:
                dt_today = get_tradingapi_now().strftime("%Y%m%d")
                symbol_codes_path = config.get(f"{self.account_key}.SYMBOLCODES")

                if not symbol_codes_path:
                    context = create_error_context(
                        broker_name=self.broker.name, config_keys=list(config.configs.keys())
                    )
                    raise ConfigurationError(f"SYMBOLCODES path not found in config for {self.broker.name}", context)

                symbols_path = os.path.join(symbol_codes_path, f"{dt_today}_symbols.csv")

                trading_logger.log_debug("Symbols file path", {"symbols_path": symbols_path, "date": dt_today})

            except Exception as e:
                context = create_error_context(broker_name=self.broker.name, error=str(e))
                raise ConfigurationError(f"Error getting symbols path: {str(e)}", context)

            # Load symbols data
            try:
                if not os.path.exists(symbols_path):
                    trading_logger.log_info(
                        "Symbols file not found, generating new data", {"symbols_path": symbols_path}
                    )
                    codes = save_symbol_data(saveToFolder=False)
                    codes = codes.dropna(subset=["long_symbol"])
                else:
                    trading_logger.log_info("Loading existing symbols file", {"symbols_path": symbols_path})
                    codes = pd.read_csv(symbols_path)

                trading_logger.log_debug(
                    "Symbols data loaded", {"data_shape": codes.shape, "columns": list(codes.columns)}
                )

            except FileNotFoundError as e:
                context = create_error_context(symbols_path=symbols_path, error=str(e))
                raise FileNotFoundError(f"Symbols file not found: {str(e)}", context)
            except Exception as e:
                context = create_error_context(symbols_path=symbols_path, error=str(e))
                raise DataError(f"Error loading symbols data: {str(e)}", context)

            # Initialize dictionaries to hold mappings for each exchange
            try:
                if "ApiExch" not in codes.columns:
                    codes["ApiExch"] = codes["Exch"].map(_api_exchange_from_internal)
                codes["Exch"] = codes.apply(lambda row: _internal_exchange(row["Exch"], row["ExchType"]), axis=1)

                self.exchange_mappings = {}

                for exchange, group in codes.groupby("Exch"):
                    try:
                        self.exchange_mappings[exchange] = {
                            "symbol_map": dict(zip(group["long_symbol"], group["Scripcode"])),
                            "contractsize_map": dict(zip(group["long_symbol"], group["LotSize"])),
                            "exchange_map": dict(zip(group["long_symbol"], group["ApiExch"])),
                            "exchangetype_map": dict(zip(group["long_symbol"], group["ExchType"])),
                            "contracttick_map": dict(zip(group["long_symbol"], group["TickSize"])),
                            "symbol_map_reversed": dict(zip(group["Scripcode"], group["long_symbol"])),
                        }

                        trading_logger.log_debug(
                            "Exchange mappings created", {"exchange": exchange, "symbol_count": len(group)}
                        )

                    except Exception as e:
                        trading_logger.log_error(
                            "Error creating mappings for exchange",
                            e,
                            {"exchange": exchange, "group_shape": group.shape},
                        )
                        continue

                trading_logger.log_info(
                    "Symbology update completed",
                    {"total_exchanges": len(self.exchange_mappings), "total_symbols": len(codes)},
                )

            except Exception as e:
                context = create_error_context(codes_shape=codes.shape if codes is not None else None, error=str(e))
                raise DataError(f"Error creating exchange mappings: {str(e)}", context)

            return codes

        except (ConfigurationError, DataError, FileNotFoundError):
            raise
        except Exception as e:
            context = create_error_context(broker_name=self.broker.name, error=str(e))
            raise DataError(f"Unexpected error updating symbology: {str(e)}", context)

    @log_execution_time
    @validate_inputs(redis_db=lambda x: isinstance(x, int) and x >= 0)
    def connect(self, redis_db: int, as_of_date=None):
        """
        Connect to FivePaisa trading platform with enhanced session management.

        Args:
            redis_db: Redis database number
            as_of_date: Optional date (date, datetime, or str YYYYMMDD/YYYY-MM-DD).
                If provided, the broker loads the symbol file for that date.

        Raises:
            ValidationError: If redis_db is invalid
            BrokerConnectionError: If connection fails
            AuthenticationError: If authentication fails
        """
        normalized = _normalize_as_of_date(as_of_date)
        if normalized is not None:
            tradingapi_globals.TRADINGAPI_NOW = normalized
        previous_proxy_env = None
        try:
            from .proxy_utils import set_proxy_env_for_broker
            previous_proxy_env = set_proxy_env_for_broker(self.account_key)
        except Exception:
            pass

        def extract_credentials():
            """Extract credentials from config with validation."""
            try:
                credentials = {
                    "APP_SOURCE": config.get(f"{self.account_key}.APP_SOURCE"),
                    "APP_NAME": config.get(f"{self.account_key}.APP_NAME"),
                    "USER_ID": config.get(f"{self.account_key}.USER_ID"),
                    "PASSWORD": config.get(f"{self.account_key}.PASSWORD"),
                    "USER_KEY": config.get(f"{self.account_key}.USER_KEY"),
                    "ENCRYPTION_KEY": config.get(f"{self.account_key}.ENCRYPTION_KEY"),
                }

                missing_keys = [key for key, value in credentials.items() if not value]
                if missing_keys:
                    context = create_error_context(
                        missing_keys=missing_keys, available_keys=list(config.configs.keys())
                    )
                    raise AuthenticationError(f"Missing required FivePaisa credentials: {missing_keys}", context)

                return credentials
            except Exception as e:
                context = create_error_context(error=str(e), config_keys=list(config.configs.keys()))
                raise AuthenticationError(f"Error extracting credentials: {str(e)}", context)

        def _verify_session(self):
            """Verify if the current session is valid using existing is_connected method."""
            return self.is_connected()

        def _restore_session_from_token(susertoken_path):
            """Attempt to restore session from existing token."""
            try:
                client_id = config.get(f"{self.account_key}.CLIENT_ID")
                if not client_id:
                    trading_logger.log_warning(
                        "CLIENT_ID not configured for session restore", {"broker": self.broker.name}
                    )
                    return False

                with open(susertoken_path, "r") as file:
                    susertoken = file.read().strip()

                if not susertoken:
                    trading_logger.log_warning("Empty token file", {"broker": self.broker.name})
                    return False

                self.api = FivePaisaClient(cred=extract_credentials())
                self.api.set_access_token(susertoken, client_id)

                # Verify the session is actually working
                if _verify_session(self):
                    trading_logger.log_info("Session restored from token", {"broker": self.broker.name})
                    return True
                else:
                    trading_logger.log_warning(
                        "Session restoration failed - token may be invalid", {"broker": self.broker.name}
                    )
                    return False

            except Exception as e:
                trading_logger.log_error("Failed to restore session", e, {"broker": self.broker.name})
                return False

        def _fresh_login_unlocked(susertoken_path):
            """Perform fresh login with TOTP retry logic."""
            try:
                trading_logger.log_info("Performing fresh login", {"broker": self.broker.name})

                self.api = FivePaisaClient(cred=extract_credentials())
                max_attempts = 5

                for attempt in range(1, max_attempts + 1):
                    try:
                        trading_logger.log_info(
                            f"Fresh login attempt {attempt}/{max_attempts}", {"broker": self.broker.name}
                        )

                        totp_token = config.get(f"{self.account_key}.TOTP_TOKEN")
                        if not totp_token:
                            raise AuthenticationError("TOTP_TOKEN not configured")

                        otp = pyotp.TOTP(totp_token).now()
                        client_id = config.get(f"{self.account_key}.CLIENT_ID")
                        pin = config.get(f"{self.account_key}.PIN")

                        if not client_id or not pin:
                            raise AuthenticationError("CLIENT_ID or PIN not configured")

                        self.api.get_totp_session(client_id, otp, pin)

                        if self.api.access_token:
                            trading_logger.log_info(
                                "Fresh login successful", {"broker": self.broker.name, "attempt": attempt}
                            )

                            susertoken = self.api.access_token

                            # Save token
                            try:
                                with open(susertoken_path, "w") as file:
                                    file.write(susertoken)
                                trading_logger.log_info("Token saved successfully", {"broker": self.broker.name})
                                return  # Success, exit retry loop
                            except Exception as e:
                                trading_logger.log_error(
                                    "Failed to save token",
                                    e,
                                    {"broker": self.broker.name, "susertoken_path": susertoken_path},
                                )
                                # Continue even if save fails, as we have a valid session
                                return
                        else:
                            trading_logger.log_warning(
                                "Login attempt failed - no access token",
                                {"broker": self.broker.name, "attempt": attempt, "max_attempts": max_attempts},
                            )
                            if attempt < max_attempts:
                                time.sleep(40)  # Wait for fresh TOTP
                            else:
                                raise AuthenticationError("Login failed - no access token received")

                    except Exception as e:
                        trading_logger.log_error(
                            f"Login attempt {attempt} failed",
                            e,
                            {"broker": self.broker.name, "attempt": attempt, "max_attempts": max_attempts},
                        )
                        if attempt < max_attempts:
                            time.sleep(40)  # Wait for fresh TOTP
                        else:
                            raise AuthenticationError(f"Fresh login failed after {max_attempts} attempts: {str(e)}")

            except Exception as e:
                context = create_error_context(susertoken_path=susertoken_path, error=str(e))
                raise AuthenticationError(f"Error in _fresh_login: {str(e)}", context)

        def _fresh_login(susertoken_path):
            """Serialize session replacement locally and across processes using this account."""
            with self._session_refresh_lock:
                token_mtime_before = os.path.getmtime(susertoken_path) if os.path.exists(susertoken_path) else None
                distributed_lock = None
                lock_acquired = False
                try:
                    lock_redis = redis.Redis(db=0, encoding="utf-8", decode_responses=True)
                    distributed_lock = lock_redis.lock(
                        f"fivepaisa:session-refresh:{self.account_key}",
                        timeout=300,
                        blocking_timeout=310,
                    )
                    lock_acquired = bool(distributed_lock.acquire(blocking=True))
                except Exception as e:
                    trading_logger.log_warning(
                        "Distributed FivePaisa session lock unavailable; using process-local lock",
                        {"broker": self.broker.name, "error": str(e)},
                    )

                try:
                    token_mtime_after = os.path.getmtime(susertoken_path) if os.path.exists(susertoken_path) else None
                    token_was_refreshed = token_mtime_after is not None and (
                        token_mtime_before is None or token_mtime_after > token_mtime_before
                    )
                    if lock_acquired and token_was_refreshed and _restore_session_from_token(susertoken_path):
                        self._session_generation += 1
                        trading_logger.log_info(
                            "Reused session refreshed by another process",
                            {"broker": self.broker.name},
                        )
                        return None

                    result = _fresh_login_unlocked(susertoken_path)
                    self._session_generation += 1
                    return result
                finally:
                    if lock_acquired and distributed_lock is not None:
                        try:
                            distributed_lock.release()
                        except Exception:
                            pass

        self._fp_restore_session_from_token = _restore_session_from_token
        self._fp_fresh_login = _fresh_login

        def get_connected():
            """Main connection logic with robust session management."""
            susertoken_path = config.get(f"{self.account_key}.USERTOKEN")

            if not susertoken_path:
                context = create_error_context(broker_name=self.broker.name, config_keys=list(config.configs.keys()))
                raise BrokerConnectionError("USERTOKEN path not configured", context)

            self._fp_susertoken_path = susertoken_path

            # Check if we can use existing token
            if os.path.exists(susertoken_path):
                try:
                    mod_time = os.path.getmtime(susertoken_path)
                    mod_datetime = dt.datetime.fromtimestamp(mod_time)
                    today = dt.datetime.now().date()

                    if mod_datetime.date() == today:
                        trading_logger.log_info(
                            "Attempting to use existing token",
                            {"broker": self.broker.name, "token_date": mod_datetime.date()},
                        )

                        # Try to restore session from token
                        if _restore_session_from_token(susertoken_path):
                            return True  # Successfully connected using existing token
                        else:
                            trading_logger.log_info(
                                "Existing token failed verification, performing fresh login",
                                {"broker": self.broker.name},
                            )
                            # Fall back to fresh login
                            _fresh_login(susertoken_path)
                            return True
                    else:
                        trading_logger.log_info(
                            "Token is from previous day, performing fresh login",
                            {"broker": self.broker.name, "token_date": mod_datetime.date(), "today": today},
                        )
                        _fresh_login(susertoken_path)
                        return True

                except Exception as e:
                    trading_logger.log_error(
                        "Error checking token file, performing fresh login",
                        e,
                        {"broker": self.broker.name, "susertoken_path": susertoken_path},
                    )
                    if isinstance(e, AuthenticationError):
                        trading_logger.log_error(
                            "Fresh login already failed; not retrying again",
                            e,
                            {"broker": self.broker.name, "susertoken_path": susertoken_path},
                        )
                        raise
                    _fresh_login(susertoken_path)
                    return True
            else:
                trading_logger.log_info("No existing token found, performing fresh login", {"broker": self.broker.name})
                _fresh_login(susertoken_path)
                return True

        try:
            trading_logger.log_info("Connecting to FivePaisa", {"redis_db": redis_db, "broker_name": self.broker.name})

            if not config.get(self.account_key):
                context = create_error_context(broker_name=self.account_key, config_keys=list(config.configs.keys()))
                raise BrokerConnectionError(f"Configuration section '{self.account_key}' not found or empty in config", context)

            # Update symbology
            try:
                self.codes = self.update_symbology()
                trading_logger.log_debug(
                    "Symbology updated successfully",
                    {"codes_shape": self.codes.shape if hasattr(self.codes, "shape") else None},
                )
            except Exception as e:
                trading_logger.log_warning("Failed to update symbology", {"error": str(e)})

            # Session replacement is single-flight for publishers sharing this broker instance.
            with self._session_refresh_lock:
                get_connected()
                self._configure_api_proxy_session()
                self._session_generation += 1

            # Set up Redis connection
            try:
                self.redis_o = redis.Redis(db=redis_db, encoding="utf-8", decode_responses=True)
                # Test Redis connection
                self.redis_o.ping()
                trading_logger.log_debug("Redis connection established", {"redis_db": redis_db})
            except Exception as e:
                context = create_error_context(redis_db=redis_db, error=str(e))
                raise BrokerConnectionError(f"Failed to connect to Redis: {str(e)}", context)

            # Set starting order IDs
            try:
                self.starting_order_ids_int = set_starting_internal_ids_int(redis_db=self.redis_o)
                trading_logger.log_debug(
                    "Starting order IDs set", {"starting_order_ids_int": self.starting_order_ids_int}
                )
            except Exception as e:
                trading_logger.log_warning("Failed to set starting order IDs", {"error": str(e), "redis_db": redis_db})

            quote_rate_limit_redis_db = config.get(f"{self.account_key}.QUOTE_RATE_LIMIT_REDIS_DB")
            if quote_rate_limit_redis_db is not None:
                self._quote_rate_limit_redis = redis.Redis(
                    db=int(quote_rate_limit_redis_db), encoding="utf-8", decode_responses=True
                )
                self._quote_rate_limit_redis.ping()
            else:
                self._quote_rate_limit_redis = self.redis_o

            quote_rate_limit_rps = config.get(f"{self.account_key}.QUOTE_RATE_LIMIT_RPS")
            if quote_rate_limit_rps is not None:
                v = float(quote_rate_limit_rps)
                if v <= 0:
                    raise ConfigurationError(f"{self.account_key}.QUOTE_RATE_LIMIT_RPS must be > 0")
                self._quote_rate_limit_interval_secs = 1.0 / v

            historical_rate_limit_rps = config.get(f"{self.account_key}.HISTORICAL_RATE_LIMIT_RPS")
            if historical_rate_limit_rps is not None:
                v = float(historical_rate_limit_rps)
                if v <= 0:
                    raise ConfigurationError(f"{self.account_key}.HISTORICAL_RATE_LIMIT_RPS must be > 0")
                self._historical_rate_limit_interval_secs = 1.0 / v

            stream_request_rate_limit_rps = config.get(f"{self.account_key}.REQUEST_STREAMING_DATA_RATE_LIMIT_RPS")
            if stream_request_rate_limit_rps is not None:
                v = float(stream_request_rate_limit_rps)
                if v <= 0:
                    raise ConfigurationError(f"{self.account_key}.REQUEST_STREAMING_DATA_RATE_LIMIT_RPS must be > 0")
                self._stream_request_rate_limit_interval_secs = 1.0 / v

            trading_logger.log_info("Successfully connected to FivePaisa", {"redis_db": redis_db})
            return True

        except (ValidationError, BrokerConnectionError, AuthenticationError):
            raise
        except Exception as e:
            context = create_error_context(redis_db=redis_db, broker_name=self.broker.name, error=str(e))
            raise BrokerConnectionError(f"Unexpected error connecting to FivePaisa: {str(e)}", context)
        finally:
            try:
                from .proxy_utils import restore_proxy_env
                restore_proxy_env(previous_proxy_env)
            except Exception:
                pass

    @log_execution_time
    @validate_inputs(
        combo_symbol=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        order_size=lambda x: isinstance(x, (int, float)) and int(x) != 0,
    )
    def get_margin_requirement(self, combo_symbol: str, order_size: int, exchange: str = "NSE", mds=None, net: bool = False) -> float:
        """Return margin requirement via py5paisa multi_order_Margin API."""
        try:
            if self.api is None:
                raise BrokerConnectionError("FivePaisa API not connected")

            exch_key = self.map_exchange_for_api(combo_symbol, exchange)
            if exch_key not in self.exchange_mappings:
                raise MarginError(f"Exchange {exchange!r} not loaded in symbol map")

            symbol_map = self.exchange_mappings[exch_key]["symbol_map"]
            exchange_map = self.exchange_mappings[exch_key]["exchange_map"]
            exchangetype_map = self.exchange_mappings[exch_key]["exchangetype_map"]

            order_requests = []
            for long_symbol, leg_ratio in parse_combo_symbol(combo_symbol).items():
                net_qty = int(order_size) * int(leg_ratio)
                if net_qty == 0:
                    continue

                scrip_code = symbol_map.get(long_symbol)
                if scrip_code is None:
                    raise MarginError(f"ScripCode not found for {long_symbol!r}")

                exch = exchange_map.get(long_symbol, "N")
                exch_type = exchangetype_map.get(long_symbol, "D")
                order_type = "B" if net_qty > 0 else "S"

                quote = get_price(self, long_symbol, checks=["bid", "ask"], exchange=exchange, mds=mds)
                price_candidates = [quote.last, quote.ask, quote.bid, quote.prior_close]
                price = next((float(v) for v in price_candidates if not pd.isna(v) and float(v) > 0), 0.0)

                order_requests.append({
                    "Exch": exch,
                    "ExchType": exch_type,
                    "ScripCode": int(scrip_code),
                    "ScripData": "",
                    "PlaceModifyCancel": "P",
                    "OrderType": order_type,
                    "Price": price,
                    "Qty": (_mcx_lots(self.exchange_mappings[exch_key], long_symbol, abs(net_qty))
                            if exch_key == "M" else abs(net_qty)),
                    "IsIntraday": False,
                })

            if not order_requests:
                raise MarginError(f"No valid legs resolved from combo_symbol={combo_symbol!r}")

            _patch_py5paisa_for_mom(self.api)
            body = self.api.multi_order_Margin(
                CoverPositions="Y" if net else "N",
                Orders=order_requests,
            )
            if body is None:
                raise MarginError("multi_order_Margin returned None")
            total = body.get("TotalMarginRequired")
            if total is None:
                raise MarginError(f"Unexpected MultiOrderMargin response: {body}")
            if float(total) < 0:
                raise MarginError(f"MultiOrderMargin returned {total} (market may be closed or scrip invalid)")

            return float(total)

        except (ValidationError, MarginError):
            raise
        except Exception as e:
            context = create_error_context(
                combo_symbol=combo_symbol,
                order_size=order_size,
                exchange=exchange,
                error=str(e),
            )
            raise MarginError(f"Failed to calculate FivePaisa margin requirement: {str(e)}", context)

    @log_execution_time
    @validate_inputs(
        combo_symbol=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        order_size=lambda x: isinstance(x, (int, float)) and int(x) != 0,
    )
    def get_margin_requirement_new(self, combo_symbol: str, order_size: int, exchange: str = "NSE", mds=None) -> float:
        """Return local NSE SPAN margin for a single-leg or multi-leg combo."""
        try:
            if str(exchange or "").upper() not in ("NSE", "N"):
                raise MarginError(f"FivePaisa SPAN margin currently supports NSE only, got exchange={exchange}")

            from .span import SpanEngine

            span_cache_dir = os.path.join(config.get("datapath", os.getcwd()), "span_cache")
            engine = SpanEngine(
                download_dir=span_cache_dir,
                lot_size_lookup=lambda symbol: self.get_min_lot_size(symbol, exchange=exchange),
            )

            for long_symbol, leg_ratio in parse_combo_symbol(combo_symbol).items():
                net_qty = int(order_size) * int(leg_ratio)
                if net_qty == 0:
                    continue

                quote = self.get_quote(long_symbol, exchange=exchange)
                price_candidates = [quote.last, quote.ask, quote.bid, quote.prior_close]
                price = next((float(v) for v in price_candidates if not pd.isna(v) and float(v) > 0), None)
                if price is None:
                    raise MarginError(f"No usable market price found for {long_symbol}")

                engine.add_position(long_symbol, net_qty, price)

            return float(engine.calculate_margin()["total_margin"])

        except (ValidationError, MarginError):
            raise
        except Exception as e:
            context = create_error_context(
                combo_symbol=combo_symbol,
                order_size=order_size,
                exchange=exchange,
                error=str(e),
            )
            raise MarginError(f"Failed to calculate FivePaisa margin requirement: {str(e)}", context)

    @log_execution_time
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def is_connected(self):
        """
        Check if the FivePaisa broker is connected.

        Returns:
            bool: True if connected, False otherwise

        Raises:
            BrokerConnectionError: If connection check fails
        """
        try:
            now = time.monotonic()
            if (
                self._last_is_connected_result is True
                and now - self._last_is_connected_check_ts < self._is_connected_cache_ttl_secs
            ):
                trading_logger.log_debug(
                    "Using cached connection check result",
                    {
                        "broker_type": "FivePaisa",
                        "cache_age_secs": round(now - self._last_is_connected_check_ts, 3),
                    },
                )
                return True

            if not self.api:
                trading_logger.log_warning("API not initialized", {"broker_type": "FivePaisa"})
                self._last_is_connected_result = False
                return False

            # Check margin balance
            try:
                margin_data = self.api.margin()
                if not margin_data or len(margin_data) == 0:
                    trading_logger.log_warning("No margin data available", {"broker_type": "FivePaisa"})
                    self._last_is_connected_result = False
                    return False

                ledger_balance = float(margin_data[0]["Ledgerbalance"])
                funds_payln = float(margin_data[0]["FundsPayln"])
                total_balance = ledger_balance + funds_payln

                trading_logger.log_debug(
                    "Margin check completed",
                    {"ledger_balance": ledger_balance, "funds_payln": funds_payln, "total_balance": total_balance},
                )

            except Exception as e:
                trading_logger.log_error("Error checking margin", e, {"broker_type": "FivePaisa"})
                self._last_is_connected_result = False
                return False

            # Check quote availability
            try:
                quote = self.get_quote("NIFTY_IND___")
                if not quote or quote.last <= 0:
                    trading_logger.log_warning(
                        "Quote check failed", {"broker_type": "FivePaisa", "quote_last": quote.last if quote else None}
                    )
                    self._last_is_connected_result = False
                    return False

                trading_logger.log_debug("Quote check completed", {"quote_last": quote.last, "symbol": "NIFTY_IND___"})

            except Exception as e:
                trading_logger.log_error(
                    "Error checking quote", e, {"broker_type": "FivePaisa", "symbol": "NIFTY_IND___"}
                )
                self._last_is_connected_result = False
                return False

            trading_logger.log_info(
                "Connection check successful",
                {
                    "broker_type": self.broker.name,
                    "total_balance": total_balance,
                    "quote_last": quote.last if quote else None,
                },
            )
            self._last_is_connected_result = True
            self._last_is_connected_check_ts = now
            return True

        except Exception as e:
            context = create_error_context(broker_type="FivePaisa", error=str(e))
            trading_logger.log_error("Connection check failed", e, context)
            self._last_is_connected_result = False
            return False

    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    @log_execution_time
    def get_available_capital(self) -> Dict[str, float]:
        """
        Get available capital/balance for trading (cash + collateral).

        Returns:
            Dict[str, float]: Dictionary with 'cash' and 'collateral' keys containing float values

        Raises:
            BrokerConnectionError: If broker is not connected
            MarketDataError: If balance retrieval fails
        """
        try:
            if not self.is_connected():
                raise BrokerConnectionError("FivePaisa broker is not connected")

            assert self.api is not None  # Type checker assurance after connection check
            margin_data = self.api.margin()
            if not margin_data or len(margin_data) == 0:
                raise MarketDataError("No margin data available")

            row = margin_data[0]
            cash, collateral = _cash_and_collateral_from_margin(row)
            ledger_balance = float(row["Ledgerbalance"])
            funds_payln = _margin_float(row, "FundsPayln")

            used = 0.0
            used_fields = [
                "UtilizedMargin",
                "UsedMargin",
                "MarginUsed",
                "BookedMargin",
                "TotalMargin",
                "utilizedmargin",
                "usedmargin",
                "marginused",
                "MarginUtilized",
            ]
            for field in used_fields:
                if field in margin_data[0]:
                    try:
                        used = float(margin_data[0][field])
                        break
                    except (ValueError, TypeError):
                        continue

            trading_logger.log_debug(
                "Available capital retrieved",
                {
                    "ledger_balance": ledger_balance,
                    "funds_payln": funds_payln,
                    "cash": cash,
                    "collateral": collateral,
                    "used": used,
                    "total_capital": cash + collateral,
                },
            )
            return {"cash": cash, "collateral": collateral, "used": used}

        except (BrokerConnectionError, MarketDataError):
            raise
        except Exception as e:
            context = create_error_context(error=str(e))
            trading_logger.log_error("Error getting available capital", e, context)
            raise MarketDataError(f"Failed to get available capital: {str(e)}", context)

    @log_execution_time
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def disconnect(self):
        """
        Disconnect from the FivePaisa trading platform.

        Raises:
            BrokerConnectionError: If disconnection fails
        """
        try:
            trading_logger.log_info("Disconnecting from FivePaisa", {"broker_type": self.broker.name})

            # Stop streaming if active
            try:
                self.stop_streaming()
            except Exception as e:
                trading_logger.log_warning("Failed to stop streaming during disconnect", {"error": str(e)})

            # Clear API reference
            if self.api:
                self.api = None
                trading_logger.log_info("API reference cleared", {"broker_type": self.broker.name})
            self.subscribe_thread = None

            trading_logger.log_info("Successfully disconnected from FivePaisa", {"broker_type": self.broker.name})
            return True

        except Exception as e:
            context = create_error_context(broker_type=self.broker.name, error=str(e))
            raise BrokerConnectionError(f"Failed to disconnect from FivePaisa: {str(e)}", context)

    @log_execution_time
    @validate_inputs(order=lambda x: isinstance(x, Order))
    def place_order(self, order: Order, **kwargs) -> Order:
        """
        Place an order with the FivePaisa broker with enhanced error handling.

        Args:
            order: Order object to place
            **kwargs: Additional order parameters

        Returns:
            Order: Updated order object

        Raises:
            ValidationError: If order parameters are invalid
            OrderError: If order placement fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            # Validate mandatory keys
            mandatory_keys = [
                "long_symbol",
                "order_type",
                "quantity",
                "price",
                "exchange",
                "exchange_segment",
                "internal_order_id",
                "paper",
            ]
            order_dict = order.to_dict()
            missing_keys = [key for key in mandatory_keys if key not in order_dict or order_dict[key] is None]

            if missing_keys:
                context = create_error_context(
                    missing_keys=missing_keys, available_keys=list(order_dict.keys()), order_data=order_dict
                )
                raise ValidationError(f"Missing mandatory keys: {', '.join(missing_keys)}", context)

            # Set broker and get scrip code
            order.broker = self.broker
            try:
                if str(order.exchange).upper() == "MCX":
                    order.exchange = "M"
                mapping = self.exchange_mappings[order.exchange]
                order.scrip_code = mapping["symbol_map"].get(order.long_symbol, None)
            except KeyError as e:
                context = create_error_context(
                    exchange=order.exchange,
                    long_symbol=order.long_symbol,
                    available_exchanges=list(self.exchange_mappings.keys()),
                )
                raise OrderError(f"Exchange mapping not found: {str(e)}", context)

            orig_order_type = order.order_type

            # Check if we can place the order
            if order.scrip_code is not None or order.paper:
                has_trigger = not math.isnan(order.trigger_price)
                if has_trigger:
                    order.is_stoploss_order = True
                    order.stoploss_price = order.trigger_price
                # Map order type
                if order.order_type in ["BUY", "COVER"]:
                    order.order_type = "B"
                elif order.order_type in ["SHORT", "SELL"]:
                    order.order_type = "S"
                else:
                    context = create_error_context(
                        order_type=order.order_type, valid_types=["BUY", "COVER", "SHORT", "SELL"]
                    )
                    raise ValidationError(f"Invalid order type: {order.order_type}", context)

                order.remote_order_id = get_tradingapi_now().strftime("%Y%m%d%H%M%S%f")[:-4]

                if not order.paper:
                    # Real order placement
                    try:
                        quantity = order.quantity
                        disclosed = getattr(order, "disqty", 0)
                        if order.exchange == "M":
                            quantity = _mcx_lots(mapping, order.long_symbol, quantity)
                            if disclosed and float(disclosed):
                                disclosed = _mcx_lots(mapping, order.long_symbol, disclosed)

                        # Place order with API
                        payload = {
                            "OrderType": order.order_type,
                            "Exchange": mapping["exchange_map"].get(order.long_symbol, _api_exchange_from_internal(order.exchange)),
                            "ExchangeType": mapping["exchangetype_map"].get(order.long_symbol, order.exchange_segment),
                            "ScripCode": order.scrip_code,
                            "Qty": quantity,
                            "Price": order.price,
                            "RemoteOrderID": order.remote_order_id,
                            "IsStopLossOrder": bool(order.is_stoploss_order),
                            "StopLossPrice": order.stoploss_price if has_trigger else order.stoploss_price,
                            "DisQty": disclosed,
                            "IsIntraday": bool(order.is_intraday),
                            "AHPlaced": order.ahplaced,
                            "IOCOrder": bool(order.ioc_order),
                        }
                        if has_trigger:
                            payload["TriggerPrice"] = order.trigger_price

                        # Verify API is connected before making call
                        if not self.api:
                            context = create_error_context(
                                order_data=order.to_dict(),
                                payload=payload,
                            )
                            raise BrokerConnectionError(
                                "FivePaisa API client is not initialized. Please call connect() first.", context
                            )

                        # Make API call with error handling
                        try:
                            out = self.api.place_order(**payload)
                        except Exception as api_error:
                            context = create_error_context(
                                order_data=order.to_dict(),
                                payload=payload,
                                api_error=str(api_error),
                                api_error_type=type(api_error).__name__,
                            )
                            trading_logger.log_error(
                                "Exception during FivePaisa API place_order call",
                                api_error,
                                context,
                            )
                            raise OrderError(f"FivePaisa API call failed: {str(api_error)}", context)

                        trading_logger.log_info(
                            "FivePaisa order info",
                            {
                                "order_info": json.dumps(out, indent=4, default=str),
                                "long_symbol": order.long_symbol,
                                "broker_order_id": order.broker_order_id if hasattr(order, "broker_order_id") else None,
                            },
                        )

                        if out is not None:
                            # Update order with response
                            order.exch_order_id = out.get("ExchOrderID")
                            # Convert broker_order_id to string as API returns integer but validation expects string
                            broker_order_id_raw = out.get("BrokerOrderID")
                            order.broker_order_id = str(broker_order_id_raw) if broker_order_id_raw is not None else ""
                            order.local_order_id = out.get("LocalOrderID")
                            order.order_type = orig_order_type
                            order.orderRef = order.internal_order_id
                            order.message = out.get("Message")
                            order.status = out.get("Status")

                            # Get exchange order ID
                            try:
                                order.exch_order_id = self._get_exchange_order_id(
                                    order.broker_order_id, order, delete=False
                                )
                            except Exception as e:
                                trading_logger.log_warning(
                                    "Failed to get exchange order ID",
                                    {"broker_order_id": order.broker_order_id, "error": str(e)},
                                )

                            # Get order info
                            try:
                                fills = self.get_order_info(broker_order_id=order.broker_order_id, order=order)
                                order.status = fills.status
                                order.exch_order_id = fills.exchange_order_id

                                if fills.status == OrderStatus.REJECTED:
                                    trading_logger.log_warning(
                                        "Order rejected by broker",
                                        {"order": str(order), "broker_order_id": order.broker_order_id},
                                    )
                                    return order

                                if fills.fill_price > 0:
                                    order.price = fills.fill_price

                            except Exception as e:
                                trading_logger.log_error(
                                    "Failed to get order info",
                                    e,
                                    {"broker_order_id": order.broker_order_id, "order": str(order)},
                                )

                            trading_logger.log_info("Placed Order", {"order": str(order)})
                            self.log_and_return(order)
                            return order
                        else:
                            # API returned None - check if order was actually placed (idempotency check)
                            trading_logger.log_warning(
                                "FivePaisa API returned None, checking if order already exists by remote_order_id",
                                {
                                    "remote_order_id": order.remote_order_id,
                                    "internal_order_id": order.internal_order_id,
                                    "long_symbol": order.long_symbol,
                                },
                            )

                            # Check if order with same remote_order_id already exists
                            existing_order = self._check_order_exists_by_remote_id(
                                order.remote_order_id, order.exchange, order.scrip_code
                            )

                            if existing_order:
                                # Order already exists! Skip placing new order and update Redis with existing details
                                trading_logger.log_info(
                                    "Order already exists with same remote_order_id, retrieving details to avoid duplicate",
                                    {
                                        "remote_order_id": order.remote_order_id,
                                        "existing_broker_order_id": existing_order.get("BrokerOrderID"),
                                    },
                                )

                                # Update order with existing order details
                                broker_order_id_raw = existing_order.get("BrokerOrderID")
                                order.broker_order_id = (
                                    str(broker_order_id_raw) if broker_order_id_raw is not None else ""
                                )
                                order.exch_order_id = existing_order.get("ExchOrderID") or "0"
                                order.local_order_id = existing_order.get("LocalOrderID") or 0
                                order.order_type = orig_order_type
                                order.orderRef = order.internal_order_id
                                order.message = existing_order.get("Message") or ""

                                # Get full order info to get accurate status and fill price
                                if order.broker_order_id and order.broker_order_id != "0":
                                    try:
                                        fills = self.get_order_info(broker_order_id=order.broker_order_id, order=order)
                                        order.status = fills.status
                                        order.exch_order_id = fills.exchange_order_id
                                        if fills.fill_price > 0:
                                            order.price = fills.fill_price
                                    except Exception as e:
                                        trading_logger.log_warning(
                                            "Failed to get full order info for existing order, using basic status",
                                            {"broker_order_id": order.broker_order_id, "error": str(e)},
                                        )
                                        # Fallback to basic status from API response - convert string to enum if needed
                                        api_status = existing_order.get("Status")
                                        if api_status:
                                            try:
                                                # Try to convert string status to enum
                                                if isinstance(api_status, str):
                                                    order.status = OrderStatus[api_status.upper()]
                                                elif isinstance(api_status, OrderStatus):
                                                    order.status = api_status
                                                else:
                                                    order.status = OrderStatus.UNDEFINED
                                            except (KeyError, AttributeError):
                                                order.status = OrderStatus.UNDEFINED
                                        else:
                                            order.status = OrderStatus.UNDEFINED
                                else:
                                    # No broker_order_id available, set status to UNDEFINED
                                    trading_logger.log_warning(
                                        "No broker_order_id available for existing order",
                                        {"remote_order_id": order.remote_order_id},
                                    )
                                    order.status = OrderStatus.UNDEFINED

                                # Update Redis with the existing order details (same as successful order placement)
                                # Only update Redis if we have a valid broker_order_id
                                if order.broker_order_id and order.broker_order_id != "0":
                                    try:
                                        # Store full order dict in Redis keyed by broker_order_id
                                        self.redis_o.hmset(
                                            str(order.broker_order_id),
                                            {key: str(val) for key, val in order.to_dict().items()},
                                        )

                                        # Update entry_keys or exit_keys based on order type
                                        if order.order_type in ["BUY", "SHORT"]:
                                            current_entry_keys = self.redis_o.hget(
                                                order.internal_order_id, "entry_keys"
                                            )
                                            if (
                                                current_entry_keys is None
                                                or str(order.broker_order_id) not in current_entry_keys
                                            ):
                                                new_entry_keys = (
                                                    str(order.broker_order_id)
                                                    if current_entry_keys is None
                                                    else current_entry_keys + " " + str(order.broker_order_id)
                                                )
                                                self.redis_o.hset(order.orderRef, "entry_keys", new_entry_keys)
                                                self.redis_o.hset(
                                                    order.internal_order_id, "long_symbol", order.long_symbol
                                                )

                                        elif order.order_type in ["SELL", "COVER"]:
                                            current_exit_keys = self.redis_o.hget(order.internal_order_id, "exit_keys")
                                            if (
                                                current_exit_keys is None
                                                or str(order.broker_order_id) not in current_exit_keys
                                            ):
                                                new_exit_keys = (
                                                    str(order.broker_order_id)
                                                    if current_exit_keys is None
                                                    else current_exit_keys + " " + str(order.broker_order_id)
                                                )
                                                self.redis_o.hset(order.orderRef, "exit_keys", new_exit_keys)

                                        trading_logger.log_info(
                                            "Updated Redis with existing order details",
                                            {
                                                "broker_order_id": order.broker_order_id,
                                                "internal_order_id": order.internal_order_id,
                                                "order_type": order.order_type,
                                            },
                                        )
                                    except Exception as e:
                                        trading_logger.log_error(
                                            "Failed to update Redis with existing order details",
                                            e,
                                            {
                                                "broker_order_id": order.broker_order_id,
                                                "internal_order_id": order.internal_order_id,
                                            },
                                        )
                                else:
                                    trading_logger.log_warning(
                                        "Skipping Redis update - broker_order_id is empty or '0'",
                                        {
                                            "broker_order_id": order.broker_order_id,
                                            "internal_order_id": order.internal_order_id,
                                        },
                                    )

                                trading_logger.log_info(
                                    "Retrieved and synced existing order to prevent duplicate placement",
                                    {"order": str(order), "broker_order_id": order.broker_order_id},
                                )
                                self.log_and_return(order)
                                return order

                            else:
                                # Order doesn't exist - this is a real failure
                                context = create_error_context(
                                    order_data=order.to_dict(),
                                    api_response=out,
                                    payload_sent=payload,
                                    api_connected=bool(self.api),
                                    remote_order_id=order.remote_order_id,
                                )
                                trading_logger.log_error(
                                    "FivePaisa API returned None and order does not exist on broker",
                                    None,
                                    context,
                                )
                                raise OrderError(
                                    "FivePaisa API returned None for order placement and order not found on broker. "
                                    "This may indicate: 1) API connection issue, 2) Invalid order parameters, "
                                    "3) Broker rejection, 4) Network timeout. Check logs for details.",
                                    context,
                                )

                    except Exception as e:
                        context = create_error_context(order_data=order.to_dict(), error=str(e))
                        raise OrderError(f"Failed to place real order: {str(e)}", context)
                else:
                    # Paper order
                    try:
                        order.order_type = orig_order_type
                        order.exch_order_id = str(secrets.randbelow(10**15)) + "P"
                        order.broker_order_id = str(secrets.randbelow(10**8)) + "P"
                        order.orderRef = order.internal_order_id
                        order.message = "Paper Order"
                        order.status = OrderStatus.FILLED
                        order.scrip_code = 0 if order.scrip_code is None else order.scrip_code

                        trading_logger.log_info("Placed Paper Order", {"order": str(order)})

                    except Exception as e:
                        context = create_error_context(order_data=order.to_dict(), error=str(e))
                        raise OrderError(f"Failed to place paper order: {str(e)}", context)

                self.log_and_return(order)
                return order
            else:
                # No scrip code found
                context = create_error_context(
                    long_symbol=order.long_symbol,
                    exchange=order.exchange,
                    scrip_code=order.scrip_code,
                    paper=order.paper,
                )
                trading_logger.log_info("No broker identifier found for symbol", {"long_symbol": order.long_symbol})
                self.log_and_return(order)
                return order

        except (ValidationError, OrderError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(order_data=order.to_dict() if order else None, error=str(e))
            raise OrderError(f"Unexpected error placing order: {str(e)}", context)

    @log_execution_time
    @validate_inputs(
        broker_order_id=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        new_price=lambda x: isinstance(x, (int, float)) and x >= 0,
        new_quantity=lambda x: bool(
            isinstance(x, (int, float, str))
            and (isinstance(x, (int, float)) and x >= 0 or (isinstance(x, str) and x.strip() and float(x.strip()) >= 0))
        ),
    )
    def modify_order(self, **kwargs) -> Order:
        """
        Modify an existing order with the FivePaisa broker with enhanced error handling.

        Args:
            **kwargs:
                broker_order_id (str): Broker order ID to modify.
                new_price (float): New limit price (0 for market).
                new_quantity (int): New total quantity.
                order (Order, optional): Order object to bootstrap Redis state if not cached.

        Returns:
            Order: Updated order object

        Raises:
            ValidationError: If modification parameters are invalid
            OrderError: If order modification fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            # Validate mandatory keys
            mandatory_keys = ["broker_order_id", "new_price", "new_quantity"]
            missing_keys = [key for key in mandatory_keys if key not in kwargs]
            if missing_keys:
                context = create_error_context(missing_keys=missing_keys, available_keys=list(kwargs.keys()))
                raise ValidationError(f"Missing mandatory keys: {', '.join(missing_keys)}", context)

            broker_order_id = str(kwargs.get("broker_order_id", "0"))
            new_price = float(kwargs.get("new_price", 0))
            new_quantity = kwargs.get("new_quantity", 0)

            # Check connection before proceeding
            if not self.is_connected():
                raise BrokerConnectionError("FivePaisa broker is not connected")

            assert self.api is not None  # Type checker assurance after connection check

            # Validate parameters
            if not broker_order_id or broker_order_id == "0":
                context = create_error_context(broker_order_id=broker_order_id)
                raise ValidationError("Invalid broker_order_id", context)

            if new_price < 0:
                context = create_error_context(new_price=new_price)
                raise ValidationError("New price cannot be negative", context)

            if new_quantity < 0:
                context = create_error_context(new_quantity=new_quantity)
                raise ValidationError("New quantity cannot be negative", context)

            # Get order from Redis
            try:
                order_data = self.redis_o.hgetall(broker_order_id)
                if not order_data:
                    context = create_error_context(broker_order_id=broker_order_id)
                    raise OrderError("Order not found in Redis", context)
                order = Order(**order_data)
            except Exception as e:
                context = create_error_context(broker_order_id=broker_order_id, error=str(e))
                raise OrderError(f"Failed to retrieve order from Redis: {str(e)}", context)

            # Get current order info
            try:
                fills = self.get_order_info(broker_order_id=broker_order_id, order=order)
            except Exception as e:
                trading_logger.log_error(
                    "Failed to get order info", e, {"broker_order_id": broker_order_id, "order": str(order)}
                )
                fills = None

            if fills and fills.status in [OrderStatus.UNDEFINED, OrderStatus.PENDING]:
                trading_logger.log_warning(
                    "Order not active with exchange",
                    {"broker_order_id": broker_order_id, "status": fills.status.name if fills.status else None},
                )

            order.status = fills.status if fills else OrderStatus.UNDEFINED

            if order.status in [OrderStatus.OPEN]:
                # Determine if this is an entry or exit order based on order_type
                # BUY/SHORT are entry orders, SELL/COVER are exit orders
                order_side = "entry" if order.order_type in ["BUY", "SHORT"] else "exit"
                trading_logger.log_info(
                    f"Modifying {order_side} order",
                    {
                        "broker_order_id": broker_order_id,
                        "old_price": order.price,
                        "new_price": new_price,
                        "old_quantity": order.quantity,
                        "new_quantity": new_quantity,
                        "current_fills": str(fills.fill_size) if fills else "0",
                        "long_symbol": order.long_symbol,
                    },
                )

                try:
                    exch_order_id = order.exch_order_id

                    if order.exchange == "M":
                        order_quantity = _mcx_lots(self.exchange_mappings["M"], order.long_symbol, new_quantity)
                    else:
                        order_quantity = new_quantity - (fills.fill_size if fills else 0)
                        order_quantity = order_quantity if order_quantity > 0 else 0

                    # Modify order with API
                    # Convert numpy/pandas types to native Python types before passing to SDK
                    # The SDK's set_payload doesn't convert types, and JSON serialization fails with int64/float64
                    try:
                        # Convert to native types for JSON serialization
                        native_exch_order_id = (
                            int(exch_order_id) if isinstance(exch_order_id, np.integer) else str(exch_order_id)
                        )
                        native_price = float(new_price) if isinstance(new_price, np.floating) else float(new_price)
                        native_qty = (
                            int(order_quantity) if isinstance(order_quantity, np.integer) else int(order_quantity)
                        )
                        out = self.api.modify_order(
                            ExchOrderID=native_exch_order_id, Price=native_price, Qty=native_qty
                        )
                    except Exception as e:
                        trading_logger.log_error(
                            "Exception during SDK modify_order call",
                            e,
                            {
                                "exch_order_id": exch_order_id,
                                "price": new_price,
                                "qty": order_quantity,
                                "broker_order_id": broker_order_id,
                                "long_symbol": order.long_symbol,
                            },
                        )
                        out = None

                    if out is None:
                        context = create_error_context(
                            broker_order_id=broker_order_id,
                            exch_order_id=exch_order_id,
                            new_price=new_price,
                            order_quantity=order_quantity,
                            long_symbol=order.long_symbol,
                        )
                        trading_logger.log_error(
                            "Error modifying order - API returned None",
                            None,
                            context,
                        )
                        raise OrderError("API returned None for order modification", context)

                    self.log_and_return(out)

                    if out.get("Status") == 0:
                        # Update order with new values
                        order.price_type = new_price
                        order.quantity = new_quantity
                        order.price = new_price
                        response_id = str(out.get("BrokerOrderID") or "").strip()
                        order.broker_order_id = response_id if response_id not in ("", "0") else str(broker_order_id)

                        # Get updated order info
                        try:
                            order_info = self.get_order_info(broker_order_id=order.broker_order_id, order=order)
                            order.status = order_info.status
                            order.exch_order_id = order_info.exchange_order_id
                        except Exception as e:
                            trading_logger.log_error(
                                "Failed to get updated order info", e, {"broker_order_id": order.broker_order_id}
                            )

                        # Update broker order ID
                        try:
                            self._update_broker_order_id(order.internal_order_id, broker_order_id, order.broker_order_id)
                        except Exception as e:
                            trading_logger.log_warning(
                                "Failed to update broker order ID",
                                {
                                    "internal_order_id": order.internal_order_id,
                                    "old_broker_order_id": broker_order_id,
                                    "new_broker_order_id": out["BrokerOrderID"],
                                    "error": str(e),
                                },
                            )

                        # Update Redis
                        try:
                            self.redis_o.hmset(
                                order.broker_order_id, {key: str(val) for key, val in order.to_dict().items()}
                            )
                        except Exception as e:
                            trading_logger.log_error(
                                "Failed to update Redis",
                                e,
                                {"broker_order_id": order.broker_order_id, "order_data": order.to_dict()},
                            )

                        # Update order status
                        try:
                            fills = update_order_status(self, order.internal_order_id, order.broker_order_id)
                            if fills is not None:
                                order.status = fills.status
                            else:
                                order.status = OrderStatus.UNDEFINED
                        except Exception as e:
                            trading_logger.log_error(
                                "Failed to update order status",
                                e,
                                {
                                    "internal_order_id": order.internal_order_id,
                                    "broker_order_id": order.broker_order_id,
                                },
                            )

                        trading_logger.log_info(
                            "Order modified successfully",
                            {
                                "broker_order_id": order.broker_order_id,
                                "new_price": new_price,
                                "new_quantity": new_quantity,
                            },
                        )
                    else:
                        trading_logger.log_error(
                            "Order modification failed - broker returned non-OK status",
                            None,
                            {
                                "broker_order_id": broker_order_id,
                                "old_price": order.price,
                                "new_price": new_price,
                                "old_quantity": order.quantity,
                                "new_quantity": new_quantity,
                                "long_symbol": order.long_symbol,
                                "api_status": out.get("Status"),
                                "api_response": out,
                            },
                        )

                except Exception as e:
                    context = create_error_context(
                        broker_order_id=broker_order_id, new_price=new_price, new_quantity=new_quantity, error=str(e)
                    )
                    raise OrderError(f"Failed to modify order: {str(e)}", context)
            else:
                trading_logger.log_info(
                    "Order status does not allow modification",
                    {"broker_order_id": broker_order_id, "status": order.status.name if order.status else None},
                )

            self.log_and_return(order)
            return order

        except (ValidationError, OrderError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(kwargs=kwargs, error=str(e))
            raise OrderError(f"Unexpected error modifying order: {str(e)}", context)

    @log_execution_time
    @validate_inputs(broker_order_id=lambda x: isinstance(x, str) and len(x.strip()) > 0)
    def _request_cancel_broker_side_terminal_order(self, order: Order) -> bool:
        if is_missing_exchange_order_id(getattr(order, "exch_order_id", None)):
            trading_logger.log_info(
                "FivePaisa order blocked before exchange; marking cancelled locally",
                {"broker_order_id": order.broker_order_id, "message": order.message},
            )
            return False
        return super()._request_cancel_broker_side_terminal_order(order)

    @log_execution_time
    @validate_inputs(broker_order_id=lambda x: isinstance(x, str) and len(x.strip()) > 0)
    def cancel_order(self, **kwargs) -> Order:
        """
        Cancel an existing order with the FivePaisa broker with enhanced error handling.

        Args:
            **kwargs: Order cancellation parameters including:
                - broker_order_id: Broker order ID to cancel

        Returns:
            Order: Updated order object

        Raises:
            ValidationError: If cancellation parameters are invalid
            OrderError: If order cancellation fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            # Validate mandatory keys
            mandatory_keys = ["broker_order_id"]
            missing_keys = [key for key in mandatory_keys if key not in kwargs]
            if missing_keys:
                context = create_error_context(missing_keys=missing_keys, available_keys=list(kwargs.keys()))
                raise ValidationError(f"Missing mandatory keys: {', '.join(missing_keys)}", context)

            broker_order_id = str(kwargs.get("broker_order_id", "0"))

            # Validate broker_order_id
            if not broker_order_id or broker_order_id == "0":
                context = create_error_context(broker_order_id=broker_order_id)
                raise ValidationError("Invalid broker_order_id", context)

            # Get order from Redis
            try:
                order_data = self.redis_o.hgetall(broker_order_id)
                if not order_data:
                    context = create_error_context(broker_order_id=broker_order_id)
                    raise OrderError("Order not found in Redis", context)
                order = Order(**order_data)
            except Exception as e:
                context = create_error_context(broker_order_id=broker_order_id, error=str(e))
                raise OrderError(f"Failed to retrieve order from Redis: {str(e)}", context)

            if order.status in [OrderStatus.OPEN, OrderStatus.PENDING, OrderStatus.UNDEFINED]:
                try:
                    try:
                        valid_date = parse_datetime(order.remote_order_id[:8])
                        date_matches = valid_date.strftime("%Y-%m-%d") == dt.datetime.today().strftime("%Y-%m-%d")
                    except (ValueError, TypeError):
                        date_matches = False
                    if date_matches:
                        # Get current order info
                        try:
                            fills = self.get_order_info(
                                broker_order_id=broker_order_id,
                                order=order,
                                resolve_terminal=kwargs.get("resolve_terminal", False),
                            )
                        except Exception as e:
                            trading_logger.log_error(
                                "Failed to get order info for cancellation",
                                e,
                                {"broker_order_id": broker_order_id, "order": str(order)},
                            )
                            fills = None

                        if fills and fills.fill_size < round(float(order.quantity)):
                            trading_logger.log_info(
                                "Cancelling broker order",
                                {
                                    "broker_order_id": broker_order_id,
                                    "long_symbol": order.long_symbol,
                                    "filled": str(fills.fill_size),
                                    "ordered": order.quantity,
                                },
                            )

                            # Cancel order with API
                            try:
                                if self.api is None:
                                    raise BrokerConnectionError("API client not initialized")
                                out = self.api.cancel_order(exch_order_id=order.exch_order_id)
                                if out is not None:
                                    self.log_and_return(out)

                                if out and "BrokerOrderID" in out:
                                    # Convert broker_order_id to string for consistency
                                    response_id = str(out["BrokerOrderID"] or "").strip()
                                    order.broker_order_id = response_id if response_id not in ("", "0") else str(broker_order_id)

                                    # Update broker order ID
                                    try:
                                        self._update_broker_order_id(
                                            order.internal_order_id, broker_order_id, order.broker_order_id
                                        )
                                    except Exception as e:
                                        trading_logger.log_warning(
                                            "Failed to update broker order ID",
                                            {
                                                "internal_order_id": order.internal_order_id,
                                                "old_broker_order_id": broker_order_id,
                                                "new_broker_order_id": out["BrokerOrderID"],
                                                "error": str(e),
                                            },
                                        )

                                    # Update Redis
                                    try:
                                        self.redis_o.hmset(
                                            order.broker_order_id,
                                            {key: str(val) for key, val in order.to_dict().items()},
                                        )
                                    except Exception as e:
                                        trading_logger.log_error(
                                            "Failed to update Redis",
                                            e,
                                            {"broker_order_id": order.broker_order_id, "order_data": order.to_dict()},
                                        )

                                    # Update order status
                                    try:
                                        fills = update_order_status(
                                            self, order.internal_order_id, order.broker_order_id, eod=True
                                        )
                                        self.log_and_return(fills)
                                        if fills is not None:
                                            order.status = fills.status
                                            order.quantity = fills.fill_size
                                            order.price = fills.fill_price
                                        else:
                                            order.status = OrderStatus.UNDEFINED
                                    except Exception as e:
                                        trading_logger.log_error(
                                            "Failed to update order status",
                                            e,
                                            {
                                                "internal_order_id": order.internal_order_id,
                                                "broker_order_id": order.broker_order_id,
                                            },
                                        )

                                    trading_logger.log_info(
                                        "Order cancelled successfully",
                                        {"broker_order_id": order.broker_order_id, "symbol": order.long_symbol},
                                    )
                                else:
                                    trading_logger.log_warning(
                                        "Order cancellation failed",
                                        {"broker_order_id": broker_order_id, "api_response": out},
                                    )

                            except Exception as e:
                                context = create_error_context(
                                    broker_order_id=broker_order_id, exch_order_id=order.exch_order_id, error=str(e)
                                )
                                raise OrderError(f"Failed to cancel order: {str(e)}", context)
                        else:
                            trading_logger.log_info(
                                "Order already filled or cannot be cancelled",
                                {
                                    "broker_order_id": broker_order_id,
                                    "fill_size": fills.fill_size if fills else None,
                                    "order_quantity": order.quantity,
                                },
                            )
                    else:
                        trading_logger.log_info(
                            "Order is not from today",
                            {
                                "broker_order_id": broker_order_id,
                                "valid_date": valid_date,
                                "today": dt.datetime.today().strftime("%Y-%m-%d"),
                            },
                        )
                except Exception as e:
                    context = create_error_context(
                        broker_order_id=broker_order_id,
                        order_status=order.status.name if order.status else None,
                        error=str(e),
                    )
                    raise OrderError(f"Error processing order cancellation: {str(e)}", context)
            else:
                trading_logger.log_info(
                    "Order status does not allow cancellation",
                    {"broker_order_id": broker_order_id, "status": order.status.name if order.status else None},
                )

            self.log_and_return(order)
            return order

        except (ValidationError, OrderError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(kwargs=kwargs, error=str(e))
            raise OrderError(f"Unexpected error cancelling order: {str(e)}", context)

    @log_execution_time
    @validate_inputs(
        internal_order_id=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        old_broker_order_id=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        new_broker_order_id=lambda x: ((isinstance(x, str) and len(x.strip()) > 0) or isinstance(x, int)),
    )
    def _update_broker_order_id(self, internal_order_id: str, old_broker_order_id: str, new_broker_order_id: str):
        """
        Update broker order ID in Redis with enhanced error handling.

        Args:
            internal_order_id: Internal order ID
            old_broker_order_id: Old broker order ID
            new_broker_order_id: New broker order ID

        Raises:
            ValidationError: If parameters are invalid
            RedisError: If Redis operations fail
        """
        old_broker_order_id = str(old_broker_order_id).strip()
        new_broker_order_id = str(new_broker_order_id or "").strip()
        if new_broker_order_id in ("", "0") or old_broker_order_id in ("", "0"):
            raise ValidationError("Cannot remap an invalid broker order ID")
        if old_broker_order_id == new_broker_order_id:
            return
        try:
            trading_logger.log_debug(
                "Updating broker order ID",
                {
                    "internal_order_id": internal_order_id,
                    "old_broker_order_id": old_broker_order_id,
                    "new_broker_order_id": new_broker_order_id,
                },
            )

            # Retrieve the entry keys
            try:
                entry_keys = self.redis_o.hget(internal_order_id, "entry_keys")
            except Exception as e:
                context = create_error_context(internal_order_id=internal_order_id, error=str(e))
                raise RedisError(f"Failed to retrieve entry keys: {str(e)}", context)

            # Initialize new_entry_keys as None
            new_entry_keys = None
            new_exit_keys = None

            # Check if broker_order_id is in entry_keys
            if entry_keys and old_broker_order_id in entry_keys.split():
                new_entry_keys = " ".join(new_broker_order_id if k == old_broker_order_id else k for k in entry_keys.split())
                trading_logger.log_debug(
                    "Found broker order ID in entry keys",
                    {
                        "internal_order_id": internal_order_id,
                        "old_broker_order_id": old_broker_order_id,
                        "new_broker_order_id": new_broker_order_id,
                    },
                )
            else:
                # Retrieve the exit keys if broker_order_id is not in entry_keys
                try:
                    exit_keys = self.redis_o.hget(internal_order_id, "exit_keys")
                except Exception as e:
                    context = create_error_context(internal_order_id=internal_order_id, error=str(e))
                    raise RedisError(f"Failed to retrieve exit keys: {str(e)}", context)

                if exit_keys and old_broker_order_id in exit_keys.split():
                    new_exit_keys = " ".join(new_broker_order_id if k == old_broker_order_id else k for k in exit_keys.split())
                    trading_logger.log_debug(
                        "Found broker order ID in exit keys",
                        {
                            "internal_order_id": internal_order_id,
                            "old_broker_order_id": old_broker_order_id,
                            "new_broker_order_id": new_broker_order_id,
                        },
                    )

            # Perform Redis operations only if broker_order_id is found in either entry_keys or exit_keys
            if new_entry_keys is not None or new_exit_keys is not None:
                try:
                    pipe = self.redis_o.pipeline()
                    if new_entry_keys is not None:
                        pipe.hset(internal_order_id, "entry_keys", new_entry_keys)
                    if new_exit_keys is not None:
                        pipe.hset(internal_order_id, "exit_keys", new_exit_keys)
                    pipe.rename(str(old_broker_order_id), str(new_broker_order_id))
                    pipe.execute()
                    pipe.reset()

                    trading_logger.log_info(
                        "Broker order ID updated successfully",
                        {
                            "internal_order_id": internal_order_id,
                            "old_broker_order_id": old_broker_order_id,
                            "new_broker_order_id": new_broker_order_id,
                        },
                    )

                except Exception as e:
                    context = create_error_context(
                        internal_order_id=internal_order_id,
                        old_broker_order_id=old_broker_order_id,
                        new_broker_order_id=new_broker_order_id,
                        error=str(e),
                    )
                    raise RedisError(f"Failed to update broker order ID in Redis: {str(e)}", context)
            else:
                trading_logger.log_warning(
                    "Broker order ID not found in entry or exit keys",
                    {
                        "internal_order_id": internal_order_id,
                        "old_broker_order_id": old_broker_order_id,
                        "entry_keys": entry_keys,
                        "exit_keys": exit_keys if "exit_keys" in locals() else None,
                    },
                )

        except (ValidationError, RedisError):
            raise
        except Exception as e:
            context = create_error_context(
                internal_order_id=internal_order_id,
                old_broker_order_id=old_broker_order_id,
                new_broker_order_id=new_broker_order_id,
                error=str(e),
            )
            raise RedisError(f"Unexpected error updating broker order ID: {str(e)}", context)

    @log_execution_time
    @validate_inputs(broker_order_id=lambda x: isinstance(x, str) and len(x.strip()) > 0)
    def get_order_info(self, **kwargs) -> OrderInfo:
        """
        Get order information with enhanced error handling.

        Args:
            **kwargs: Order info parameters including:
                - broker_order_id: Broker order ID to get info for
                - order: Optional Order object

        Returns:
            OrderInfo: Order information object

        Raises:
            ValidationError: If parameters are invalid
            OrderError: If order info retrieval fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            trading_logger.log_debug("Getting order info", {"broker_order_id": kwargs.get("broker_order_id")})
            resolve_terminal = kwargs.get("resolve_terminal", True)

            def return_db_as_fills(order: Order):
                """Return order info from database for historical orders."""
                try:
                    order_info = OrderInfo()
                    try:
                        valid_date = parse_datetime(order.remote_order_id[:8])
                        date_differs = valid_date.strftime("%Y-%m-%d") != dt.datetime.today().strftime("%Y-%m-%d")
                    except (ValueError, TypeError):
                        date_differs = False
                    if date_differs:
                        order_info.status = order.status
                    else:
                        order_info.status = OrderStatus.HISTORICAL
                    order_info.order_size = order.quantity
                    order_info.order_price = order.price
                    order_info.fill_size = order.quantity
                    order_info.fill_price = order.price
                    order_info.exchange_order_id = order.exch_order_id
                    order_info.broker = order.broker
                    return order_info
                except Exception as e:
                    trading_logger.log_error("Error in return_db_as_fills", e, {"order": str(order)})
                    raise

            def _finalize_order_book_info(order: Order, order_info: OrderInfo, reason: str = "") -> OrderInfo:
                if not resolve_terminal:
                    return order_info
                return self._apply_broker_side_terminal_resolution(order, order_info, message=reason or order.message)

            def get_orderinfo_from_orders(
                exch_order_id: str,
                order: Order,
                broker_order_id: str,
                *,
                missing_as_cancelled: bool = False,
            ) -> OrderInfo:
                """Get order info from order book."""
                try:
                    if self.api is None:
                        raise BrokerConnectionError("API client not initialized")
                    orders = pd.DataFrame(self.api.order_book())
                    if len(orders) > 0:
                        fivepaisa_order = orders[orders.BrokerOrderId.astype(str) == str(broker_order_id)]
                        if len(fivepaisa_order) == 1:
                            reason = str(fivepaisa_order.Reason.iloc[0] if "Reason" in fivepaisa_order.columns else "")
                            exch_id = fivepaisa_order.ExchOrderID.iloc[0]
                            if (
                                bool(fivepaisa_order.OrderStatus.str.lower().str.contains("rejected").iloc[0])
                                or is_broker_side_terminal_order(exch_id, reason or order.message)
                            ):
                                if resolve_terminal:
                                    return self._resolve_broker_side_terminal_order(
                                        order,
                                        reason or order.message,
                                        order_size=order.quantity,
                                        order_price=order.price,
                                    )
                                return OrderInfo(
                                    order_size=order.quantity,
                                    order_price=order.price,
                                    fill_size=0,
                                    fill_price=0,
                                    status=OrderStatus.REJECTED,
                                    broker_order_id=order.broker_order_id,
                                    exchange_order_id=exch_id,
                                    broker=self.broker,
                                )
                            else:
                                fill_size = fivepaisa_order.TradedQty.iloc[0]
                                fill_price = fivepaisa_order.AveragePrice.iloc[0]
                                status = OrderStatus.UNDEFINED
                                if "cancel" in fivepaisa_order.OrderStatus.str.lower().iloc[0]:
                                    status = OrderStatus.CANCELLED
                                elif fill_size == round(float(order.quantity)):
                                    status = OrderStatus.FILLED
                                elif fivepaisa_order.ExchOrderID.iloc[0] not in [None, "None", 0, "0"]:
                                    status = OrderStatus.OPEN
                                else:
                                    status = OrderStatus.PENDING
                                if fivepaisa_order.Exch.iloc[0] == "M":
                                    try:
                                        long_symbol = (
                                            order.long_symbol
                                            if order and order.long_symbol
                                            else self.get_long_name_from_broker_identifier(
                                                Scripcode=fivepaisa_order["ScripCode"],
                                                Exchange=fivepaisa_order["Exch"],
                                            ).iloc[0]
                                        )
                                        contract_size = self.exchange_mappings[order.exchange]["contractsize_map"].get(
                                            long_symbol
                                        )
                                        return _finalize_order_book_info(
                                            order,
                                            OrderInfo(
                                                order_size=order.quantity,
                                                order_price=order.price,
                                                fill_size=fill_size * contract_size,
                                                fill_price=fill_price,
                                                status=status,
                                                broker_order_id=order.broker_order_id,
                                                exchange_order_id=fivepaisa_order.ExchOrderID.iloc[0],
                                                broker=self.broker,
                                            ),
                                            reason,
                                        )
                                    except Exception as e:
                                        trading_logger.log_error(
                                            "Error processing MCX order",
                                            e,
                                            {"broker_order_id": broker_order_id, "order": str(order)},
                                        )
                                        raise
                                else:
                                    return _finalize_order_book_info(
                                        order,
                                        OrderInfo(
                                            order_size=order.quantity,
                                            order_price=order.price,
                                            fill_size=fill_size,
                                            fill_price=fill_price,
                                            status=status,
                                            broker_order_id=order.broker_order_id,
                                            exchange_order_id=fivepaisa_order.ExchOrderID.iloc[0],
                                            broker=self.broker,
                                        ),
                                        reason,
                                    )
                        else:
                            trading_logger.log_debug(
                                "Found duplicate orders in order book",
                                {"exch_order_id": exch_order_id, "broker_order_id": broker_order_id},
                            )
                            # iterate over order_info
                            status = OrderStatus.UNDEFINED
                            for index, row in fivepaisa_order.iterrows():
                                if row["BrokerOrderId"] == int(broker_order_id):
                                    order_size = int(row["Qty"])
                                    order_price = float(row["Rate"])
                                    fill_size = int(order_size - row["PendingQty"])
                                    fill_price = float(row["AveragePrice"])
                                    if "cancel" in row["OrderStatus"].lower():
                                        status = OrderStatus.CANCELLED
                                    elif "reject" in row["OrderStatus"].lower():
                                        trading_logger.log_info(
                                            "Order rejected",
                                            {"broker_order_id": broker_order_id, "reason": row["Reason"]},
                                        )
                                        status = OrderStatus.REJECTED
                                    elif fill_size == order_size:
                                        status = OrderStatus.FILLED
                                    elif row["ExchOrderID"] not in [0, "0", None, "None"]:
                                        status = OrderStatus.OPEN
                                    else:
                                        status = OrderStatus.PENDING
                                    if order.exchange == "M":
                                        try:
                                            long_symbol = (
                                                order.long_symbol
                                                if order.long_symbol is not None
                                                else self.get_long_name_from_broker_identifier(
                                                    Scripcode=pd.Series([row["ScripCode"]]),
                                                    Exchange=pd.Series([row["Exch"]]),
                                                ).iloc[0]
                                            )
                                            contract_size = self.exchange_mappings[order.exchange][
                                                "contractsize_map"
                                            ].get(long_symbol)
                                            return _finalize_order_book_info(
                                                order,
                                                OrderInfo(
                                                    order_size=order_size,
                                                    order_price=order_price,
                                                    fill_size=fill_size * contract_size,
                                                    fill_price=fill_price,
                                                    status=status,
                                                    broker_order_id=broker_order_id,
                                                    exchange_order_id=row["ExchOrderID"],
                                                    broker=self.broker,
                                                ),
                                                str(row.get("Reason", "")),
                                            )
                                        except Exception as e:
                                            trading_logger.log_error(
                                                "Error processing MCX order from duplicates",
                                                e,
                                                {"broker_order_id": broker_order_id, "order": str(order)},
                                            )
                                            raise
                                    else:
                                        return _finalize_order_book_info(
                                            order,
                                            OrderInfo(
                                                order_size=order_size,
                                                order_price=order_price,
                                                fill_size=fill_size,
                                                fill_price=fill_price,
                                                status=status,
                                                broker_order_id=broker_order_id,
                                                exchange_order_id=row["ExchOrderID"],
                                                broker=self.broker,
                                            ),
                                            str(row.get("Reason", "")),
                                        )
                    return OrderInfo(
                        order_size=order.quantity,
                        order_price=order.price,
                        fill_size=0,
                        fill_price=0,
                        status=OrderStatus.CANCELLED if missing_as_cancelled else OrderStatus.UNDEFINED,
                        broker_order_id=order.broker_order_id,
                        exchange_order_id=order.exch_order_id,
                        broker=self.broker,
                    )
                except Exception as e:
                    context = create_error_context(
                        exch_order_id=exch_order_id, broker_order_id=broker_order_id, order=str(order), error=str(e)
                    )
                    raise OrderError(f"Error getting order info from orders: {str(e)}", context)

            # Validate mandatory keys
            mandatory_keys = ["broker_order_id"]
            missing_keys = [key for key in mandatory_keys if key not in kwargs]
            if missing_keys:
                context = create_error_context(missing_keys=missing_keys, available_keys=list(kwargs.keys()))
                raise ValidationError(f"Missing mandatory keys: {', '.join(missing_keys)}", context)

            broker_order_id = str(kwargs.get("broker_order_id", "0"))

            # Validate broker_order_id
            if not broker_order_id or broker_order_id == "0":
                context = create_error_context(broker_order_id=broker_order_id)
                raise ValidationError("Invalid broker_order_id", context)

            # Get order from kwargs or Redis
            order = kwargs.get("order", None)
            if order is None:
                try:
                    order_data = self.redis_o.hgetall(broker_order_id)
                    if not order_data:
                        context = create_error_context(broker_order_id=broker_order_id)
                        raise OrderError("Order not found in Redis", context)
                    order = Order(**order_data)
                except Exception as e:
                    context = create_error_context(broker_order_id=broker_order_id, error=str(e))
                    raise OrderError(f"Failed to retrieve order from Redis: {str(e)}", context)

            # Check for historical orders (only use return_db_as_fills when order is from a past day)
            try:
                try:
                    valid_date = parse_datetime(order.remote_order_id[:8])
                    date_valid = True
                except (ValueError, TypeError):
                    date_valid = False
                # Compare as string: valid_date is datetime from parse_datetime; must match pre-refactor logic
                if date_valid and (
                    valid_date.strftime("%Y-%m-%d") != dt.datetime.today().strftime("%Y-%m-%d")
                    or (order.remote_order_id == "" and order.broker != self.broker)
                ):
                    return return_db_as_fills(order)
            except Exception as e:
                trading_logger.log_warning(
                    "Error checking order date",
                    {"broker_order_id": broker_order_id, "remote_order_id": order.remote_order_id, "error": str(e)},
                )

            # Handle orders with no data in Redis
            if str(order.broker_order_id) == "0":
                return get_orderinfo_from_orders("0", order=order, broker_order_id=broker_order_id)

            # Handle paper trades
            if str(broker_order_id).endswith("P"):
                trading_logger.log_debug("Paper trade being skipped", {"broker_order_id": broker_order_id})
                return OrderInfo(
                    order_size=order.quantity,
                    order_price=order.price,
                    fill_size=order.quantity,
                    fill_price=order.price,
                    status=OrderStatus.FILLED,
                    broker_order_id=order.broker_order_id,
                    broker=self.broker,
                )

            # Check order date
            remote_order_id = order.remote_order_id
            try:
                try:
                    valid_date = parse_datetime(remote_order_id[:8])
                    date_matches_today = valid_date.strftime("%Y-%m-%d") == dt.datetime.today().strftime("%Y-%m-%d")
                except (ValueError, TypeError):
                    date_matches_today = False
                if not date_matches_today:
                    # we cannot update orders that were placed before today
                    return OrderInfo(
                        order_size=order.quantity,
                        order_price=order.price,
                        fill_size=order.quantity,
                        fill_price=order.price,
                        status=OrderStatus.HISTORICAL,
                        broker_order_id=order.broker_order_id,
                        exchange_order_id=order.exch_order_id,
                        broker=self.broker,
                    )
            except Exception as e:
                trading_logger.log_warning(
                    "Error checking remote order date",
                    {"broker_order_id": broker_order_id, "remote_order_id": remote_order_id, "error": str(e)},
                )

            # Handle orders with no exchange order ID
            if is_missing_exchange_order_id(order.exch_order_id):
                if resolve_terminal and is_broker_side_terminal_message(order.message):
                    return self._resolve_broker_side_terminal_order(
                        order,
                        order.message,
                        order_size=order.quantity,
                        order_price=order.price,
                    )
                return get_orderinfo_from_orders("0", order=order, broker_order_id=broker_order_id)
            else:
                # Handle orders with exchange order ID
                exchange = order.exchange
                if exchange == "M":
                    if order.exch_order_id not in ["0", "None", 0, None]:
                        return get_orderinfo_from_orders(order.exch_order_id, order, broker_order_id)
                else:
                    try:
                        long_symbol = order.long_symbol
                        mapping = self.exchange_mappings[order.exchange]
                        exch = mapping["exchange_map"].get(long_symbol, _api_exchange_from_internal(order.exchange))
                        req_list_ = [
                            {
                                "Exch": exch,
                                "ExchOrderID": order.exch_order_id,
                                # Older cached/test mappings may predate segment storage.
                                # The persisted order segment remains the safe fallback.
                                "ExchType": mapping.get("exchangetype_map", {}).get(
                                    long_symbol, order.exchange_segment
                                ),
                                "ScripCode": order.scrip_code,
                            }
                        ]
                        if self.api is None:
                            raise BrokerConnectionError("API client not initialized")
                        trade_details = self._fetch_trade_book(req_list_)
                        if trade_details is None:
                            return get_orderinfo_from_orders(order.exch_order_id, order, broker_order_id)
                        if len(trade_details) > 0:
                            price = [cast(float, trade["Qty"]) * cast(float, trade["Rate"]) for trade in trade_details]
                            filled = [cast(float, trade["Qty"]) for trade in trade_details]
                            price = np.sum(price)
                            fill_size = np.sum(filled)
                            fill_price = price / fill_size
                            status = OrderStatus.UNDEFINED
                            if fill_size == round(float(order.quantity)):
                                status = OrderStatus.FILLED
                            else:
                                book_info = get_orderinfo_from_orders(order.exch_order_id, order, broker_order_id)
                                status = book_info.status
                            trading_logger.log_debug(
                                "Trade details processed",
                                {
                                    "broker_order_id": broker_order_id,
                                    "fill_size": fill_size,
                                    "fill_price": fill_price,
                                    "status": status.name if status else None,
                                },
                            )
                            return OrderInfo(
                                order_size=order.quantity,
                                order_price=order.price,
                                fill_size=fill_size,
                                fill_price=fill_price,
                                status=status,
                                broker_order_id=order.broker_order_id,
                                exchange_order_id=trade_details[0].get("ExchOrderID") or "",
                                broker=self.broker,
                            )
                        else:
                            # An empty trade book does not establish cancellation.
                            return get_orderinfo_from_orders(
                                order.exch_order_id,
                                order,
                                broker_order_id,
                            )
                    except Exception as e:
                        context = create_error_context(
                            broker_order_id=broker_order_id,
                            exchange=exchange,
                            long_symbol=order.long_symbol,
                            error=str(e),
                        )
                        raise OrderError(f"Error processing trade info: {str(e)}", context)

            trading_logger.log_warning(
                "No valid return path found for order info", {"broker_order_id": broker_order_id}
            )
            return OrderInfo(
                order_size=0,
                order_price=0,
                fill_size=0,
                fill_price=0,
                status=OrderStatus.UNDEFINED,
                broker_order_id="",
                exchange_order_id="",
                broker=self.broker,
            )

        except (ValidationError, OrderError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(kwargs=kwargs, error=str(e))
            raise OrderError(f"Unexpected error getting order info: {str(e)}", context)

    # ------------------------------------------------------------------
    # Rate limiting helpers
    # ------------------------------------------------------------------

    def _get_rate_limit_redis(self):
        return self._quote_rate_limit_redis or getattr(self, "redis_o", None)

    def _set_local_market_data_last_call_ts(self, ts: float) -> None:
        self._last_market_data_api_call_ts = ts
        self._last_quote_api_call_ts = ts
        self._last_historical_api_call_ts = ts
        self._last_stream_request_api_call_ts = ts

    def _wait_for_market_data_rate_limit_local(self, interval_secs: float) -> None:
        with self._market_data_rate_limit_lock:
            now = time.monotonic()
            elapsed = now - self._last_market_data_api_call_ts
            if elapsed < interval_secs:
                time.sleep(interval_secs - elapsed)
                now = time.monotonic()
            self._set_local_market_data_last_call_ts(now)

    def _wait_for_market_data_rate_limit_global(self, limiter_redis, interval_secs: float) -> None:
        token = str(uuid4())
        lock_ttl_ms = 2000
        while True:
            acquired = limiter_redis.set(self._global_market_data_rate_limit_lock_key, token, nx=True, px=lock_ttl_ms)
            if acquired:
                try:
                    last_call_ts = limiter_redis.get(self._global_market_data_rate_limit_key)
                    if last_call_ts is None:
                        legacy_ts = []
                        for key in (
                            self._global_historical_rate_limit_key,
                            self._global_quote_rate_limit_key,
                            self._global_stream_request_rate_limit_key,
                        ):
                            value = limiter_redis.get(key)
                            try:
                                if value is not None:
                                    legacy_ts.append(float(value))
                            except (TypeError, ValueError):
                                continue
                        if legacy_ts:
                            last_call_ts = str(max(legacy_ts))
                    now = time.time()
                    if last_call_ts is not None:
                        elapsed = now - float(last_call_ts)
                        if elapsed < interval_secs:
                            time.sleep(interval_secs - elapsed)
                            now = time.time()
                    ts = str(now)
                    limiter_redis.set(self._global_market_data_rate_limit_key, ts)
                    limiter_redis.set(self._global_historical_rate_limit_key, ts)
                    limiter_redis.set(self._global_quote_rate_limit_key, ts)
                    limiter_redis.set(self._global_stream_request_rate_limit_key, ts)
                    return
                finally:
                    if limiter_redis.get(self._global_market_data_rate_limit_lock_key) == token:
                        limiter_redis.delete(self._global_market_data_rate_limit_lock_key)
            time.sleep(0.05)

    def _wait_for_quote_rate_limit(self):
        limiter_redis = self._get_rate_limit_redis()
        if limiter_redis is not None:
            try:
                self._wait_for_market_data_rate_limit_global(limiter_redis, self._quote_rate_limit_interval_secs)
                return
            except Exception as e:
                trading_logger.log_warning("Global FivePaisa quote limiter unavailable, using local", {"error": str(e)})
        self._wait_for_market_data_rate_limit_local(self._quote_rate_limit_interval_secs)

    def _wait_for_historical_rate_limit(self):
        limiter_redis = self._get_rate_limit_redis()
        if limiter_redis is not None:
            try:
                self._wait_for_market_data_rate_limit_global(limiter_redis, self._historical_rate_limit_interval_secs)
                return
            except Exception as e:
                trading_logger.log_warning(
                    "Global FivePaisa historical limiter unavailable, using local", {"error": str(e)}
                )
        self._wait_for_market_data_rate_limit_local(self._historical_rate_limit_interval_secs)

    def _wait_for_stream_request_rate_limit(self):
        limiter_redis = self._get_rate_limit_redis()
        if limiter_redis is not None:
            try:
                self._wait_for_market_data_rate_limit_global(
                    limiter_redis, self._stream_request_rate_limit_interval_secs
                )
                return
            except Exception as e:
                trading_logger.log_warning(
                    "Global FivePaisa stream request limiter unavailable, using local", {"error": str(e)}
                )
        self._wait_for_market_data_rate_limit_local(self._stream_request_rate_limit_interval_secs)

    @log_execution_time
    @validate_inputs(
        symbols=lambda x: x is not None,
        date_start=lambda x: _validate_datetime_input(x),
        date_end=lambda x: _validate_datetime_input(x),
        exchange=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        periodicity=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        market_close_time=lambda x: x is None or (isinstance(x, str) and len(x.strip()) > 0),
    )
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def get_historical(
        self,
        symbols: Union[str, pd.DataFrame, dict],
        date_start: Union[str, dt.datetime, dt.date],
        date_end: Union[str, dt.datetime, dt.date] = get_tradingapi_now().strftime("%Y-%m-%d"),
        exchange: str = "N",
        periodicity: str = "1m",
        market_open_time: Optional[str] = None,
        market_close_time: Optional[str] = None,
        refresh_mapping: bool = False,
    ) -> Dict[str, List[HistoricalData]]:
        """
        Retrieves historical bars from FivePaisa with enhanced error handling.

        Args:
            symbols: If dataframe is provided, it needs to contain columns [long_symbol, Scripcode].
                If dict is provided, it needs to contain (long_symbol, scrip_code, exch, exch_type). Else symbol long_name.
            date_start: Start date (can be string, datetime, or date object).
            date_end: End date (can be string, datetime, or date object).
            exchange: Exchange name. Defaults to "N".
            periodicity: Defaults to '1m'.
            market_open_time: Optional override; configured exchange/market open is used when omitted.
            market_close_time: Optional override; configured exchange/market close is used when omitted.
            refresh_mapping: If True, load symbol mapping from date_end's symbols CSV file instead of using cached mapping.
                Defaults to False.

        Returns:
            Dict[str, List[HistoricalData]]: Dictionary with historical data for each symbol.

        Raises:
            ValidationError: If parameters are invalid
            MarketDataError: If historical data retrieval fails
            BrokerConnectionError: If broker connection issues
        """
        self._configure_api_proxy_session()

        try:
            trading_logger.log_debug(
                "Getting historical data",
                {
                    "symbols": str(symbols) if isinstance(symbols, (str, dict)) else f"DataFrame({len(symbols)} rows)",
                    "date_start": date_start,
                    "date_end": date_end,
                    "exchange": exchange,
                    "periodicity": periodicity,
                    "refresh_mapping": refresh_mapping,
                },
            )

            # Load symbol mapping from file if refresh_mapping is True
            refresh_symbol_map = None
            refresh_exchangetype_map = None
            if refresh_mapping:
                try:
                    # Parse date_end to get YYYYMMDD format
                    try:
                        date_end_dt = parse_datetime(date_end)
                        date_end_str = date_end_dt.strftime("%Y-%m-%d")
                        date_end_valid = True
                    except (ValueError, TypeError):
                        date_end_valid = False
                    if not date_end_valid:
                        context = create_error_context(date_end=date_end)
                        raise ValidationError(f"Invalid date format: {date_end}", context)
                    date_end_obj = dt.datetime.strptime(str(date_end_str), "%Y-%m-%d")
                    date_end_yyyymmdd = date_end_obj.strftime("%Y%m%d")

                    # Get symbol codes path from config
                    symbol_codes_path = config.get("FIVEPAISA.SYMBOLCODES")
                    if not symbol_codes_path:
                        context = create_error_context(broker_name=self.broker.name)
                        raise ConfigurationError("FIVEPAISA.SYMBOLCODES path not found in config", context)

                    # Construct path to symbols file
                    symbols_file_path = os.path.join(symbol_codes_path, f"{date_end_yyyymmdd}_symbols.csv")

                    trading_logger.log_debug(
                        "Loading symbol mapping from file",
                        {"symbols_file_path": symbols_file_path, "date": date_end_yyyymmdd},
                    )

                    if not os.path.exists(symbols_file_path):
                        trading_logger.log_warning(
                            "Symbols file not found for refresh_mapping", {"symbols_file_path": symbols_file_path}
                        )
                        # Fall back to default mapping
                        refresh_symbol_map = None
                    else:
                        # Load the CSV file
                        codes = pd.read_csv(symbols_file_path)

                        # Create symbol_map and exchangetype_map for each exchange
                        refresh_symbol_map = {}
                        refresh_exchangetype_map = {}
                        refresh_exchange_map = {}
                        if "ApiExch" not in codes.columns:
                            codes["ApiExch"] = codes["Exch"].map(_api_exchange_from_internal)
                        codes["Exch"] = codes.apply(
                            lambda row: _internal_exchange(row["Exch"], row["ExchType"]), axis=1
                        )
                        for exch, group in codes.groupby("Exch"):
                            refresh_symbol_map[exch] = dict(zip(group["long_symbol"], group["Scripcode"]))
                            refresh_exchangetype_map[exch] = dict(zip(group["long_symbol"], group["ExchType"]))
                            refresh_exchange_map[exch] = dict(zip(group["long_symbol"], group["ApiExch"]))

                        trading_logger.log_debug(
                            "Symbol mapping loaded from file",
                            {"exchanges": list(refresh_symbol_map.keys()), "total_symbols": len(codes)},
                        )
                except Exception as e:
                    trading_logger.log_warning(
                        "Error loading symbol mapping from file, falling back to default",
                        {"error": str(e)},
                    )
                    refresh_symbol_map = None
                    refresh_exchangetype_map = None

            scripCode = None
            # Determine the format of symbols and create a DataFrame
            try:
                if isinstance(symbols, str):
                    exchange = self.map_exchange_for_api(symbols, exchange)
                    # Use refresh_symbol_map if available, otherwise use default mapping
                    if refresh_symbol_map and exchange in refresh_symbol_map:
                        scripCode = refresh_symbol_map[exchange].get(symbols)
                    else:
                        scripCode = self.exchange_mappings[exchange]["symbol_map"].get(symbols)
                    if scripCode:
                        symbols_pd = pd.DataFrame([{"long_symbol": symbols, "Scripcode": scripCode}])
                    else:
                        trading_logger.log_warning(
                            "ScripCode not found for symbol", {"symbol": symbols, "exchange": exchange}
                        )
                        return {}
                elif isinstance(symbols, dict):
                    scripCode = symbols.get("scrip_code")
                    if scripCode:
                        symbols_pd = pd.DataFrame([{"long_symbol": symbols.get("long_symbol"), "Scripcode": scripCode}])
                    else:
                        trading_logger.log_warning("ScripCode not found in dict", {"symbols": symbols})
                        return {}
                else:
                    symbols_pd = symbols
            except Exception as e:
                context = create_error_context(symbols_type=type(symbols).__name__, symbols=str(symbols), error=str(e))
                raise MarketDataError(f"Error processing symbols: {str(e)}", context)

            out = {}  # Initialize the output dictionary

            for index, row_outer in symbols_pd.iterrows():
                try:
                    trading_logger.log_debug(
                        "Processing symbol for historical data",
                        {"index": index, "symbol_count": len(symbols_pd), "long_symbol": row_outer["long_symbol"]},
                    )

                    exchange = self.map_exchange_for_api(row_outer["long_symbol"], exchange)
                    historical_data_list = []
                    exch = (
                        refresh_exchange_map[exchange].get(row_outer["long_symbol"])
                        if refresh_mapping and refresh_symbol_map and exchange in refresh_symbol_map
                        else self.exchange_mappings[exchange].get("exchange_map", {}).get(
                            row_outer["long_symbol"], _api_exchange_from_internal(exchange)
                        )
                    )
                    exch_type = (
                        symbols.get("exch_type")
                        if isinstance(symbols, dict)
                        else (
                            refresh_exchangetype_map[exchange].get(row_outer["long_symbol"])
                            if refresh_exchangetype_map and exchange in refresh_exchangetype_map
                            else self.exchange_mappings[exchange]["exchangetype_map"].get(row_outer["long_symbol"])
                        )
                    )

                    s = row_outer["long_symbol"].replace("/", "-")
                    row_outer["long_symbol"] = "NSENIFTY" + s[s.find("_") :] if s.startswith("NIFTY_") else s

                    try:
                        date_start_dt = parse_datetime(date_start)
                        date_start_str = date_start_dt.strftime("%Y-%m-%d")
                        date_end_dt = parse_datetime(date_end)
                        date_end_str = date_end_dt.strftime("%Y-%m-%d")
                    except Exception as e:
                        trading_logger.log_error(
                            "Error validating dates", e, {"date_start": date_start, "date_end": date_end}
                        )
                        continue

                    # FivePaisa MCX history omits the requested end date unless
                    # `end` is two calendar days later. NSE end dates stay inclusive.
                    api_end_str = date_end_str
                    if str(exch).upper() == "M":
                        api_end_str = (date_end_dt + dt.timedelta(days=2)).strftime("%Y-%m-%d")

                    def fetch_historical_data():
                        api = self.api
                        if api is None:
                            raise BrokerConnectionError("API client not initialized")
                        self._wait_for_historical_rate_limit()
                        return api.historical_data(
                            exch, exch_type, row_outer["Scripcode"], periodicity, date_start_str, api_end_str
                        )

                    session_generation = self._session_generation
                    data = None
                    first_error = None
                    try:
                        data = fetch_historical_data()
                    except Exception as e:
                        first_error = e

                    # py5paisa swallows all historical-data exceptions and returns None.
                    # Retry once on the current session before treating it as a session failure.
                    if data is None:
                        trading_logger.log_info(
                            "Historical API returned None; retrying current session once",
                            {
                                "symbol": row_outer["long_symbol"],
                                "exch": exch,
                                "exch_type": exch_type,
                                "scripcode": row_outer["Scripcode"],
                                "error": str(first_error) if first_error else None,
                            },
                        )
                        try:
                            data = fetch_historical_data()
                            first_error = None
                        except Exception as e:
                            first_error = e

                    if first_error is not None or data is None:
                        trading_logger.log_info(
                            "Historical API failed after current-session retry; refreshing session once",
                            {
                                "symbol": row_outer["long_symbol"],
                                "exch": exch,
                                "exch_type": exch_type,
                                "scripcode": row_outer["Scripcode"],
                                "periodicity": periodicity,
                                "date_start": date_start_str,
                                "date_end": date_end_str,
                                "error": str(first_error) if first_error else None,
                            },
                        )
                        try:
                            redis_db = (
                                self.redis_o.connection_pool.connection_kwargs.get("db")
                                if getattr(self, "redis_o", None) is not None
                                else None
                            )
                            if redis_db is None:
                                raise BrokerConnectionError("Redis DB unavailable for reconnect retry")
                            # Multiple publishers share this broker. Only the first failed
                            # caller refreshes the session; queued callers reuse it.
                            with self._session_refresh_lock:
                                if self._session_generation == session_generation:
                                    self.connect(redis_db=int(redis_db))
                            if self.api is None:
                                raise BrokerConnectionError("API client not initialized after reconnect")
                            data = fetch_historical_data()
                        except Exception as retry_error:
                            trading_logger.log_error(
                                "Error fetching historical data from API after reconnect retry",
                                retry_error,
                                {
                                    "exch": exch,
                                    "exch_type": exch_type,
                                    "scripcode": row_outer["Scripcode"],
                                    "periodicity": periodicity,
                                    "date_start": date_start_str,
                                    "date_end": date_end_str,
                                },
                            )
                            continue

                    if isinstance(data, str):
                        trading_logger.log_warning(
                            "Historical API returned message instead of data",
                            {"symbol": row_outer["long_symbol"], "message": data},
                        )
                        data = None

                    if isinstance(data, pd.DataFrame) and len(data) > 0:
                        try:
                            data = cast(pd.DataFrame, data)
                            data = data.copy()
                            fields = ["date", "open", "high", "low", "close", "volume"]
                            extras = [str(c).lower().replace("_", "").replace(" ", "") for c in data.columns[6:]]
                            data.columns = fields + extras
                            data.rename(columns={"openinterest": "oi", "6": "oi"}, inplace=True)
                            for field in ("oi", "intoi"):
                                if field in data:
                                    data[field] = pd.to_numeric(data[field], errors="coerce").fillna(0).astype("int64")
                            data["date"] = pd.to_datetime(data["date"])
                            if data["date"].dt.tz is None:
                                data["date"] = data["date"].dt.tz_localize("Asia/Kolkata")
                            else:
                                data["date"] = data["date"].dt.tz_convert("Asia/Kolkata")
                            if str(exch).upper() == "M":
                                data = data[data["date"].dt.date.between(date_start_dt.date(), date_end_dt.date())]
                            if "m" in periodicity:
                                in_session = data["date"].map(
                                    lambda timestamp: is_within_market_hours(
                                        timestamp,
                                        exchange=exchange,
                                        symbol=row_outer["long_symbol"],
                                        market_open_time=market_open_time,
                                        market_close_time=market_close_time,
                                    )
                                )
                                data = data[in_session]
                            # Ensure date has time set to 00:00:00 for 'd', 'w', or 'm' periodicity
                            if any(period in periodicity for period in ["d"]):
                                data["date"] = data["date"].dt.floor("D")

                            for _, row in data.iterrows():
                                historical_data = HistoricalData(
                                    date=row["date"],
                                    open=row["open"],
                                    high=row["high"],
                                    low=row["low"],
                                    close=row["close"],
                                    volume=row["volume"],
                                    intoi=row.get("intoi", 0),
                                    oi=row.get("oi", 0),
                                )
                                historical_data_list.append(historical_data)

                            trading_logger.log_debug(
                                "Historical data processed successfully",
                                {"symbol": row_outer["long_symbol"], "data_points": len(historical_data_list)},
                            )

                        except Exception as e:
                            trading_logger.log_error(
                                "Error processing historical data",
                                e,
                                {
                                    "symbol": row_outer["long_symbol"],
                                    "data_shape": data.shape if data is not None else None,
                                },
                            )
                    else:
                        trading_logger.log_debug("No data found for symbol", {"symbol": row_outer["long_symbol"]})
                    out[row_outer["long_symbol"]] = _filter_epoch_historical_rows(historical_data_list)

                except Exception as e:
                    trading_logger.log_error(
                        "Error processing symbol",
                        e,
                        {
                            "index": index,
                            "long_symbol": row_outer.get("long_symbol", "unknown"),
                            "symbols_count": len(symbols_pd),
                        },
                    )
                    continue

            trading_logger.log_debug(
                "Historical data retrieval completed", {"symbols_processed": len(out), "total_symbols": len(symbols_pd)}
            )

            return out

        except (ValidationError, MarketDataError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(
                symbols_type=type(symbols).__name__,
                date_start=date_start,
                date_end=date_end,
                exchange=exchange,
                error=str(e),
            )
            raise MarketDataError(f"Unexpected error getting historical data: {str(e)}", context)

    @log_execution_time
    @validate_inputs(
        long_symbol=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        exchange=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        bar_duration=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        adj=lambda x: isinstance(x, bool),
    )
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def get_close(
        self,
        long_symbol: str,
        exchange="N",
        bar_duration="1m",
        timestamp: dt.datetime = dt.datetime(1970, 1, 1),
        adj=False,
    ) -> float:
        """
        Get last traded price from FivePaisa with enhanced error handling.

        Args:
            long_symbol: Trading symbol
            exchange: Exchange name. Defaults to "N".
            bar_duration: Bar duration. Defaults to "1m".
            timestamp: Formatted as %Y-%m-%d%T%H:%M:%S. Defaults to None and then provides the last traded price.
            adj: If True, provide hlc3 for the shortlisted bar. Defaults to False.

        Returns:
            float: Last traded price on or before timestamp. NaN if no price found.

        Raises:
            ValidationError: If parameters are invalid
            MarketDataError: If price retrieval fails
            BrokerConnectionError: If broker connection issues
        """
        previous_proxy_env = None
        try:
            from .proxy_utils import set_proxy_env_for_broker
            previous_proxy_env = set_proxy_env_for_broker(self.account_key)
        except Exception:
            pass
        self._configure_api_proxy_session()

        try:
            trading_logger.log_info(
                "Getting close price",
                {
                    "long_symbol": long_symbol,
                    "exchange": exchange,
                    "bar_duration": bar_duration,
                    "timestamp": timestamp.isoformat() if timestamp else None,
                    "adj": adj,
                },
            )

            try:
                exchange = self.map_exchange_for_api(long_symbol, exchange)
            except Exception as e:
                context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
                raise MarketDataError(f"Failed to map exchange: {str(e)}", context)

            # Process timestamp
            try:
                if timestamp is None:
                    timestamp = dt.datetime.now()
                elif isinstance(timestamp, str):
                    try:
                        parsed_timestamp = parse_datetime(timestamp)
                        timestamp_valid = True
                    except (ValueError, TypeError):
                        timestamp_valid = False
                    if not timestamp_valid:
                        context = create_error_context(timestamp=timestamp)
                        raise ValidationError(f"Invalid timestamp format: {timestamp}", context)
                    if isinstance(parsed_timestamp, dt.date) and not isinstance(parsed_timestamp, dt.datetime):
                        timestamp = dt.datetime.combine(parsed_timestamp, dt.time.min)
                    elif isinstance(parsed_timestamp, dt.datetime):
                        timestamp = parsed_timestamp
                    else:
                        # parsed_timestamp is a string that couldn't be parsed
                        context = create_error_context(timestamp=timestamp, parsed=parsed_timestamp)
                        raise ValidationError(f"Could not convert timestamp to datetime: {parsed_timestamp}", context)
                cutoff_time = timestamp.strftime("%Y-%m-%dT%H:%M:%S")
            except Exception as e:
                context = create_error_context(timestamp=timestamp, error=str(e))
                raise MarketDataError(f"Error processing timestamp: {str(e)}", context)

            # Get exchange mappings
            try:
                exch_type = self.exchange_mappings[exchange]["exchangetype_map"].get(long_symbol)
                scrip_code = self.exchange_mappings["N"]["symbol_map"].get(long_symbol)
            except KeyError as e:
                context = create_error_context(
                    exchange=exchange, long_symbol=long_symbol, available_exchanges=list(self.exchange_mappings.keys())
                )
                raise MarketDataError(f"Exchange mapping not found: {str(e)}", context)

            if not scrip_code:
                trading_logger.log_warning(
                    "Scrip code not found for symbol", {"long_symbol": long_symbol, "exchange": exchange}
                )
                return float("nan")

            # Fetch historical data
            try:
                if self.api is None:
                    raise BrokerConnectionError("API client not initialized")
                md = self.api.historical_data(
                    exchange,
                    exch_type,
                    scrip_code,
                    bar_duration,
                    (timestamp - dt.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S"),
                    cutoff_time,
                )
            except Exception as e:
                context = create_error_context(
                    exchange=exchange,
                    exch_type=exch_type,
                    scrip_code=scrip_code,
                    bar_duration=bar_duration,
                    error=str(e),
                )
                raise MarketDataError(f"Failed to fetch historical data: {str(e)}", context)

            if md is not None and len(md) > 0:
                try:
                    md = md.loc[md.Datetime <= cutoff_time,].tail(1).squeeze()

                    if adj:
                        result = (md.High + md.Low + md.Close) / 3
                        trading_logger.log_debug(
                            "Adjusted close price calculated",
                            {
                                "long_symbol": long_symbol,
                                "high": md.High,
                                "low": md.Low,
                                "close": md.Close,
                                "result": result,
                            },
                        )
                    else:
                        result = md.Close
                        trading_logger.log_debug("Close price retrieved", {"long_symbol": long_symbol, "close": result})

                    return result

                except Exception as e:
                    trading_logger.log_error(
                        "Error processing market data",
                        e,
                        {"long_symbol": long_symbol, "data_shape": md.shape if md is not None else None},
                    )
                    return float("nan")
            else:
                trading_logger.log_warning(
                    "No market data found", {"long_symbol": long_symbol, "exchange": exchange, "timestamp": cutoff_time}
                )
                return float("nan")

        except (ValidationError, MarketDataError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(
                long_symbol=long_symbol,
                exchange=exchange,
                bar_duration=bar_duration,
                timestamp=timestamp.isoformat() if timestamp else None,
                error=str(e),
            )
            raise MarketDataError(f"Unexpected error getting close price: {str(e)}", context)
        finally:
            try:
                from .proxy_utils import restore_proxy_env
                restore_proxy_env(previous_proxy_env)
            except Exception:
                pass

    @log_execution_time
    @validate_inputs(
        long_symbol=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        exchange=lambda x: isinstance(x, str) and len(x.strip()) > 0,
    )
    def map_exchange_for_api(self, long_symbol, exchange):
        """
        Map exchange for API calls with enhanced error handling.

        Args:
            long_symbol: Trading symbol
            exchange: Exchange name

        Returns:
            str: Mapped exchange for API calls

        Raises:
            ValidationError: If parameters are invalid
        """
        try:
            trading_logger.log_debug("Mapping exchange for API", {"long_symbol": long_symbol, "exchange": exchange})

            if not exchange or len(exchange) == 0:
                context = create_error_context(long_symbol=long_symbol, exchange=exchange)
                raise ValidationError("Exchange cannot be empty", context)

            result = str(exchange).upper()
            if result not in {"NCO", "BCO"}:
                result = result[0]

            trading_logger.log_debug(
                "Exchange mapped for API",
                {"long_symbol": long_symbol, "original_exchange": exchange, "mapped_exchange": result},
            )

            return result

        except (ValidationError, IndexError) as e:
            context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
            raise ValidationError(f"Error mapping exchange for API: {str(e)}", context)
        except Exception as e:
            context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
            raise ValidationError(f"Unexpected error mapping exchange for API: {str(e)}", context)

    @log_execution_time
    @validate_inputs(
        long_symbol=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        exchange=lambda x: isinstance(x, str) and len(x.strip()) > 0,
    )
    def map_exchange_for_db(self, long_symbol, exchange):
        """
        Map exchange for database operations with enhanced error handling.

        Args:
            long_symbol: Trading symbol
            exchange: Exchange name

        Returns:
            str: Mapped exchange for database operations

        Raises:
            ValidationError: If parameters are invalid
        """
        try:
            trading_logger.log_debug("Mapping exchange for DB", {"long_symbol": long_symbol, "exchange": exchange})

            if not exchange or len(exchange) == 0:
                context = create_error_context(long_symbol=long_symbol, exchange=exchange)
                raise ValidationError("Exchange cannot be empty", context)

            if str(exchange).upper() in {"NCO", "BCO"}:
                result = str(exchange).upper()
            elif exchange[0] == "N":
                result = "NSE"
            elif exchange[0] == "B":
                result = "BSE"
            else:
                result = exchange

            trading_logger.log_debug(
                "Exchange mapped for DB",
                {"long_symbol": long_symbol, "original_exchange": exchange, "mapped_exchange": result},
            )

            return result

        except (ValidationError, IndexError) as e:
            context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
            raise ValidationError(f"Error mapping exchange for DB: {str(e)}", context)
        except Exception as e:
            context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
            raise ValidationError(f"Unexpected error mapping exchange for DB: {str(e)}", context)

    @log_execution_time
    @validate_inputs(date_string=lambda x: isinstance(x, str) and len(x.strip()) > 0)
    def convert_to_ist(
        self,
        date_string,
        exchange: Optional[str] = None,
        symbol: Optional[str] = None,
    ):
        """
        Convert a string in the format '/Date(1732010010000)/' to IST date and time with enhanced error handling.

        Args:
            date_string: The string containing the date in /Date(milliseconds)/ format.
            exchange: Optional exchange used for configured fallback time.
            symbol: Optional long symbol used for configured fallback time.

        Returns:
            str: The corresponding date and time in IST (yyyy-mm-dd hh:mm:ss).

        Raises:
            ValidationError: If parameters are invalid
            DataError: If date conversion fails
        """
        try:
            trading_logger.log_debug("Converting to IST", {"date_string": date_string})

            if not date_string or not isinstance(date_string, str):
                context = create_error_context(date_string=date_string, date_string_type=type(date_string))
                raise ValidationError("Invalid date string", context)

            def _stale_market_open_timestamp() -> str:
                now_ist = get_tradingapi_now()
                if now_ist.tzinfo is not None:
                    now_ist = now_ist.astimezone(dt.timezone(dt.timedelta(hours=5, minutes=30))).replace(tzinfo=None)
                market_open_value = get_market_open_time(
                    exchange=exchange, symbol=symbol, as_of=now_ist
                )
                market_open = dt.datetime.combine(
                    now_ist.date(),
                    dt.datetime.strptime(market_open_value, "%H:%M:%S").time(),
                )
                return market_open.strftime("%Y-%m-%d %H:%M:%S")

            # Extract the timestamp using regex (allow negative for .NET min-date, treated as invalid)
            match = re.search(r"/Date\((-?\d+)\)/", date_string)
            if not match:
                trading_logger.log_warning(
                    "Invalid date format", {"date_string": date_string, "expected_format": "/Date(milliseconds)/"}
                )
                return _stale_market_open_timestamp()

            try:
                # Convert the timestamp from milliseconds to seconds
                timestamp_ms = int(match.group(1))
                # Treat negative timestamps (e.g. .NET min date) as invalid; substitute market-open stale time
                if timestamp_ms < 0:
                    trading_logger.log_info(
                        "Invalid date (negative timestamp)",
                        {"date_string": date_string, "expected_format": "/Date(milliseconds)/"},
                    )
                    return _stale_market_open_timestamp()
                timestamp_s = timestamp_ms / 1000

                # Convert to UTC datetime
                utc_time = dt.datetime.fromtimestamp(timestamp_s, tz=dt.timezone.utc)

                # Convert to IST by adding 5 hours and 30 minutes
                ist_time = utc_time + dt.timedelta(hours=5, minutes=30)

                # Format the IST datetime
                result = ist_time.strftime("%Y-%m-%d %H:%M:%S")

                trading_logger.log_debug(
                    "Date converted to IST successfully",
                    {"date_string": date_string, "timestamp_ms": timestamp_ms, "ist_time": result},
                )

                return result

            except (ValueError, OverflowError) as e:
                trading_logger.log_warning(
                    "Error converting timestamp; using market-open stale timestamp",
                    {
                        "date_string": date_string,
                        "timestamp_ms": timestamp_ms if "timestamp_ms" in locals() else None,
                        "error": str(e),
                    },
                )
                return _stale_market_open_timestamp()

        except (ValidationError, DataError):
            trading_logger.log_warning(
                "Validation/data error converting timestamp; using market-open stale timestamp",
                {"date_string": date_string},
            )
            return _stale_market_open_timestamp()
        except Exception as e:
            trading_logger.log_warning(
                "Unexpected error converting timestamp; using market-open stale timestamp",
                {"date_string": date_string, "error": str(e)},
            )
            return _stale_market_open_timestamp()

    @log_execution_time
    @validate_inputs(
        long_symbol=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        exchange=lambda x: isinstance(x, str) and len(x.strip()) > 0,
    )
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def get_quote(self, long_symbol: str, exchange="NSE") -> Price:
        """
        Get quote details of a symbol with enhanced error handling.

        Args:
            long_symbol: Trading symbol
            exchange: Exchange name. Defaults to "NSE".

        Returns:
            Price: Quote details.

        Raises:
            ValidationError: If parameters are invalid
            MarketDataError: If quote retrieval fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            trading_logger.log_debug("Fetching quote", {"long_symbol": long_symbol, "exchange": exchange})

            mapped_exchange = self.map_exchange_for_api(long_symbol, exchange)
            market_feed = Price()  # Initialize with default values
            market_feed.src = "fp"
            market_feed.symbol = long_symbol

            try:
                exch_type = self.exchange_mappings[mapped_exchange]["exchangetype_map"].get(long_symbol)
                scrip_code = self.exchange_mappings[mapped_exchange]["symbol_map"].get(long_symbol)
            except KeyError as e:
                context = create_error_context(
                    mapped_exchange=mapped_exchange,
                    long_symbol=long_symbol,
                    available_exchanges=list(self.exchange_mappings.keys()),
                )
                raise MarketDataError(f"Exchange mapping not found: {str(e)}", context)

            if scrip_code is None:
                symbol_map = self.exchange_mappings[mapped_exchange]["symbol_map"]
                symbol_prefix = str(long_symbol).split("_", 1)[0]
                matching_symbols = [symbol for symbol in symbol_map if str(symbol).startswith(f"{symbol_prefix}_")]
                context = create_error_context(
                    long_symbol=long_symbol,
                    mapped_exchange=mapped_exchange,
                    available_symbol_count=len(symbol_map),
                    matching_symbol_sample=matching_symbols[:20],
                )
                trading_logger.log_warning("No scrip code found for symbol", context)
                return market_feed  # Return default Price object if no scrip code is found

            req_list = [
                {
                    "Exch": self.exchange_mappings[mapped_exchange].get("exchange_map", {}).get(
                        long_symbol, _api_exchange_from_internal(mapped_exchange)
                    ),
                    "ExchType": exch_type,
                    "ScripCode": scrip_code,
                },
            ]

            try:
                if self.api is None:
                    raise BrokerConnectionError("API client not initialized")

                def safe_float(value, default=float("nan")):
                    if value in [None, "", 0, "0", "0.00", float("nan")]:
                        return default
                    try:
                        return float(value)
                    except (TypeError, ValueError):
                        return default

                def safe_int(value, default=0):
                    if value in [None, "", 0, "0", "0.00", float("nan")]:
                        return default
                    try:
                        return int(str(value).strip())
                    except (TypeError, ValueError):
                        try:
                            return int(float(cast(Union[int, float, str], value)))
                        except (TypeError, ValueError):
                            return default

                self._wait_for_quote_rate_limit()
                out = self.api.fetch_market_snapshot(
                    [{"Exchange": mapped_exchange, "ExchangeType": exch_type, "ScripCode": str(scrip_code)}]
                )
                if not out or "Data" not in out or len(out["Data"]) == 0:
                    context = create_error_context(
                        long_symbol=long_symbol,
                        mapped_exchange=mapped_exchange,
                        scrip_code=scrip_code,
                        api_response=out,
                    )
                    raise MarketDataError("No market snapshot data received", context)

                snapshot = out["Data"][0]

                if not long_symbol.endswith("_IND___"):
                    # FivePaisa does not return market depth for index symbols.
                    if self.api is None:
                        raise BrokerConnectionError("API client not initialized")
                    out = self.api.fetch_market_depth_by_scrip(
                        Exchange=mapped_exchange, ExchangeType=exch_type, ScripCode=scrip_code
                    )

                    if not out or "MarketDepthData" not in out:
                        context = create_error_context(
                            long_symbol=long_symbol,
                            mapped_exchange=mapped_exchange,
                            scrip_code=scrip_code,
                            api_response=out,
                        )
                        raise MarketDataError("No market depth data received", context)

                    market_depth_data = cast(List[Dict[str, Any]], out["MarketDepthData"])
                    bids = [entry for entry in market_depth_data if cast(int, entry["BbBuySellFlag"]) == 66]
                    asks = [entry for entry in market_depth_data if cast(int, entry["BbBuySellFlag"]) == 83]

                    best_bid = max(bids, key=lambda x: x["Price"]) if bids else None
                    best_ask = min(asks, key=lambda x: x["Price"]) if asks else None
                    best_bid_price = best_bid["Price"] if best_bid else None
                    best_bid_quantity = best_bid["Quantity"] if best_bid else None
                    best_ask_price = best_ask["Price"] if best_ask else None
                    best_ask_quantity = best_ask["Quantity"] if best_ask else None

                    market_feed.ask = (
                        best_ask_price if best_ask_price is not None and best_ask_price != 0 else market_feed.ask
                    )
                    market_feed.bid = (
                        best_bid_price if best_bid_price is not None and best_bid_price != 0 else market_feed.bid
                    )
                    market_feed.bid_volume = (
                        best_bid_quantity
                        if best_bid_quantity is not None and best_bid_quantity > 0
                        else market_feed.bid_volume
                    )
                    market_feed.ask_volume = (
                        best_ask_quantity
                        if best_ask_quantity is not None and best_ask_quantity > 0
                        else market_feed.ask_volume
                    )
                market_feed.exchange = snapshot.get("Exchange", mapped_exchange)
                market_feed.high = safe_float(snapshot.get("High"), market_feed.high)
                market_feed.low = safe_float(snapshot.get("Low"), market_feed.low)
                market_feed.last = safe_float(snapshot.get("LastTradedPrice"), market_feed.last)
                market_feed.prior_close = safe_float(snapshot.get("PClose"), market_feed.prior_close)
                market_feed.volume = safe_int(snapshot.get("Volume"), market_feed.volume)
                market_feed.oi = safe_int(snapshot.get("OpenInterest"), market_feed.oi)
                market_feed.timestamp = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                trading_logger.log_debug(
                    "Quote fetched successfully",
                    {
                        "long_symbol": long_symbol,
                        "bid": market_feed.bid,
                        "ask": market_feed.ask,
                        "last": market_feed.last,
                        "volume": market_feed.volume,
                    },
                )

            except (ValidationError, MarketDataError, BrokerConnectionError):
                raise
            except Exception as e:
                context = create_error_context(
                    long_symbol=long_symbol, mapped_exchange=mapped_exchange, scrip_code=scrip_code, error=str(e)
                )
                trading_logger.log_error("Error fetching quote", e, context)
                msg = getattr(e, "message", str(e))
                raise MarketDataError(f"Error fetching quote for symbol {long_symbol}: {msg}", context)

            return market_feed

        except (ValidationError, MarketDataError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
            raise MarketDataError(f"Unexpected error fetching quote: {str(e)}", context)

    @log_execution_time
    @validate_inputs(
        operation=lambda x: isinstance(x, str) and x in ["s", "u"],
        symbols=lambda x: isinstance(x, list) and len(x) > 0,
        exchange=lambda x: isinstance(x, str) and len(x.strip()) > 0,
    )
    def start_quotes_streaming(self, operation: str, symbols: List[str], ext_callback=None, exchange="NSE"):
        """
        Start quotes streaming with enhanced error handling.

        Args:
            operation: Operation type ("s" for subscribe, "u" for unsubscribe)
            symbols: List of symbols to stream
            ext_callback: External callback function
            exchange: Exchange name. Defaults to "NSE".

        Raises:
            ValidationError: If parameters are invalid
            MarketDataError: If streaming fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            trading_logger.log_info(
                "Starting quotes streaming",
                {"operation": operation, "symbols_count": len(symbols), "exchange": exchange},
            )

            if not symbols or len(symbols) == 0:
                context = create_error_context(symbols=symbols)
                raise ValidationError("Symbols list cannot be empty", context)

            if ext_callback is not None:
                self._stream_ext_callback = ext_callback

            try:
                mapped_exchange = self.map_exchange_for_api(symbols[0], exchange)
            except Exception as e:
                context = create_error_context(symbols=symbols, exchange=exchange, error=str(e))
                raise MarketDataError(f"Failed to map exchange: {str(e)}", context)

            prices: Dict[str, Price] = {}

            def safe_int(value, default=0) -> int:
                if value in [None, "", 0, "0", "0.00", float("nan")]:
                    return default
                try:
                    return int(str(value).strip())
                except (TypeError, ValueError):
                    try:
                        return int(float(cast(Union[int, float, str], value)))
                    except (TypeError, ValueError):
                        return default

            def resolve_symbol_and_exchange(json_data):
                """Resolve a token to the correct symbol/exchange even when the tick exchange key is incomplete."""
                token = json_data.get("Token", json_data.get("ScripCode"))
                try:
                    token_int = int(token) if token is not None else None
                except (TypeError, ValueError):
                    token_int = None
                exchange_candidates = []
                tick_exchange = json_data.get("Exch")

                if tick_exchange in self.exchange_mappings:
                    exchange_candidates.append(tick_exchange)

                if isinstance(tick_exchange, str) and tick_exchange:
                    short_exchange = tick_exchange[0]
                    if short_exchange in self.exchange_mappings and short_exchange not in exchange_candidates:
                        exchange_candidates.append(short_exchange)

                for exchange_key in exchange_candidates:
                    reverse_map = self.exchange_mappings[exchange_key]["symbol_map_reversed"]
                    symbol = reverse_map.get(token_int) if token_int is not None else None
                    if symbol is None:
                        symbol = reverse_map.get(token)
                    if symbol is not None:
                        return symbol, exchange_key

                for exchange_key, exchange_mapping in self.exchange_mappings.items():
                    reverse_map = exchange_mapping["symbol_map_reversed"]
                    symbol = reverse_map.get(token_int) if token_int is not None else None
                    if symbol is None:
                        symbol = reverse_map.get(token)
                    if symbol is not None:
                        return symbol, exchange_key

                return None, tick_exchange

            def is_market_feed_payload(data):
                """True for MarketFeedV3 tick objects; false for trade/order pushes (ReqType) and subscribe acks."""
                if not isinstance(data, dict):
                    return False
                if data.get("ReqType"):
                    return False
                return any(k in data for k in ("Token", "ScripCode", "LastRate", "BidRate", "TickDt", "OpenInterest"))

            def map_to_price(json_data):
                """Map JSON data to Price object."""
                try:
                    price = Price()
                    price.src = "fp"
                    price.symbol, resolved_exchange = resolve_symbol_and_exchange(json_data)
                    if price.symbol is None:
                        trading_logger.log_warning(
                            "Skipping price data with unmapped token",
                            {
                                "token": json_data.get("Token"),
                                "scrip_code": json_data.get("ScripCode"),
                                "exchange": json_data.get("Exch"),
                                "exchange_type": json_data.get("ExchType"),
                                "json_data": json_data,
                            },
                        )
                        return None
                    resolved_symbol = price.symbol
                    price = prices.get(resolved_symbol, price)
                    price.src = "fp"
                    if "BidRate" in json_data:
                        price.bid = json_data.get("BidRate", price.bid)
                    if "OffRate" in json_data:
                        price.ask = json_data.get("OffRate", price.ask)
                    if "BidQty" in json_data:
                        price.bid_volume = json_data.get("BidQty", price.bid_volume)
                    if "OffQty" in json_data:
                        price.ask_volume = json_data.get("OffQty", price.ask_volume)
                    if "LastRate" in json_data:
                        price.last = json_data.get("LastRate", price.last)
                    if "PClose" in json_data:
                        price.prior_close = json_data.get("PClose", price.prior_close)
                    if "High" in json_data:
                        price.high = json_data.get("High", price.high)
                    if "Low" in json_data:
                        price.low = json_data.get("Low", price.low)
                    if "TotalQty" in json_data:
                        price.volume = json_data.get("TotalQty", price.volume)
                    if "OpenInterest" in json_data:
                        price.oi = safe_int(json_data.get("OpenInterest"), price.oi)
                    price.symbol = resolved_symbol
                    price.exchange = self.map_exchange_for_db(price.symbol, resolved_exchange)
                    if json_data.get("TickDt"):
                        price.timestamp = self.convert_to_ist(
                            json_data["TickDt"],
                            exchange=resolved_exchange,
                            symbol=resolved_symbol,
                        )
                    else:
                        now_ist = get_tradingapi_now()
                        if now_ist.tzinfo is not None:
                            now_ist = now_ist.astimezone(dt.timezone(dt.timedelta(hours=5, minutes=30))).replace(
                                tzinfo=None
                            )
                        market_open_value = get_market_open_time(
                            exchange=resolved_exchange,
                            symbol=resolved_symbol,
                            as_of=now_ist,
                        )
                        price.timestamp = dt.datetime.combine(
                            now_ist.date(),
                            dt.datetime.strptime(
                                market_open_value, "%H:%M:%S"
                            ).time(),
                        ).strftime(
                            "%Y-%m-%d %H:%M:%S"
                        )
                    prices[resolved_symbol] = price
                    return price
                except Exception as e:
                    trading_logger.log_error("Error mapping price data", e, {"json_data": json_data})
                    raise

            def on_message(ws, message):
                """Handle incoming WebSocket messages."""
                try:
                    data_str = message.replace(r"\/", "/")
                    json_data = json.loads(data_str)
                    if isinstance(json_data, list):
                        for tick_data in json_data:
                            if not is_market_feed_payload(tick_data):
                                continue
                            price = map_to_price(tick_data)
                            if price is not None:
                                self._last_stream_tick_ts = time.time()
                            callback = ext_callback or self._stream_ext_callback
                            if price is not None and callback:
                                callback(price)
                    elif isinstance(json_data, dict):
                        if not is_market_feed_payload(json_data):
                            return
                        price = map_to_price(json_data)
                        if price is not None:
                            self._last_stream_tick_ts = time.time()
                        callback = ext_callback or self._stream_ext_callback
                        if price is not None and callback:
                            callback(price)
                except Exception as e:
                    trading_logger.log_error("Error processing WebSocket message", e, {"ws_message": message})

            def schedule_reconnect(reason: str, **details):
                if self._suppress_stream_reconnect:
                    trading_logger.log_info(
                        "Skipping WebSocket reconnect during planned close",
                        {"reason": reason, **details},
                    )
                    return
                with self._stream_reconnect_lock:
                    if self._stream_reconnect_active:
                        trading_logger.log_info(
                            "WebSocket reconnect already in progress",
                            {"reason": reason, **details},
                        )
                        return
                    self._stream_reconnect_active = True
                reconnect_thread = threading.Thread(
                    target=reconnect,
                    args=(reason, details),
                    name="FivePaisaReconnect",
                    daemon=True,
                )
                reconnect_thread.start()

            def error_data(ws, err):
                """Handle WebSocket errors."""
                try:
                    if ws is not getattr(self.api, "ws", None):
                        trading_logger.log_info("Ignoring WebSocket error from stale socket", {"error": str(err)})
                        return
                    trading_logger.log_error("WebSocket error", None, {"error": str(err)})
                    schedule_reconnect("error", error=str(err))
                except Exception as e:
                    trading_logger.log_error("Error handling WebSocket error", e, {"original_error": str(err)})

            def close_data(ws, close_status_code, close_msg):
                """Handle WebSocket closures that do not surface through on_error."""
                try:
                    if ws is not getattr(self.api, "ws", None):
                        trading_logger.log_info(
                            "Ignoring WebSocket close from stale socket",
                            {"close_status_code": close_status_code, "close_msg": close_msg},
                        )
                        return
                    log_close = (
                        trading_logger.log_info
                        if self._suppress_stream_reconnect
                        else trading_logger.log_warning
                    )
                    log_close(
                        "WebSocket closed",
                        {"close_status_code": close_status_code, "close_msg": close_msg},
                    )
                    schedule_reconnect(
                        "close",
                        close_status_code=close_status_code,
                        close_msg=str(close_msg) if close_msg is not None else None,
                    )
                except Exception as e:
                    trading_logger.log_error(
                        "Error handling WebSocket close",
                        e,
                        {"close_status_code": close_status_code, "close_msg": close_msg},
                    )

            _ws_reconnect_state: Dict[str, int] = {"failures": 0}
            _ws_reconnect_max = 10
            _stream_reconnect_verify_timeout_secs = 8.0

            def reconnect(reason: str, details: Dict[str, Any]):
                """Reconnect after WebSocket errors — same path as send_stream_request on closed socket."""
                try:
                    while True:
                        trading_logger.log_info(
                            "Attempting to reconnect after WebSocket event",
                            {
                                "reason": reason,
                                **details,
                                "attempt": _ws_reconnect_state["failures"] + 1,
                                "max_attempts": _ws_reconnect_max,
                            },
                        )
                        time.sleep(5)
                        try:
                            reconnect_stream()
                            _ws_reconnect_state["failures"] = 0
                            return
                        except Exception as e:
                            _ws_reconnect_state["failures"] += 1
                            trading_logger.log_error(
                                "Reconnection failed",
                                e,
                                {"subscribed_symbols": self.subscribed_symbols, "reason": reason, **details},
                            )
                            if _ws_reconnect_state["failures"] >= _ws_reconnect_max:
                                trading_logger.log_error(
                                    "WebSocket reconnect giving up after repeated failures",
                                    None,
                                    {
                                        "failures": _ws_reconnect_state["failures"],
                                        "subscribed_symbols": self.subscribed_symbols,
                                        "reason": reason,
                                        **details,
                                    },
                                )
                                _ws_reconnect_state["failures"] = 0
                                return
                finally:
                    with self._stream_reconnect_lock:
                        self._stream_reconnect_active = False

            def connect_and_receive(req_data, extra_req_data=None):
                """Connect and receive data."""
                try:
                    if self.api is None:
                        raise BrokerConnectionError("API client not initialized")
                    self.api.connect(req_data)
                    ws = getattr(self.api, "ws", None)
                    if ws is not None and extra_req_data:
                        original_on_open = getattr(ws, "on_open", None)

                        def on_open_with_extra_requests(opened_ws):
                            if callable(original_on_open):
                                original_on_open(opened_ws)
                            for extra_req in extra_req_data or []:
                                if extra_req:
                                    self._wait_for_stream_request_rate_limit()
                                    opened_ws.send(json.dumps(extra_req))

                        ws.on_open = on_open_with_extra_requests
                    self.api.error_data(error_data)
                    if ws is not None:
                        ws.on_close = close_data
                    self.api.receive_data(on_message)
                except Exception as e:
                    trading_logger.log_error("Error in connect_and_receive", e, {"req_data": req_data})
                    raise

            def is_ws_connected(ws) -> bool:
                sock = getattr(ws, "sock", None)
                return bool(sock is not None and getattr(sock, "connected", False))

            def has_live_stream():
                """Return True only when the streaming thread and websocket are both usable."""
                ws = getattr(self.api, "ws", None) if self.api is not None else None
                return (
                    self.subscribe_thread is not None
                    and self.subscribe_thread.is_alive()
                    and ws is not None
                    and callable(getattr(ws, "send", None))
                    and is_ws_connected(ws)
                )

            def reconnect_stream() -> bool:
                """Start a fresh websocket and restore all subscriptions."""
                with self._stream_reconnect_serial_lock:
                    # Another caller may have restored the stream while this caller
                    # waited for the serial reconnect lock.
                    if has_live_stream():
                        return False
                    previous_tick_ts = self._last_stream_tick_ts
                    try:
                        self._suppress_stream_reconnect = True
                        self._safe_close_streaming_ws()
                    except Exception:
                        pass
                    finally:
                        self._suppress_stream_reconnect = False
                    self.subscribe_thread = None
                    # Re-authenticate at broker level before reconnecting the websocket.
                    # fivepaisa's server requires a fresh session after a connection drop;
                    # reusing the old api object without re-auth results in a silent connection
                    # that accepts subscriptions but never streams data.
                    trading_logger.log_info("Re-authenticating before stream reconnect", {"broker": self.broker.name})
                    token_path = self._fp_susertoken_path or config.get(f"{self.account_key}.USERTOKEN")
                    if not token_path:
                        raise BrokerConnectionError("USERTOKEN path not configured")
                    restore_fn = self._fp_restore_session_from_token
                    fresh_fn = self._fp_fresh_login
                    if restore_fn is None or fresh_fn is None:
                        raise BrokerConnectionError(
                            "FivePaisa stream session helpers not initialized; connect() must succeed before streaming"
                        )
                    # Always do a full TOTP re-login for stream reconnects.
                    # restore_fn succeeds (REST verifies OK) but FivePaisa's WS server silently
                    # rejects streaming on a token-restored session — subscriptions are accepted
                    # but no ticks are ever delivered. fresh_fn gets a genuine new session.
                    fresh_fn(token_path)
                    with self._stream_subscriptions_lock:
                        subscribed_symbols = list(self.subscribed_symbols)
                    req_list_full = expand_symbols_to_request(subscribed_symbols)
                    if not req_list_full:
                        context = create_error_context(operation=operation, symbols=symbols, exchange=exchange)
                        raise MarketDataError("No symbols to reconnect after socket closure", context)
                    if self.api is None:
                        raise BrokerConnectionError("API client not initialized")
                    req_data_full = copy.deepcopy(self.api.Request_Feed("mf", "s", req_list_full))
                    oi_req_list_full = [dict(item) for item in req_list_full if item.get("ExchType") == "D"]
                    extra_req_data_full = [
                        copy.deepcopy(self.api.Request_Feed("oi", "s", oi_req_list_full))
                    ] if oi_req_list_full else []
                    reconnect_started_ts = time.time()
                    stream_thread = threading.Thread(
                        target=connect_and_receive,
                        args=(req_data_full, extra_req_data_full),
                        name="MarketDataStreamer",
                    )
                    self.subscribe_thread = stream_thread
                    stream_thread.start()
                    should_verify_ticks = previous_tick_ts > 0 and bool(subscribed_symbols)
                    deadline = time.time() + _stream_reconnect_verify_timeout_secs
                    while time.time() < deadline:
                        if should_verify_ticks and self._last_stream_tick_ts >= reconnect_started_ts:
                            break
                        if not should_verify_ticks and has_live_stream():
                            break
                        if not stream_thread.is_alive():
                            raise BrokerConnectionError("WebSocket thread died during reconnect verification")
                        time.sleep(0.1)
                    else:
                        if should_verify_ticks:
                            raise BrokerConnectionError(
                                "WebSocket reconnected but remained silent after reconnect verification"
                            )
                        raise BrokerConnectionError("WebSocket did not connect during reconnect verification")
                    trading_logger.log_info(
                        "Reconnected after socket closure",
                        {"subscribed_count": len(subscribed_symbols), "verified_ticks": should_verify_ticks},
                    )
                    return True

            def send_stream_request(req_data):
                """Send an incremental subscribe/unsubscribe over an existing websocket."""
                if self.api is None:
                    raise BrokerConnectionError("API client not initialized")
                ws = getattr(self.api, "ws", None)
                if ws is None or not callable(getattr(ws, "send", None)):
                    raise AttributeError("WebSocket client does not support send")
                if not is_ws_connected(ws):
                    raise WebSocketConnectionClosedException("Connection is already closed.")
                self._wait_for_stream_request_rate_limit()
                ws.send(json.dumps(req_data))

            def resolve_exchange_from_symbology(long_symbol: str):
                """Resolve API exchange code for a symbol from symbology (which exchange's symbol_map contains it)."""
                for exch in self.exchange_mappings:
                    if long_symbol in self.exchange_mappings[exch]["symbol_map"]:
                        return exch
                return None

            def expand_symbols_to_request(symbols: list):
                """Expand symbols to request format. Uses symbology to resolve exchange per symbol so reconnect
                works correctly when subscribed_symbols contains both NSE and BSE symbols.
                Combo symbols (format SYM1?qty1:SYM2?qty2) are expanded into their legs; each leg is looked up."""
                try:
                    req_list = []
                    added = set()  # (exch, scrip_code) already added, to avoid duplicate subscriptions

                    def add_symbol(long_symbol: str) -> None:
                        exch_for_symbol = resolve_exchange_from_symbology(long_symbol)
                        if exch_for_symbol is None:
                            exch_for_symbol = mapped_exchange
                        exch_type = self.exchange_mappings[exch_for_symbol]["exchangetype_map"].get(long_symbol)
                        scrip_code = self.exchange_mappings[exch_for_symbol]["symbol_map"].get(long_symbol)
                        if scrip_code is None:
                            trading_logger.log_warning(
                                "Scrip code not found for symbol",
                                {"long_symbol": long_symbol, "mapped_exchange": exch_for_symbol},
                            )
                            return
                        key = (exch_for_symbol, scrip_code)
                        if key not in added:
                            added.add(key)
                            api_exchange = self.exchange_mappings[exch_for_symbol].get("exchange_map", {}).get(
                                long_symbol, _api_exchange_from_internal(exch_for_symbol)
                            )
                            req_list.append({"Exch": api_exchange, "ExchType": exch_type, "ScripCode": scrip_code})

                    for symbol in symbols:
                        if "?" in symbol:
                            try:
                                legs = parse_combo_symbol(symbol)
                                for leg_symbol in legs:
                                    add_symbol(leg_symbol)
                            except SymbolError:
                                trading_logger.log_warning(
                                    "Scrip code not found for symbol",
                                    {"long_symbol": symbol, "mapped_exchange": mapped_exchange},
                                )
                        else:
                            # Single symbol; strip trailing ?qty if present (e.g. NIFTY_OPT_..._PUT_25700?65)
                            long_symbol = symbol.split("?", 1)[0].strip() if "?" in symbol else symbol
                            add_symbol(long_symbol)
                    return req_list
                except Exception as e:
                    trading_logger.log_error(
                        "Error expanding symbols to request",
                        e,
                        {"symbols": symbols, "mapped_exchange": mapped_exchange},
                    )
                    raise

            def update_current_subscriptions(operation, symbols):
                """Update current subscriptions."""
                try:
                    with self._stream_subscriptions_lock:
                        if operation == "s":
                            self.subscribed_symbols = list(dict.fromkeys([*self.subscribed_symbols, *symbols]))
                            message = "Symbols subscribed"
                        else:
                            removed_symbols = set(symbols)
                            self.subscribed_symbols = [
                                symbol for symbol in self.subscribed_symbols if symbol not in removed_symbols
                            ]
                            message = "Symbols unsubscribed"
                        total_subscribed = len(self.subscribed_symbols)
                    trading_logger.log_info(
                        message,
                        {"symbols": symbols, "total_subscribed": total_subscribed},
                    )
                except Exception as e:
                    trading_logger.log_error(
                        "Error updating subscriptions", e, {"operation": operation, "symbols": symbols}
                    )
                    raise

            try:
                update_current_subscriptions(operation, symbols)
                req_list = expand_symbols_to_request(symbols)

                if req_list is not None and len(req_list) > 0:
                    if self.api is None:
                        raise BrokerConnectionError("API client not initialized")
                    req_data = copy.deepcopy(self.api.Request_Feed("mf", operation, req_list))
                    oi_req_list = [dict(item) for item in req_list if item.get("ExchType") == "D"]
                    oi_req_data = copy.deepcopy(self.api.Request_Feed("oi", operation, oi_req_list)) if oi_req_list else None

                    # Start the connection and receiving data in a separate thread
                    if not has_live_stream():
                        # WS is dead — full reconnect restoring all subscribed_symbols (already updated above).
                        # Connecting with just the current op's req_data would lose all prior subscriptions.
                        if not reconnect_stream():
                            send_stream_request(req_data)
                            if oi_req_data:
                                send_stream_request(oi_req_data)
                    else:
                        trading_logger.log_info(
                            "Requesting streaming for existing connection", {"req_data": json.dumps(req_data)}
                        )
                        try:
                            send_stream_request(req_data)
                            if oi_req_data:
                                send_stream_request(oi_req_data)
                        except (AttributeError, WebSocketConnectionClosedException):
                            trading_logger.log_info(
                                "WebSocket closed, reconnecting...",
                                {"operation": operation, "symbols_count": len(symbols), "exchange": exchange},
                            )
                            if not reconnect_stream():
                                send_stream_request(req_data)
                                if oi_req_data:
                                    send_stream_request(oi_req_data)
                else:
                    trading_logger.log_warning(
                        "No valid request list generated", {"symbols": symbols, "req_list": req_list}
                    )

            except Exception as e:
                context = create_error_context(operation=operation, symbols=symbols, exchange=exchange, error=str(e))
                raise MarketDataError(f"Error starting quotes streaming: {str(e)}", context)

        except (ValidationError, MarketDataError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(operation=operation, symbols=symbols, exchange=exchange, error=str(e))
            raise MarketDataError(f"Unexpected error starting quotes streaming: {str(e)}", context)

    @log_execution_time
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def stop_streaming(self):
        """
        Stop quotes streaming with enhanced error handling.

        Raises:
            BrokerConnectionError: If stopping streaming fails
        """
        try:
            trading_logger.log_info("Stopping quotes streaming")

            try:
                self._suppress_stream_reconnect = True
                self._safe_close_streaming_ws()
                self.subscribe_thread = None
                trading_logger.log_info("Streaming stopped successfully")
            except Exception as e:
                context = create_error_context(error=str(e))
                raise BrokerConnectionError(f"Failed to stop streaming: {str(e)}", context)
            finally:
                self._suppress_stream_reconnect = False

        except BrokerConnectionError:
            raise
        except Exception as e:
            context = create_error_context(error=str(e))
            raise BrokerConnectionError(f"Unexpected error stopping streaming: {str(e)}", context)

    @log_execution_time
    @validate_inputs(long_symbol=lambda x: x is None or (isinstance(x, str) and len(x.strip()) >= 0))
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def get_position(self, long_symbol: str = "") -> Union[pd.DataFrame, int]:
        """
        Retrieves position from FivePaisa with enhanced error handling.

        Args:
            long_symbol: Symbol name. Defaults to "" and returns all positions

        Returns:
            Union[pd.DataFrame, int]: Signed position if long_symbol is not None.
            Else dataframe containing all positions

        Raises:
            ValidationError: If parameters are invalid
            MarketDataError: If position retrieval fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            trading_logger.log_debug("Getting position", {"long_symbol": long_symbol if long_symbol else "all"})

            # Get holdings data
            try:
                if self.api is None:
                    raise BrokerConnectionError("API client not initialized")
                holding = pd.DataFrame(self.api.holdings())
                holding = pd.DataFrame(columns=["long_symbol", "quantity"]) if len(holding) == 0 else holding
                if len(holding) > 0:
                    try:
                        # FivePaisa Holdings API returns NseCode, BseCode, Exch (no ScripCode). Derive ScripCode.
                        if "Exch" not in holding.columns:
                            raise ValidationError("Holdings require 'Exch' column for mapping")
                        if "ScripCode" not in holding.columns:
                            if "NseCode" in holding.columns and "BseCode" in holding.columns:
                                holding["ScripCode"] = holding.apply(
                                    lambda r: r["NseCode"] if r["Exch"] == "N" else (r["BseCode"] if r["Exch"] == "B" else None),
                                    axis=1,
                                )
                            else:
                                raise ValidationError(
                                    "Holdings require 'ScripCode' or ('NseCode' and 'BseCode') for mapping"
                                )
                        holding["long_symbol"] = self.get_long_name_from_broker_identifier(
                            Scripcode=holding["ScripCode"],
                            Exchange=holding["Exch"],
                        )
                        holding = holding.loc[:, ["long_symbol", "Quantity"]]
                        holding.columns = ["long_symbol", "quantity"]
                    except Exception as e:
                        trading_logger.log_error("Error processing holdings data", e, {"holdings_count": len(holding)})
                        holding = pd.DataFrame(columns=["long_symbol", "quantity"])
            except Exception as e:
                context = create_error_context(error=str(e))
                raise MarketDataError(f"Failed to retrieve holdings: {str(e)}", context)

            # Get positions data
            try:
                if self.api is None:
                    raise BrokerConnectionError("API client not initialized")
                position = pd.DataFrame(self.api.positions())
                position = pd.DataFrame(columns=["long_symbol", "quantity"]) if len(position) == 0 else position
                if len(position) > 0:
                    try:
                        # FivePaisa API: ScripCode, Exch (capitalization)
                        position["long_symbol"] = self.get_long_name_from_broker_identifier(
                            Scripcode=position["ScripCode"],
                            Exchange=position["Exch"],
                        )
                        position = position.loc[:, ["long_symbol", "NetQty"]]
                        position.columns = ["long_symbol", "quantity"]
                    except Exception as e:
                        trading_logger.log_error(
                            "Error processing positions data", e, {"positions_count": len(position)}
                        )
                        position = pd.DataFrame(columns=["long_symbol", "quantity"])
            except Exception as e:
                context = create_error_context(error=str(e))
                raise MarketDataError(f"Failed to retrieve positions: {str(e)}", context)

            # Merge holdings and positions
            try:
                merged_df = pd.merge(position, holding, on="long_symbol", how="outer")
                result = merged_df.groupby("long_symbol", as_index=False).agg(
                    {"quantity_x": "sum", "quantity_y": "sum"}
                )
                result["quantity"] = result.quantity_y + result.quantity_x
                result = result.loc[:, ["long_symbol", "quantity"]]

                trading_logger.log_debug(
                    "Position data processed",
                    {"holdings_count": len(holding), "positions_count": len(position), "merged_count": len(result)},
                )

            except Exception as e:
                context = create_error_context(holdings_count=len(holding), positions_count=len(position), error=str(e))
                raise MarketDataError(f"Failed to merge position data: {str(e)}", context)

            # Return appropriate result
            if long_symbol is None or long_symbol == "":
                trading_logger.log_debug("Returning all positions", {"position_count": len(result)})
                return result
            else:
                try:
                    pos = result.loc[result.long_symbol == long_symbol, "quantity"]
                    if len(pos) == 0:
                        trading_logger.log_debug("No position found for symbol", {"long_symbol": long_symbol})
                        return 0
                    elif len(pos) == 1:
                        position_value = pos.iloc[0]
                        trading_logger.log_debug(
                            "Position retrieved for symbol", {"long_symbol": long_symbol, "quantity": position_value}
                        )
                        return position_value
                    else:
                        context = create_error_context(long_symbol=long_symbol, position_count=len(pos))
                        raise MarketDataError(f"Multiple positions found for symbol: {long_symbol}", context)
                except Exception as e:
                    if isinstance(e, MarketDataError):
                        raise
                    context = create_error_context(long_symbol=long_symbol, result_data=str(result), error=str(e))
                    raise MarketDataError(f"Error retrieving position for symbol: {str(e)}", context)

        except (ValidationError, MarketDataError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(long_symbol=long_symbol, error=str(e))
            raise MarketDataError(f"Unexpected error getting position: {str(e)}", context)

    @log_execution_time
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def get_orders_today(self, **kwargs) -> pd.DataFrame:
        """Get today's orders from FivePaisa order book (ScripCode, Exch).

        Same output schema as Shoonya/FlatTrade when all_columns=False: long_symbol,
        internal_order_id, order_time, side, broker_order_id, exchange_order_id,
        ordered, filled, price_type, order_price, fill_price, status.

        Args:
            all_columns (bool): If False (default), return a subset of columns with renamed
                and formatted fields. If True, return as-is dump: all FivePaisa columns
                plus long_symbol, no renaming or reordering.
        """
        try:
            all_columns = kwargs.get("all_columns", False)
            trading_logger.log_debug("Getting orders for today")
            if self.api is None:
                raise BrokerConnectionError("API client not initialized")
            raw = self.api.order_book()
            # FivePaisa may return list of dicts or dict with OrderBookDetail
            if isinstance(raw, list):
                orders = pd.DataFrame(raw)
            elif isinstance(raw, dict) and "OrderBookDetail" in raw:
                orders = pd.DataFrame(raw["OrderBookDetail"])
            else:
                orders = pd.DataFrame.from_dict(raw) if raw else pd.DataFrame()
            if len(orders) == 0:
                trading_logger.log_debug("No orders found for today")
                return orders
            try:
                # Resolve long_symbol from mappings (FivePaisa: ScripCode, Exch)
                orders["long_symbol"] = self.get_long_name_from_broker_identifier(
                    Scripcode=orders["ScripCode"],
                    Exchange=orders["Exch"],
                )
                if not all_columns:
                    # order_time: FivePaisa BrokerOrderTime can be /Date(epochms+0530)/ or epoch (via chameli format_datetime)
                    def _format_order_time(ts):
                        if ts is None or (isinstance(ts, float) and pd.isna(ts)):
                            return ""
                        try:
                            s = str(ts).strip()
                            if not s:
                                return ""
                            # /Date(1707279047230+0530)/ -> extract ms
                            m = re.search(r"(\d+)", s)
                            if m:
                                ms = int(m.group(1))
                                sec = ms / 1000.0 if ms > 1e12 else ms
                                d = dt.datetime.fromtimestamp(sec)
                                return format_datetime(d, "%Y-%m-%d %H:%M:%S") + f".{d.microsecond // 1000:03d}"
                            return ""
                        except (TypeError, ValueError, OSError):
                            return ""

                    if "BrokerOrderTime" in orders.columns:
                        orders["order_time"] = orders["BrokerOrderTime"].apply(_format_order_time)
                    else:
                        orders["order_time"] = ""
                    # side: BuySell B -> Buy, S -> Sell
                    if "BuySell" in orders.columns:
                        side_map = {"B": "Buy", "S": "Sell"}
                        orders["side"] = orders["BuySell"].map(side_map).fillna(orders["BuySell"])
                    else:
                        orders["side"] = ""
                    # price_type: AtMarket Y -> MKT, N -> LMT
                    if "AtMarket" in orders.columns:
                        orders["price_type"] = orders["AtMarket"].map({"Y": "MKT", "N": "LMT"}).fillna(orders["AtMarket"])
                    else:
                        orders["price_type"] = ""
                    # order_price = Rate (limit price). AveragePrice = fill_price (average fill price).
                    # Same output columns as Shoonya (order_price, fill_price)
                    orders = orders.rename(columns={
                        "RemoteOrderID": "internal_order_id",
                        "BrokerOrderId": "broker_order_id",
                        "ExchOrderID": "exchange_order_id",
                        "Qty": "ordered",
                        "TradedQty": "filled",
                        "Rate": "order_price",
                        "AveragePrice": "fill_price",
                        "OrderStatus": "status",
                    })
                    if "order_price" not in orders.columns and "OrderRate" in orders.columns:
                        orders["order_price"] = orders["OrderRate"]
                    elif "order_price" not in orders.columns:
                        orders["order_price"] = np.nan
                    keep = [
                        "long_symbol", "internal_order_id", "order_time", "side", "broker_order_id", "exchange_order_id",
                        "ordered", "filled", "price_type", "order_price", "fill_price", "status",
                    ]
                    orders = orders.reindex(columns=[c for c in keep if c in orders.columns], copy=False)
                trading_logger.log_debug("Orders retrieved successfully", {"order_count": len(orders)})
                return orders
            except Exception as e:
                trading_logger.log_error("Error processing orders data", e, {"orders_count": len(orders)})
                raise MarketDataError(f"Error processing orders data: {str(e)}", create_error_context(error=str(e)))
        except (BrokerConnectionError, MarketDataError):
            raise
        except Exception as e:
            context = create_error_context(error=str(e))
            trading_logger.log_error("Unexpected error getting orders", e, context)
            raise MarketDataError(f"Unexpected error getting orders: {str(e)}", context)

    @log_execution_time
    @retry_on_error(max_retries=2, delay=1.0, backoff_factor=2.0)
    def get_trades_today(self, **kwargs) -> pd.DataFrame:
        """
        Get today's trades with enhanced error handling.

        Returns:
            pd.DataFrame: DataFrame containing today's trades (empty if none found)

        Raises:
            MarketDataError: If trade retrieval fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            trading_logger.log_debug("Getting trades for today")

            try:
                if self.api is None:
                    raise BrokerConnectionError("API client not initialized")
                trades = self.api.get_tradebook()
                trades = pd.DataFrame.from_dict(trades)

                if len(trades) > 0:
                    try:
                        trades = trades.loc[trades.Status == 0, "TradeBookDetail"]
                        trades = pd.DataFrame([trade for trade in trades])
                        trades["ExchangeTradeTime"] = trades["ExchangeTradeTime"].apply(self._convert_date_string)
                        # FivePaisa API: ScripCode, Exch
                        trades = trades.assign(
                            long_symbol=self.get_long_name_from_broker_identifier(
                                Scripcode=trades["ScripCode"],
                                Exchange=trades["Exch"],
                            )
                        )

                        trading_logger.log_debug("Trades retrieved successfully", {"trade_count": len(trades)})
                        return trades
                    except Exception as e:
                        context = create_error_context(error=str(e), trade_count=len(trades))
                        raise MarketDataError(f"Error processing trades data: {str(e)}", context)
                else:
                    trading_logger.log_debug("No trades found for today")
                    return pd.DataFrame()  # Return empty DataFrame instead of None

            except Exception as e:
                context = create_error_context(error=str(e))
                raise MarketDataError(f"Failed to retrieve trades: {str(e)}", context)

        except (MarketDataError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(error=str(e))
            raise MarketDataError(f"Unexpected error getting trades: {str(e)}", context)

    @log_execution_time
    def get_long_name_from_broker_identifier(self, **kwargs) -> pd.Series:
        """Resolve broker Scripcode + Exchange to long_symbol via mappings.

        FivePaisa API uses column names ScripCode and Exch (note capitalization).

        Args:
            Scripcode (pd.Series): Broker scrip codes (e.g. position["ScripCode"]).
            Exchange (pd.Series): Exchange per row (e.g. position["Exch"]).

        Returns:
            pd.Series: long_symbol per row. None where lookup fails.
        """
        try:
            scripcode = kwargs.get("Scripcode")
            exchange = kwargs.get("Exchange")

            if scripcode is None or exchange is None:
                context = create_error_context(
                    available_keys=list(kwargs.keys()),
                    message="Scripcode and Exchange are required",
                )
                raise ValidationError("Missing required arguments: Scripcode and Exchange", context)
            if not isinstance(scripcode, pd.Series) or not isinstance(exchange, pd.Series) or len(scripcode) == 0:
                context = create_error_context(
                    scripcode_type=type(scripcode),
                    exchange_type=type(exchange),
                    len_scripcode=len(scripcode) if hasattr(scripcode, "__len__") else None,
                )
                raise ValidationError("Scripcode and Exchange must be non-empty pandas Series", context)

            trading_logger.log_debug(
                "Resolving long name from mappings (Scripcode + Exchange)",
                {"row_count": len(scripcode)},
            )

            def lookup(scripcode_val, exchange_val):
                try:
                    exch_map = self.exchange_mappings.get(exchange_val, {})
                    rev = exch_map.get("symbol_map_reversed", {})
                    code = int(scripcode_val) if scripcode_val is not None else None
                    if code is None:
                        return None
                    return rev.get(code) or rev.get(scripcode_val)
                except (TypeError, ValueError, KeyError):
                    return None

            result = pd.Series(
                [lookup(scripcode.iloc[i], exchange.iloc[i]) for i in range(len(scripcode))],
                index=scripcode.index,
            )
            missing = result.isna().sum()
            if missing > 0:
                trading_logger.log_warning(
                    "Some rows had no mapping for Scripcode+Exchange",
                    {"missing_count": int(missing), "total": len(result)},
                )
            return result

        except (ValidationError, DataError):
            raise
        except Exception as e:
            context = create_error_context(kwargs=kwargs, error=str(e))
            trading_logger.log_error("Unexpected error generating long name", e, context)
            raise DataError(f"Unexpected error generating long name: {str(e)}", context)

    @log_execution_time
    def _check_order_exists_by_remote_id(self, remote_order_id: str, exchange: str, scrip_code: int) -> Optional[Dict]:
        """
        Check if an order with the given remote_order_id already exists on the broker.
        This is used for idempotency checks to prevent duplicate orders.

        Args:
            remote_order_id: The remote order ID to check
            exchange: Exchange code
            scrip_code: Scrip code for the order

        Returns:
            Dict with order details if found, None otherwise
        """
        try:
            if exchange == "M":
                # For MCX, remote_order_id check may not work reliably, skip
                return None

            req_list = [{"Exch": exchange, "RemoteOrderID": remote_order_id}]
            if self.api is None:
                raise BrokerConnectionError("API client not initialized")
            status = self.api.fetch_order_status(req_list)

            if status is not None and len(status.get("OrdStatusResLst", [])) > 0:
                ord_status_list = cast(List[Dict[str, Any]], status["OrdStatusResLst"])
                for sub_status in ord_status_list:
                    if str(sub_status.get("ScripCode")) == str(scrip_code):
                        trading_logger.log_info(
                            "Found existing order with same remote_order_id",
                            {
                                "remote_order_id": remote_order_id,
                                "exchange": exchange,
                                "scrip_code": scrip_code,
                                "broker_order_id": sub_status.get("BrokerOrderID"),
                            },
                        )
                        return sub_status
        except Exception as e:
            trading_logger.log_warning(
                "Error checking for existing order by remote_order_id",
                {"remote_order_id": remote_order_id, "exchange": exchange, "error": str(e)},
            )
        return None

    @log_execution_time
    @validate_inputs(
        broker_order_id=lambda x: isinstance(x, str) and len(x.strip()) > 0, delete=lambda x: isinstance(x, bool)
    )
    def _get_exchange_order_id(self, broker_order_id: str, order: Order = Order(), delete: bool = True) -> str:
        """
        Retrieves exchange order id for trades executed today with enhanced error handling.

        Args:
            broker_order_id: Broker order ID
            order: Order object. Defaults to empty Order.
            delete: If True, broker order id is deleted from redis if no exchange order id is found. Defaults to True.

        Returns:
            str: Exchange order ID if available, else "0"

        Raises:
            ValidationError: If parameters are invalid
            OrderError: If order retrieval fails
            BrokerConnectionError: If broker connection issues
        """
        try:
            trading_logger.log_info("Getting exchange order ID", {"broker_order_id": broker_order_id, "delete": delete})

            def get_exchange_order_id_from_orders(broker_order_id: str) -> str:
                """Get exchange order ID from order book."""
                try:
                    if self.api is None:
                        raise BrokerConnectionError("API client not initialized")
                    orders = pd.DataFrame(self.api.order_book())
                    fivepaisa_order = orders[orders.BrokerOrderId == int(broker_order_id)]
                    if len(fivepaisa_order) == 1:
                        exch_order_id = str(fivepaisa_order.ExchOrderID.iloc[0])
                        trading_logger.log_debug(
                            "Exchange order ID found in order book",
                            {"broker_order_id": broker_order_id, "exch_order_id": exch_order_id},
                        )
                        return exch_order_id
                    else:
                        trading_logger.log_warning(
                            "Trade not found in order book",
                            {"broker_order_id": broker_order_id, "order_count": len(fivepaisa_order)},
                        )
                        return "0"
                except Exception as e:
                    trading_logger.log_error(
                        "Error getting exchange order ID from orders", e, {"broker_order_id": broker_order_id}
                    )
                    return "0"

            exch_order_id = "0"

            # Get order from Redis if not provided
            if order is None or not order.internal_order_id:
                try:
                    order_data = self.redis_o.hgetall(broker_order_id)
                    if not order_data:
                        context = create_error_context(broker_order_id=broker_order_id)
                        raise OrderError("Order not found in Redis", context)
                    order = Order(**order_data)
                except Exception as e:
                    context = create_error_context(broker_order_id=broker_order_id, error=str(e))
                    raise OrderError(f"Failed to retrieve order from Redis: {str(e)}", context)

            # Check if order already has exchange order ID
            if order.exch_order_id not in ["0", "None", 0, None]:
                trading_logger.log_debug(
                    "Order already has exchange order ID",
                    {"broker_order_id": broker_order_id, "exch_order_id": order.exch_order_id},
                )
                return order.exch_order_id
            else:
                # Try to get exchange order ID from API
                try:
                    exch = order.exchange
                    if exch != "M":
                        remote_order_id = order.remote_order_id
                    else:
                        remote_order_id = broker_order_id

                    req_list_ = [{"Exch": exch, "RemoteOrderID": remote_order_id}]
                    if self.api is None:
                        raise BrokerConnectionError("API client not initialized")
                    status = self.api.fetch_order_status(req_list_)

                    if status is not None and len(status.get("OrdStatusResLst", [])) > 0:
                        ord_status_list = cast(List[Dict[str, Any]], status["OrdStatusResLst"])
                        for sub_status in ord_status_list:
                            if str(sub_status.get("ScripCode")) == str(order.scrip_code):
                                exch_order_id = str(sub_status.get("ExchOrderID") or "")
                                trading_logger.log_info(
                                    "Retrieved exchange order ID from API",
                                    {"broker_order_id": broker_order_id, "exch_order_id": exch_order_id},
                                )
                                return exch_order_id
                    else:
                        trading_logger.log_warning(
                            "No order status found from API",
                            {"broker_order_id": broker_order_id, "exchange": exch, "remote_order_id": remote_order_id},
                        )

                except Exception as e:
                    trading_logger.log_error(
                        "Error fetching order status from API",
                        e,
                        {"broker_order_id": broker_order_id, "exchange": order.exchange},
                    )

                # Try to get from order book
                exch_order_id = get_exchange_order_id_from_orders(broker_order_id)
                if exch_order_id not in ["0", "None", 0, ""]:
                    trading_logger.log_info(
                        "Exchange order ID found in order book",
                        {"broker_order_id": broker_order_id, "exch_order_id": exch_order_id},
                    )
                    return exch_order_id
                else:
                    trading_logger.log_warning("Order not found in order book", {"broker_order_id": broker_order_id})

                    if delete:
                        try:
                            internal_order_id = self.redis_o.hget(broker_order_id, "orderRef")
                            if internal_order_id is not None:
                                trading_logger.log_info(
                                    "Deleting broker order ID",
                                    {"broker_order_id": broker_order_id, "internal_order_id": internal_order_id},
                                )
                                delete_broker_order_id(self, str(internal_order_id), broker_order_id)
                        except Exception as e:
                            trading_logger.log_error(
                                "Error deleting broker order ID", e, {"broker_order_id": broker_order_id}
                            )

                    return "0"

        except (ValidationError, OrderError, BrokerConnectionError):
            raise
        except Exception as e:
            context = create_error_context(broker_order_id=broker_order_id, delete=delete, error=str(e))
            raise OrderError(f"Unexpected error getting exchange order ID: {str(e)}", context)

    @log_execution_time
    @validate_inputs(date_string=lambda x: isinstance(x, str) and len(x.strip()) > 0)
    def _convert_date_string(self, date_string: str) -> dt.datetime:
        """
        Convert 5paisa datestring in positions/orders to datetime with enhanced error handling.

        Args:
            date_string: 5paisa datetime string

        Returns:
            dt.datetime: datetime object

        Raises:
            ValidationError: If parameters are invalid
            DataError: If date conversion fails
        """
        try:
            trading_logger.log_debug("Converting date string", {"date_string": date_string})

            if not date_string or not isinstance(date_string, str):
                context = create_error_context(date_string=date_string, date_string_type=type(date_string))
                raise ValidationError("Invalid date string", context)

            # Extract timestamp and timezone offset from the string
            pattern = r"/Date\((\d+)([+-]\d{4})\)/"
            match = re.match(pattern, date_string)

            if match:
                try:
                    timestamp = int(match.group(1))
                    # Create a datetime object using the timestamp
                    result = dt.datetime.fromtimestamp(timestamp / 1000)

                    trading_logger.log_debug(
                        "Date string converted successfully",
                        {"date_string": date_string, "timestamp": timestamp, "result": result.isoformat()},
                    )

                    return result
                except (ValueError, OverflowError) as e:
                    context = create_error_context(
                        date_string=date_string, timestamp=timestamp if "timestamp" in locals() else None, error=str(e)
                    )
                    raise DataError(f"Error converting timestamp: {str(e)}", context)
            else:
                trading_logger.log_warning(
                    "Incorrect date string format", {"date_string": date_string, "expected_pattern": pattern}
                )
                return dt.datetime(1970, 1, 1)

        except (ValidationError, DataError):
            raise
        except Exception as e:
            context = create_error_context(date_string=date_string, error=str(e))
            raise DataError(f"Unexpected error converting date string: {str(e)}", context)

    @log_execution_time
    @validate_inputs(
        long_symbol=lambda x: isinstance(x, str) and len(x.strip()) > 0,
        exchange=lambda x: isinstance(x, str) and len(x.strip()) > 0,
    )
    def get_min_lot_size(self, long_symbol, exchange="N") -> int:
        """
        Get minimum lot size for a symbol with enhanced error handling.

        Args:
            long_symbol: Trading symbol
            exchange: Exchange name. Defaults to "N".

        Returns:
            int: Minimum lot size for the symbol

        Raises:
            ValidationError: If parameters are invalid
            SymbolError: If symbol lookup fails
        """
        try:
            trading_logger.log_debug("Getting minimum lot size", {"long_symbol": long_symbol, "exchange": exchange})

            try:
                exchange = self.map_exchange_for_api(long_symbol, exchange)
            except Exception as e:
                context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
                raise SymbolError(f"Failed to map exchange: {str(e)}", context)

            try:
                code = self.exchange_mappings[exchange]["symbol_map"].get(long_symbol)
            except KeyError as e:
                context = create_error_context(
                    exchange=exchange, long_symbol=long_symbol, available_exchanges=list(self.exchange_mappings.keys())
                )
                raise SymbolError(f"Exchange mapping not found: {str(e)}", context)

            if code is not None:
                try:
                    lot_size_result = self.codes.loc[self.codes.Scripcode == code, "LotSize"]
                    # Handle both Series (multiple matches) and scalar (single match) cases
                    if isinstance(lot_size_result, pd.Series):
                        lot_size = cast(float, lot_size_result.iloc[0])
                    else:
                        # Single match returns scalar
                        lot_size = cast(float, lot_size_result)
                    trading_logger.log_debug(
                        "Lot size retrieved successfully",
                        {"long_symbol": long_symbol, "exchange": exchange, "code": code, "lot_size": lot_size},
                    )
                    return int(lot_size)
                except Exception as e:
                    trading_logger.log_warning(
                        "Error retrieving lot size from codes",
                        {"long_symbol": long_symbol, "exchange": exchange, "code": code, "error": str(e)},
                    )
                    return 0
            else:
                trading_logger.log_warning("Symbol code not found", {"long_symbol": long_symbol, "exchange": exchange})
                return 0

        except (ValidationError, SymbolError):
            raise
        except Exception as e:
            context = create_error_context(long_symbol=long_symbol, exchange=exchange, error=str(e))
            raise SymbolError(f"Unexpected error getting minimum lot size: {str(e)}", context)
