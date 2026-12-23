import pandas as pd
import pytest

from tradingapi.broker_base import Brokers, Order
from tradingapi.dhan import (
    Dhan,
    _build_dhan_long_symbol,
    _dhan_market_data_segment,
    _normalize_dhan_segment,
    _segment_to_feed_code,
    _segment_to_exchange_char,
)
from tradingapi.exceptions import OrderError
from tradingapi.exceptions import ValidationError


def test_dhan_nse_commodity_keeps_a_distinct_segment_and_exchange():
    assert _normalize_dhan_segment("M", "NSE", "OPTFUT") == "NSE_COMM"
    assert _segment_to_exchange_char("NSE_COMM", "NSE") == "NCO"
    assert _normalize_dhan_segment("M", "MCX", "FUTCOM") == "MCX_COMM"
    assert _segment_to_exchange_char("MCX_COMM", "MCX") == "M"
    assert _segment_to_feed_code("MCX_COMM") == 5
    assert _dhan_market_data_segment("NSE_COMM") == "NSE_COMM"
    with pytest.raises(ValidationError):
        _segment_to_feed_code("NSE_COMM")


def test_dhan_commodity_option_symbol_uses_date_first_trading_symbol():
    row = pd.Series(
        {
            "InstrumentName": "OPTFUT",
            "TradingSymbol": "GOLD-29Jan2027-168500-CE",
            "ExpiryDate": "2027-01-29 20:00:00",
            "StrikePrice": 168500,
            "OptionType": "CE",
            "ExchSeg": "M",
        }
    )

    assert _build_dhan_long_symbol(row) == "GOLD_OPT_20270129_CALL_168500"


def test_dhan_resolves_nco_without_colliding_with_nse():
    broker = Dhan.__new__(Dhan)
    broker.exchange_mappings = {
        "N": {"symbol_map": {"GOLD_OPT_20270129_CALL_168500": 111}},
        "NCO": {
            "symbol_map": {"GOLD_OPT_20270129_CALL_168500": 222},
            "exchangetype_map": {"GOLD_OPT_20270129_CALL_168500": "NSE_COMM"},
        },
    }

    assert broker._resolve_symbol_lookup("GOLD_OPT_20270129_CALL_168500", "NCO") == (
        "NCO",
        222,
        "NSE_COMM",
    )


def test_dhan_nco_execution_responses_fall_back_from_nse_fno_to_nco():
    broker = Dhan.__new__(Dhan)
    broker.exchange_mappings = {
        "N": {"symbol_map_reversed": {}},
        "NCO": {"symbol_map_reversed": {222: "GOLD_OPT_20270129_CALL_168500"}},
    }

    result = broker.get_long_name_from_broker_identifier(
        Scripcode=pd.Series([222]), Exchange=pd.Series(["NSE_FNO"])
    )

    assert result.iloc[0] == "GOLD_OPT_20270129_CALL_168500"


@pytest.mark.parametrize("exchange,key,segment", [
    ("NCO", "NCO", "NSE_COMM"),
    ("MCX", "M", "MCX_COMM"),
    ("M", "M", "MCX_COMM"),
])
def test_dhan_commodity_order_segment_and_margin_product(exchange, key, segment):
    broker = Dhan.__new__(Dhan)
    broker.broker = Brokers.DHAN
    broker.exchange_mappings = {
        key: {
            "symbol_map": {"GOLD_OPT_20270129_CALL_168500": 222},
            "exchangetype_map": {"GOLD_OPT_20270129_CALL_168500": segment},
        },
    }
    captured = {}
    broker._submit_order = lambda payload: captured.update(payload) or {
        "status": "failure", "remarks": {"error_message": "expected test rejection"}
    }
    order = Order(
        long_symbol="GOLD_OPT_20270129_CALL_168500",
        order_type="BUY",
        quantity=1,
        exchange=exchange,
        price=0.5,
        is_intraday=False,
        internal_order_id="NCO_ORDER_ROUTE_TEST",
        paper=False,
    )

    with pytest.raises(OrderError, match="expected test rejection"):
        broker.place_order(order)

    assert captured["exchange_segment"] == segment
    assert captured["product_type"] == "MARGIN"


def test_dhan_nco_historical_requests_commodity_segment_and_instrument():
    broker = Dhan.__new__(Dhan)
    broker.exchange_mappings = {
        "NCO": {
            "symbol_map": {"COPPER_OPT_20261223_CALL_1095": 126369},
            "exchangetype_map": {"COPPER_OPT_20261223_CALL_1095": "NSE_COMM"},
            "instrument_map": {"COPPER_OPT_20261223_CALL_1095": "OPTFUT"},
        }
    }
    captured = {}

    def fake_fetch(**kwargs):
        captured.update(kwargs)
        return {
            "status": "success",
            "data": {"timestamp": [], "open": [], "high": [], "low": [], "close": [], "volume": []},
        }

    broker._fetch_dhan_historical = fake_fetch
    broker.get_historical(
        "COPPER_OPT_20261223_CALL_1095",
        "2026-12-18",
        "2026-12-19",
        exchange="NCO",
        periodicity="1d",
        market_open_time="00:00:00",
        market_close_time="23:59:59",
    )

    assert captured["exchange_segment"] == "NSE_COMM"
    assert captured["instrument_type"] == "OPTFUT"
    assert captured["security_id"] == 126369


def test_dhan_nco_quote_requests_nse_comm_segment():
    broker = Dhan.__new__(Dhan)
    broker.api = type("Api", (), {})()
    captured = {}

    def quote_data(securities):
        captured.update(securities)
        return {"status": "success", "data": {"data": {"NSE_COMM": {}}}}

    broker.api.quote_data = quote_data
    broker.exchange_mappings = {
        "NCO": {
            "symbol_map": {"COPPER_OPT_20261223_CALL_1095": 126369},
            "exchangetype_map": {"COPPER_OPT_20261223_CALL_1095": "NSE_COMM"},
        }
    }
    broker._wait_for_quote_rate_limit = lambda: None
    broker._audit_dhan_call = lambda *args, **kwargs: None
    broker.map_exchange_for_db = lambda symbol, exchange: exchange

    broker.get_quote("COPPER_OPT_20261223_CALL_1095", exchange="NCO")

    assert captured == {"NSE_COMM": [126369]}


def test_dhan_nco_streaming_is_disabled_before_websocket_subscription():
    broker = Dhan.__new__(Dhan)
    broker.exchange_mappings = {
        "NCO": {
            "symbol_map": {"COPPER_OPT_20261223_CALL_1095": 126369},
            "exchangetype_map": {"COPPER_OPT_20261223_CALL_1095": "NSE_COMM"},
        }
    }
    broker.subscribed_symbols = []
    broker._process_shutting_down = False

    with pytest.raises(ValidationError, match="NCO streaming is disabled"):
        broker.start_quotes_streaming("s", ["COPPER_OPT_20261223_CALL_1095"], exchange="NCO")
    assert broker.subscribed_symbols == []
    assert broker._resolve_symbol_lookup("COPPER_OPT_20261223_CALL_1095", "MCX") == (None, None, None)
