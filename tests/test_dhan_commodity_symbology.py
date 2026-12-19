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


def test_dhan_nse_commodity_keeps_a_distinct_segment_and_exchange():
    assert _normalize_dhan_segment("M", "NSE", "OPTFUT") == "NSE_COMM"
    assert _segment_to_exchange_char("NSE_COMM", "NSE") == "NCO"
    assert _normalize_dhan_segment("M", "MCX", "FUTCOM") == "MCX_COMM"
    assert _segment_to_exchange_char("MCX_COMM", "MCX") == "M"
    assert _segment_to_feed_code("MCX_COMM") == 5
    assert _dhan_market_data_segment("NSE_COMM") == "NSE_FNO"
    assert _segment_to_feed_code("NSE_COMM") == 2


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


def test_dhan_nco_order_uses_nse_comm_execution_segment_and_margin_product():
    broker = Dhan.__new__(Dhan)
    broker.broker = Brokers.DHAN
    broker.exchange_mappings = {
        "NCO": {
            "symbol_map": {"GOLD_OPT_20270129_CALL_168500": 222},
            "exchangetype_map": {"GOLD_OPT_20270129_CALL_168500": "NSE_COMM"},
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
        exchange="NCO",
        price=0.5,
        is_intraday=False,
        internal_order_id="NCO_ORDER_ROUTE_TEST",
        paper=False,
    )

    with pytest.raises(OrderError, match="expected test rejection"):
        broker.place_order(order)

    assert captured["exchange_segment"] == "NSE_COMM"
    assert captured["product_type"] == "MARGIN"
