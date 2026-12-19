import pandas as pd

from tradingapi.dhan import (
    Dhan,
    _build_dhan_long_symbol,
    _dhan_market_data_segment,
    _normalize_dhan_segment,
    _segment_to_feed_code,
    _segment_to_exchange_char,
)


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
