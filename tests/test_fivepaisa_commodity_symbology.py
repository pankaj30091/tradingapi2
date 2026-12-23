import threading
from types import SimpleNamespace

import pandas as pd
import pytest

from tradingapi import fivepaisa
from tradingapi.exceptions import ValidationError

from tradingapi.broker_base import Brokers, Order, OrderStatus
from tradingapi.fivepaisa import FivePaisa, _internal_exchange


class _HistoricalApi:
    def __init__(self):
        self.args = None

    def historical_data(self, *args):
        self.args = args
        return pd.DataFrame()


def _commodity_broker():
    broker = object.__new__(FivePaisa)
    broker.api = _HistoricalApi()
    broker.broker = Brokers.FIVEPAISA
    broker.exchange_mappings = {
        "N": {
            "symbol_map": {"NIFTY_FUT_20270129__": 101},
            "exchangetype_map": {"NIFTY_FUT_20270129__": "D"},
            "exchange_map": {"NIFTY_FUT_20270129__": "N"},
        },
        "NCO": {
            "symbol_map": {"GOLD_FUT_20270129__": 202},
            "exchangetype_map": {"GOLD_FUT_20270129__": "Y"},
            "exchange_map": {"GOLD_FUT_20270129__": "N"},
        },
        "M": {
            "symbol_map": {"ALUMINIUM_FUT_20261231__": 581712},
            "exchangetype_map": {"ALUMINIUM_FUT_20261231__": "D"},
            "exchange_map": {"ALUMINIUM_FUT_20261231__": "M"},
        },
    }
    broker._configure_api_proxy_session = lambda: None
    broker._wait_for_historical_rate_limit = lambda: None
    broker._session_refresh_lock = threading.RLock()
    broker._session_generation = 1
    broker.redis_o = SimpleNamespace(connection_pool=SimpleNamespace(connection_kwargs={"db": 8}))
    return broker


def test_nse_commodity_has_a_separate_internal_venue():
    assert _internal_exchange("N", "Y") == "NCO"
    assert _internal_exchange("N", "D") == "N"

    broker = _commodity_broker()
    assert broker.map_exchange_for_api("GOLD_FUT_20270129__", "NCO") == "NCO"
    assert broker.map_exchange_for_db("GOLD_FUT_20270129__", "NCO") == "NCO"


def test_nse_commodity_historical_uses_fivepaisa_n_y():
    broker = _commodity_broker()

    result = broker.get_historical(
        "GOLD_FUT_20270129__",
        date_start="2026-12-01",
        date_end="2026-12-01",
        exchange="NCO",
    )

    assert result == {"GOLD_FUT_20270129__": []}
    assert broker.api.args[:3] == ("N", "Y", 202)
    assert broker.api.args[-1] == "2026-12-01"


def test_mcx_historical_extends_fivepaisa_end_date_by_two_days():
    broker = _commodity_broker()

    broker.get_historical(
        "ALUMINIUM_FUT_20261231__",
        date_start="2026-12-18",
        date_end="2026-12-18",
        exchange="MCX",
    )

    assert broker.api.args[:3] == ("M", "D", 581712)
    assert broker.api.args[-2:] == ("2026-12-18", "2026-12-20")


@pytest.mark.parametrize("period", ["1m", "1d"])
@pytest.mark.parametrize("with_oi", [True, False])
def test_mcx_clips_history_and_preserves_optional_oi(period, with_oi):
    broker = _commodity_broker()
    symbol = "ALUMINIUM_FUT_20261231__"
    frame = pd.DataFrame([[f"2026-12-{day} 10:00", 1, 2, 1, 2, 100] for day in (17, 18, 19)])
    if with_oi:
        frame["OpenInterest"] = 42
        frame["intoi"] = 3
    broker.api.historical_data = lambda *args: frame
    bars = broker.get_historical(symbol, "2026-12-18", "2026-12-18", exchange="MCX", periodicity=period)[symbol]
    assert [bar.date.day for bar in bars] == [18]
    assert (bars[0].oi, bars[0].intoi) == ((42, 3) if with_oi else (0, 0))


def test_mcx_margin_uses_whole_lots(monkeypatch):
    broker = _commodity_broker()
    symbol = "ALUMINIUM_FUT_20261231__"
    broker.exchange_mappings["M"]["contractsize_map"] = {symbol: 5}
    monkeypatch.setattr(fivepaisa, "get_price", lambda *a, **k: SimpleNamespace(last=1, ask=1, bid=1, prior_close=1))
    monkeypatch.setattr(fivepaisa, "_patch_py5paisa_for_mom", lambda api: None)
    orders = []
    broker.api.multi_order_Margin = lambda **kw: orders.extend(kw["Orders"]) or {"TotalMarginRequired": 100}
    assert broker.get_margin_requirement(symbol, -10, "MCX") == 100
    assert orders[0]["Qty"] == 2
    with pytest.raises(ValidationError):
        broker.get_margin_requirement(symbol, 6, "MCX")
    assert len(orders) == 1


def test_mcx_order_sends_lots_and_disclosed_lots():
    broker = _commodity_broker()
    symbol = "ALUMINIUM_FUT_20261231__"
    broker.exchange_mappings["M"]["contractsize_map"] = {symbol: 5}
    payload = {}
    broker.api.place_order = lambda **kw: payload.update(kw) or {"BrokerOrderID": 1, "ExchOrderID": "2"}
    broker._get_exchange_order_id = lambda *a, **k: "2"
    broker.get_order_info = lambda **kw: SimpleNamespace(status=OrderStatus.OPEN, exchange_order_id="2", fill_price=0)
    broker.log_and_return = lambda order: None
    order = Order(long_symbol=symbol, order_type="BUY", quantity=10, disqty=5, exchange="MCX",
                  exchange_segment="D", price=100, internal_order_id="TEST_1", paper=False)
    broker.place_order(order)
    assert (payload["Exchange"], payload["ExchangeType"], payload["Qty"], payload["DisQty"]) == ("M", "D", 2, 1)
