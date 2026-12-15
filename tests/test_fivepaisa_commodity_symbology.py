import threading
from types import SimpleNamespace

import pandas as pd

from tradingapi.broker_base import Brokers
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
