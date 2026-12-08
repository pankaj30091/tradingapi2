import datetime as dt
import math
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0, "/home/psharma/onedrive/code/tradingapi2")

from tradingapi import utils


class CalculateDeltaRealtimeQuotesTest(unittest.TestCase):
    def test_years_to_expiry_is_zero_after_expiry_close(self):
        ref_time = dt.datetime(2026, 12, 8, 15, 30, 5)
        expiry = dt.datetime(2026, 12, 8, 15, 30)

        with (
            patch.object(utils, "get_tradingapi_now", return_value=ref_time),
            patch.object(utils, "_derivative_expiry_datetime", return_value=expiry),
        ):
            years = utils._years_to_expiry("NIFTY_OPT_20261208_CALL_26000")

        self.assertEqual(years, 0.0)

    def test_calculate_delta_returns_nan_without_live_bid_ask(self):
        ticker = SimpleNamespace(bid=0.0, ask=0.0, prior_close=123.45)
        expiry = (dt.date.today() + dt.timedelta(days=30)).strftime("%Y%m%d")

        with patch.object(utils, "get_price", return_value=ticker):
            delta = utils.calculate_delta(
                brokers=[],
                long_symbol=f"TCS_OPT_{expiry}_PUT_2160",
                price_f=2325.1,
                exchange="NFO",
                mds="mds",
            )

        self.assertTrue(math.isnan(delta))


if __name__ == "__main__":
    unittest.main()
