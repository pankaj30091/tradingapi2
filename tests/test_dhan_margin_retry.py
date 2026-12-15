import json
from types import SimpleNamespace
from unittest.mock import patch

from dhanhq import dhanhq as dhanhq_sdk

from tradingapi.dhan import Dhan


class _Response:
    status_code = 400
    text = "bad request"


def test_dhan_basket_margin_retries_one_failed_response():
    failure = {
        "status": "failure",
        "remarks": {"error_message": "Missing required fields"},
    }
    success = {"status": "success", "data": {"totalMargin": 123456.0}}
    outcomes = [failure, success]
    posts = []

    class _Session:
        def post(self, *args, **kwargs):
            posts.append(json.loads(kwargs["data"]))
            return _Response()

    broker = Dhan.__new__(Dhan)
    broker.broker = SimpleNamespace(name="DHAN")
    broker.api = SimpleNamespace(
        client_id="client",
        base_url="https://example.test",
        header={},
        timeout=1,
        session=_Session(),
        _parse_response=lambda response: outcomes.pop(0),
    )
    broker._resolve_symbol_lookup = lambda symbol, exchange: (
        "B",
        "824507",
        dhanhq_sdk.BSE_FNO,
    )
    quote = SimpleNamespace(last=100.0, ask=101.0, bid=99.0, prior_close=98.0)

    with (
        patch("tradingapi.utils.get_price", return_value=quote),
        patch("tradingapi.dhan.time.sleep"),
        patch("tradingapi.dhan.trading_logger.log_info") as log_info,
    ):
        margin = broker.get_margin_requirement(
            "SENSEX_OPT_20261210_CALL_84400?-200",
            order_size=1,
            exchange="BSE",
            mds="mds",
        )

    assert margin == 123456.0
    assert len(posts) == 2
    assert posts[0] == posts[1]
    log_info.assert_called_once()
