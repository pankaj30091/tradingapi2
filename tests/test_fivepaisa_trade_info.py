from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from tradingapi.fivepaisa import FivePaisa


@pytest.mark.parametrize("status, content", [
    (404, "404 page not found"), (200, "not json"),
    (200, '{"body":{"Message":"Invalid session"}}'),
    (200, '{"body":{"Status":9,"TradeBookDetail":[]}}'),
    (200, '{"head":{"status":2},"body":{"Status":0,"TradeBookDetail":[]}}'),
])
def test_unavailable_trade_book_returns_none_for_orderbook_fallback(status, content):
    response = httpx.Response(status, text=content, request=httpx.Request("POST", "https://example.test/TradeBook"))
    api = SimpleNamespace(
        USER_KEY="secret", client_code="client", access_token="token", Jwt_token="",
        APIUID="uid", TRADEBOOK_ROUTE="https://example.test/TradeBook",
        session=Mock(),
    )
    api.session.post.return_value = response
    broker = SimpleNamespace(api=api)
    assert FivePaisa._fetch_trade_book(broker, []) is None


def test_trade_book_preserves_partial_execution_details_and_uses_local_payload():
    trade = {"ExchOrderID": 123, "Exch": "N", "ExchType": "D", "ScripCode": "1", "Qty": 65, "Rate": 12.5}
    body = {"TradeBookDetail": [trade, dict(trade, Exch="B"), dict(trade, ExchOrderID=456),
                                dict(trade, ExchType="C"), dict(trade, ScripCode=2)], "Status": 0}
    api = SimpleNamespace(
        USER_KEY="secret", client_code="client", access_token="token", Jwt_token="",
        APIUID="uid", TRADEBOOK_ROUTE="https://example.test/TradeBook",
        session=Mock(), payload={"body": {"unrelated": "preserve"}},
    )
    api.session.post.return_value = httpx.Response(
        200, json={"body": body}, request=httpx.Request("POST", api.TRADEBOOK_ROUTE),
    )
    request = [{"ExchOrderID": "123", "Exch": "N", "ExchType": "D", "ScripCode": 1}]
    broker = SimpleNamespace(api=api)
    assert FivePaisa._fetch_trade_book(broker, request) == [trade]
    api.session.post.return_value = httpx.Response(
        200, json={"body": {"Status": 0, "TradeBookDetail": [trade, dict(trade, Rate=14)]}},
        request=httpx.Request("POST", api.TRADEBOOK_ROUTE),
    )
    assert len(FivePaisa._fetch_trade_book(broker, request)) == 2
    assert api.session.post.call_count == 2
    assert api.payload == {"body": {"unrelated": "preserve"}}
    assert api.session.post.call_args.kwargs["json"] == {
        "head": {"key": "secret"}, "body": {"ClientCode": "client"},
    }
    assert api.session.post.call_args.args == (api.TRADEBOOK_ROUTE,)


@pytest.mark.parametrize("quantity, executions, book_status, expected_status", [
    (100, [(40, 10), (60, 20)], "Fully Executed", "FILLED"),
    (150, [(40, 10), (60, 20)], "Cancelled", "CANCELLED"),
    (150, [(40, 10), (60, 20)], "Pending", "OPEN"),
    (150, [], None, "UNDEFINED"),
    (150, None, "Cancelled", "CANCELLED"),
])
def test_order_info_aggregates_fills_and_uses_orderbook_status(quantity, executions, book_status, expected_status):
    import datetime as dt
    from tradingapi.broker_base import Brokers, OrderStatus

    order = SimpleNamespace(
        broker_order_id="456", exch_order_id="123", remote_order_id=dt.datetime.today().strftime("%Y%m%d") + "09160000",
        long_symbol="test", exchange="NSE", exchange_segment="D", scrip_code=1,
        quantity=quantity, price=20, message="", broker=Brokers.FIVEPAISA,
    )
    trades = None if executions is None else [
        {"Qty": qty, "Rate": price, "ExchOrderID": "123"} for qty, price in executions
    ]
    api = Mock()
    api.order_book.return_value = [] if book_status is None else [{
        "BrokerOrderId": "456", "ExchOrderID": "123", "OrderStatus": book_status,
        "TradedQty": 100 if executions else 0, "AveragePrice": 16, "Exch": "N",
    }]
    broker = SimpleNamespace(api=api, broker=Brokers.FIVEPAISA, _fetch_trade_book=Mock(return_value=trades),
                             exchange_mappings={"NSE": {"exchange_map": {"test": "N"}}})
    result = FivePaisa.get_order_info(broker, broker_order_id="456", order=order, resolve_terminal=False)
    assert result.status == getattr(OrderStatus, expected_status)
    assert result.fill_size == (100 if executions else 0)
    if executions:
        assert result.fill_price == 16
    if expected_status == "FILLED":
        api.order_book.assert_not_called()
    else:
        api.order_book.assert_called_once()


@pytest.mark.parametrize("book_status", [None, float("nan")])
def test_orderbook_missing_status_does_not_reject_partial_fill(book_status):
    import datetime as dt
    from tradingapi.broker_base import Brokers, OrderStatus

    order = SimpleNamespace(
        broker_order_id="456", exch_order_id="123", remote_order_id=dt.datetime.today().strftime("%Y%m%d") + "09160000",
        long_symbol="test", exchange="NSE", exchange_segment="D", scrip_code=1,
        quantity=150, price=20, message="", broker=Brokers.FIVEPAISA,
    )
    row = {
        "BrokerOrderId": "456", "ExchOrderID": "123", "TradedQty": 100,
        "AveragePrice": 16, "Exch": "N",
    }
    if book_status is not None:
        row["OrderStatus"] = book_status
    api = Mock()
    api.order_book.return_value = [row]
    broker = SimpleNamespace(
        api=api, broker=Brokers.FIVEPAISA,
        _fetch_trade_book=Mock(return_value=[{"Qty": 40, "Rate": 10, "ExchOrderID": "123"},
                                             {"Qty": 60, "Rate": 20, "ExchOrderID": "123"}]),
        exchange_mappings={"NSE": {"exchange_map": {"test": "N"}}},
    )

    result = FivePaisa.get_order_info(broker, broker_order_id="456", order=order, resolve_terminal=False)

    assert result.status == OrderStatus.OPEN
    assert result.fill_size == 100
    assert result.fill_price == 16


def test_orderbook_missing_status_uses_rejection_reason():
    import datetime as dt
    from tradingapi.broker_base import Brokers, OrderStatus

    order = SimpleNamespace(
        broker_order_id="456", exch_order_id="0", remote_order_id=dt.datetime.today().strftime("%Y%m%d") + "09160000",
        long_symbol="test", exchange="NSE", exchange_segment="D", scrip_code=1,
        quantity=100, price=20, message="", broker=Brokers.FIVEPAISA,
    )
    api = Mock()
    api.order_book.return_value = [{
        "BrokerOrderId": "456", "ExchOrderID": 0, "Reason": "Rejected by exchange",
        "TradedQty": 0, "AveragePrice": 0, "Exch": "N",
    }]
    broker = SimpleNamespace(
        api=api, broker=Brokers.FIVEPAISA, _fetch_trade_book=Mock(return_value=[]),
        exchange_mappings={"NSE": {"exchange_map": {"test": "N"}}},
    )

    result = FivePaisa.get_order_info(broker, broker_order_id="456", order=order, resolve_terminal=False)

    assert result.status == OrderStatus.REJECTED
    assert result.fill_size == 0
