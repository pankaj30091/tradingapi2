from tradingapi import utils


def test_automatic_commodity_history_falls_back_after_empty_preference(monkeypatch):
    calls = []

    class FakeBroker:
        broker = "DHAN"

        def is_connected(self):
            return True

        def get_historical(self, *args, **kwargs):
            calls.append(kwargs["exchange"])
            return {} if kwargs["exchange"] == "MCX" else {args[0]: [object()]}

    monkeypatch.setattr(utils, "broker_supports_market_data_exchange", lambda *_: True)
    monkeypatch.setattr(
        utils.config,
        "get",
        lambda key, default=None: {"historical.commodity_exchange_preference": "MCX", "historical.commodity_exchange_fallback": "NCO"}.get(key, default),
    )

    result = utils.get_historical_data(
        [FakeBroker()], "GOLD_FUT_20270129__", "2026-12-18", "2026-12-18", exchange="AUTO"
    )

    assert calls == ["MCX", "NCO"]
    assert result["GOLD_FUT_20270129__"]


def test_explicit_historical_exchange_is_unchanged(monkeypatch):
    calls = []

    class FakeBroker:
        broker = "DHAN"

        def is_connected(self):
            return True

        def get_historical(self, *args, **kwargs):
            calls.append(kwargs["exchange"])
            return {args[0]: [object()]}

    monkeypatch.setattr(utils, "broker_supports_market_data_exchange", lambda *_: True)

    utils.get_historical_data(
        [FakeBroker()], "GOLD_FUT_20270129__", "2026-12-18", "2026-12-18", exchange="NCO"
    )

    assert calls == ["NCO"]


def test_automatic_history_skips_exchange_without_loaded_symbol_mapping(monkeypatch):
    calls = []

    class FakeBroker:
        broker = "DHAN"
        exchange_mappings = {
            "M": {"symbol_map": {}},
            "NCO": {"symbol_map": {"GOLD_FUT_20270129__": 123}},
        }

        def is_connected(self):
            return True

        def get_historical(self, *args, **kwargs):
            calls.append(kwargs["exchange"])
            return {args[0]: [object()]}

    monkeypatch.setattr(utils, "broker_supports_market_data_exchange", lambda *_: True)
    monkeypatch.setattr(
        utils.config,
        "get",
        lambda key, default=None: {"historical.commodity_exchange_preference": "MCX", "historical.commodity_exchange_fallback": "NCO"}.get(key, default),
    )

    utils.get_historical_data(
        [FakeBroker()], "GOLD_FUT_20270129__", "2026-12-18", "2026-12-18", exchange="AUTO"
    )

    assert calls == ["NCO"]
