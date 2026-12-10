import unittest
from unittest.mock import MagicMock, patch

from tradingapi.dhan import (
    Dhan,
    _build_dhan_multi_margin_payload,
    _build_dhan_multi_margin_scrip,
    _dhan_derivative_product_types,
    _is_dhan_input_error,
    _make_dhan_client,
)


class DhanMultiMarginHelpersTest(unittest.TestCase):
    def test_payload_omits_undocumented_aliases(self):
        scrip = _build_dhan_multi_margin_scrip(
            exchange_segment="BSE_FNO",
            net_qty=-200,
            product_type="INTRADAY",
            security_id=824507,
            price=125.5,
        )
        payload = _build_dhan_multi_margin_payload(
            client_id="1234567890",
            scrip_list=[scrip],
            include_position=False,
            include_order=False,
        )

        self.assertEqual(
            set(payload.keys()),
            {"dhanClientId", "includePosition", "includeOrder", "scripList"},
        )
        self.assertNotIn("scripts", payload)
        self.assertNotIn("includeOrders", payload)
        self.assertEqual(payload["scripList"][0]["transactionType"], "SELL")
        self.assertEqual(payload["scripList"][0]["quantity"], 200)
        self.assertEqual(payload["scripList"][0]["productType"], "INTRADAY")
        self.assertEqual(payload["scripList"][0]["orderType"], "LIMIT")
        self.assertNotIn("triggerPrice", payload["scripList"][0])

    def test_derivative_product_types_prefer_intraday(self):
        products = _dhan_derivative_product_types()
        self.assertEqual(products[0], "INTRADAY")
        self.assertIn("MARGIN", products)

    def test_input_error_detection(self):
        self.assertTrue(
            _is_dhan_input_error(
                {
                    "error_code": "DH-905",
                    "error_type": "Input_Exception",
                    "error_message": "Missing required fields, bad values for parameters etc.",
                }
            )
        )
        self.assertFalse(_is_dhan_input_error({"error_code": "DH-901"}))


class DhanMultiMarginRequestTest(unittest.TestCase):
    def test_get_margin_requirement_posts_clean_payload_and_retries_product(self):
        broker = Dhan.__new__(Dhan)
        broker.api = MagicMock()
        broker.api.client_id = "cid-1"
        broker.exchange_mappings = {
            "B": {
                "symbol_map": {"SENSEX_OPT_20261210_CALL_84400": 824507},
                "exchangetype_map": {"SENSEX_OPT_20261210_CALL_84400": "BSE_FNO"},
            }
        }

        quote = MagicMock(last=125.5, ask=126.0, bid=125.0, prior_close=120.0)
        posted_payloads = []

        def fake_post(payload):
            posted_payloads.append(payload)
            product = payload["scripList"][0]["productType"]
            if product == "INTRADAY":
                return {
                    "status": "failure",
                    "remarks": {
                        "error_code": "DH-905",
                        "error_type": "Input_Exception",
                        "error_message": "Missing required fields, bad values for parameters etc.",
                    },
                    "data": "",
                }
            return {"status": "success", "data": {"totalMargin": 43210.0}}

        with patch("tradingapi.utils.get_price", return_value=quote), patch.object(
            broker, "_post_multi_margin", side_effect=fake_post
        ):
            margin = broker.get_margin_requirement(
                "SENSEX_OPT_20261210_CALL_84400?-200",
                order_size=1,
                exchange="BSE",
            )

        self.assertEqual(margin, 43210.0)
        self.assertEqual(len(posted_payloads), 2)
        self.assertEqual(posted_payloads[0]["scripList"][0]["productType"], "INTRADAY")
        self.assertEqual(posted_payloads[1]["scripList"][0]["productType"], "MARGIN")
        for payload in posted_payloads:
            self.assertNotIn("scripts", payload)
            self.assertNotIn("includeOrders", payload)


class DhanClientFactoryTest(unittest.TestCase):
    def test_make_dhan_client_mirrors_http_attrs_for_context_sdk(self):
        class Http:
            session = object()
            header = {"access-token": "t"}
            base_url = "https://api.dhan.co/v2"
            timeout = 60
            client_id = "cid"

            @staticmethod
            def _parse_response(response):
                return response

        class ContextClient:
            def __init__(self):
                self.dhan_http = Http()

        context_client = ContextClient()

        with patch("tradingapi.dhan.dhanhq_sdk") as sdk, patch(
            "tradingapi.dhan._DhanContext", return_value=object()
        ) as context_cls:
            sdk.side_effect = [TypeError("need context"), context_client]
            api = _make_dhan_client("cid", "token")

        context_cls.assert_called_once_with("cid", "token")
        self.assertIs(api.session, Http.session)
        self.assertEqual(api.client_id, "cid")
        self.assertEqual(api.base_url, "https://api.dhan.co/v2")


if __name__ == "__main__":
    unittest.main()
