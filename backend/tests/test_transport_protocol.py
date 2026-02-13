import msgpack
import pytest

from core.models import MarketData, TickerData
from transport.protocol import QueryRequest, QueryResponse


def test_query_request_from_payload_ok() -> None:
    payload = {
        "action": "query",
        "exchange": "bitget",
        "symbol": "BTC-USDT",
        "data_type": "ticker",
        "params": {"depth": 20},
    }

    request = QueryRequest.from_payload(payload, request_id="req-1")

    assert request.request_id == "req-1"
    assert request.exchange == "bitget"
    assert request.params == {"depth": 20}


def test_query_request_from_payload_status_ok() -> None:
    payload = {
        "action": "status",
    }

    request = QueryRequest.from_payload(payload, request_id="req-status")

    assert request.request_id == "req-status"
    assert request.data_type == "status"
    assert request.exchange == "__status__"
    assert request.action == "status"


def test_query_request_from_payload_subscribe_ok() -> None:
    payload = {
        "action": "subscribe",
        "exchange": "eastmoney",
        "symbols": ["000001", "601318"],
        "data_types": ["ticker"],
        "client_id": "c1",
    }

    request = QueryRequest.from_payload(payload, request_id="req-sub")

    assert request.action == "subscribe"
    assert request.exchange == "eastmoney"
    assert request.symbols == ["000001", "601318"]
    assert request.data_types == ["ticker"]
    assert request.client_id == "c1"


def test_query_request_from_payload_subscribe_symbol_fallback_ok() -> None:
    payload = {
        "action": "subscribe",
        "exchange": "binance",
        "symbol": "BTC-USDT",
        "data_type": "ticker",
    }

    request = QueryRequest.from_payload(payload, request_id="req-sub-fallback")

    assert request.action == "subscribe"
    assert request.symbols == ["BTC-USDT"]
    assert request.data_types == ["ticker"]


def test_query_request_to_payload_subscribe_ok() -> None:
    request = QueryRequest(
        request_id="req-sub-payload",
        action="subscribe",
        exchange="binance",
        symbol="BTC-USDT",
        data_type="ticker",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
        client_id="client-1",
    )

    assert request.to_payload() == {
        "action": "subscribe",
        "exchange": "binance",
        "symbols": ["BTC-USDT"],
        "data_types": ["ticker"],
        "client_id": "client-1",
    }


@pytest.mark.parametrize(
    "payload,error",
    [
        ({"action": "ping"}, "unsupported action"),
        ({"action": "query", "symbol": "BTC-USDT", "data_type": "ticker"}, "exchange is required"),
        ({"action": "query", "exchange": "okx", "data_type": "ticker"}, "symbol is required"),
        ({"action": "query", "exchange": "okx", "symbol": "BTC-USDT"}, "data_type is required"),
        (
            {
                "action": "query",
                "exchange": "okx",
                "symbol": "BTC-USDT",
                "data_type": "ticker",
                "params": "bad",
            },
            "params must be a dict",
        ),
        (
            {
                "action": "subscribe",
                "exchange": "okx",
                "symbols": [],
            },
            r"symbols must be a non-empty list\[str\]",
        ),
        (
            {
                "action": "subscribe",
                "exchange": "okx",
                "symbols": ["BTC-USDT"],
                "data_types": [],
            },
            r"data_types must be a non-empty list\[str\]",
        ),
        (
            {
                "action": "subscribe",
                "exchange": "okx",
                "symbols": ["BTC-USDT"],
                "client_id": "",
            },
            "client_id must be a non-empty string",
        ),
    ],
)
def test_query_request_from_payload_invalid(payload, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        QueryRequest.from_payload(payload, request_id="req-1")


def test_query_response_with_market_data_roundtrip() -> None:
    data = TickerData(
        exchange="binance",
        symbol="BTC-USDT",
        channel="crypto_ws",
        timestamp=1739000000000.0,
        received_at=1739000000100.0,
        last_price=1.0,
        bid_price=1.0,
        ask_price=1.0,
        bid_size=1.0,
        ask_size=1.0,
        volume_24h=1.0,
        high_24h=1.0,
        low_24h=1.0,
        change_pct_24h=0.0,
    )

    response = QueryResponse.success("req-1", data, meta={"channel": "q1"})
    packed = msgpack.packb(response.to_dict(), use_bin_type=True)
    unpacked = msgpack.unpackb(packed, raw=False)
    restored = QueryResponse.from_dict(unpacked)

    assert restored.status == "ok"
    assert restored.request_id == "req-1"
    assert restored.meta == {"channel": "q1"}
    assert isinstance(restored.data, MarketData)
    assert restored.data.data_type == "ticker"


def test_query_response_error_factory() -> None:
    response = QueryResponse.fail("req-404", "not found")

    assert response.to_dict() == {
        "status": "error",
        "request_id": "req-404",
        "error": "not found",
    }
