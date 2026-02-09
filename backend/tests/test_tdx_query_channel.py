from __future__ import annotations

from unittest.mock import patch

import pytest

from channels.base import ChannelStatus
from channels.tdx_query import TDXQueryChannel
from core.models import OHLCVData, OrderBookData, TickerData, TradeData


class FakeResponse:
    def __init__(self, status: int, payload: dict):
        self.status = status
        self._payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def json(self, content_type=None):
        return self._payload

    async def text(self):
        return str(self._payload)


class FakeSession:
    def __init__(self, responses: list[FakeResponse]):
        self._responses = list(responses)
        self.calls: list[tuple[str, dict, float]] = []
        self.closed = False

    def get(self, url: str, params: dict, timeout: float):
        self.calls.append((url, params, timeout))
        if not self._responses:
            raise RuntimeError("no fake response configured")
        return self._responses.pop(0)

    async def close(self):
        self.closed = True


def _quote_payload() -> dict:
    return {
        "code": 0,
        "message": "success",
        "data": [
            {
                "Code": "000001",
                "ServerTime": "1730617200",
                "TotalHand": 1235000,
                "K": {
                    "Last": 12250,
                    "Open": 12300,
                    "High": 12600,
                    "Low": 12280,
                    "Close": 12500,
                },
                "BuyLevel": [
                    {"Price": 12490, "Number": 35000},
                    {"Price": 12480, "Number": 25000},
                ],
                "SellLevel": [
                    {"Price": 12510, "Number": 30000},
                    {"Price": 12520, "Number": 20000},
                ],
            }
        ],
    }


def _kline_payload() -> dict:
    return {
        "code": 0,
        "message": "success",
        "data": {
            "Count": 2,
            "List": [
                {
                    "Time": "2024-11-03T00:00:00Z",
                    "Open": 12300,
                    "High": 12600,
                    "Low": 12280,
                    "Close": 12500,
                    "Volume": 1235000,
                },
                {
                    "Time": "2024-11-04T00:00:00Z",
                    "Open": 12500,
                    "High": 12700,
                    "Low": 12400,
                    "Close": 12650,
                    "Volume": 1400000,
                },
            ],
        },
    }


def _trade_payload() -> dict:
    return {
        "code": 0,
        "message": "success",
        "data": {
            "Count": 2,
            "List": [
                {
                    "Time": "2024-11-03T14:59:58Z",
                    "Price": 12500,
                    "Volume": 100,
                    "Status": 0,
                },
                {
                    "Time": "2024-11-03T14:59:55Z",
                    "Price": 12490,
                    "Volume": 50,
                    "Status": 1,
                },
            ],
        },
    }


@pytest.mark.asyncio
async def test_query_ticker_maps_quote_to_ticker_data() -> None:
    channel = TDXQueryChannel(channel_id="tdx_q", config={"exchanges": ["tdx"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_quote_payload())])
    channel._session = fake_session

    with patch("channels.tdx_query.time.time", return_value=1730617200.5):
        result = await channel.query(
            exchange="tdx",
            symbol="000001",
            data_type="ticker",
            params=None,
        )

    assert isinstance(result, TickerData)
    assert result.exchange == "tdx"
    assert result.symbol == "000001"
    assert result.timestamp == 1730617200000.0
    assert result.received_at == 1730617200500.0
    assert result.last_price == 12.5
    assert result.bid_price == 12.49
    assert result.ask_price == 12.51
    assert result.bid_size == 35000.0
    assert result.ask_size == 30000.0
    assert result.volume_24h == 1235000.0
    assert result.high_24h == 12.6
    assert result.low_24h == 12.28
    assert result.change_pct_24h == pytest.approx(2.0408163265)
    assert channel.status == ChannelStatus.CONNECTED

    await channel.close()
    assert fake_session.closed is True


@pytest.mark.asyncio
async def test_query_orderbook_maps_depth_and_sorts() -> None:
    channel = TDXQueryChannel(channel_id="tdx_q", config={"exchanges": ["tdx"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_quote_payload())])
    channel._session = fake_session

    with patch("channels.tdx_query.time.time", return_value=1730617200.5):
        result = await channel.query(
            exchange="tdx",
            symbol="sh000001",
            data_type="orderbook",
            params={"depth": 1},
        )

    assert isinstance(result, OrderBookData)
    assert result.symbol == "000001"
    assert result.depth == 1
    assert result.bids == [[12.49, 35000.0]]
    assert result.asks == [[12.51, 30000.0]]

    await channel.close()


@pytest.mark.asyncio
async def test_query_ohlcv_uses_interval_alias_and_latest_kline() -> None:
    channel = TDXQueryChannel(channel_id="tdx_q", config={"exchanges": ["tdx"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_kline_payload())])
    channel._session = fake_session

    with patch("channels.tdx_query.time.time", return_value=1730703600.0):
        result = await channel.query(
            exchange="tdx",
            symbol="000001.sz",
            data_type="ohlcv",
            params={"interval": "hour"},
        )

    assert isinstance(result, OHLCVData)
    assert result.interval == "1h"
    assert result.open == 12.5
    assert result.high == 12.7
    assert result.low == 12.4
    assert result.close == 12.65
    assert result.volume == 1400000.0
    assert fake_session.calls[0][1]["type"] == "hour"

    await channel.close()


@pytest.mark.asyncio
async def test_query_trades_maps_side_and_limit() -> None:
    channel = TDXQueryChannel(channel_id="tdx_q", config={"exchanges": ["tdx"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_trade_payload())])
    channel._session = fake_session

    with patch("channels.tdx_query.time.time", return_value=1730617200.5):
        result = await channel.query(
            exchange="tdx",
            symbol="sz000001",
            data_type="trades",
            params={"limit": 1, "date": "20241103"},
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 1
    assert result.trades[0]["side"] == "buy"
    assert result.trades[0]["price"] == 12.5
    assert result.trades[0]["size"] == 100.0
    assert fake_session.calls[0][1]["date"] == "20241103"

    await channel.close()


@pytest.mark.asyncio
async def test_query_retries_then_raises_on_api_error() -> None:
    channel = TDXQueryChannel(
        channel_id="tdx_q",
        config={"exchanges": ["tdx"], "max_retries": 2, "retry_interval": 0},
    )
    fake_session = FakeSession(
        [
            FakeResponse(status=200, payload={"code": -1, "message": "boom", "data": None}),
            FakeResponse(status=200, payload={"code": -1, "message": "boom2", "data": None}),
        ]
    )
    channel._session = fake_session

    with pytest.raises(RuntimeError, match="tdx api error: boom2"):
        await channel.query(exchange="tdx", symbol="000001", data_type="ticker")

    assert len(fake_session.calls) == 2
    assert channel.status == ChannelStatus.ERROR

    await channel.close()


@pytest.mark.asyncio
async def test_query_rejects_invalid_exchange_or_symbol() -> None:
    channel = TDXQueryChannel(channel_id="tdx_q", config={"exchanges": ["tdx"]})

    with pytest.raises(ValueError, match="unsupported exchange"):
        await channel.query(exchange="binance", symbol="000001", data_type="ticker")

    with pytest.raises(ValueError, match="invalid tdx symbol"):
        await channel.query(exchange="tdx", symbol="BTC-USDT", data_type="ticker")

