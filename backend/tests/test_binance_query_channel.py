from __future__ import annotations

from dataclasses import dataclass
from unittest.mock import patch

import pytest

from channels.base import ChannelStatus
from channels.binance_query import BinanceQueryChannel
from core.models import OHLCVData, OrderBookData, TickerData, TradeData


@dataclass(slots=True)
class FakeArchiveResult:
    rows: list[dict]
    missing_ranges: list[tuple[int, int]]


class FakeArchive:
    def __init__(self, result: FakeArchiveResult):
        self.result = result
        self.calls: list[dict] = []
        self.closed = False

    async def fetch_aggtrades_1s(
        self,
        *,
        symbol: str,
        market: str,
        start_time_ms: int,
        end_time_ms: int,
    ) -> FakeArchiveResult:
        self.calls.append(
            {
                "symbol": symbol,
                "market": market,
                "start_time_ms": start_time_ms,
                "end_time_ms": end_time_ms,
            }
        )
        return self.result

    async def close(self) -> None:
        self.closed = True


class FakeResponse:
    def __init__(self, status: int, payload):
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


def _ticker_payload() -> dict:
    return {
        "symbol": "BTCUSDT",
        "priceChange": "500.00",
        "priceChangePercent": "1.00",
        "lastPrice": "50500.00",
        "highPrice": "51000.00",
        "lowPrice": "49500.00",
        "volume": "1000.5",
        "bidPrice": "50499.90",
        "bidQty": "1.2",
        "askPrice": "50500.10",
        "askQty": "0.8",
        "openTime": 1715310000000,
        "closeTime": 1715313600000,
    }


def _depth_payload() -> dict:
    return {
        "lastUpdateId": 1027024,
        "bids": [["50499.9", "1.2"], ["50498.0", "2.0"]],
        "asks": [["50500.1", "0.8"], ["50510.0", "1.5"]],
    }


def _kline_payload() -> list[list]:
    return [
        [
            1715310000000,
            "50000.0",
            "51000.0",
            "49500.0",
            "50500.0",
            "1000.5",
            1715313599999,
            "50550000.0",
            123,
            "500.0",
            "25275000.0",
            "0",
        ]
    ]


def _trades_payload() -> list[dict]:
    return [
        {"a": 1, "p": "50500.0", "q": "0.1", "f": 100, "l": 100, "T": 1715313500000, "m": False, "M": True},
        {"a": 2, "p": "50501.0", "q": "0.2", "f": 101, "l": 101, "T": 1715313501000, "m": True, "M": True},
    ]


@pytest.mark.asyncio
async def test_query_ticker_maps_payload() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_ticker_payload())])
    channel._session = fake_session

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTC-USDT",
            data_type="ticker",
        )

    assert isinstance(result, TickerData)
    assert result.exchange == "binance"
    assert result.symbol == "BTC-USDT"
    assert result.timestamp == 1715313600000.0
    assert result.received_at == 1715313600500.0
    assert result.last_price == 50500.0
    assert result.bid_price == 50499.9
    assert result.ask_price == 50500.1
    assert result.bid_size == 1.2
    assert result.ask_size == 0.8
    assert result.volume_24h == 1000.5
    assert result.high_24h == 51000.0
    assert result.low_24h == 49500.0
    assert result.change_pct_24h == 1.0
    assert channel.status == ChannelStatus.CONNECTED

    await channel.close()
    assert fake_session.closed is True


@pytest.mark.asyncio
async def test_query_orderbook_maps_depth_and_sorting() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_depth_payload())])
    channel._session = fake_session

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTCUSDT",
            data_type="orderbook",
            params={"depth": 7},
        )

    assert isinstance(result, OrderBookData)
    assert result.symbol == "BTC-USDT"
    assert result.depth == 2
    assert result.bids == [[50499.9, 1.2], [50498.0, 2.0]]
    assert result.asks == [[50500.1, 0.8], [50510.0, 1.5]]
    assert fake_session.calls[0][1]["limit"] == 10

    await channel.close()


@pytest.mark.asyncio
async def test_query_ohlcv_uses_interval_alias_and_latest_candle() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_kline_payload())])
    channel._session = fake_session

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTC-USDT",
            data_type="ohlcv",
            params={"interval": "hour", "limit": 20, "start_time": "1715300000000"},
        )

    assert isinstance(result, OHLCVData)
    assert result.interval == "1h"
    assert result.open == 50000.0
    assert result.high == 51000.0
    assert result.low == 49500.0
    assert result.close == 50500.0
    assert result.volume == 1000.5
    assert result.open_time == 1715310000000.0
    assert result.close_time == 1715313599999.0
    assert fake_session.calls[0][1]["interval"] == "1h"
    assert fake_session.calls[0][1]["startTime"] == 1715300000000

    await channel.close()


@pytest.mark.asyncio
async def test_query_trades_maps_side_and_filters_params() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})
    fake_session = FakeSession([FakeResponse(status=200, payload=_trades_payload())])
    channel._session = fake_session

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTCUSDT",
            data_type="trades",
            params={"limit": 2, "from_id": "100", "end_time": "1715313600000"},
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 2
    assert result.trades[0]["id"] == "1"
    assert result.trades[0]["side"] == "buy"
    assert result.trades[1]["id"] == "2"
    assert result.trades[1]["side"] == "sell"
    assert fake_session.calls[0][1]["fromId"] == 100
    assert fake_session.calls[0][1]["endTime"] == 1715313600000

    await channel.close()


@pytest.mark.asyncio
async def test_query_trades_aggregates_to_1s_with_last_price_mode() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})
    payload = [
        {"a": 1, "p": "50500.0", "q": "0.1", "T": 1715313500123, "m": False},
        {"a": 2, "p": "50502.0", "q": "0.2", "T": 1715313500789, "m": True},
        {"a": 3, "p": "50510.0", "q": "0.5", "T": 1715313501560, "m": False},
    ]
    fake_session = FakeSession([FakeResponse(status=200, payload=payload)])
    channel._session = fake_session

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTCUSDT",
            data_type="trades",
            params={"granularity": "1s"},
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 2

    first = result.trades[0]
    assert first["timestamp"] == 1715313500000.0
    assert first["price"] == 50502.0
    assert first["size"] == pytest.approx(0.3)
    assert first["side"] == "sell"

    second = result.trades[1]
    assert second["timestamp"] == 1715313501000.0
    assert second["price"] == 50510.0
    assert second["size"] == pytest.approx(0.5)
    assert second["side"] == "buy"

    await channel.close()


@pytest.mark.asyncio
async def test_query_trades_aggregates_to_1s_with_vwap_price_mode() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})
    payload = [
        {"a": 1, "p": "100.0", "q": "1.0", "T": 1715313500123, "m": False},
        {"a": 2, "p": "110.0", "q": "3.0", "T": 1715313500789, "m": True},
    ]
    fake_session = FakeSession([FakeResponse(status=200, payload=payload)])
    channel._session = fake_session

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTCUSDT",
            data_type="trades",
            params={"granularity": "1s", "price_mode": "vwap"},
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 1
    assert result.trades[0]["price"] == pytest.approx((100.0 * 1.0 + 110.0 * 3.0) / 4.0)
    assert result.trades[0]["size"] == pytest.approx(4.0)

    await channel.close()


@pytest.mark.asyncio
async def test_query_retries_then_raises_on_http_error() -> None:
    channel = BinanceQueryChannel(
        channel_id="binance_q",
        config={"exchanges": ["binance"], "max_retries": 2, "retry_interval": 0},
    )
    fake_session = FakeSession(
        [
            FakeResponse(status=500, payload={"msg": "err1"}),
            FakeResponse(status=500, payload={"msg": "err2"}),
        ]
    )
    channel._session = fake_session

    with pytest.raises(RuntimeError, match="HTTP 500"):
        await channel.query(exchange="binance", symbol="BTCUSDT", data_type="ticker")

    assert len(fake_session.calls) == 2
    assert channel.status == ChannelStatus.ERROR

    await channel.close()


@pytest.mark.asyncio
async def test_query_rejects_invalid_exchange_or_symbol() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})

    with pytest.raises(ValueError, match="unsupported exchange"):
        await channel.query(exchange="okx", symbol="BTC-USDT", data_type="ticker")

    with pytest.raises(ValueError, match="invalid binance symbol"):
        await channel.query(exchange="binance", symbol="---", data_type="ticker")


def test_resolve_interval_rejects_unknown_value() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={})

    with pytest.raises(ValueError, match="unsupported ohlcv interval"):
        channel._resolve_interval({"interval": "13m"})


def test_resolve_trade_granularity_and_price_mode_reject_unknown_value() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={})

    with pytest.raises(ValueError, match="unsupported trades granularity"):
        channel._resolve_trade_granularity("2s")

    with pytest.raises(ValueError, match="unsupported trades price_mode"):
        channel._resolve_trade_price_mode("mid")


@pytest.mark.asyncio
async def test_query_trades_1s_uses_archive_with_vwap_price() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})
    channel._archive = FakeArchive(
        FakeArchiveResult(
            rows=[
                {
                    "timestamp": 1715313500000,
                    "close": 50501.0,
                    "volume": 0.3,
                    "vwap": 50500.66,
                    "side": "sell",
                },
                {
                    "timestamp": 1715313501000,
                    "close": 50510.0,
                    "volume": 0.5,
                    "vwap": 50510.0,
                    "side": "buy",
                },
            ],
            missing_ranges=[],
        )
    )
    channel._session = FakeSession([])

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTCUSDT",
            data_type="trades",
            params={
                "granularity": "1s",
                "source": "auto",
                "price_mode": "vwap",
                "start_time": 1715313500000,
                "end_time": 1715313501999,
            },
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 2
    assert result.trades[0]["price"] == pytest.approx(50500.66)
    assert result.trades[0]["size"] == pytest.approx(0.3)
    assert result.trades[0]["side"] == "sell"
    assert result.trades[1]["price"] == pytest.approx(50510.0)
    assert result.trades[1]["size"] == pytest.approx(0.5)
    assert channel._session.calls == []

    await channel.close()


@pytest.mark.asyncio
async def test_query_trades_1s_auto_fallbacks_to_api_for_missing_recent_ranges() -> None:
    channel = BinanceQueryChannel(
        channel_id="binance_q",
        config={"exchanges": ["binance"], "archive_lag_hours": 12},
    )
    channel._archive = FakeArchive(
        FakeArchiveResult(
            rows=[],
            missing_ranges=[(1715313500000, 1715313501999)],
        )
    )
    payload = [
        {"a": 1, "p": "50500.0", "q": "0.1", "T": 1715313500123, "m": False},
        {"a": 2, "p": "50502.0", "q": "0.2", "T": 1715313500789, "m": True},
        {"a": 3, "p": "50510.0", "q": "0.5", "T": 1715313501560, "m": False},
    ]
    channel._session = FakeSession([FakeResponse(status=200, payload=payload)])

    with patch("channels.binance_query.time.time", return_value=1715313600.5):
        result = await channel.query(
            exchange="binance",
            symbol="BTCUSDT",
            data_type="trades",
            params={
                "granularity": "1s",
                "source": "auto",
                "start_time": 1715313500000,
                "end_time": 1715313501999,
            },
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 2
    assert result.trades[0]["timestamp"] == 1715313500000.0
    assert result.trades[0]["price"] == 50502.0
    assert result.trades[1]["timestamp"] == 1715313501000.0
    assert result.trades[1]["price"] == 50510.0
    assert len(channel._session.calls) == 1
    assert channel._session.calls[0][1]["startTime"] == 1715313500000
    assert channel._session.calls[0][1]["endTime"] == 1715313501999

    await channel.close()


@pytest.mark.asyncio
async def test_query_trades_1s_archive_source_requires_time_range() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={"exchanges": ["binance"]})

    with pytest.raises(ValueError, match="start_time and end_time are required"):
        await channel.query(
            exchange="binance",
            symbol="BTCUSDT",
            data_type="trades",
            params={"granularity": "1s", "source": "archive"},
        )

    await channel.close()


def test_resolve_trade_source_and_archive_market_reject_unknown_value() -> None:
    channel = BinanceQueryChannel(channel_id="binance_q", config={})

    with pytest.raises(ValueError, match="unsupported trades source"):
        channel._resolve_trade_source("foo")

    with pytest.raises(ValueError, match="unsupported archive market"):
        channel._resolve_archive_market("cm")
