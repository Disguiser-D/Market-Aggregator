from __future__ import annotations

import asyncio
import json
from unittest.mock import patch
from unittest.mock import AsyncMock

import pytest

from channels.base import ChannelStatus
from channels.binance_realtime import BinanceRealtimeChannel
from core.models import TickerData


class FakeWebSocket:
    def __init__(self, recv_messages: list[str | bytes] | None = None):
        self.sent_messages: list[str] = []
        self.recv_messages = list(recv_messages or [])
        self.closed = False

    async def send(self, message: str) -> None:
        self.sent_messages.append(message)

    async def recv(self) -> str | bytes:
        if not self.recv_messages:
            raise asyncio.CancelledError
        return self.recv_messages.pop(0)

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_connect_subscribe_unsubscribe_disconnect() -> None:
    channel = BinanceRealtimeChannel(channel_id="binance_rt", config={"heartbeat_interval": 15})
    fake_ws = FakeWebSocket()

    with patch(
        "channels.binance_realtime.websockets.connect",
        new=AsyncMock(return_value=fake_ws),
    ) as connect_mock:
        await channel.connect()

    assert channel.status == ChannelStatus.CONNECTED
    connect_mock.assert_called_once_with(channel.DEFAULT_WS_URL, ping_interval=15.0)

    await channel.subscribe(
        exchange="binance",
        symbols=["BTC-USDT", "ETH-USDT"],
        data_types=["ticker", "trades"],
    )
    assert len(fake_ws.sent_messages) == 1
    subscribe_payload = json.loads(fake_ws.sent_messages[0])
    assert subscribe_payload["method"] == "SUBSCRIBE"
    assert subscribe_payload["params"] == [
        "btcusdt@bookTicker",
        "btcusdt@ticker",
        "ethusdt@bookTicker",
        "ethusdt@ticker",
    ]

    await channel.unsubscribe(
        exchange="binance",
        symbols=["ETH-USDT"],
        data_types=["ticker"],
    )
    assert len(fake_ws.sent_messages) == 2
    unsubscribe_payload = json.loads(fake_ws.sent_messages[1])
    assert unsubscribe_payload["method"] == "UNSUBSCRIBE"
    assert unsubscribe_payload["params"] == ["ethusdt@bookTicker", "ethusdt@ticker"]

    await channel.disconnect()
    assert channel.status == ChannelStatus.DISCONNECTED
    assert fake_ws.closed is True


@pytest.mark.asyncio
async def test_subscribe_with_unsupported_data_type_does_nothing() -> None:
    channel = BinanceRealtimeChannel(channel_id="binance_rt", config={})
    fake_ws = FakeWebSocket()
    channel._ws = fake_ws

    await channel.subscribe(
        exchange="binance",
        symbols=["BTC-USDT"],
        data_types=["orderbook"],
    )

    assert fake_ws.sent_messages == []


def test_normalize_book_ticker_plus_24h_ticker_payload() -> None:
    channel = BinanceRealtimeChannel(channel_id="binance_rt", config={})
    book_payload = {
        "e": "bookTicker",
        "u": 400900217,
        "s": "BTCUSDT",
        "b": "61655.80",
        "B": "2.400",
        "a": "61656.10",
        "A": "1.300",
        "E": 1715314082000,
    }
    ticker_24h_payload = {
        "e": "24hrTicker",
        "E": 1715314082112,
        "s": "BTCUSDT",
        "p": "800.00",
        "P": "1.31",
        "w": "61655.94",
        "x": "60855.94",
        "c": "61655.94",
        "Q": "0.170",
        "o": "60855.94",
        "h": "61999.00",
        "l": "60222.00",
        "v": "12345.600",
        "q": "756789123.12",
        "O": 1715227680000,
        "C": 1715314080000,
        "F": 123456,
        "L": 456789,
        "n": 333333,
        "b": "61655.70",
        "B": "2.500",
        "a": "61656.20",
        "A": "1.400",
        "T": 1715314080000,
    }

    with patch("channels.binance_realtime.time.time", return_value=1715314082.200):
        no_emit_data = channel._normalize_message(book_payload)
        data = channel._normalize_message(ticker_24h_payload)

    assert no_emit_data is None

    assert isinstance(data, TickerData)
    assert data.exchange == "binance"
    assert data.symbol == "BTC-USDT"
    assert data.timestamp == 1715314080000.0
    assert data.received_at == 1715314082200.0
    assert data.last_price == 61655.94
    assert data.bid_price == 61655.7
    assert data.ask_price == 61656.2
    assert data.bid_size == 2.5
    assert data.ask_size == 1.4
    assert data.volume_24h == 12345.6
    assert data.high_24h == 61999.0
    assert data.low_24h == 60222.0
    assert data.change_pct_24h == 1.31


def test_decode_message_supports_combined_stream() -> None:
    channel = BinanceRealtimeChannel(channel_id="binance_rt", config={})
    raw = json.dumps(
        {
            "stream": "btcusdt@ticker",
            "data": {
                "e": "24hrTicker",
                "s": "BTCUSDT",
                "P": "2.50",
                "c": "50000.0",
                "v": "1000.0",
                "h": "51000.0",
                "l": "49000.0",
                "b": "49999.0",
                "B": "1.2",
                "a": "50001.0",
                "A": "0.8",
                "E": 1000,
                "T": 1000,
            },
        }
    )

    decoded = channel._decode_message(raw)
    assert decoded is not None
    assert decoded["e"] == "24hrTicker"


@pytest.mark.asyncio
async def test_run_emits_ticker_data_and_skips_ack() -> None:
    ack_message = json.dumps({"result": None, "id": 1})
    book_message = json.dumps(
        {
            "e": "bookTicker",
            "u": 400900217,
            "s": "ETHUSDT",
            "b": "3000.1",
            "B": "5.2",
            "a": "3000.2",
            "A": "4.8",
            "E": 1998,
        }
    )
    event_message = json.dumps(
        {
            "e": "24hrTicker",
            "E": 2000,
            "s": "ETHUSDT",
            "P": "3.50",
            "c": "3000.5",
            "v": "11111.1",
            "h": "3200.0",
            "l": "2800.0",
            "b": "3000.3",
            "B": "5.0",
            "a": "3000.7",
            "A": "4.5",
            "T": 1999,
        }
    )
    channel = BinanceRealtimeChannel(channel_id="binance_rt", config={})
    channel._ws = FakeWebSocket(recv_messages=[ack_message, book_message, event_message])

    emitted: list[TickerData] = []

    async def on_data(data):
        emitted.append(data)

    channel.set_on_data_callback(on_data)

    with pytest.raises(asyncio.CancelledError):
        await channel.run()

    assert len(emitted) == 1
    assert emitted[0].symbol == "ETH-USDT"
    assert emitted[0].last_price == 3000.5
    assert emitted[0].bid_price == 3000.3
    assert emitted[0].ask_price == 3000.7
    assert emitted[0].change_pct_24h == 3.5


def test_avg_price_can_refresh_last_price_after_state_initialized() -> None:
    channel = BinanceRealtimeChannel(channel_id="binance_rt", config={})
    channel._ticker_state["BTC-USDT"] = {
        "last_price": 50000.0,
        "bid_price": 49990.0,
        "ask_price": 50010.0,
        "bid_size": 1.0,
        "ask_size": 1.1,
        "volume_24h": 1000.0,
        "high_24h": 52000.0,
        "low_24h": 48000.0,
        "change_pct_24h": 2.0,
        "timestamp": 900.0,
    }

    payload = {
        "e": "avgPrice",
        "E": 1001,
        "s": "BTCUSDT",
        "w": "50020.5",
        "T": 1000,
    }

    with patch("channels.binance_realtime.time.time", return_value=2.0):
        data = channel._normalize_message(payload)

    assert isinstance(data, TickerData)
    assert data.last_price == 50020.5
    assert data.bid_price == 49990.0
    assert data.ask_price == 50010.0


@pytest.mark.asyncio
async def test_subscribe_invalid_exchange_raises() -> None:
    channel = BinanceRealtimeChannel(channel_id="binance_rt", config={})
    channel._ws = FakeWebSocket()

    with pytest.raises(ValueError, match="unsupported exchange"):
        await channel.subscribe(exchange="okx", symbols=["BTC-USDT"], data_types=["ticker"])
