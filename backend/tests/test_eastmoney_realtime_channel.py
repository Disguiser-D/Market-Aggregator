from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest

from channels.base import ChannelStatus
from channels.eastmoney_realtime import EastMoneyRealtimeChannel
from core.models import TickerData


@pytest.mark.asyncio
async def test_connect_subscribe_unsubscribe_disconnect() -> None:
    channel = EastMoneyRealtimeChannel(channel_id="em_rt", config={})

    await channel.connect()
    assert channel.status == ChannelStatus.CONNECTED

    await channel.subscribe(
        exchange="eastmoney",
        symbols=["000001", "sh601318", "0.300750"],
        data_types=["ticker", "trades"],
    )

    assert sorted(channel._subscriptions.keys()) == ["0.000001", "0.300750", "1.601318"]

    await channel.unsubscribe(
        exchange="eastmoney",
        symbols=["sh601318"],
        data_types=["ticker"],
    )
    assert sorted(channel._subscriptions.keys()) == ["0.000001", "0.300750"]

    await channel.disconnect()
    assert channel.status == ChannelStatus.DISCONNECTED
    assert channel._session is None


@pytest.mark.asyncio
async def test_subscribe_with_unsupported_data_type_does_nothing() -> None:
    channel = EastMoneyRealtimeChannel(channel_id="em_rt", config={})
    await channel.connect()

    await channel.subscribe(
        exchange="eastmoney",
        symbols=["000001"],
        data_types=["orderbook"],
    )

    assert channel._subscriptions == {}
    await channel.disconnect()


def test_normalize_event_maps_ticker_fields() -> None:
    channel = EastMoneyRealtimeChannel(channel_id="em_rt", config={})
    payload = {
        "rc": 0,
        "full": 1,
        "data": {
            "f57": "000001",
            "f59": 2,
            "f43": 1105,
            "f44": 1111,
            "f45": 1101,
            "f47": 521408,
            "f19": 1104,
            "f20": 1620,
            "f39": 1106,
            "f40": 2396,
            "f60": 1100,
            "f170": 45,
            "f86": 1770617532,
        },
    }
    target = channel._resolve_symbol_target("eastmoney", "000001")

    with patch("channels.eastmoney_realtime.time.time", return_value=1770617532.5):
        data = channel._normalize_event(payload, target)

    assert isinstance(data, TickerData)
    assert data.exchange == "eastmoney"
    assert data.symbol == "000001"
    assert data.timestamp == 1770617532000.0
    assert data.received_at == 1770617532500.0
    assert data.last_price == 11.05
    assert data.bid_price == 11.04
    assert data.ask_price == 11.06
    assert data.bid_size == 1620.0
    assert data.ask_size == 2396.0
    assert data.volume_24h == 521408.0
    assert data.high_24h == 11.11
    assert data.low_24h == 11.01
    assert data.change_pct_24h == 0.45


def test_normalize_event_falls_back_to_derived_change_pct() -> None:
    channel = EastMoneyRealtimeChannel(channel_id="em_rt", config={})
    payload = {
        "data": {
            "f57": "601318",
            "f59": 2,
            "f43": 6837,
            "f44": 6910,
            "f45": 6711,
            "f47": 853622,
            "f60": 6690,
            "f86": 1770617560,
        }
    }
    target = channel._resolve_symbol_target("eastmoney", "1.601318")

    with patch("channels.eastmoney_realtime.time.time", return_value=1770617560.0):
        data = channel._normalize_event(payload, target)

    assert isinstance(data, TickerData)
    assert data.last_price == 68.37
    assert data.bid_price == 68.37
    assert data.ask_price == 68.37
    assert data.change_pct_24h == pytest.approx((68.37 - 66.90) / 66.90 * 100)


def test_resolve_symbol_target_supports_multiple_formats() -> None:
    channel = EastMoneyRealtimeChannel(channel_id="em_rt", config={})

    assert channel._resolve_symbol_target("eastmoney", "000001").secid == "0.000001"
    assert channel._resolve_symbol_target("eastmoney", "600519").secid == "1.600519"
    assert channel._resolve_symbol_target("eastmoney", "sh601318").secid == "1.601318"
    assert channel._resolve_symbol_target("eastmoney", "sz000001").secid == "0.000001"
    assert channel._resolve_symbol_target("eastmoney", "0.300750").secid == "0.300750"

    with pytest.raises(ValueError, match="invalid eastmoney symbol"):
        channel._resolve_symbol_target("eastmoney", "BTC-USDT")


@pytest.mark.asyncio
async def test_subscribe_invalid_exchange_raises() -> None:
    channel = EastMoneyRealtimeChannel(channel_id="em_rt", config={})
    await channel.connect()

    with pytest.raises(ValueError, match="unsupported exchange"):
        await channel.subscribe(exchange="binance", symbols=["000001"], data_types=["ticker"])

    await channel.disconnect()


@pytest.mark.asyncio
async def test_run_without_subscriptions_waits_until_cancelled() -> None:
    channel = EastMoneyRealtimeChannel(channel_id="em_rt", config={})
    await channel.connect()

    run_task = asyncio.create_task(channel.run())
    await asyncio.sleep(0.05)
    run_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await run_task

    await channel.disconnect()


@pytest.mark.asyncio
async def test_stream_symbol_uses_exponential_backoff() -> None:
    channel = EastMoneyRealtimeChannel(
        channel_id="em_rt",
        config={
            "reconnect_interval": 1,
            "max_reconnect_interval": 2,
            "max_reconnect_failures": 3,
        },
    )
    channel._subscriptions = {
        "0.000001": channel._resolve_symbol_target("eastmoney", "000001"),
    }
    channel._stop_event = asyncio.Event()

    async def always_fail(_target):
        raise RuntimeError("boom")

    sleep_calls: list[float] = []
    original_sleep = asyncio.sleep

    async def fake_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        await original_sleep(0)

    target = channel._subscriptions["0.000001"]
    with patch.object(channel, "_consume_symbol_stream", side_effect=always_fail):
        with patch("channels.eastmoney_realtime.asyncio.sleep", side_effect=fake_sleep):
            await channel._stream_symbol(target)

    assert sleep_calls == [1, 2]
    assert channel.status == ChannelStatus.ERROR
