from __future__ import annotations

import asyncio

import pytest

from channels.base import QueryChannel, RealtimeChannel
from core.engine import Engine
from core.models import TickerData
from core.registry import ChannelRegistry
from transport.protocol import QueryRequest


class DummyRealtime(RealtimeChannel):
    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id, config)
        self.connected = False
        self.subscriptions: list[tuple[str, list[str], list[str]]] = []

    def get_supported_exchanges(self) -> list[str]:
        return ["binance"]

    async def connect(self) -> None:
        self.connected = True

    async def disconnect(self) -> None:
        self.connected = False

    async def subscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        self.subscriptions.append((exchange, symbols, data_types))

    async def unsubscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        return None

    async def run(self) -> None:
        await asyncio.sleep(3600)


class DummyQuery(QueryChannel):
    def get_supported_exchanges(self) -> list[str]:
        return ["bitget"]

    async def query(self, exchange: str, symbol: str, data_type: str, params: dict | None = None):
        if params and params.get("force_error"):
            raise RuntimeError("forced query error")

        return TickerData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=1.0,
            received_at=1.0,
            last_price=100.0,
            bid_price=99.0,
            ask_price=101.0,
            bid_size=1.0,
            ask_size=1.0,
            volume_24h=10.0,
            high_24h=110.0,
            low_24h=90.0,
            change_pct_24h=1.0,
        )


class FakePublisher:
    def __init__(self, _config):
        self.started = False
        self.stopped = False
        self.published: list[TickerData] = []

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def publish(self, data) -> None:
        self.published.append(data)


class FakeQueryServer:
    def __init__(self, _config, query_handler):
        self.started = False
        self.stopped = False
        self.query_handler = query_handler

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True


def _settings() -> dict:
    return {
        "exchanges": {
            "binance": {"symbols": ["BTC-USDT", "ETH-USDT"]},
            "bitget": {"symbols": ["BTC-USDT"]},
        },
        "zmq": {
            "publisher": {"bind_address": "tcp://127.0.0.1:5555"},
            "query_server": {"bind_address": "tcp://127.0.0.1:5556", "timeout": 1},
        },
        "engine": {
            "cache": {"enabled": True, "max_items_per_symbol": 100, "ttl": 300},
        },
    }


@pytest.mark.asyncio
async def test_engine_start_stop_and_realtime_data(monkeypatch: pytest.MonkeyPatch) -> None:
    import core.engine as engine_module

    monkeypatch.setattr(engine_module, "ZMQPublisher", FakePublisher)
    monkeypatch.setattr(engine_module, "ZMQQueryServer", FakeQueryServer)

    registry = ChannelRegistry()
    realtime = DummyRealtime(channel_id="rt", config={})
    registry.register_channel(realtime, ["binance"])

    engine = Engine(registry=registry, config=_settings())
    await engine.start()
    await asyncio.sleep(0.01)

    assert engine._publisher.started is True
    assert engine._query_server.started is True
    assert realtime.subscriptions == [
        ("binance", ["BTC-USDT", "ETH-USDT"], ["ticker", "ohlcv", "orderbook", "trades"])
    ]

    sample = TickerData(
        exchange="binance",
        symbol="BTC-USDT",
        channel="rt",
        timestamp=1.0,
        received_at=2.0,
        last_price=123.0,
        bid_price=122.0,
        ask_price=124.0,
        bid_size=1.0,
        ask_size=1.0,
        volume_24h=10.0,
        high_24h=130.0,
        low_24h=100.0,
        change_pct_24h=0.5,
    )
    await realtime.emit_data(sample)

    latest = engine.cache.get_latest("binance", "BTC-USDT", "ticker")
    assert latest is not None
    assert latest.last_price == 123.0
    assert engine._publisher.published[-1].symbol == "BTC-USDT"

    status = engine.status()
    assert status.running is True
    assert status.realtime_channels["rt"] in {"idle", "connected", "disconnected", "reconnecting", "connecting", "error"}

    await engine.stop()

    assert engine._publisher.stopped is True
    assert engine._query_server.stopped is True


@pytest.mark.asyncio
async def test_engine_handle_query_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    import core.engine as engine_module

    monkeypatch.setattr(engine_module, "ZMQPublisher", FakePublisher)
    monkeypatch.setattr(engine_module, "ZMQQueryServer", FakeQueryServer)

    registry = ChannelRegistry()
    query = DummyQuery(channel_id="q1", config={})
    registry.register_channel(query, ["bitget"])

    engine = Engine(registry=registry, config=_settings())

    success_request = QueryRequest(
        request_id="req-1",
        exchange="bitget",
        symbol="BTC-USDT",
        data_type="ticker",
        params=None,
    )
    success_response = await engine.handle_query(success_request)
    assert success_response.status == "ok"
    assert success_response.request_id == "req-1"
    assert success_response.meta is not None
    assert success_response.meta["channel"] == "q1"

    missing_request = QueryRequest(
        request_id="req-2",
        exchange="okx",
        symbol="BTC-USDT",
        data_type="ticker",
    )
    missing_response = await engine.handle_query(missing_request)
    assert missing_response.status == "error"
    assert "No query channel available" in (missing_response.error or "")

    fail_request = QueryRequest(
        request_id="req-3",
        exchange="bitget",
        symbol="BTC-USDT",
        data_type="ticker",
        params={"force_error": True},
    )
    fail_response = await engine.handle_query(fail_request)
    assert fail_response.status == "error"
    assert fail_response.error == "forced query error"
