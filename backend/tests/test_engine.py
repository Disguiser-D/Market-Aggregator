from __future__ import annotations

import asyncio

import pytest

from channels.base import ChannelStatus, QueryChannel, RealtimeChannel
from core.engine import Engine
from core.models import TickerData
from core.registry import ChannelRegistry
from transport.protocol import QueryRequest


class DummyRealtime(RealtimeChannel):
    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id, config)
        self.connected = False
        self.subscriptions: list[tuple[str, list[str], list[str]]] = []
        self.unsubscriptions: list[tuple[str, list[str], list[str]]] = []

    def get_supported_exchanges(self) -> list[str]:
        return ["binance"]

    async def connect(self) -> None:
        self.connected = True

    async def disconnect(self) -> None:
        self.connected = False

    async def subscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        self.subscriptions.append((exchange, symbols, data_types))

    async def unsubscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        self.unsubscriptions.append((exchange, symbols, data_types))

    async def run(self) -> None:
        await asyncio.sleep(3600)

    def validate_subscription(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> tuple[str, list[str], list[str]]:
        if exchange.strip().lower() != "binance":
            raise ValueError(f"unsupported exchange for {self.channel_id}: {exchange}")
        if not symbols:
            raise ValueError("symbols must be a non-empty list[str]")
        if not data_types:
            raise ValueError("data_types must be a non-empty list[str]")
        return exchange, symbols, [item.lower() for item in data_types]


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

    def validate_query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict | None = None,
    ) -> tuple[str, str, str, dict]:
        if exchange != "bitget":
            raise ValueError(f"unsupported exchange for {self.channel_id}: {exchange}")
        if data_type != "ticker":
            raise ValueError("unsupported data_type")
        if not isinstance(params or {}, dict):
            raise ValueError("params must be a dict")
        return exchange, symbol, data_type, params or {}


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
    def __init__(self, _config, query_handler, status_handler=None):
        self.started = False
        self.stopped = False
        self.query_handler = query_handler
        self.status_handler = status_handler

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
    assert realtime.subscriptions == []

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

    payload = engine.status_payload()
    assert payload["running"] is True
    assert payload["realtime_channels"]["rt"] in {"idle", "connected", "disconnected", "reconnecting", "connecting", "error"}
    assert payload["metrics"]["realtime_msg_total"] == 1
    assert payload["metrics"]["query_total"] == 0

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

    payload = engine.status_payload()
    assert payload["metrics"]["query_total"] == 3
    assert payload["metrics"]["query_failed_total"] == 2
    assert payload["query_channels"]["q1"] == "idle"


@pytest.mark.asyncio
async def test_engine_handle_subscribe_unsubscribe_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    import core.engine as engine_module

    monkeypatch.setattr(engine_module, "ZMQPublisher", FakePublisher)
    monkeypatch.setattr(engine_module, "ZMQQueryServer", FakeQueryServer)

    registry = ChannelRegistry()
    realtime = DummyRealtime(channel_id="rt", config={})
    registry.register_channel(realtime, ["binance"])

    engine = Engine(registry=registry, config=_settings())
    await engine.start()
    await asyncio.sleep(0.01)

    subscribe_request = QueryRequest(
        request_id="sub-1",
        action="subscribe",
        exchange="binance",
        symbol="BTC-USDT",
        data_type="ticker",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
        client_id="client-a",
    )
    subscribe_response = await engine.handle_query(subscribe_request)
    assert subscribe_response.status == "ok"
    assert subscribe_response.data is not None
    assert subscribe_response.data["action"] == "subscribe"
    assert subscribe_response.data["active_subscriptions"] == 1
    assert realtime.subscriptions[-1] == ("binance", ["BTC-USDT"], ["ticker"])

    subscribe_dup_response = await engine.handle_query(subscribe_request)
    assert subscribe_dup_response.status == "ok"
    assert len(realtime.subscriptions) == 1

    unsubscribe_request = QueryRequest(
        request_id="sub-2",
        action="unsubscribe",
        exchange="binance",
        symbol="BTC-USDT",
        data_type="ticker",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
        client_id="client-a",
    )
    unsubscribe_response = await engine.handle_query(unsubscribe_request)
    assert unsubscribe_response.status == "ok"
    assert unsubscribe_response.data is not None
    assert unsubscribe_response.data["action"] == "unsubscribe"
    assert unsubscribe_response.data["active_subscriptions"] == 0
    assert realtime.unsubscriptions[-1] == ("binance", ["BTC-USDT"], ["ticker"])

    payload = engine.status_payload()
    assert payload["active_realtime_subscriptions"] == 0
    assert payload["metrics"]["subscription_total"] == 2
    assert payload["metrics"]["unsubscription_total"] == 1

    await engine.stop()


@pytest.mark.asyncio
async def test_engine_subscribe_validation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    import core.engine as engine_module

    monkeypatch.setattr(engine_module, "ZMQPublisher", FakePublisher)
    monkeypatch.setattr(engine_module, "ZMQQueryServer", FakeQueryServer)

    registry = ChannelRegistry()
    realtime = DummyRealtime(channel_id="rt", config={})
    registry.register_channel(realtime, ["binance"])

    engine = Engine(registry=registry, config=_settings())
    await engine.start()
    await asyncio.sleep(0.01)

    invalid_request = QueryRequest(
        request_id="sub-invalid",
        action="subscribe",
        exchange="okx",
        symbol="BTC-USDT",
        data_type="ticker",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
    )
    response = await engine.handle_query(invalid_request)
    assert response.status == "error"
    assert "No realtime channel available" in (response.error or "")

    payload = engine.status_payload()
    assert payload["metrics"]["subscription_total"] == 1
    assert payload["metrics"]["subscription_failed_total"] == 1

    await engine.stop()


class FailingRealtime(RealtimeChannel):
    def get_supported_exchanges(self) -> list[str]:
        return ["binance"]

    async def connect(self) -> None:
        raise RuntimeError("connect failed")

    async def disconnect(self) -> None:
        self.status = ChannelStatus.DISCONNECTED

    async def subscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        return None

    async def unsubscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        return None


@pytest.mark.asyncio
async def test_engine_realtime_reconnect_failures_enters_error(monkeypatch: pytest.MonkeyPatch) -> None:
    import core.engine as engine_module

    monkeypatch.setattr(engine_module, "ZMQPublisher", FakePublisher)
    monkeypatch.setattr(engine_module, "ZMQQueryServer", FakeQueryServer)

    registry = ChannelRegistry()
    realtime = FailingRealtime(
        channel_id="rt_fail",
        config={
            "reconnect_interval": 0,
            "max_reconnect_interval": 0,
            "max_reconnect_failures": 1,
        },
    )
    registry.register_channel(realtime, ["binance"])

    engine = Engine(registry=registry, config=_settings())
    await engine.start()
    await asyncio.sleep(0.05)

    assert realtime.status == ChannelStatus.ERROR
    payload = engine.status_payload()
    assert payload["metrics"]["reconnect_total"] >= 1

    await engine.stop()
