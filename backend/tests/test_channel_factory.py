from __future__ import annotations

import types

import pytest

from channels.base import QueryChannel, RealtimeChannel
from core.channel_factory import (
    ChannelFactoryError,
    build_registry,
    create_channel,
    load_channel_class,
)
from core.models import TickerData


class FakeRealtimeChannel(RealtimeChannel):
    def get_supported_exchanges(self) -> list[str]:
        return ["binance"]

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None

    async def subscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        return None

    async def unsubscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        return None


class FakeQueryChannel(QueryChannel):
    def get_supported_exchanges(self) -> list[str]:
        return ["bitget"]

    async def query(self, exchange: str, symbol: str, data_type: str, params: dict | None = None):
        return TickerData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=1.0,
            received_at=1.0,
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


def _install_fake_module(monkeypatch: pytest.MonkeyPatch) -> None:
    module = types.ModuleType("tests.fake_channels")
    module.FakeRealtimeChannel = FakeRealtimeChannel
    module.FakeQueryChannel = FakeQueryChannel

    import importlib

    original_import_module = importlib.import_module

    def fake_import_module(name: str, package=None):
        if name == "tests.fake_channels":
            return module
        return original_import_module(name, package)

    monkeypatch.setattr(importlib, "import_module", fake_import_module)


def test_load_channel_class_success(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_fake_module(monkeypatch)

    cls = load_channel_class("tests.fake_channels.FakeRealtimeChannel")

    assert cls is FakeRealtimeChannel


def test_create_channel_type_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_fake_module(monkeypatch)

    with pytest.raises(ChannelFactoryError, match="type mismatch"):
        create_channel(
            "rt1",
            {
                "class": "tests.fake_channels.FakeRealtimeChannel",
                "type": "query",
                "config": {},
                "exchanges": ["binance"],
            },
        )


def test_build_registry_from_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    _install_fake_module(monkeypatch)

    settings = {
        "channels": {
            "rt1": {
                "class": "tests.fake_channels.FakeRealtimeChannel",
                "type": "realtime",
                "config": {},
                "exchanges": ["binance"],
            },
            "q1": {
                "class": "tests.fake_channels.FakeQueryChannel",
                "type": "query",
                "config": {},
                "exchanges": ["bitget"],
            },
        }
    }

    registry = build_registry(settings)

    assert registry.get_channel("rt1") is not None
    assert registry.get_channel("q1") is not None
    assert len(registry.get_realtime_channels("binance")) == 1
    assert len(registry.get_query_channels("bitget")) == 1
    assert registry.get_channel_exchanges("rt1") == ["binance"]
