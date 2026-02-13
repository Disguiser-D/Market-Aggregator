from __future__ import annotations

from importlib import import_module
from typing import Any


_EXPORTS: dict[str, tuple[str, str]] = {
    "MarketData": ("core.models", "MarketData"),
    "TickerData": ("core.models", "TickerData"),
    "OHLCVData": ("core.models", "OHLCVData"),
    "OrderBookData": ("core.models", "OrderBookData"),
    "TradeData": ("core.models", "TradeData"),
    "DataCache": ("core.cache", "DataCache"),
    "Engine": ("core.engine", "Engine"),
    "EngineStatus": ("core.engine", "EngineStatus"),
    "build_registry": ("core.channel_factory", "build_registry"),
    "create_channel": ("core.channel_factory", "create_channel"),
    "load_channel_class": ("core.channel_factory", "load_channel_class"),
    "ChannelFactoryError": ("core.channel_factory", "ChannelFactoryError"),
    "RequestValidator": ("core.request_validator", "RequestValidator"),
    "RealtimeSubscriptionManager": (
        "core.realtime_subscription_manager",
        "RealtimeSubscriptionManager",
    ),
}

__all__ = list(_EXPORTS.keys())


def __getattr__(name: str) -> Any:
    target = _EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

    module_name, attr_name = target
    module = import_module(module_name)
    value = getattr(module, attr_name)
    globals()[name] = value
    return value
