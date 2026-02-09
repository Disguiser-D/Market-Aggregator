from __future__ import annotations

from core.cache import DataCache
from core.models import TickerData, TradeData


def _ticker(price: float) -> TickerData:
    return TickerData(
        exchange="binance",
        symbol="BTC-USDT",
        channel="crypto_ws",
        timestamp=1000.0,
        received_at=1000.0,
        last_price=price,
        bid_price=price - 1,
        ask_price=price + 1,
        bid_size=1.0,
        ask_size=1.0,
        volume_24h=1.0,
        high_24h=price + 100,
        low_24h=price - 100,
        change_pct_24h=0.0,
    )


def _trade(idx: int) -> TradeData:
    return TradeData(
        exchange="binance",
        symbol="BTC-USDT",
        channel="crypto_ws",
        timestamp=float(idx),
        received_at=float(idx),
        trades=[{"id": str(idx), "price": float(idx), "size": 1.0, "side": "buy", "timestamp": float(idx)}],
    )


def test_data_cache_ticker_keeps_latest_only() -> None:
    cache = DataCache({"enabled": True, "max_items_per_symbol": 10, "ttl": 300})

    cache.update(_ticker(100.0))
    cache.update(_ticker(200.0))

    latest = cache.get_latest("binance", "BTC-USDT", "ticker")
    series = cache.get_series("binance", "BTC-USDT", "ticker")

    assert latest is not None
    assert latest.last_price == 200.0
    assert [item.last_price for item in series] == [200.0]


def test_data_cache_series_limit() -> None:
    cache = DataCache({"enabled": True, "max_items_per_symbol": 3, "ttl": 300})

    cache.update(_trade(1))
    cache.update(_trade(2))
    cache.update(_trade(3))
    cache.update(_trade(4))

    series = cache.get_series("binance", "BTC-USDT", "trades")
    assert [item.trades[0]["id"] for item in series] == ["2", "3", "4"]

    limited = cache.get_series("binance", "BTC-USDT", "trades", limit=2)
    assert [item.trades[0]["id"] for item in limited] == ["3", "4"]


def test_data_cache_ttl_expiration(monkeypatch) -> None:
    now_ms = 1000.0
    monkeypatch.setattr(DataCache, "_now_ms", staticmethod(lambda: now_ms))

    cache = DataCache({"enabled": True, "max_items_per_symbol": 10, "ttl": 1})
    cache.update(_ticker(123.0))

    now_ms = 2501.0
    assert cache.get_latest("binance", "BTC-USDT", "ticker") is None


def test_data_cache_disabled() -> None:
    cache = DataCache({"enabled": False, "max_items_per_symbol": 10, "ttl": 300})

    cache.update(_ticker(100.0))

    assert cache.get_latest("binance", "BTC-USDT", "ticker") is None
    assert cache.get_series("binance", "BTC-USDT", "ticker") == []
