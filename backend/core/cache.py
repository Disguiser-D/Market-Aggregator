from __future__ import annotations

import time
from collections import deque
from dataclasses import dataclass
from typing import Iterable

from core.models import MarketData


@dataclass(slots=True)
class _CacheEntry:
    data: MarketData
    cached_at_ms: float


class DataCache:
    def __init__(self, config: dict | None = None):
        cache_config = config or {}
        self.enabled = bool(cache_config.get("enabled", True))
        self.max_items_per_symbol = int(cache_config.get("max_items_per_symbol", 100))
        ttl_seconds = float(cache_config.get("ttl", 300))
        self.ttl_ms = max(ttl_seconds * 1000, 0.0)
        self._storage: dict[str, deque[_CacheEntry]] = {}

    def update(self, data: MarketData) -> None:
        if not self.enabled:
            return

        now_ms = self._now_ms()
        self.prune_expired(now_ms)

        key = self._key(data.exchange, data.symbol, data.data_type)
        bucket = self._storage.setdefault(key, deque())

        if data.data_type in {"ticker", "orderbook"}:
            bucket.clear()

        bucket.append(_CacheEntry(data=data, cached_at_ms=now_ms))

        while len(bucket) > self.max_items_per_symbol:
            bucket.popleft()

    def get_latest(self, exchange: str, symbol: str, data_type: str) -> MarketData | None:
        if not self.enabled:
            return None

        self.prune_expired()
        key = self._key(exchange, symbol, data_type)
        bucket = self._storage.get(key)
        if not bucket:
            return None
        return bucket[-1].data

    def get_series(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        limit: int | None = None,
    ) -> list[MarketData]:
        if not self.enabled:
            return []

        self.prune_expired()
        key = self._key(exchange, symbol, data_type)
        bucket = self._storage.get(key)
        if not bucket:
            return []

        values = [entry.data for entry in bucket]
        if limit is None or limit <= 0:
            return values
        return values[-limit:]

    def prune_expired(self, now_ms: float | None = None) -> None:
        if not self.enabled:
            return
        if self.ttl_ms <= 0:
            self.clear()
            return

        current = now_ms if now_ms is not None else self._now_ms()
        expire_before = current - self.ttl_ms

        keys_to_remove: list[str] = []
        for key, bucket in self._storage.items():
            while bucket and bucket[0].cached_at_ms < expire_before:
                bucket.popleft()
            if not bucket:
                keys_to_remove.append(key)

        for key in keys_to_remove:
            del self._storage[key]

    def clear(self) -> None:
        self._storage.clear()

    def keys(self) -> Iterable[str]:
        return self._storage.keys()

    @staticmethod
    def _key(exchange: str, symbol: str, data_type: str) -> str:
        return f"{exchange}.{symbol}.{data_type}"

    @staticmethod
    def _now_ms() -> float:
        return time.time() * 1000
