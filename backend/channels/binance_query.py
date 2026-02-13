from __future__ import annotations

import asyncio
import re
import time
from typing import Any

import aiohttp

from channels.binance_archive import BinanceArchiveDataSource
from channels.base import ChannelStatus, QueryChannel
from core.models import MarketData, OHLCVData, OrderBookData, TickerData, TradeData


class BinanceQueryChannel(QueryChannel):
    DEFAULT_BASE_URL = "https://api.binance.com"
    DEFAULT_ARCHIVE_BASE_URL = "https://data.binance.vision"
    _SUPPORTED_DATA_TYPES = {"ticker", "ohlcv", "orderbook", "trades"}
    _INTERVAL_ALIASES = {
        "1m": "1m",
        "3m": "3m",
        "5m": "5m",
        "15m": "15m",
        "30m": "30m",
        "60m": "1h",
        "1h": "1h",
        "2h": "2h",
        "4h": "4h",
        "6h": "6h",
        "8h": "8h",
        "12h": "12h",
        "1d": "1d",
        "day": "1d",
        "3d": "3d",
        "1w": "1w",
        "week": "1w",
        "1mo": "1M",
        "1mth": "1M",
        "1M": "1M",
        "month": "1M",
        "hour": "1h",
    }
    _DEPTH_OPTIONS = (5, 10, 20, 50, 100, 500, 1000, 5000)
    _TRADE_GRANULARITY_ALIASES = {
        "1s": "1s",
        "1sec": "1s",
        "1second": "1s",
        "second": "1s",
        "sec": "1s",
    }
    _TRADE_SOURCE_ALIASES = {
        "auto": "auto",
        "archive": "archive",
        "api": "api",
    }
    _ARCHIVE_MARKET_ALIASES = {
        "spot": "spot",
        "futures": "um",
        "um": "um",
        "usdm": "um",
        "usdtm": "um",
    }
    _TRADE_PRICE_MODES = {"last", "vwap"}
    _KNOWN_QUOTES = (
        "USDT",
        "USDC",
        "FDUSD",
        "BUSD",
        "TUSD",
        "BTC",
        "ETH",
        "BNB",
        "EUR",
        "GBP",
        "TRY",
        "BRL",
        "AUD",
    )

    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id=channel_id, config=config)
        self._base_url = str(config.get("base_url", self.DEFAULT_BASE_URL)).rstrip("/")
        self._timeout = self._parse_positive_float(config.get("timeout", 10), default=10.0)
        self._max_retries = self._parse_positive_int(config.get("max_retries", 3), default=3)
        self._retry_interval = self._parse_non_negative_float(
            config.get("retry_interval", 1),
            default=1.0,
        )
        self._archive_enabled = self._parse_bool(config.get("archive_enabled", True), default=True)
        self._default_trade_source = self._resolve_trade_source(config.get("trade_source", "auto"))
        self._default_archive_market = self._resolve_archive_market(config.get("archive_market", "spot"))
        self._archive_lag_ms = int(
            self._parse_non_negative_float(config.get("archive_lag_hours", 12), default=12.0)
            * 3600
            * 1000
        )

        configured_exchanges = config.get("exchanges")
        if isinstance(configured_exchanges, list):
            exchanges = [
                exchange.lower()
                for exchange in configured_exchanges
                if isinstance(exchange, str) and exchange.strip()
            ]
        else:
            exchanges = []
        self._supported_exchanges = exchanges or ["binance"]

        self._session: aiohttp.ClientSession | None = None
        self._archive: BinanceArchiveDataSource | None = None
        if self._archive_enabled:
            self._archive = BinanceArchiveDataSource(
                base_url=str(config.get("archive_base_url", self.DEFAULT_ARCHIVE_BASE_URL)),
                cache_dir=str(config.get("archive_cache_dir", ".cache/binance-archive")),
                timeout=self._parse_positive_float(config.get("archive_timeout", self._timeout), self._timeout),
                max_retries=self._parse_positive_int(
                    config.get("archive_max_retries", self._max_retries),
                    self._max_retries,
                ),
                retry_interval=self._parse_non_negative_float(
                    config.get("archive_retry_interval", self._retry_interval),
                    default=self._retry_interval,
                ),
            )

    def get_supported_exchanges(self) -> list[str]:
        return list(self._supported_exchanges)

    async def close(self) -> None:
        session = self._session
        self._session = None
        if session is not None and not session.closed:
            await session.close()

        archive = self._archive
        self._archive = None
        if archive is not None:
            await archive.close()

        self.status = ChannelStatus.DISCONNECTED

    async def query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict | None = None,
    ) -> MarketData:
        normalized_exchange, normalized_symbol, normalized_data_type, normalized_params = (
            self.validate_query(
                exchange=exchange,
                symbol=symbol,
                data_type=data_type,
                params=params,
            )
        )

        exchange_symbol = normalized_symbol
        unified_symbol = self._to_unified_symbol(symbol, exchange_symbol)

        if normalized_data_type == "ticker":
            payload = await self._request_json(
                "/api/v3/ticker/24hr",
                {"symbol": exchange_symbol},
            )
            return self._build_ticker_data(normalized_exchange, unified_symbol, payload)

        if normalized_data_type == "orderbook":
            depth = self._resolve_depth(normalized_params.get("depth"))
            payload = await self._request_json(
                "/api/v3/depth",
                {"symbol": exchange_symbol, "limit": depth},
            )
            return self._build_orderbook_data(normalized_exchange, unified_symbol, payload)

        if normalized_data_type == "ohlcv":
            interval = self._resolve_interval(normalized_params)
            request_params: dict[str, Any] = {
                "symbol": exchange_symbol,
                "interval": interval,
                "limit": self._parse_positive_int(normalized_params.get("limit"), default=1),
            }
            start_time = self._parse_optional_int(normalized_params.get("start_time"))
            end_time = self._parse_optional_int(normalized_params.get("end_time"))
            if start_time is not None:
                request_params["startTime"] = start_time
            if end_time is not None:
                request_params["endTime"] = end_time

            payload = await self._request_json("/api/v3/klines", request_params)
            return self._build_ohlcv_data(normalized_exchange, unified_symbol, interval, payload)

        request_params = {
            "symbol": exchange_symbol,
            "limit": self._parse_positive_int(normalized_params.get("limit"), default=100),
        }
        granularity = self._resolve_trade_granularity(normalized_params.get("granularity"))
        price_mode = self._resolve_trade_price_mode(normalized_params.get("price_mode"))
        source = self._resolve_trade_source(normalized_params.get("source") or self._default_trade_source)
        archive_market = self._resolve_archive_market(
            normalized_params.get("market")
            or normalized_params.get("archive_market")
            or self._default_archive_market
        )
        from_id = self._parse_optional_int(normalized_params.get("from_id"))
        start_time = self._parse_optional_int(normalized_params.get("start_time"))
        end_time = self._parse_optional_int(normalized_params.get("end_time"))

        if (
            granularity == "1s"
            and source in {"auto", "archive"}
            and self._archive is not None
            and start_time is not None
            and end_time is not None
        ):
            return await self._query_trades_1s_archive_first(
                exchange=normalized_exchange,
                unified_symbol=unified_symbol,
                exchange_symbol=exchange_symbol,
                price_mode=price_mode,
                source=source,
                archive_market=archive_market,
                start_time_ms=start_time,
                end_time_ms=end_time,
            )

        if source == "archive" and granularity == "1s":
            raise ValueError("start_time and end_time are required for archive-only 1s trades query")

        if from_id is not None:
            request_params["fromId"] = from_id
        if start_time is not None:
            request_params["startTime"] = start_time
        if end_time is not None:
            request_params["endTime"] = end_time

        payload = await self._request_json("/api/v3/aggTrades", request_params)
        return self._build_trade_data(
            normalized_exchange,
            unified_symbol,
            payload,
            granularity=granularity,
            price_mode=price_mode,
        )

    def validate_query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[str, str, str, dict[str, Any]]:
        normalized_exchange = exchange.strip().lower()
        self._ensure_exchange(normalized_exchange)

        normalized_data_type = data_type.lower().strip()
        if normalized_data_type not in self._SUPPORTED_DATA_TYPES:
            raise ValueError(f"unsupported data_type for {self.channel_id}: {data_type}")

        normalized_params = params or {}
        if not isinstance(normalized_params, dict):
            raise ValueError("params must be a dict")

        exchange_symbol = self._to_exchange_symbol(symbol)

        if normalized_data_type == "orderbook":
            self._resolve_depth(normalized_params.get("depth"))
        elif normalized_data_type == "ohlcv":
            self._resolve_interval(normalized_params)
            self._parse_positive_int(normalized_params.get("limit"), default=1)
            self._parse_optional_int(normalized_params.get("start_time"))
            self._parse_optional_int(normalized_params.get("end_time"))
        elif normalized_data_type == "trades":
            self._parse_positive_int(normalized_params.get("limit"), default=100)
            granularity = self._resolve_trade_granularity(normalized_params.get("granularity"))
            source = self._resolve_trade_source(
                normalized_params.get("source") or self._default_trade_source
            )
            self._resolve_archive_market(
                normalized_params.get("market")
                or normalized_params.get("archive_market")
                or self._default_archive_market
            )
            self._resolve_trade_price_mode(normalized_params.get("price_mode"))
            self._parse_optional_int(normalized_params.get("from_id"))
            start_time = self._parse_optional_int(normalized_params.get("start_time"))
            end_time = self._parse_optional_int(normalized_params.get("end_time"))
            if source == "archive" and granularity == "1s" and (
                start_time is None or end_time is None
            ):
                raise ValueError(
                    "start_time and end_time are required for archive-only 1s trades query"
                )

        return normalized_exchange, exchange_symbol, normalized_data_type, normalized_params

    async def _query_trades_1s_archive_first(
        self,
        *,
        exchange: str,
        unified_symbol: str,
        exchange_symbol: str,
        price_mode: str,
        source: str,
        archive_market: str,
        start_time_ms: int,
        end_time_ms: int,
    ) -> TradeData:
        if end_time_ms < start_time_ms:
            raise ValueError("end_time must be greater than or equal to start_time")

        archive = self._archive
        if archive is None:
            raise RuntimeError("archive datasource is not initialized")

        archive_result = await archive.fetch_aggtrades_1s(
            symbol=exchange_symbol,
            market=archive_market,
            start_time_ms=start_time_ms,
            end_time_ms=end_time_ms,
        )
        rows = self._archive_rows_to_1s_rows(archive_result.rows, price_mode=price_mode)

        if source == "auto" and archive_result.missing_ranges:
            now_ms = int(time.time() * 1000)
            fallback_ranges = self._select_api_fallback_ranges(
                archive_result.missing_ranges,
                now_ms=now_ms,
            )
            for missing_start, missing_end in fallback_ranges:
                payload = await self._request_aggtrades_range(
                    exchange_symbol=exchange_symbol,
                    start_time_ms=missing_start,
                    end_time_ms=missing_end,
                )
                rows.extend(self._aggregate_aggtrade_payload_to_1s_rows(payload, price_mode=price_mode))

        deduped: dict[int, dict[str, Any]] = {}
        for row in rows:
            timestamp = int(float(row.get("timestamp", 0)))
            deduped[timestamp] = row

        ordered = [deduped[key] for key in sorted(deduped.keys())]
        return self._build_trade_data_from_1s_rows(exchange, unified_symbol, ordered)

    async def _request_aggtrades_range(
        self,
        *,
        exchange_symbol: str,
        start_time_ms: int,
        end_time_ms: int,
    ) -> list[Any]:
        if end_time_ms < start_time_ms:
            return []

        max_limit = 1000
        cursor = start_time_ms
        collected: list[Any] = []

        while cursor <= end_time_ms:
            request_params: dict[str, Any] = {
                "symbol": exchange_symbol,
                "startTime": int(cursor),
                "endTime": int(end_time_ms),
                "limit": max_limit,
            }
            payload = await self._request_json("/api/v3/aggTrades", request_params)
            if not isinstance(payload, list) or not payload:
                break

            max_ts = cursor
            for item in payload:
                if not isinstance(item, dict):
                    continue
                ts = self._parse_optional_int(item.get("T"))
                if ts is None:
                    continue
                if ts < start_time_ms or ts > end_time_ms:
                    continue
                collected.append(item)
                if ts > max_ts:
                    max_ts = ts

            if len(payload) < max_limit:
                break
            if max_ts <= cursor:
                cursor = cursor + 1
            else:
                cursor = max_ts + 1

        return collected

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def _request_json(self, path: str, params: dict[str, Any]) -> Any:
        url = f"{self._base_url}{path}"
        last_error: Exception | None = None

        for attempt in range(self._max_retries):
            try:
                session = await self._ensure_session()
                async with session.get(url, params=params, timeout=self._timeout) as response:
                    if response.status != 200:
                        response_text = await response.text()
                        raise RuntimeError(
                            f"binance api request failed: HTTP {response.status} {response_text}".strip()
                        )

                    payload = await response.json(content_type=None)
                    self.status = ChannelStatus.CONNECTED
                    return payload
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError) as exc:
                last_error = exc
                if attempt + 1 >= self._max_retries:
                    break
                if self._retry_interval > 0:
                    await asyncio.sleep(self._retry_interval)

        self.status = ChannelStatus.ERROR
        if last_error is None:
            raise RuntimeError("binance api request failed")
        raise RuntimeError(str(last_error)) from last_error

    def _build_ticker_data(self, exchange: str, symbol: str, payload: Any) -> TickerData:
        if not isinstance(payload, dict):
            raise RuntimeError("binance ticker response is invalid")

        now_ms = time.time() * 1000
        timestamp = self._to_float(payload.get("closeTime"))
        if timestamp is None:
            timestamp = now_ms

        return TickerData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=timestamp,
            received_at=now_ms,
            last_price=self._to_float(payload.get("lastPrice"), default=0.0),
            bid_price=self._to_float(payload.get("bidPrice"), default=0.0),
            ask_price=self._to_float(payload.get("askPrice"), default=0.0),
            bid_size=self._to_float(payload.get("bidQty"), default=0.0),
            ask_size=self._to_float(payload.get("askQty"), default=0.0),
            volume_24h=self._to_float(payload.get("volume"), default=0.0),
            high_24h=self._to_float(payload.get("highPrice"), default=0.0),
            low_24h=self._to_float(payload.get("lowPrice"), default=0.0),
            change_pct_24h=self._to_float(payload.get("priceChangePercent"), default=0.0),
        )

    def _build_orderbook_data(self, exchange: str, symbol: str, payload: Any) -> OrderBookData:
        if not isinstance(payload, dict):
            raise RuntimeError("binance orderbook response is invalid")

        now_ms = time.time() * 1000
        bids = self._normalize_book_side(payload.get("bids"), reverse=True)
        asks = self._normalize_book_side(payload.get("asks"), reverse=False)

        return OrderBookData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=now_ms,
            received_at=now_ms,
            bids=bids,
            asks=asks,
            depth=max(len(bids), len(asks)),
        )

    def _build_ohlcv_data(
        self,
        exchange: str,
        symbol: str,
        interval: str,
        payload: Any,
    ) -> OHLCVData:
        if not isinstance(payload, list) or not payload:
            raise RuntimeError("binance klines response is empty")

        latest = payload[-1]
        if not isinstance(latest, list) or len(latest) < 7:
            raise RuntimeError("binance kline item is invalid")

        now_ms = time.time() * 1000
        open_time = self._to_float(latest[0], default=now_ms)
        close_time = self._to_float(latest[6], default=now_ms)

        return OHLCVData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=close_time,
            received_at=now_ms,
            interval=interval,
            open=self._to_float(latest[1], default=0.0),
            high=self._to_float(latest[2], default=0.0),
            low=self._to_float(latest[3], default=0.0),
            close=self._to_float(latest[4], default=0.0),
            volume=self._to_float(latest[5], default=0.0),
            open_time=open_time,
            close_time=close_time,
        )

    def _build_trade_data(
        self,
        exchange: str,
        symbol: str,
        payload: Any,
        *,
        granularity: str | None,
        price_mode: str,
    ) -> TradeData:
        if not isinstance(payload, list):
            raise RuntimeError("binance trades response is invalid")

        if granularity == "1s":
            return self._build_trade_data_1s(exchange, symbol, payload, price_mode=price_mode)

        now_ms = time.time() * 1000
        normalized_trades: list[dict[str, Any]] = []
        for item in payload:
            if not isinstance(item, dict):
                continue

            ts = self._to_float(item.get("T"), default=now_ms)
            side = "sell" if bool(item.get("m")) else "buy"
            trade_id = item.get("a")
            normalized_trades.append(
                {
                    "id": str(trade_id) if trade_id is not None else f"{symbol}-{int(ts)}",
                    "price": self._to_float(item.get("p"), default=0.0),
                    "size": self._to_float(item.get("q"), default=0.0),
                    "side": side,
                    "timestamp": ts,
                }
            )

        latest_ts = normalized_trades[-1]["timestamp"] if normalized_trades else now_ms
        return TradeData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=latest_ts,
            received_at=now_ms,
            trades=normalized_trades,
        )

    def _build_trade_data_1s(
        self,
        exchange: str,
        symbol: str,
        payload: list[Any],
        *,
        price_mode: str,
    ) -> TradeData:
        rows = self._aggregate_aggtrade_payload_to_1s_rows(payload, price_mode=price_mode)
        return self._build_trade_data_from_1s_rows(exchange, symbol, rows)

    def _aggregate_aggtrade_payload_to_1s_rows(
        self,
        payload: list[Any],
        *,
        price_mode: str,
    ) -> list[dict[str, Any]]:
        buckets: dict[int, dict[str, float | str]] = {}

        for item in payload:
            if not isinstance(item, dict):
                continue

            ts = self._to_float(item.get("T"))
            price = self._to_float(item.get("p"))
            size = self._to_float(item.get("q"))
            if ts is None or price is None or size is None:
                continue

            second_ts = int(ts // 1000) * 1000
            side = "sell" if bool(item.get("m")) else "buy"

            bucket = buckets.get(second_ts)
            if bucket is None:
                buckets[second_ts] = {
                    "timestamp": float(second_ts),
                    "sum_qty": size,
                    "sum_notional": price * size,
                    "last_price": price,
                    "last_side": side,
                }
                continue

            bucket["sum_qty"] = float(bucket["sum_qty"]) + size
            bucket["sum_notional"] = float(bucket["sum_notional"]) + price * size
            bucket["last_price"] = price
            bucket["last_side"] = side

        rows: list[dict[str, Any]] = []
        for second_ts in sorted(buckets.keys()):
            bucket = buckets[second_ts]
            sum_qty = float(bucket["sum_qty"])
            last_price = float(bucket["last_price"])
            if price_mode == "vwap" and sum_qty > 0:
                price = float(bucket["sum_notional"]) / sum_qty
            else:
                price = last_price

            rows.append(
                {
                    "timestamp": float(second_ts),
                    "price": price,
                    "size": sum_qty,
                    "side": str(bucket["last_side"]),
                }
            )

        return rows

    def _build_trade_data_from_1s_rows(
        self,
        exchange: str,
        symbol: str,
        rows: list[dict[str, Any]],
    ) -> TradeData:
        now_ms = time.time() * 1000
        normalized_trades: list[dict[str, Any]] = []
        for row in rows:
            second_ts = int(float(row.get("timestamp", 0)))
            normalized_trades.append(
                {
                    "id": f"{symbol}-{second_ts}",
                    "price": self._to_float(row.get("price"), default=0.0),
                    "size": self._to_float(row.get("size"), default=0.0),
                    "side": str(row.get("side") or "buy"),
                    "timestamp": float(second_ts),
                }
            )

        latest_ts = normalized_trades[-1]["timestamp"] if normalized_trades else now_ms
        return TradeData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=latest_ts,
            received_at=now_ms,
            trades=normalized_trades,
        )

    def _archive_rows_to_1s_rows(
        self,
        rows: list[dict[str, Any]],
        *,
        price_mode: str,
    ) -> list[dict[str, Any]]:
        converted: list[dict[str, Any]] = []
        for row in rows:
            timestamp = self._parse_optional_int(row.get("timestamp"))
            volume = self._to_float(row.get("volume"), default=0.0)
            if timestamp is None or volume is None or volume <= 0:
                continue

            if price_mode == "vwap":
                price = self._to_float(row.get("vwap"), default=0.0)
            else:
                price = self._to_float(row.get("close"), default=0.0)

            converted.append(
                {
                    "timestamp": float(timestamp),
                    "price": price,
                    "size": volume,
                    "side": str(row.get("side") or "buy"),
                }
            )
        return converted

    def _select_api_fallback_ranges(
        self,
        ranges: list[tuple[int, int]],
        *,
        now_ms: int,
    ) -> list[tuple[int, int]]:
        if not ranges:
            return []

        if self._archive_lag_ms <= 0:
            return ranges

        cutoff_ms = now_ms - self._archive_lag_ms
        filtered: list[tuple[int, int]] = []
        for start_ms, end_ms in ranges:
            if end_ms < cutoff_ms:
                continue
            filtered.append((max(start_ms, cutoff_ms), end_ms))
        return filtered

    def _normalize_book_side(self, raw_levels: Any, reverse: bool) -> list[list[float]]:
        if not isinstance(raw_levels, list):
            return []

        levels: list[list[float]] = []
        for level in raw_levels:
            if not isinstance(level, list) or len(level) < 2:
                continue

            price = self._to_float(level[0])
            size = self._to_float(level[1])
            if price is None or size is None:
                continue
            levels.append([price, size])

        levels.sort(key=lambda item: item[0], reverse=reverse)
        return levels

    def _resolve_depth(self, raw_depth: Any) -> int:
        requested = self._parse_positive_int(raw_depth, default=20)
        for value in self._DEPTH_OPTIONS:
            if requested <= value:
                return value
        return self._DEPTH_OPTIONS[-1]

    def _resolve_interval(self, params: dict[str, Any]) -> str:
        raw_interval = params.get("interval") or params.get("type") or "1d"
        if not isinstance(raw_interval, str):
            return "1d"

        key = raw_interval.strip()
        resolved = self._INTERVAL_ALIASES.get(key)
        if resolved is not None:
            return resolved

        resolved = self._INTERVAL_ALIASES.get(key.lower())
        if resolved is None:
            raise ValueError(f"unsupported ohlcv interval: {raw_interval}")
        return resolved

    def _resolve_trade_granularity(self, value: Any) -> str | None:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("granularity must be a string")

        key = value.strip().lower()
        if not key:
            return None

        resolved = self._TRADE_GRANULARITY_ALIASES.get(key)
        if resolved is None:
            raise ValueError(f"unsupported trades granularity: {value}")
        return resolved

    def _resolve_trade_source(self, value: Any) -> str:
        if value is None:
            return "auto"
        if not isinstance(value, str):
            raise ValueError("source must be a string")

        key = value.strip().lower()
        if not key:
            return "auto"

        resolved = self._TRADE_SOURCE_ALIASES.get(key)
        if resolved is None:
            raise ValueError(f"unsupported trades source: {value}")
        return resolved

    def _resolve_archive_market(self, value: Any) -> str:
        if value is None:
            return "spot"
        if not isinstance(value, str):
            raise ValueError("market must be a string")

        key = value.strip().lower()
        if not key:
            return "spot"

        resolved = self._ARCHIVE_MARKET_ALIASES.get(key)
        if resolved is None:
            raise ValueError(f"unsupported archive market: {value}")
        return resolved

    def _resolve_trade_price_mode(self, value: Any) -> str:
        if value is None:
            return "last"
        if not isinstance(value, str):
            raise ValueError("price_mode must be a string")

        mode = value.strip().lower()
        if mode not in self._TRADE_PRICE_MODES:
            raise ValueError(f"unsupported trades price_mode: {value}")
        return mode

    def _ensure_exchange(self, exchange: str) -> None:
        if exchange.lower() not in self._supported_exchanges:
            raise ValueError(f"unsupported exchange for {self.channel_id}: {exchange}")

    def _to_exchange_symbol(self, symbol: str) -> str:
        if not isinstance(symbol, str):
            raise ValueError("symbol must be string")

        candidate = symbol.strip().upper()
        if not candidate:
            raise ValueError("symbol must not be empty")

        compacted = re.sub(r"[^A-Z0-9]", "", candidate)
        if not compacted:
            raise ValueError(f"invalid binance symbol: {symbol}")
        return compacted

    def _to_unified_symbol(self, symbol: str, exchange_symbol: str) -> str:
        raw = symbol.strip().upper()
        if "-" in raw and all(part for part in raw.split("-", 1)):
            return raw

        for quote in self._KNOWN_QUOTES:
            if exchange_symbol.endswith(quote) and len(exchange_symbol) > len(quote):
                base = exchange_symbol[: -len(quote)]
                return f"{base}-{quote}"
        return exchange_symbol

    def _to_float(self, value: Any, default: float | None = None) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    def _parse_optional_int(self, value: Any) -> int | None:
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def _parse_positive_int(self, value: Any, default: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return default
        return max(parsed, 1)

    def _parse_positive_float(self, value: Any, default: float) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return default
        return parsed if parsed > 0 else default

    def _parse_non_negative_float(self, value: Any, default: float) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return default
        return parsed if parsed >= 0 else default

    def _parse_bool(self, value: Any, *, default: bool) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            key = value.strip().lower()
            if key in {"1", "true", "yes", "y", "on"}:
                return True
            if key in {"0", "false", "no", "n", "off"}:
                return False
        return default
