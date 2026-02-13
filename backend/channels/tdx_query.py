from __future__ import annotations

import asyncio
import re
import time
from datetime import datetime
from typing import Any

import aiohttp

from channels.base import ChannelStatus, QueryChannel
from core.models import MarketData, OHLCVData, OrderBookData, TickerData, TradeData


class TDXQueryChannel(QueryChannel):
    DEFAULT_BASE_URL = "http://127.0.0.1:8080"
    _SUPPORTED_DATA_TYPES = {"ticker", "ohlcv", "orderbook", "trades"}
    _INTERVAL_ALIASES = {
        "1m": "1m",
        "minute1": "1m",
        "5m": "5m",
        "minute5": "5m",
        "15m": "15m",
        "minute15": "15m",
        "30m": "30m",
        "minute30": "30m",
        "60m": "1h",
        "1h": "1h",
        "hour": "1h",
        "1d": "1d",
        "day": "1d",
        "1w": "1w",
        "week": "1w",
        "1mo": "1M",
        "1mth": "1M",
        "month": "1M",
        "1M": "1M",
    }
    _INTERVAL_TO_TDX_TYPE = {
        "1m": "minute1",
        "5m": "minute5",
        "15m": "minute15",
        "30m": "minute30",
        "1h": "hour",
        "1d": "day",
        "1w": "week",
        "1M": "month",
    }
    _INTERVAL_MS = {
        "1m": 60_000,
        "5m": 300_000,
        "15m": 900_000,
        "30m": 1_800_000,
        "1h": 3_600_000,
        "1d": 86_400_000,
        "1w": 604_800_000,
        "1M": 2_592_000_000,
    }

    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id=channel_id, config=config)
        self._base_url = str(config.get("base_url", self.DEFAULT_BASE_URL)).rstrip("/")
        self._timeout = self._parse_positive_float(config.get("timeout", 10), default=10.0)
        self._max_retries = self._parse_positive_int(config.get("max_retries", 3), default=3)
        self._retry_interval = self._parse_non_negative_float(
            config.get("retry_interval", 1),
            default=1.0,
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
        self._supported_exchanges = exchanges or ["tdx"]

        self._session: aiohttp.ClientSession | None = None

    def get_supported_exchanges(self) -> list[str]:
        return list(self._supported_exchanges)

    async def close(self) -> None:
        session = self._session
        self._session = None
        if session is not None and not session.closed:
            await session.close()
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

        if normalized_data_type == "ticker":
            payload = await self._request_json("/api/quote", {"code": normalized_symbol})
            quote = self._extract_quote(payload, normalized_symbol)
            return self._build_ticker_data(normalized_exchange, normalized_symbol, quote)

        if normalized_data_type == "orderbook":
            payload = await self._request_json("/api/quote", {"code": normalized_symbol})
            quote = self._extract_quote(payload, normalized_symbol)
            return self._build_orderbook_data(
                normalized_exchange,
                normalized_symbol,
                quote,
                normalized_params,
            )

        if normalized_data_type == "ohlcv":
            interval = self._resolve_interval(normalized_params)
            tdx_type = self._INTERVAL_TO_TDX_TYPE[interval]
            payload = await self._request_json(
                "/api/kline",
                {"code": normalized_symbol, "type": tdx_type},
            )
            latest = self._extract_latest_kline(payload)
            return self._build_ohlcv_data(normalized_exchange, normalized_symbol, interval, latest)

        payload = await self._request_json(
            "/api/trade",
            self._build_trade_params(normalized_symbol, normalized_params),
        )
        return self._build_trade_data(normalized_exchange, normalized_symbol, payload, normalized_params)

    def validate_query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[str, str, str, dict[str, Any]]:
        normalized_exchange = exchange.strip().lower()
        self._ensure_exchange(normalized_exchange)
        normalized_symbol = self._normalize_symbol(symbol)

        normalized_data_type = data_type.lower().strip()
        if normalized_data_type not in self._SUPPORTED_DATA_TYPES:
            raise ValueError(f"unsupported data_type for {self.channel_id}: {data_type}")

        normalized_params = params or {}
        if not isinstance(normalized_params, dict):
            raise ValueError("params must be a dict")

        if normalized_data_type == "orderbook":
            self._parse_positive_int(normalized_params.get("depth"), default=5)
        elif normalized_data_type == "ohlcv":
            self._resolve_interval(normalized_params)
        elif normalized_data_type == "trades":
            self._parse_positive_int(normalized_params.get("limit"), default=100)

        return normalized_exchange, normalized_symbol, normalized_data_type, normalized_params

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def _request_json(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        url = f"{self._base_url}{path}"
        last_error: Exception | None = None

        for attempt in range(self._max_retries):
            try:
                session = await self._ensure_session()
                async with session.get(url, params=params, timeout=self._timeout) as response:
                    if response.status != 200:
                        response_text = await response.text()
                        raise RuntimeError(
                            f"tdx api request failed: HTTP {response.status} {response_text}".strip()
                        )

                    payload = await response.json(content_type=None)
                    if not isinstance(payload, dict):
                        raise RuntimeError("tdx api response must be a dict")

                    if payload.get("code") != 0:
                        message = payload.get("message")
                        raise RuntimeError(f"tdx api error: {message}")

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
            raise RuntimeError("tdx api request failed")
        raise RuntimeError(str(last_error)) from last_error

    def _extract_quote(self, payload: dict[str, Any], symbol: str) -> dict[str, Any]:
        data = payload.get("data")
        if not isinstance(data, list) or not data:
            raise RuntimeError("tdx quote response is empty")

        for item in data:
            if not isinstance(item, dict):
                continue
            if str(item.get("Code", "")).strip() == symbol:
                return item

        first_item = data[0]
        if not isinstance(first_item, dict):
            raise RuntimeError("tdx quote item is invalid")
        return first_item

    def _extract_latest_kline(self, payload: dict[str, Any]) -> dict[str, Any]:
        data = payload.get("data")
        if not isinstance(data, dict):
            raise RuntimeError("tdx kline response is invalid")

        candles = data.get("List")
        if not isinstance(candles, list) or not candles:
            raise RuntimeError("tdx kline list is empty")

        latest_candle: dict[str, Any] | None = None
        latest_ts = -1.0
        for item in candles:
            if not isinstance(item, dict):
                continue

            ts = self._parse_timestamp_ms(item.get("Time"))
            if ts is None:
                if latest_candle is None:
                    latest_candle = item
                continue

            if ts > latest_ts:
                latest_ts = ts
                latest_candle = item

        if latest_candle is None:
            raise RuntimeError("tdx kline item is invalid")
        return latest_candle

    def _build_ticker_data(self, exchange: str, symbol: str, quote: dict[str, Any]) -> TickerData:
        now_ms = time.time() * 1000
        timestamp = self._parse_quote_timestamp(quote, fallback=now_ms)

        kline_payload = quote.get("K") if isinstance(quote.get("K"), dict) else {}
        last_price = self._to_price(kline_payload.get("Close"), 0.0)
        bid_price = self._to_price(self._first_level_value(quote.get("BuyLevel"), "Price"), last_price)
        ask_price = self._to_price(self._first_level_value(quote.get("SellLevel"), "Price"), last_price)
        high_24h = self._to_price(kline_payload.get("High"), last_price)
        low_24h = self._to_price(kline_payload.get("Low"), last_price)
        previous_close = self._to_price(kline_payload.get("Last"), 0.0)

        if previous_close > 0:
            change_pct_24h = (last_price - previous_close) / previous_close * 100
        else:
            change_pct_24h = 0.0

        return TickerData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=timestamp,
            received_at=now_ms,
            last_price=last_price,
            bid_price=bid_price,
            ask_price=ask_price,
            bid_size=self._to_float(self._first_level_value(quote.get("BuyLevel"), "Number"), 0.0),
            ask_size=self._to_float(self._first_level_value(quote.get("SellLevel"), "Number"), 0.0),
            volume_24h=self._to_float(quote.get("TotalHand"), 0.0),
            high_24h=high_24h,
            low_24h=low_24h,
            change_pct_24h=change_pct_24h,
        )

    def _build_orderbook_data(
        self,
        exchange: str,
        symbol: str,
        quote: dict[str, Any],
        params: dict[str, Any],
    ) -> OrderBookData:
        now_ms = time.time() * 1000
        timestamp = self._parse_quote_timestamp(quote, fallback=now_ms)
        requested_depth = self._parse_positive_int(params.get("depth"), default=5)

        bids = self._normalize_book_levels(quote.get("BuyLevel"), requested_depth, is_bid=True)
        asks = self._normalize_book_levels(quote.get("SellLevel"), requested_depth, is_bid=False)

        return OrderBookData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=timestamp,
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
        kline: dict[str, Any],
    ) -> OHLCVData:
        now_ms = time.time() * 1000
        open_time = self._parse_timestamp_ms(kline.get("Time"))
        if open_time is None:
            open_time = now_ms

        interval_ms = self._INTERVAL_MS.get(interval, 86_400_000)
        close_time = open_time + interval_ms - 1

        return OHLCVData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=close_time,
            received_at=now_ms,
            interval=interval,
            open=self._to_price(kline.get("Open"), 0.0),
            high=self._to_price(kline.get("High"), 0.0),
            low=self._to_price(kline.get("Low"), 0.0),
            close=self._to_price(kline.get("Close"), 0.0),
            volume=self._to_float(kline.get("Volume"), 0.0),
            open_time=open_time,
            close_time=close_time,
        )

    def _build_trade_data(
        self,
        exchange: str,
        symbol: str,
        payload: dict[str, Any],
        params: dict[str, Any],
    ) -> TradeData:
        now_ms = time.time() * 1000

        data = payload.get("data")
        if not isinstance(data, dict):
            raise RuntimeError("tdx trade response is invalid")

        trade_list = data.get("List")
        if not isinstance(trade_list, list):
            raise RuntimeError("tdx trade list is invalid")

        limit = self._parse_positive_int(params.get("limit"), default=100)
        normalized_trades: list[dict[str, Any]] = []

        for index, item in enumerate(trade_list[:limit]):
            if not isinstance(item, dict):
                continue

            trade_ts = self._parse_timestamp_ms(item.get("Time"))
            if trade_ts is None:
                trade_ts = now_ms

            status = item.get("Status")
            side = "buy" if status == 0 else "sell"
            normalized_trades.append(
                {
                    "id": f"{symbol}-{int(trade_ts)}-{index}",
                    "price": self._to_price(item.get("Price"), 0.0),
                    "size": self._to_float(item.get("Volume"), 0.0),
                    "side": side,
                    "timestamp": trade_ts,
                }
            )

        latest_trade_ts = normalized_trades[0]["timestamp"] if normalized_trades else now_ms
        return TradeData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=latest_trade_ts,
            received_at=now_ms,
            trades=normalized_trades,
        )

    def _build_trade_params(self, symbol: str, params: dict[str, Any]) -> dict[str, Any]:
        request_params: dict[str, Any] = {"code": symbol}
        date = params.get("date")
        if isinstance(date, str) and date.strip():
            request_params["date"] = date.strip()
        return request_params

    def _resolve_interval(self, params: dict[str, Any]) -> str:
        raw_interval = params.get("interval") or params.get("type") or "1d"
        if not isinstance(raw_interval, str):
            return "1d"

        key = raw_interval.strip()
        canonical = self._INTERVAL_ALIASES.get(key)
        if canonical is not None:
            return canonical

        canonical = self._INTERVAL_ALIASES.get(key.lower())
        if canonical is None:
            raise ValueError(f"unsupported ohlcv interval: {raw_interval}")
        return canonical

    def _ensure_exchange(self, exchange: str) -> None:
        if exchange.lower() not in self._supported_exchanges:
            raise ValueError(f"unsupported exchange for {self.channel_id}: {exchange}")

    def _normalize_symbol(self, symbol: str) -> str:
        if not isinstance(symbol, str):
            raise ValueError("symbol must be string")

        candidate = symbol.strip().upper()
        if re.fullmatch(r"\d{6}", candidate):
            return candidate

        compacted = re.sub(r"[^A-Z0-9]", "", candidate)
        if re.fullmatch(r"(SH|SZ|BJ)\d{6}", compacted):
            return compacted[-6:]
        if re.fullmatch(r"\d{6}(SH|SZ|BJ)", compacted):
            return compacted[:6]

        raise ValueError(f"invalid tdx symbol: {symbol}")

    def _normalize_book_levels(
        self,
        levels: Any,
        depth: int,
        is_bid: bool,
    ) -> list[list[float]]:
        if not isinstance(levels, list):
            return []

        normalized: list[list[float]] = []
        for item in levels:
            if not isinstance(item, dict):
                continue

            price = self._to_price(item.get("Price"), default=None)
            size = self._to_float(item.get("Number"), default=None)
            if price is None or size is None:
                continue
            normalized.append([price, size])

        if is_bid:
            normalized.sort(key=lambda row: row[0], reverse=True)
        else:
            normalized.sort(key=lambda row: row[0])
        return normalized[:depth]

    def _parse_quote_timestamp(self, quote: dict[str, Any], fallback: float) -> float:
        server_time = quote.get("ServerTime")
        parsed = self._parse_timestamp_ms(server_time)
        if parsed is None:
            return fallback
        return parsed

    def _parse_timestamp_ms(self, value: Any) -> float | None:
        if isinstance(value, (int, float)):
            parsed = float(value)
            return parsed * 1000 if parsed < 100_000_000_000 else parsed

        if not isinstance(value, str):
            return None

        stripped = value.strip()
        if not stripped:
            return None

        try:
            parsed_numeric = float(stripped)
        except ValueError:
            parsed_numeric = None

        if parsed_numeric is not None:
            return parsed_numeric * 1000 if parsed_numeric < 100_000_000_000 else parsed_numeric

        try:
            dt = datetime.fromisoformat(stripped.replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.timestamp() * 1000

    def _first_level_value(self, levels: Any, field: str) -> Any:
        if not isinstance(levels, list) or not levels:
            return None

        first_level = levels[0]
        if not isinstance(first_level, dict):
            return None
        return first_level.get(field)

    def _to_price(self, value: Any, default: float | None) -> float | None:
        parsed = self._to_float(value, default=None)
        if parsed is None:
            return default
        return parsed / 1000.0

    def _to_float(self, value: Any, default: float | None) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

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
