from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from collections.abc import Iterable
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed

from channels.base import ChannelStatus, RealtimeChannel
from core.models import MarketData, TickerData


logger = logging.getLogger(__name__)


class BinanceRealtimeChannel(RealtimeChannel):
    DEFAULT_WS_URL = "wss://stream.binance.com:9443/ws"
    _BOOK_TICKER_STREAM_SUFFIX = "@bookTicker"
    _TICKER_24H_STREAM_SUFFIX = "@ticker"
    _SUPPORTED_DATA_TYPES = {"ticker"}
    _REQUIRED_TICKER_FIELDS = (
        "last_price",
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "volume_24h",
        "high_24h",
        "low_24h",
        "change_pct_24h",
    )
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
        self._ws: Any | None = None
        self._request_id = 0
        self._subscriptions: set[str] = set()
        self._symbol_map: dict[str, str] = {}
        self._ticker_state: dict[str, dict[str, float]] = {}

    def get_supported_exchanges(self) -> list[str]:
        return ["binance"]

    async def connect(self) -> None:
        if self._ws is not None:
            return

        self.status = ChannelStatus.CONNECTING
        ws_url = self.config.get("ws_url", self.DEFAULT_WS_URL)
        heartbeat_interval = self._parse_heartbeat_interval(
            self.config.get("heartbeat_interval", 20)
        )

        self._ws = await websockets.connect(ws_url, ping_interval=heartbeat_interval)
        self.status = ChannelStatus.CONNECTED

    async def disconnect(self) -> None:
        ws = self._ws
        self._ws = None
        self._subscriptions.clear()
        self._symbol_map.clear()
        self._ticker_state.clear()

        if ws is not None:
            await ws.close()

        self.status = ChannelStatus.DISCONNECTED

    async def subscribe(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> None:
        exchange, symbols, data_types = self.validate_subscription(exchange, symbols, data_types)
        self._ensure_connected()

        if not self._supports_ticker(data_types):
            return

        streams_to_add: list[str] = []
        for symbol in symbols:
            exchange_symbol = self._to_exchange_symbol(symbol)
            self._symbol_map[exchange_symbol] = symbol

            for stream in self._build_ticker_streams(exchange_symbol):
                if stream in self._subscriptions:
                    continue

                self._subscriptions.add(stream)
                streams_to_add.append(stream)

        if streams_to_add:
            await self._send_control_message("SUBSCRIBE", streams_to_add)

    async def unsubscribe(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> None:
        exchange, symbols, data_types = self.validate_subscription(exchange, symbols, data_types)
        self._ensure_connected()

        if not self._supports_ticker(data_types):
            return

        streams_to_remove: list[str] = []
        for symbol in symbols:
            exchange_symbol = self._to_exchange_symbol(symbol)
            for stream in self._build_ticker_streams(exchange_symbol):
                if stream not in self._subscriptions:
                    continue

                self._subscriptions.remove(stream)
                streams_to_remove.append(stream)

            prefix = f"{exchange_symbol.lower()}@"
            if not any(active_stream.startswith(prefix) for active_stream in self._subscriptions):
                mapped_symbol = self._symbol_map.pop(exchange_symbol, None)
                unified_symbol = mapped_symbol or self._guess_unified_symbol(exchange_symbol)
                if unified_symbol is not None:
                    self._ticker_state.pop(unified_symbol, None)

        if streams_to_remove:
            await self._send_control_message("UNSUBSCRIBE", streams_to_remove)

    async def run(self) -> None:
        self._ensure_connected()

        while True:
            try:
                raw_message = await self._ws.recv()
            except asyncio.CancelledError:
                raise
            except ConnectionClosed:
                self.status = ChannelStatus.DISCONNECTED
                raise

            decoded_message = self._decode_message(raw_message)
            if decoded_message is None:
                continue

            market_data = self._normalize_message(decoded_message)
            if market_data is None:
                continue

            await self.emit_data(market_data)

    def _decode_message(self, raw_message: str | bytes) -> dict[str, Any] | None:
        if isinstance(raw_message, bytes):
            raw_message = raw_message.decode("utf-8")

        if not isinstance(raw_message, str):
            return None

        try:
            payload = json.loads(raw_message)
        except json.JSONDecodeError:
            logger.warning("invalid json from binance channel")
            return None

        if not isinstance(payload, dict):
            return None

        data = payload.get("data")
        if isinstance(data, dict):
            return data

        return payload

    def _normalize_message(self, payload: dict[str, Any]) -> MarketData | None:
        if "result" in payload:
            return None

        event_type = payload.get("e")
        if event_type == "24hrTicker":
            return self._normalize_24h_ticker(payload)
        if event_type == "bookTicker":
            return self._normalize_book_ticker(payload)
        if event_type == "avgPrice":
            return self._normalize_avg_price(payload)
        return None

    def _normalize_24h_ticker(self, payload: dict[str, Any]) -> MarketData | None:
        exchange_symbol = payload.get("s")
        if not isinstance(exchange_symbol, str):
            return None

        symbol = self._to_unified_symbol(exchange_symbol)
        if symbol is None:
            return None

        parsed_fields = {
            "last_price": self._to_float(payload.get("c")),
            "bid_price": self._to_float(payload.get("b")),
            "ask_price": self._to_float(payload.get("a")),
            "bid_size": self._to_float(payload.get("B")),
            "ask_size": self._to_float(payload.get("A")),
            "volume_24h": self._to_float(payload.get("v")),
            "high_24h": self._to_float(payload.get("h")),
            "low_24h": self._to_float(payload.get("l")),
            "change_pct_24h": self._to_float(payload.get("P")),
        }
        if any(value is None for value in parsed_fields.values()):
            return None

        received_at = time.time() * 1000
        parsed_fields["timestamp"] = self._pick_timestamp(payload, received_at)
        state = self._ticker_state.setdefault(symbol, {})
        state.update(parsed_fields)
        return self._build_ticker_from_state(symbol, received_at)

    def _normalize_book_ticker(self, payload: dict[str, Any]) -> MarketData | None:
        exchange_symbol = payload.get("s")
        if not isinstance(exchange_symbol, str):
            return None

        symbol = self._to_unified_symbol(exchange_symbol)
        if symbol is None:
            return None

        bid_price = self._to_float(payload.get("b"))
        ask_price = self._to_float(payload.get("a"))
        bid_size = self._to_float(payload.get("B"))
        ask_size = self._to_float(payload.get("A"))
        if None in {bid_price, ask_price, bid_size, ask_size}:
            return None

        received_at = time.time() * 1000
        state = self._ticker_state.setdefault(symbol, {})
        state.update(
            {
                "bid_price": bid_price,
                "ask_price": ask_price,
                "bid_size": bid_size,
                "ask_size": ask_size,
                "timestamp": self._pick_timestamp(payload, received_at),
            }
        )
        return self._build_ticker_from_state(symbol, received_at)

    def _normalize_avg_price(self, payload: dict[str, Any]) -> MarketData | None:
        exchange_symbol = payload.get("s")
        weighted_price = self._to_float(payload.get("w"))
        if not isinstance(exchange_symbol, str) or weighted_price is None:
            return None

        symbol = self._to_unified_symbol(exchange_symbol)
        if symbol is None:
            return None

        state = self._ticker_state.get(symbol)
        if state is None:
            return None

        received_at = time.time() * 1000
        state.update(
            {
                "last_price": weighted_price,
                "timestamp": self._pick_timestamp(payload, received_at),
            }
        )
        return self._build_ticker_from_state(symbol, received_at)

    def _pick_timestamp(self, payload: dict[str, Any], fallback: float) -> float:
        for key in ("T", "E"):
            value = payload.get(key)
            if isinstance(value, (int, float)):
                return float(value)
        return fallback

    def _supports_ticker(self, data_types: Iterable[str]) -> bool:
        return any(
            isinstance(data_type, str) and data_type.lower() in self._SUPPORTED_DATA_TYPES
            for data_type in data_types
        )

    def _build_ticker_streams(self, exchange_symbol: str) -> list[str]:
        normalized = exchange_symbol.lower()
        return [
            f"{normalized}{self._BOOK_TICKER_STREAM_SUFFIX}",
            f"{normalized}{self._TICKER_24H_STREAM_SUFFIX}",
        ]

    def _build_ticker_from_state(self, symbol: str, received_at: float) -> TickerData | None:
        state = self._ticker_state.get(symbol)
        if state is None:
            return None

        if not all(field in state for field in self._REQUIRED_TICKER_FIELDS):
            return None

        timestamp = state.get("timestamp", received_at)
        return TickerData(
            exchange="binance",
            symbol=symbol,
            channel=self.channel_id,
            timestamp=timestamp,
            received_at=received_at,
            last_price=state["last_price"],
            bid_price=state["bid_price"],
            ask_price=state["ask_price"],
            bid_size=state["bid_size"],
            ask_size=state["ask_size"],
            volume_24h=state["volume_24h"],
            high_24h=state["high_24h"],
            low_24h=state["low_24h"],
            change_pct_24h=state["change_pct_24h"],
        )

    async def _send_control_message(self, method: str, streams: list[str]) -> None:
        if self._ws is None:
            raise RuntimeError("websocket is not connected")

        self._request_id += 1
        message = {
            "method": method,
            "params": sorted(streams),
            "id": self._request_id,
        }
        await self._ws.send(json.dumps(message))

    def _to_exchange_symbol(self, symbol: str) -> str:
        return symbol.replace("-", "").upper()

    def _to_float(self, value: Any) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def _to_unified_symbol(self, exchange_symbol: str) -> str | None:
        normalized_symbol = exchange_symbol.upper()
        mapped_symbol = self._symbol_map.get(normalized_symbol)
        if mapped_symbol:
            return mapped_symbol

        symbol = self._guess_unified_symbol(normalized_symbol)
        if symbol is not None:
            self._symbol_map[normalized_symbol] = symbol
        return symbol

    def _guess_unified_symbol(self, normalized_symbol: str) -> str | None:
        for quote in self._KNOWN_QUOTES:
            if normalized_symbol.endswith(quote) and len(normalized_symbol) > len(quote):
                base = normalized_symbol[: -len(quote)]
                return f"{base}-{quote}"

        return None

    def _ensure_connected(self) -> None:
        if self._ws is None:
            raise RuntimeError("websocket is not connected")

    def _ensure_exchange(self, exchange: str) -> None:
        if exchange.lower() != "binance":
            raise ValueError(f"unsupported exchange for {self.channel_id}: {exchange}")

    def validate_subscription(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> tuple[str, list[str], list[str]]:
        normalized_exchange = exchange.strip().lower()
        self._ensure_exchange(normalized_exchange)

        if not isinstance(symbols, list) or not symbols:
            raise ValueError("symbols must be a non-empty list[str]")

        normalized_symbols: list[str] = []
        for symbol in symbols:
            if not isinstance(symbol, str):
                raise ValueError("symbols must be a non-empty list[str]")

            candidate = symbol.strip().upper()
            if not candidate:
                raise ValueError(f"invalid binance symbol: {symbol}")

            exchange_symbol = re.sub(r"[^A-Z0-9]", "", candidate)
            if not exchange_symbol:
                raise ValueError(f"invalid binance symbol: {symbol}")
            normalized_symbols.append(self._to_unified_symbol(exchange_symbol) or candidate)

        if not isinstance(data_types, list) or not data_types:
            raise ValueError("data_types must be a non-empty list[str]")

        normalized_data_types = []
        for data_type in data_types:
            if not isinstance(data_type, str):
                raise ValueError("data_types must be a non-empty list[str]")
            normalized_type = data_type.strip().lower()
            if not normalized_type:
                raise ValueError("data_types must be a non-empty list[str]")
            if normalized_type in self._SUPPORTED_DATA_TYPES:
                normalized_data_types.append(normalized_type)

        return normalized_exchange, sorted(set(normalized_symbols)), sorted(set(normalized_data_types))

    def _parse_heartbeat_interval(self, value: Any) -> float | None:
        if value in (None, 0):
            return None

        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return 20.0

        return max(parsed, 1.0)
