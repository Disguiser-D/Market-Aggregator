from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from dataclasses import dataclass
from typing import Any

import aiohttp

from channels.base import ChannelStatus, RealtimeChannel
from core.models import TickerData


logger = logging.getLogger(__name__)


@dataclass(slots=True)
class SymbolTarget:
    exchange: str
    symbol: str
    secid: str


class EastMoneyRealtimeChannel(RealtimeChannel):
    DEFAULT_SSE_URL = "https://23.push2.eastmoney.com/api/qt/stock/sse"
    DEFAULT_FIELDS = (
        "f57,f58,f59,f43,f44,f45,f46,f60,f86,f169,f170,f19,f20,f39,f40,f47"
    )
    DEFAULT_UT = "fa5fd1943c7b386f172d6893dbfba10b"
    _SUPPORTED_DATA_TYPES = {"ticker"}
    _DEFAULT_HEADERS = {
        "Accept": "*/*",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
        "Referer": "https://quote.eastmoney.com/",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36"
        ),
    }

    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id=channel_id, config=config)

        configured_exchanges = config.get("exchanges")
        if isinstance(configured_exchanges, list):
            exchanges = [
                exchange.lower()
                for exchange in configured_exchanges
                if isinstance(exchange, str) and exchange.strip()
            ]
        else:
            exchanges = []
        self._supported_exchanges = exchanges or ["eastmoney"]

        self._sse_url = str(config.get("sse_url", self.DEFAULT_SSE_URL))
        self._fields = str(config.get("fields", self.DEFAULT_FIELDS))
        self._ut = str(config.get("ut", self.DEFAULT_UT))
        self._mpi = str(config.get("mpi", "1000"))
        self._invt = str(config.get("invt", "2"))
        self._fltt = str(config.get("fltt", "1"))
        self._dect = str(config.get("dect", "1"))
        self._wbp2u = str(config.get("wbp2u", "|0|0|0|web"))
        self._reconnect_interval = self._parse_non_negative_float(
            config.get("reconnect_interval", 1),
            default=1.0,
        )
        self._max_reconnect_interval = self._parse_non_negative_float(
            config.get("max_reconnect_interval", 60),
            default=60.0,
        )
        self._max_reconnect_failures = self._parse_non_negative_int(
            config.get("max_reconnect_failures", 0),
            default=0,
        )
        self._connect_timeout = self._parse_positive_float(
            config.get("connect_timeout", 10),
            default=10.0,
        )
        self._read_timeout = self._parse_positive_float(
            config.get("read_timeout", 40),
            default=40.0,
        )

        self._headers = dict(self._DEFAULT_HEADERS)
        extra_headers = config.get("headers")
        if isinstance(extra_headers, dict):
            for key, value in extra_headers.items():
                if isinstance(key, str) and isinstance(value, str):
                    self._headers[key] = value

        self._session: aiohttp.ClientSession | None = None
        self._stop_event = asyncio.Event()
        self._subscriptions: dict[str, SymbolTarget] = {}
        self._stream_tasks: dict[str, asyncio.Task[None]] = {}
        self._ticker_state: dict[tuple[str, str], dict[str, float]] = {}

    def get_supported_exchanges(self) -> list[str]:
        return list(self._supported_exchanges)

    async def connect(self) -> None:
        if self._session is not None and not self._session.closed:
            return

        self.status = ChannelStatus.CONNECTING
        self._stop_event = asyncio.Event()
        timeout = aiohttp.ClientTimeout(
            total=None,
            sock_connect=self._connect_timeout,
            sock_read=self._read_timeout,
        )
        self._session = aiohttp.ClientSession(headers=self._headers, timeout=timeout)
        self.status = ChannelStatus.CONNECTED

    async def disconnect(self) -> None:
        self._stop_event.set()
        await self._cancel_stream_tasks()

        session = self._session
        self._session = None
        if session is not None and not session.closed:
            await session.close()

        self._subscriptions.clear()
        self._ticker_state.clear()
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

        for raw_symbol in symbols:
            target = self._resolve_symbol_target(exchange, raw_symbol)
            self._subscriptions[target.secid] = target

        await self._refresh_stream_tasks()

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

        for raw_symbol in symbols:
            target = self._resolve_symbol_target(exchange, raw_symbol)
            self._subscriptions.pop(target.secid, None)
            self._ticker_state.pop((target.exchange, target.symbol), None)

        await self._refresh_stream_tasks()

    async def run(self) -> None:
        self._ensure_connected()

        while not self._stop_event.is_set():
            await self._refresh_stream_tasks()

            if not self._stream_tasks:
                await asyncio.sleep(0.2)
                continue

            done, _ = await asyncio.wait(
                list(self._stream_tasks.values()),
                timeout=0.5,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if not done:
                continue

            for task in done:
                secid = self._find_task_secid(task)
                if secid is not None:
                    self._stream_tasks.pop(secid, None)

                if task.cancelled():
                    continue

                task_exception = task.exception()
                if task_exception is not None and not isinstance(
                    task_exception,
                    asyncio.CancelledError,
                ):
                    logger.warning(
                        "eastmoney stream task failed channel=%s error=%s",
                        self.channel_id,
                        task_exception,
                    )

    async def _refresh_stream_tasks(self) -> None:
        running_secid_list = list(self._stream_tasks.keys())
        subscribed_secid_list = list(self._subscriptions.keys())

        for secid in running_secid_list:
            if secid in self._subscriptions:
                continue

            task = self._stream_tasks.pop(secid)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        for secid in subscribed_secid_list:
            task = self._stream_tasks.get(secid)
            if task is not None and not task.done():
                continue

            target = self._subscriptions.get(secid)
            if target is None:
                continue

            self._stream_tasks[secid] = asyncio.create_task(
                self._stream_symbol(target),
                name=f"{self.channel_id}:{secid}",
            )

    async def _cancel_stream_tasks(self) -> None:
        if not self._stream_tasks:
            return

        tasks = list(self._stream_tasks.values())
        self._stream_tasks.clear()

        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _stream_symbol(self, target: SymbolTarget) -> None:
        backoff = max(self._reconnect_interval, 0.0)
        consecutive_failures = 0

        while not self._stop_event.is_set() and target.secid in self._subscriptions:
            try:
                await self._consume_symbol_stream(target)
                consecutive_failures = 0
                backoff = max(self._reconnect_interval, 0.0)
                if not self._stop_event.is_set() and target.secid in self._subscriptions:
                    self.status = ChannelStatus.RECONNECTING
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(
                    "eastmoney stream error channel=%s secid=%s error=%s",
                    self.channel_id,
                    target.secid,
                    exc,
                )
                consecutive_failures += 1
                if self._max_reconnect_failures > 0 and consecutive_failures >= self._max_reconnect_failures:
                    self.status = ChannelStatus.ERROR
                    return
                self.status = ChannelStatus.RECONNECTING

            if self._stop_event.is_set() or target.secid not in self._subscriptions:
                break

            if backoff > 0:
                await asyncio.sleep(backoff)
                if self._max_reconnect_interval > 0:
                    backoff = min(backoff * 2, self._max_reconnect_interval)

    async def _consume_symbol_stream(self, target: SymbolTarget) -> None:
        session = self._ensure_session()
        params = self._build_params(target.secid)

        async with session.get(self._sse_url, params=params) as response:
            if response.status != 200:
                response_text = await response.text()
                raise RuntimeError(
                    f"eastmoney sse request failed: HTTP {response.status} {response_text}".strip()
                )

            self.status = ChannelStatus.CONNECTED

            while not self._stop_event.is_set() and target.secid in self._subscriptions:
                raw_line = await response.content.readline()
                if not raw_line:
                    return

                line = raw_line.decode("utf-8", errors="ignore").strip()
                if not line.startswith("data:"):
                    continue

                event = self._decode_event(line)
                if event is None:
                    continue

                market_data = self._normalize_event(event, target)
                if market_data is None:
                    continue

                await self.emit_data(market_data)

    def _decode_event(self, line: str) -> dict[str, Any] | None:
        payload_text = line[5:].strip()
        if not payload_text:
            return None

        try:
            payload = json.loads(payload_text)
        except json.JSONDecodeError:
            logger.warning("invalid json from eastmoney channel")
            return None

        if not isinstance(payload, dict):
            return None
        return payload

    def _normalize_event(self, payload: dict[str, Any], fallback: SymbolTarget) -> TickerData | None:
        data = payload.get("data")
        if not isinstance(data, dict):
            return None

        raw_symbol = data.get("f57")
        if isinstance(raw_symbol, str):
            symbol = self._normalize_symbol(raw_symbol)
        else:
            symbol = fallback.symbol

        state_key = (fallback.exchange, symbol)
        state = self._ticker_state.setdefault(state_key, {})

        scale = self._resolve_scale(data.get("f59"), state)
        state["scale"] = float(scale)

        self._update_price_field(state, "last_price", data.get("f43"), scale)
        self._update_price_field(state, "bid_price", data.get("f19"), scale)
        self._update_price_field(state, "ask_price", data.get("f39"), scale)
        self._update_price_field(state, "high_24h", data.get("f44"), scale)
        self._update_price_field(state, "low_24h", data.get("f45"), scale)

        volume = self._to_float(data.get("f47"))
        if volume is not None:
            state["volume_24h"] = volume

        bid_size = self._to_float(data.get("f20"))
        if bid_size is not None:
            state["bid_size"] = bid_size

        ask_size = self._to_float(data.get("f40"))
        if ask_size is not None:
            state["ask_size"] = ask_size

        change_pct = self._parse_change_pct(data.get("f170"))
        if change_pct is not None:
            state["change_pct_24h"] = change_pct

        if "change_pct_24h" not in state:
            previous_close = self._to_price(data.get("f60"), scale)
            last_price = state.get("last_price")
            if previous_close not in (None, 0) and last_price is not None:
                state["change_pct_24h"] = (last_price - previous_close) / previous_close * 100

        required = ("last_price", "high_24h", "low_24h", "volume_24h", "change_pct_24h")
        if not all(field in state for field in required):
            return None

        last_price = state["last_price"]
        bid_price = state.get("bid_price", last_price)
        ask_price = state.get("ask_price", last_price)
        bid_size = state.get("bid_size", 0.0)
        ask_size = state.get("ask_size", 0.0)

        received_at = time.time() * 1000
        timestamp = self._resolve_timestamp(data.get("f86"), fallback=received_at)
        state["timestamp"] = timestamp

        return TickerData(
            exchange=fallback.exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=timestamp,
            received_at=received_at,
            last_price=last_price,
            bid_price=bid_price,
            ask_price=ask_price,
            bid_size=bid_size,
            ask_size=ask_size,
            volume_24h=state["volume_24h"],
            high_24h=state["high_24h"],
            low_24h=state["low_24h"],
            change_pct_24h=state["change_pct_24h"],
        )

    def _build_params(self, secid: str) -> dict[str, str]:
        return {
            "fields": self._fields,
            "mpi": self._mpi,
            "invt": self._invt,
            "fltt": self._fltt,
            "secid": secid,
            "ut": self._ut,
            "dect": self._dect,
            "wbp2u": self._wbp2u,
        }

    def _resolve_symbol_target(self, exchange: str, raw_symbol: str) -> SymbolTarget:
        if not isinstance(raw_symbol, str):
            raise ValueError("symbol must be string")

        candidate = raw_symbol.strip().upper()
        if not candidate:
            raise ValueError("symbol must not be empty")

        secid_match = re.fullmatch(r"([01])\.(\d{6})", candidate)
        if secid_match:
            market = int(secid_match.group(1))
            code = secid_match.group(2)
            return SymbolTarget(exchange=exchange.lower(), symbol=code, secid=f"{market}.{code}")

        compacted = re.sub(r"[^A-Z0-9]", "", candidate)

        code: str | None = None
        market: int | None = None
        prefix_match = re.fullmatch(r"(SH|SZ|BJ)(\d{6})", compacted)
        suffix_match = re.fullmatch(r"(\d{6})(SH|SZ|BJ)", compacted)
        if prefix_match:
            market_prefix = prefix_match.group(1)
            code = prefix_match.group(2)
            market = 1 if market_prefix == "SH" else 0
        elif suffix_match:
            code = suffix_match.group(1)
            market = 1 if suffix_match.group(2) == "SH" else 0
        elif re.fullmatch(r"\d{6}", compacted):
            code = compacted
            market = 1 if code.startswith(("5", "6", "9")) else 0

        if code is None or market is None:
            raise ValueError(f"invalid eastmoney symbol: {raw_symbol}")

        return SymbolTarget(exchange=exchange.lower(), symbol=code, secid=f"{market}.{code}")

    def _normalize_symbol(self, raw_symbol: str) -> str:
        compacted = re.sub(r"[^A-Z0-9]", "", raw_symbol.upper())
        if re.fullmatch(r"\d{6}", compacted):
            return compacted

        prefixed = re.fullmatch(r"(SH|SZ|BJ)(\d{6})", compacted)
        if prefixed:
            return prefixed.group(2)

        suffixed = re.fullmatch(r"(\d{6})(SH|SZ|BJ)", compacted)
        if suffixed:
            return suffixed.group(1)

        return raw_symbol

    def _supports_ticker(self, data_types: list[str]) -> bool:
        return any(
            isinstance(data_type, str) and data_type.lower() in self._SUPPORTED_DATA_TYPES
            for data_type in data_types
        )

    def _ensure_exchange(self, exchange: str) -> None:
        if exchange.lower() not in self._supported_exchanges:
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
            target = self._resolve_symbol_target(normalized_exchange, symbol)
            normalized_symbols.append(target.symbol)

        if not isinstance(data_types, list) or not data_types:
            raise ValueError("data_types must be a non-empty list[str]")

        normalized_data_types: list[str] = []
        for data_type in data_types:
            if not isinstance(data_type, str):
                raise ValueError("data_types must be a non-empty list[str]")
            normalized_type = data_type.strip().lower()
            if not normalized_type:
                raise ValueError("data_types must be a non-empty list[str]")
            if normalized_type in self._SUPPORTED_DATA_TYPES:
                normalized_data_types.append(normalized_type)

        return normalized_exchange, sorted(set(normalized_symbols)), sorted(set(normalized_data_types))

    def _ensure_connected(self) -> None:
        if self._session is None or self._session.closed:
            raise RuntimeError("eastmoney session is not connected")

    def _ensure_session(self) -> aiohttp.ClientSession:
        self._ensure_connected()
        assert self._session is not None
        return self._session

    def _find_task_secid(self, target_task: asyncio.Task[None]) -> str | None:
        for secid, task in self._stream_tasks.items():
            if task is target_task:
                return secid
        return None

    def _resolve_scale(self, value: Any, state: dict[str, float]) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            cached = state.get("scale")
            if cached is not None:
                return max(int(cached), 0)
            return 2
        return max(parsed, 0)

    def _update_price_field(
        self,
        state: dict[str, float],
        field_name: str,
        raw_value: Any,
        scale: int,
    ) -> None:
        parsed = self._to_price(raw_value, scale)
        if parsed is None:
            return
        state[field_name] = parsed

    def _parse_change_pct(self, raw_value: Any) -> float | None:
        parsed = self._to_float(raw_value)
        if parsed is None:
            return None
        return parsed / 100.0

    def _resolve_timestamp(self, raw_value: Any, fallback: float) -> float:
        parsed = self._to_float(raw_value)
        if parsed is None:
            return fallback
        return parsed * 1000.0 if parsed < 100_000_000_000 else parsed

    def _to_price(self, value: Any, scale: int) -> float | None:
        parsed = self._to_float(value)
        if parsed is None:
            return None

        factor = 10**scale
        if factor <= 0:
            return parsed
        return parsed / factor

    def _to_float(self, value: Any) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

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

    def _parse_non_negative_int(self, value: Any, default: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return default
        return parsed if parsed >= 0 else default
