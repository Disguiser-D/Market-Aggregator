from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import aiohttp

from channels.base import ChannelStatus, QueryChannel
from core.models import MarketData, TradeData


class PolymarketQueryChannel(QueryChannel):
    DEFAULT_CLOB_BASE_URL = "https://clob.polymarket.com"
    DEFAULT_DATA_API_BASE_URL = "https://data-api.polymarket.com"
    DEFAULT_GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
    _SUPPORTED_DATA_TYPES = {"trades"}
    _TRADE_GRANULARITY_ALIASES = {
        "1s": "1s",
        "1sec": "1s",
        "1second": "1s",
        "sec": "1s",
        "second": "1s",
    }
    _TRADE_SOURCE_ALIASES = {
        "auto": "auto",
        "clob": "clob",
        "graph": "graph",
        "data_api": "data_api",
    }
    _TRADE_PRICE_MODES = {"last", "vwap"}
    _REQUEST_METHOD_ALIASES = {
        "get": "get",
        "post": "post",
    }

    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id=channel_id, config=config)
        self._timeout = self._parse_positive_float(config.get("timeout", 15), default=15.0)
        self._max_retries = self._parse_positive_int(config.get("max_retries", 3), default=3)
        self._retry_interval = self._parse_non_negative_float(
            config.get("retry_interval", 1),
            default=1.0,
        )

        self._clob_base_url = str(config.get("clob_base_url", self.DEFAULT_CLOB_BASE_URL)).rstrip("/")
        self._clob_api_key = str(config.get("clob_api_key", "")).strip()
        self._clob_page_limit = self._parse_positive_int(config.get("clob_page_limit", 100), default=100)
        self._clob_max_pages = self._parse_positive_int(config.get("clob_max_pages", 5000), default=5000)
        self._clob_sleep_seconds = self._parse_non_negative_float(
            config.get("clob_sleep_seconds", 0.2),
            default=0.2,
        )
        self._clob_cursor_param = str(config.get("clob_cursor_param", "after")).strip() or "after"

        self._data_api_base_url = str(
            config.get("data_api_base_url", self.DEFAULT_DATA_API_BASE_URL)
        ).rstrip("/")
        self._data_api_page_limit = self._parse_positive_int(
            config.get("data_api_page_limit", 500),
            default=500,
        )
        self._data_api_max_pages = self._parse_positive_int(
            config.get("data_api_max_pages", 1000),
            default=1000,
        )

        self._gamma_base_url = str(config.get("gamma_base_url", self.DEFAULT_GAMMA_BASE_URL)).rstrip("/")

        self._graph_url = str(config.get("graph_url", "")).strip()
        self._graph_api_key = str(config.get("graph_api_key", "")).strip()
        self._graph_max_pages = self._parse_positive_int(config.get("graph_max_pages", 500), default=500)
        self._graph_page_size = self._parse_positive_int(config.get("graph_page_size", 1000), default=1000)
        self._graph_entity = str(config.get("graph_entity", "transactions")).strip() or "transactions"
        self._graph_market_field = str(config.get("graph_market_field", "market")).strip() or "market"
        self._graph_timestamp_field = (
            str(config.get("graph_timestamp_field", "timestamp")).strip() or "timestamp"
        )
        self._graph_size_field = str(config.get("graph_size_field", "tradeAmount")).strip() or "tradeAmount"
        self._graph_price_field = (
            str(config.get("graph_price_field", "pricePerShare")).strip() or "pricePerShare"
        )
        self._graph_outcome_field = (
            str(config.get("graph_outcome_field", "outcomeIndex")).strip() or "outcomeIndex"
        )
        self._graph_side_field = str(config.get("graph_side_field", "side")).strip() or "side"
        self._graph_request_method = self._resolve_request_method(config.get("graph_request_method", "post"))

        self._auto_graph_lookback_days = self._parse_non_negative_float(
            config.get("auto_graph_lookback_days", 14),
            default=14.0,
        )
        self._default_source = self._resolve_trade_source(config.get("trade_source", "auto"))

        configured_exchanges = config.get("exchanges")
        if isinstance(configured_exchanges, list):
            exchanges = [
                exchange.lower()
                for exchange in configured_exchanges
                if isinstance(exchange, str) and exchange.strip()
            ]
        else:
            exchanges = []
        self._supported_exchanges = exchanges or ["polymarket"]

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

        granularity = self._resolve_trade_granularity(normalized_params.get("granularity"))
        if granularity not in {None, "1s"}:
            raise ValueError("polymarket trades only support granularity=1s")

        price_mode = self._resolve_trade_price_mode(normalized_params.get("price_mode"))
        source = self._resolve_trade_source(normalized_params.get("source", self._default_source))

        start_ts_sec, end_ts_sec = self._resolve_time_range(normalized_params)
        resolve_result = await self._resolve_topic_identifiers(normalized_symbol, normalized_params)
        token_id = resolve_result.get("token_id")
        market_address = resolve_result.get("market_address")
        slug = resolve_result.get("slug")
        outcome_index = self._parse_optional_int(normalized_params.get("outcome_index"))
        if outcome_index is None:
            outcome_index = self._parse_optional_int(resolve_result.get("outcome_index"))

        selected_source = self._choose_source(
            source=source,
            end_ts_sec=end_ts_sec,
            token_id=token_id,
            market_address=market_address,
        )

        if selected_source == "clob":
            events = await self._query_clob_trades(
                token_id=token_id,
                start_ts_sec=start_ts_sec,
                end_ts_sec=end_ts_sec,
            )
        elif selected_source == "graph":
            events = await self._query_graph_trades(
                market_address=market_address,
                start_ts_sec=start_ts_sec,
                end_ts_sec=end_ts_sec,
                outcome_index=outcome_index,
            )
        else:
            events = await self._query_data_api_trades(
                token_id=token_id,
                market_address=market_address,
                slug=slug,
                start_ts_sec=start_ts_sec,
                end_ts_sec=end_ts_sec,
            )

        rows = self._aggregate_to_1s_rows(
            events,
            start_ts_sec=start_ts_sec,
            end_ts_sec=end_ts_sec,
            price_mode=price_mode,
        )
        resolved_symbol = self._build_symbol(normalized_symbol, resolve_result)
        return self._build_trade_data(normalized_exchange, resolved_symbol, rows)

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

        normalized_symbol = symbol.strip()
        if not normalized_symbol:
            raise ValueError("symbol must not be empty")

        granularity = self._resolve_trade_granularity(normalized_params.get("granularity"))
        if granularity not in {None, "1s"}:
            raise ValueError("polymarket trades only support granularity=1s")

        self._resolve_trade_price_mode(normalized_params.get("price_mode"))
        source = self._resolve_trade_source(normalized_params.get("source", self._default_source))
        start_ts_sec, end_ts_sec = self._resolve_time_range(normalized_params)
        if source == "clob":
            token_id = self._normalize_token_id(normalized_params.get("token_id") or normalized_params.get("asset"))
            if token_id is None and not normalized_symbol.isdigit():
                raise ValueError("clob source requires token_id or numeric symbol")
        if source == "graph":
            market_address = self._normalize_market_address(
                normalized_params.get("market_address")
                or normalized_params.get("condition_id")
                or normalized_params.get("market")
                or normalized_symbol
            )
            if market_address is None:
                raise ValueError("graph source requires market address (condition_id)")
        if end_ts_sec <= start_ts_sec:
            raise ValueError("end_time must be greater than start_time")

        return normalized_exchange, normalized_symbol, normalized_data_type, normalized_params

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def _request_json_get(
        self,
        url: str,
        params: dict[str, Any],
        *,
        headers: dict[str, str] | None = None,
    ) -> Any:
        last_error: Exception | None = None

        for attempt in range(self._max_retries):
            try:
                session = await self._ensure_session()
                async with session.get(url, params=params, headers=headers, timeout=self._timeout) as response:
                    if response.status == 429:
                        await asyncio.sleep(max(self._retry_interval, 1.0))
                        continue

                    if response.status != 200:
                        response_text = await response.text()
                        raise RuntimeError(
                            f"polymarket request failed: HTTP {response.status} {response_text}".strip()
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
                await asyncio.sleep(self._retry_interval)

        self.status = ChannelStatus.ERROR
        if last_error is None:
            raise RuntimeError("polymarket request failed")
        raise RuntimeError(str(last_error)) from last_error

    async def _request_json_post(
        self,
        url: str,
        payload: dict[str, Any],
        *,
        headers: dict[str, str] | None = None,
    ) -> Any:
        last_error: Exception | None = None

        for attempt in range(self._max_retries):
            try:
                session = await self._ensure_session()
                async with session.post(url, json=payload, headers=headers, timeout=self._timeout) as response:
                    if response.status == 429:
                        await asyncio.sleep(max(self._retry_interval, 1.0))
                        continue

                    if response.status != 200:
                        response_text = await response.text()
                        raise RuntimeError(
                            f"polymarket request failed: HTTP {response.status} {response_text}".strip()
                        )

                    result = await response.json(content_type=None)
                    self.status = ChannelStatus.CONNECTED
                    return result
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError) as exc:
                last_error = exc
                if attempt + 1 >= self._max_retries:
                    break
                await asyncio.sleep(self._retry_interval)

        self.status = ChannelStatus.ERROR
        if last_error is None:
            raise RuntimeError("polymarket request failed")
        raise RuntimeError(str(last_error)) from last_error

    async def _query_clob_trades(
        self,
        *,
        token_id: str | None,
        start_ts_sec: int,
        end_ts_sec: int,
    ) -> list[dict[str, Any]]:
        if not token_id:
            raise ValueError("clob source requires token_id")

        url = f"{self._clob_base_url}/trades"
        cursor: str | None = None
        collected: list[dict[str, Any]] = []

        headers: dict[str, str] = {}
        if self._clob_api_key:
            headers["Authorization"] = f"Bearer {self._clob_api_key}"
            headers["X-Api-Key"] = self._clob_api_key

        for _ in range(self._clob_max_pages):
            params: dict[str, Any] = {
                "market": token_id,
                "limit": self._clob_page_limit,
            }
            if cursor:
                params[self._clob_cursor_param] = cursor

            payload = await self._request_json_get(url, params, headers=headers or None)
            trades, next_cursor = self._extract_clob_batch(payload)
            if not trades:
                break

            min_ts = None
            for raw in trades:
                event = self._normalize_trade_event(raw, source="clob")
                if event is None:
                    continue
                ts_sec = int(event["timestamp_sec"])
                if min_ts is None or ts_sec < min_ts:
                    min_ts = ts_sec
                if ts_sec < start_ts_sec:
                    continue
                if ts_sec >= end_ts_sec:
                    continue
                if event.get("asset") and str(event.get("asset")) != token_id:
                    continue
                collected.append(event)

            if min_ts is not None and min_ts < start_ts_sec:
                break

            cursor = next_cursor or self._extract_cursor_from_trade_list(trades)
            if not cursor:
                break

            if self._clob_sleep_seconds > 0:
                await asyncio.sleep(self._clob_sleep_seconds)

        return collected

    async def _query_graph_trades(
        self,
        *,
        market_address: str | None,
        start_ts_sec: int,
        end_ts_sec: int,
        outcome_index: int | None,
    ) -> list[dict[str, Any]]:
        if not self._graph_url:
            raise ValueError("graph source requires graph_url in channel config")
        if not market_address:
            raise ValueError("graph source requires market address (condition_id)")

        collected: list[dict[str, Any]] = []
        headers: dict[str, str] = {}
        if self._graph_api_key:
            headers["Authorization"] = f"Bearer {self._graph_api_key}"

        for page in range(self._graph_max_pages):
            skip = page * self._graph_page_size
            query = self._build_graph_query(
                market_address=market_address,
                start_ts_sec=start_ts_sec,
                end_ts_sec=end_ts_sec,
                first=self._graph_page_size,
                skip=skip,
                outcome_index=outcome_index,
            )
            request_payload = {"query": query}

            if self._graph_request_method == "get":
                payload = await self._request_json_get(
                    self._graph_url,
                    {"query": query},
                    headers=headers or None,
                )
            else:
                payload = await self._request_json_post(
                    self._graph_url,
                    request_payload,
                    headers=headers or None,
                )

            if not isinstance(payload, dict):
                raise RuntimeError("graph response must be a JSON object")

            errors = payload.get("errors")
            if isinstance(errors, list) and errors:
                message = self._extract_graph_error(errors)
                raise RuntimeError(f"graph query failed: {message}")

            data = payload.get("data")
            if not isinstance(data, dict):
                raise RuntimeError("graph response.data is invalid")

            batch = data.get(self._graph_entity)
            if not isinstance(batch, list):
                raise RuntimeError(f"graph response missing entity: {self._graph_entity}")

            for item in batch:
                event = self._normalize_trade_event(item, source="graph")
                if event is None:
                    continue
                ts_sec = int(event["timestamp_sec"])
                if ts_sec < start_ts_sec or ts_sec >= end_ts_sec:
                    continue
                collected.append(event)

            if len(batch) < self._graph_page_size:
                break

        return collected

    async def _query_data_api_trades(
        self,
        *,
        token_id: str | None,
        market_address: str | None,
        slug: str | None,
        start_ts_sec: int,
        end_ts_sec: int,
    ) -> list[dict[str, Any]]:
        url = f"{self._data_api_base_url}/trades"
        offset = 0
        collected: list[dict[str, Any]] = []

        for _ in range(self._data_api_max_pages):
            params: dict[str, Any] = {
                "limit": self._data_api_page_limit,
                "offset": offset,
                "startTs": start_ts_sec,
                "endTs": end_ts_sec,
            }
            if token_id:
                params["asset"] = token_id
            if market_address:
                params["market"] = market_address
            if slug:
                params["slug"] = slug

            payload = await self._request_json_get(url, params)
            if not isinstance(payload, list) or not payload:
                break

            valid_items = 0
            for item in payload:
                event = self._normalize_trade_event(item, source="data_api")
                if event is None:
                    continue

                if token_id and event.get("asset") and str(event.get("asset")) != token_id:
                    continue
                if market_address and event.get("condition_id"):
                    if str(event.get("condition_id")).lower() != market_address.lower():
                        continue

                ts_sec = int(event["timestamp_sec"])
                if ts_sec < start_ts_sec or ts_sec >= end_ts_sec:
                    continue

                valid_items += 1
                collected.append(event)

            if len(payload) < self._data_api_page_limit:
                break
            if valid_items == 0 and not token_id and not market_address and not slug:
                break
            offset += len(payload)

        return collected

    async def _resolve_topic_identifiers(self, symbol: str, params: dict[str, Any]) -> dict[str, Any]:
        token_id = self._normalize_token_id(params.get("token_id") or params.get("asset"))

        market_address = self._normalize_market_address(
            params.get("market_address") or params.get("condition_id")
        )
        raw_market = params.get("market")
        if market_address is None and isinstance(raw_market, str) and raw_market.strip().lower().startswith("0x"):
            market_address = self._normalize_market_address(raw_market)

        slug = self._normalize_slug(params.get("topic") or params.get("slug"))
        normalized_symbol = symbol.strip()

        if token_id is None and normalized_symbol.isdigit():
            token_id = normalized_symbol
        elif market_address is None and normalized_symbol.lower().startswith("0x"):
            market_address = self._normalize_market_address(normalized_symbol)
        elif slug is None and token_id is None and market_address is None and normalized_symbol:
            slug = normalized_symbol

        result: dict[str, Any] = {
            "token_id": token_id,
            "market_address": market_address,
            "slug": slug,
            "symbol": normalized_symbol,
            "outcome_index": None,
            "outcome": None,
        }

        if slug is None:
            return result

        if token_id is not None and market_address is not None:
            return result

        market_item = await self._fetch_gamma_market(slug)
        if market_item is None:
            return result

        condition_id = self._normalize_market_address(market_item.get("conditionId"))
        if condition_id is not None:
            result["market_address"] = condition_id

        selection = self._select_token_from_market(
            market_item,
            outcome=params.get("outcome"),
        )
        if selection is not None:
            result["token_id"] = selection.get("token_id")
            result["outcome_index"] = selection.get("outcome_index")
            result["outcome"] = selection.get("outcome")

        return result

    async def _fetch_gamma_market(self, slug: str) -> dict[str, Any] | None:
        url = f"{self._gamma_base_url}/markets"
        payload = await self._request_json_get(
            url,
            {
                "slug": slug,
                "limit": 20,
            },
        )
        if not isinstance(payload, list) or not payload:
            return None

        first_item: dict[str, Any] | None = None
        for item in payload:
            if not isinstance(item, dict):
                continue
            if first_item is None:
                first_item = item
            if bool(item.get("active", False)):
                return item

        return first_item

    def _select_token_from_market(
        self,
        market_item: dict[str, Any],
        *,
        outcome: Any,
    ) -> dict[str, Any] | None:
        token_ids = self._parse_json_list(market_item.get("clobTokenIds"))
        if not token_ids:
            return None

        outcomes = self._parse_json_list(market_item.get("outcomes"))
        requested_index = self._resolve_outcome_index(outcome, outcomes)
        if requested_index is None:
            requested_index = 0
        if requested_index < 0 or requested_index >= len(token_ids):
            raise ValueError(f"outcome index out of range: {requested_index}")

        selected_token = str(token_ids[requested_index])
        selected_outcome = None
        if requested_index < len(outcomes):
            selected_outcome = str(outcomes[requested_index])

        return {
            "token_id": selected_token,
            "outcome_index": requested_index,
            "outcome": selected_outcome,
        }

    def _resolve_outcome_index(self, outcome: Any, outcomes: list[Any]) -> int | None:
        if outcome is None:
            return None

        numeric = self._parse_optional_int(outcome)
        if numeric is not None:
            return numeric

        if not isinstance(outcome, str):
            return None

        keyword = outcome.strip().lower()
        if not keyword:
            return None

        for index, candidate in enumerate(outcomes):
            if str(candidate).strip().lower() == keyword:
                return index
        return None

    def _resolve_time_range(self, params: dict[str, Any]) -> tuple[int, int]:
        date_text = params.get("date")
        if isinstance(date_text, str) and date_text.strip():
            day = datetime.strptime(date_text.strip(), "%Y-%m-%d").replace(tzinfo=timezone.utc)
            start_ts = int(day.timestamp())
            end_ts = int((day + timedelta(days=1)).timestamp())
            return start_ts, end_ts

        start_raw = params.get("start_time")
        end_raw = params.get("end_time")
        if start_raw is None or end_raw is None:
            raise ValueError("date or start_time/end_time is required")

        start_ts = self._normalize_unix_seconds(start_raw)
        end_ts = self._normalize_unix_seconds(end_raw)
        if end_ts <= start_ts:
            raise ValueError("end_time must be greater than start_time")
        return start_ts, end_ts

    def _choose_source(
        self,
        *,
        source: str,
        end_ts_sec: int,
        token_id: str | None,
        market_address: str | None,
    ) -> str:
        if source != "auto":
            return source

        now_sec = int(time.time())
        lookback_days = max(0.0, self._auto_graph_lookback_days)
        lookback_sec = int(lookback_days * 86400)

        if self._graph_url and market_address and end_ts_sec <= now_sec - lookback_sec:
            return "graph"

        if token_id and self._clob_api_key:
            return "clob"

        if self._graph_url and market_address:
            return "graph"

        return "data_api"

    def _aggregate_to_1s_rows(
        self,
        events: list[dict[str, Any]],
        *,
        start_ts_sec: int,
        end_ts_sec: int,
        price_mode: str,
    ) -> list[dict[str, Any]]:
        buckets: dict[int, dict[str, Any]] = {}

        for event in events:
            ts_sec = self._parse_optional_int(event.get("timestamp_sec"))
            price = self._to_float(event.get("price"))
            size = self._to_float(event.get("size"))
            side = str(event.get("side") or "buy").lower()

            if ts_sec is None or ts_sec < start_ts_sec or ts_sec >= end_ts_sec:
                continue
            if price is None or size is None or size <= 0:
                continue

            second_ms = ts_sec * 1000
            bucket = buckets.get(second_ms)
            if bucket is None:
                buckets[second_ms] = {
                    "timestamp": float(second_ms),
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
        for second_ms in sorted(buckets.keys()):
            bucket = buckets[second_ms]
            sum_qty = float(bucket["sum_qty"])
            if sum_qty <= 0:
                continue

            if price_mode == "vwap":
                price = float(bucket["sum_notional"]) / sum_qty
            else:
                price = float(bucket["last_price"])

            rows.append(
                {
                    "timestamp": float(second_ms),
                    "price": price,
                    "size": sum_qty,
                    "side": str(bucket["last_side"]),
                }
            )

        return rows

    def _build_trade_data(self, exchange: str, symbol: str, rows: list[dict[str, Any]]) -> TradeData:
        now_ms = time.time() * 1000
        trades: list[dict[str, Any]] = []

        for row in rows:
            second_ts = int(float(row.get("timestamp", 0)))
            trades.append(
                {
                    "id": f"{symbol}-{second_ts}",
                    "price": self._to_float(row.get("price"), default=0.0),
                    "size": self._to_float(row.get("size"), default=0.0),
                    "side": str(row.get("side") or "buy"),
                    "timestamp": float(second_ts),
                }
            )

        latest_ts = trades[-1]["timestamp"] if trades else now_ms
        return TradeData(
            exchange=exchange,
            symbol=symbol,
            channel=self.channel_id,
            timestamp=latest_ts,
            received_at=now_ms,
            trades=trades,
        )

    def _build_symbol(self, symbol: str, resolved: dict[str, Any]) -> str:
        slug = resolved.get("slug")
        outcome = resolved.get("outcome")
        if isinstance(slug, str) and slug:
            if isinstance(outcome, str) and outcome:
                return f"{slug}:{outcome}"
            return slug
        return symbol

    def _extract_clob_batch(self, payload: Any) -> tuple[list[dict[str, Any]], str | None]:
        if isinstance(payload, list):
            trades = [item for item in payload if isinstance(item, dict)]
            return trades, None

        if not isinstance(payload, dict):
            raise RuntimeError("clob response must be list or object")

        raw_trades = (
            payload.get("data")
            or payload.get("trades")
            or payload.get("results")
            or payload.get("items")
        )
        trades: list[dict[str, Any]] = []
        if isinstance(raw_trades, list):
            trades = [item for item in raw_trades if isinstance(item, dict)]

        next_cursor_raw = (
            payload.get("next_cursor")
            or payload.get("nextCursor")
            or payload.get("cursor")
            or payload.get("next")
        )
        next_cursor = str(next_cursor_raw).strip() if next_cursor_raw is not None else None
        if next_cursor == "":
            next_cursor = None

        return trades, next_cursor

    def _extract_cursor_from_trade_list(self, trades: list[dict[str, Any]]) -> str | None:
        if not trades:
            return None
        candidate = trades[-1].get("id")
        if candidate is None:
            return None
        text = str(candidate).strip()
        return text or None

    def _build_graph_query(
        self,
        *,
        market_address: str,
        start_ts_sec: int,
        end_ts_sec: int,
        first: int,
        skip: int,
        outcome_index: int | None,
    ) -> str:
        where_items = [
            f'{self._graph_market_field}: "{market_address.lower()}"',
            f'{self._graph_timestamp_field}_gte: "{start_ts_sec}"',
            f'{self._graph_timestamp_field}_lt: "{end_ts_sec}"',
        ]
        if outcome_index is not None:
            where_items.append(f'{self._graph_outcome_field}: "{outcome_index}"')

        where_clause = ", ".join(where_items)
        return (
            "query FetchTrades { "
            f"{self._graph_entity}(where: {{{where_clause}}}, "
            f"first: {first}, skip: {skip}, "
            f"orderBy: {self._graph_timestamp_field}, orderDirection: asc) "
            "{ "
            "id "
            f"{self._graph_timestamp_field} "
            f"{self._graph_size_field} "
            f"{self._graph_price_field} "
            f"{self._graph_outcome_field} "
            f"{self._graph_side_field} "
            "} "
            "}"
        )

    def _extract_graph_error(self, errors: list[Any]) -> str:
        for error in errors:
            if not isinstance(error, dict):
                continue
            message = error.get("message")
            if isinstance(message, str) and message.strip():
                return message
        return "unknown graph error"

    def _normalize_trade_event(self, raw: Any, *, source: str) -> dict[str, Any] | None:
        if not isinstance(raw, dict):
            return None

        if source == "graph":
            timestamp = raw.get(self._graph_timestamp_field)
            size = raw.get(self._graph_size_field)
            price = raw.get(self._graph_price_field)
            side = raw.get(self._graph_side_field)
            outcome_index = raw.get(self._graph_outcome_field)
            trade_id = raw.get("id")
            condition_id = raw.get("market") or raw.get("conditionId")
            asset = raw.get("asset")
        else:
            timestamp = raw.get("timestamp")
            size = (
                raw.get("size")
                or raw.get("tradeAmount")
                or raw.get("amount")
                or raw.get("makerAmountFilled")
                or raw.get("takerAmountFilled")
            )
            price = raw.get("price") or raw.get("pricePerShare")
            side = raw.get("side")
            outcome_index = raw.get("outcomeIndex")
            trade_id = raw.get("id")
            condition_id = raw.get("conditionId") or raw.get("market")
            asset = raw.get("asset")

        ts_sec = self._normalize_optional_unix_seconds(timestamp)
        price_value = self._to_float(price)
        size_value = self._to_float(size)

        if ts_sec is None or price_value is None or size_value is None:
            return None

        return {
            "id": str(trade_id) if trade_id is not None else None,
            "timestamp_sec": ts_sec,
            "price": price_value,
            "size": size_value,
            "side": self._normalize_side(side),
            "outcome_index": self._parse_optional_int(outcome_index),
            "condition_id": str(condition_id) if condition_id is not None else None,
            "asset": str(asset) if asset is not None else None,
        }

    def _normalize_side(self, value: Any) -> str:
        if not isinstance(value, str):
            return "buy"

        key = value.strip().lower()
        if key in {"buy", "bid", "b"}:
            return "buy"
        if key in {"sell", "ask", "s"}:
            return "sell"
        return "buy"

    def _parse_json_list(self, value: Any) -> list[Any]:
        if isinstance(value, list):
            return value
        if not isinstance(value, str):
            return []

        text = value.strip()
        if not text:
            return []

        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return []
        if isinstance(parsed, list):
            return parsed
        return []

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

    def _resolve_trade_price_mode(self, value: Any) -> str:
        if value is None:
            return "last"
        if not isinstance(value, str):
            raise ValueError("price_mode must be a string")

        mode = value.strip().lower()
        if mode not in self._TRADE_PRICE_MODES:
            raise ValueError(f"unsupported trades price_mode: {value}")
        return mode

    def _resolve_request_method(self, value: Any) -> str:
        if value is None:
            return "post"
        if not isinstance(value, str):
            raise ValueError("graph_request_method must be a string")

        key = value.strip().lower()
        if not key:
            return "post"
        resolved = self._REQUEST_METHOD_ALIASES.get(key)
        if resolved is None:
            raise ValueError(f"unsupported graph request method: {value}")
        return resolved

    def _ensure_exchange(self, exchange: str) -> None:
        if exchange.lower() not in self._supported_exchanges:
            raise ValueError(f"unsupported exchange for {self.channel_id}: {exchange}")

    def _normalize_token_id(self, value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        token_id = value.strip()
        if not token_id or not token_id.isdigit():
            return None
        return token_id

    def _normalize_market_address(self, value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        text = value.strip().lower()
        if not text:
            return None
        if not text.startswith("0x"):
            return None
        return text

    def _normalize_slug(self, value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        slug = value.strip()
        if not slug:
            return None
        return slug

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

    def _normalize_unix_seconds(self, value: Any) -> int:
        parsed = self._to_float(value)
        if parsed is None:
            raise ValueError(f"invalid unix timestamp: {value!r}")

        abs_value = abs(parsed)
        if abs_value >= 1_000_000_000_000:
            parsed = parsed / 1000
        return int(parsed)

    def _normalize_optional_unix_seconds(self, value: Any) -> int | None:
        parsed = self._to_float(value)
        if parsed is None:
            return None

        abs_value = abs(parsed)
        if abs_value >= 1_000_000_000_000:
            parsed = parsed / 1000
        return int(parsed)
