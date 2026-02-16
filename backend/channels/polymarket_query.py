from __future__ import annotations

import asyncio
import json
import os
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
    DEFAULT_SUBGRAPH_URL = "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw/subgraphs/orderbook-subgraph/0.0.1/gn"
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
        "subgraph": "subgraph",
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
        self._clob_api_key = self._read_config_text(
            config,
            config_keys=["clob_api_key"],
            env_keys=["POLYMARKET_CLOB_API_KEY"],
        )
        self._clob_private_key = self._read_config_text(
            config,
            config_keys=["clob_private_key"],
            env_keys=["POLYMARKET_PRIVATE_KEY", "PRIVATE_KEY"],
        )
        self._clob_chain_id = self._parse_positive_int(
            self._read_config_value(
                config,
                config_keys=["clob_chain_id"],
                env_keys=["POLYMARKET_CLOB_CHAIN_ID", "POLYMARKET_CHAIN_ID"],
                default=137,
            ),
            default=137,
        )
        self._clob_nonce = self._parse_optional_int(
            self._read_config_value(
                config,
                config_keys=["clob_nonce"],
                env_keys=["POLYMARKET_CLOB_NONCE"],
                default=None,
            )
        )
        self._clob_signature_type = self._parse_optional_int(
            self._read_config_value(
                config,
                config_keys=["clob_signature_type"],
                env_keys=["POLYMARKET_CLOB_SIGNATURE_TYPE"],
                default=None,
            )
        )
        self._clob_funder = self._read_config_text(
            config,
            config_keys=["clob_funder"],
            env_keys=["POLYMARKET_CLOB_FUNDER", "POLYMARKET_FUNDER_ADDRESS"],
        )
        self._clob_api_creds: Any | None = None
        self._clob_l2_client: Any | None = None
        self._clob_api_key_lock = asyncio.Lock()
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

        self._subgraph_url = str(config.get("subgraph_url", self.DEFAULT_SUBGRAPH_URL)).strip()
        self._subgraph_page_size = self._parse_positive_int(config.get("subgraph_page_size", 1000), default=1000)
        self._subgraph_max_pages = self._parse_positive_int(config.get("subgraph_max_pages", 5000), default=5000)
        self._subgraph_sleep_seconds = self._parse_non_negative_float(
            config.get("subgraph_sleep_seconds", 0.1),
            default=0.1,
        )
        self._subgraph_usdc_decimals = self._parse_positive_int(
            config.get("subgraph_usdc_decimals", 1_000_000),
            default=1_000_000,
        )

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
        require_complete = self._resolve_require_complete(normalized_params.get("require_complete"))

        start_ts_sec, end_ts_sec = self._resolve_time_range(normalized_params)
        resolve_result = await self._resolve_topic_identifiers(normalized_symbol, normalized_params)
        token_id = resolve_result.get("token_id")
        market_address = resolve_result.get("market_address")
        slug = resolve_result.get("slug")
        outcome_index = self._parse_optional_int(normalized_params.get("outcome_index"))
        if outcome_index is None:
            outcome_index = self._parse_optional_int(resolve_result.get("outcome_index"))

        if require_complete and not self._subgraph_url:
            raise ValueError("require_complete=true requires subgraph_url in channel config")
        if require_complete and not token_id:
            raise ValueError("require_complete=true requires token_id (or topic+outcome resolvable to token)")

        if require_complete:
            selected_source = "subgraph"
        else:
            selected_source = self._choose_source(
                source=source,
                end_ts_sec=end_ts_sec,
                token_id=token_id,
                market_address=market_address,
            )

        if selected_source == "subgraph":
            events = await self._query_subgraph_trades(
                token_id=token_id,
                start_ts_sec=start_ts_sec,
                end_ts_sec=end_ts_sec,
                require_complete=require_complete,
            )
        elif selected_source == "clob":
            events = await self._query_clob_trades(
                token_id=token_id,
                start_ts_sec=start_ts_sec,
                end_ts_sec=end_ts_sec,
                require_complete=require_complete,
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
        require_complete = self._resolve_require_complete(normalized_params.get("require_complete"))
        start_ts_sec, end_ts_sec = self._resolve_time_range(normalized_params)
        if require_complete and not self._subgraph_url:
            raise ValueError("require_complete=true requires subgraph_url in channel config")

        if source == "graph" and not require_complete:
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

    async def _query_subgraph_trades(
        self,
        *,
        token_id: str | None,
        start_ts_sec: int,
        end_ts_sec: int,
        require_complete: bool = False,
    ) -> list[dict[str, Any]]:
        if not self._subgraph_url:
            raise ValueError("subgraph source requires subgraph_url in channel config")
        if not token_id:
            raise ValueError("subgraph source requires token_id")

        maker_events, maker_completed = await self._query_subgraph_order_filled_events(
            token_id=token_id,
            start_ts_sec=start_ts_sec,
            end_ts_sec=end_ts_sec,
            side_field="makerAssetId",
        )
        taker_events, taker_completed = await self._query_subgraph_order_filled_events(
            token_id=token_id,
            start_ts_sec=start_ts_sec,
            end_ts_sec=end_ts_sec,
            side_field="takerAssetId",
        )

        if require_complete and (not maker_completed or not taker_completed):
            raise RuntimeError(
                "subgraph query incomplete for requested range: "
                f"token_id={token_id}, subgraph_max_pages={self._subgraph_max_pages}"
            )

        dedup: dict[str, dict[str, Any]] = {}
        for raw in maker_events + taker_events:
            if not isinstance(raw, dict):
                continue
            event_id = str(raw.get("id") or "").strip()
            if not event_id:
                continue
            dedup[event_id] = raw

        normalized: list[dict[str, Any]] = []
        for raw in dedup.values():
            event = self._normalize_subgraph_trade_event(raw, token_id=token_id)
            if event is None:
                continue
            ts_sec = int(event["timestamp_sec"])
            if ts_sec < start_ts_sec or ts_sec >= end_ts_sec:
                continue
            normalized.append(event)

        normalized.sort(key=lambda item: (int(item["timestamp_sec"]), str(item.get("id") or "")))
        return normalized

    async def _query_subgraph_order_filled_events(
        self,
        *,
        token_id: str,
        start_ts_sec: int,
        end_ts_sec: int,
        side_field: str,
    ) -> tuple[list[dict[str, Any]], bool]:
        if side_field not in {"makerAssetId", "takerAssetId"}:
            raise ValueError(f"unsupported side_field: {side_field}")

        query = self._build_subgraph_order_filled_query(side_field)
        collected: list[dict[str, Any]] = []
        completed = False

        for page in range(self._subgraph_max_pages):
            skip = page * self._subgraph_page_size
            payload = await self._request_json_post(
                self._subgraph_url,
                {
                    "query": query,
                    "variables": {
                        "first": self._subgraph_page_size,
                        "skip": skip,
                        "asset": token_id,
                        "start": start_ts_sec,
                        "end": end_ts_sec,
                    },
                },
            )

            if not isinstance(payload, dict):
                raise RuntimeError("subgraph response must be a JSON object")

            errors = payload.get("errors")
            if isinstance(errors, list) and errors:
                message = self._extract_graph_error(errors)
                raise RuntimeError(f"subgraph query failed: {message}")

            data = payload.get("data")
            if not isinstance(data, dict):
                raise RuntimeError("subgraph response.data is invalid")

            batch = data.get("orderFilledEvents")
            if not isinstance(batch, list):
                raise RuntimeError("subgraph response missing entity: orderFilledEvents")

            for item in batch:
                if isinstance(item, dict):
                    collected.append(item)

            if len(batch) < self._subgraph_page_size:
                completed = True
                break

            if self._subgraph_sleep_seconds > 0:
                await asyncio.sleep(self._subgraph_sleep_seconds)

        return collected, completed

    def _build_subgraph_order_filled_query(self, side_field: str) -> str:
        return (
            "query FetchOrderFilledEvents($first:Int!, $skip:Int!, $asset:String!, $start:BigInt!, $end:BigInt!) { "
            "orderFilledEvents("
            "first:$first, "
            "skip:$skip, "
            "orderBy:timestamp, "
            "orderDirection:asc, "
            f"where:{{{side_field}:$asset, timestamp_gte:$start, timestamp_lt:$end}}"
            ") { "
            "id "
            "timestamp "
            "makerAssetId "
            "takerAssetId "
            "makerAmountFilled "
            "takerAmountFilled "
            "transactionHash "
            "} "
            "}"
        )

    def _normalize_subgraph_trade_event(self, raw: dict[str, Any], *, token_id: str) -> dict[str, Any] | None:
        maker_asset = str(raw.get("makerAssetId") or "").strip()
        taker_asset = str(raw.get("takerAssetId") or "").strip()

        maker_amount = self._to_float(raw.get("makerAmountFilled"))
        taker_amount = self._to_float(raw.get("takerAmountFilled"))
        ts_sec = self._normalize_optional_unix_seconds(raw.get("timestamp"))
        if maker_amount is None or taker_amount is None or ts_sec is None:
            return None

        decimals = float(max(self._subgraph_usdc_decimals, 1))
        token_qty = 0.0
        usdc_qty = 0.0
        side = "buy"

        if maker_asset == token_id and taker_asset == "0":
            token_qty = maker_amount / decimals
            usdc_qty = taker_amount / decimals
            side = "sell"
        elif taker_asset == token_id and maker_asset == "0":
            token_qty = taker_amount / decimals
            usdc_qty = maker_amount / decimals
            side = "buy"
        else:
            return None

        if token_qty <= 0 or usdc_qty <= 0:
            return None

        return {
            "id": str(raw.get("id") or "").strip() or None,
            "timestamp_sec": ts_sec,
            "price": usdc_qty / token_qty,
            "size": token_qty,
            "side": side,
            "outcome_index": None,
            "condition_id": None,
            "asset": token_id,
        }

    async def _query_clob_trades(
        self,
        *,
        token_id: str | None,
        start_ts_sec: int,
        end_ts_sec: int,
        require_complete: bool = False,
    ) -> list[dict[str, Any]]:
        if self._clob_private_key:
            return await self._query_clob_trades_l2_signed(
                token_id=token_id,
                start_ts_sec=start_ts_sec,
                end_ts_sec=end_ts_sec,
                require_complete=require_complete,
            )
        return await self._query_clob_trades_api_key_fallback(
            token_id=token_id,
            start_ts_sec=start_ts_sec,
            end_ts_sec=end_ts_sec,
            require_complete=require_complete,
        )

    async def _query_clob_trades_l2_signed(
        self,
        *,
        token_id: str | None,
        start_ts_sec: int,
        end_ts_sec: int,
        require_complete: bool,
    ) -> list[dict[str, Any]]:
        if not token_id:
            raise ValueError("clob source requires token_id")

        from py_clob_client.constants import END_CURSOR

        await self._ensure_clob_api_key()
        cursor = "MA=="
        collected: list[dict[str, Any]] = []
        seen_trade_ids: set[str] = set()
        seen_request_cursors: set[str] = set()
        stop_reason = "max_pages"

        for _ in range(self._clob_max_pages):
            request_cursor = cursor or "MA=="
            if request_cursor in seen_request_cursors:
                stop_reason = "cursor_loop"
                break
            seen_request_cursors.add(request_cursor)

            payload = await asyncio.to_thread(
                self._fetch_clob_trades_page_signed,
                token_id,
                start_ts_sec,
                end_ts_sec,
                request_cursor,
            )

            trades, next_cursor = self._extract_clob_batch(payload)
            if not trades:
                stop_reason = "empty_page"
                break

            for raw in trades:
                event = self._normalize_trade_event(raw, source="clob")
                if event is None:
                    continue

                trade_id = event.get("id")
                if isinstance(trade_id, str) and trade_id:
                    if trade_id in seen_trade_ids:
                        continue
                    seen_trade_ids.add(trade_id)

                ts_sec = int(event["timestamp_sec"])
                if ts_sec < start_ts_sec:
                    continue
                if ts_sec >= end_ts_sec:
                    continue
                if event.get("asset") and str(event.get("asset")) != token_id:
                    continue
                collected.append(event)

            if not next_cursor:
                stop_reason = "no_cursor"
                break
            next_cursor_text = str(next_cursor).strip()
            if not next_cursor_text or next_cursor_text == END_CURSOR:
                stop_reason = "end_cursor"
                break
            cursor = next_cursor_text

            if self._clob_sleep_seconds > 0:
                await asyncio.sleep(self._clob_sleep_seconds)

        if require_complete and stop_reason in {"max_pages", "cursor_loop"}:
            raise RuntimeError(
                "clob query incomplete for requested range: "
                f"reason={stop_reason}, token_id={token_id}, clob_max_pages={self._clob_max_pages}"
            )

        return collected

    async def _query_clob_trades_api_key_fallback(
        self,
        *,
        token_id: str | None,
        start_ts_sec: int,
        end_ts_sec: int,
        require_complete: bool,
    ) -> list[dict[str, Any]]:
        if not token_id:
            raise ValueError("clob source requires token_id")

        url = f"{self._clob_base_url}/trades"
        cursor: str | None = None
        collected: list[dict[str, Any]] = []
        seen_trade_ids: set[str] = set()
        seen_request_cursors: set[str] = set()
        stop_reason = "max_pages"

        headers: dict[str, str] = {}
        clob_api_key = await self._ensure_clob_api_key()
        if clob_api_key:
            headers["Authorization"] = f"Bearer {clob_api_key}"
            headers["X-Api-Key"] = clob_api_key

        for _ in range(self._clob_max_pages):
            request_cursor = cursor or "__first__"
            if request_cursor in seen_request_cursors:
                stop_reason = "cursor_loop"
                break
            seen_request_cursors.add(request_cursor)

            params: dict[str, Any] = {
                "market": token_id,
                "limit": self._clob_page_limit,
            }
            if cursor:
                params[self._clob_cursor_param] = cursor

            payload = await self._request_json_get(url, params, headers=headers or None)
            trades, next_cursor = self._extract_clob_batch(payload)
            if not trades:
                stop_reason = "empty_page"
                break

            min_ts = None
            for raw in trades:
                event = self._normalize_trade_event(raw, source="clob")
                if event is None:
                    continue

                trade_id = event.get("id")
                if isinstance(trade_id, str) and trade_id:
                    if trade_id in seen_trade_ids:
                        continue
                    seen_trade_ids.add(trade_id)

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
                stop_reason = "reached_start"
                break

            cursor = next_cursor or self._extract_cursor_from_trade_list(trades)
            if not cursor:
                stop_reason = "no_cursor"
                break

            if self._clob_sleep_seconds > 0:
                await asyncio.sleep(self._clob_sleep_seconds)

        if require_complete and stop_reason in {"max_pages", "cursor_loop"}:
            raise RuntimeError(
                "clob query incomplete for requested range: "
                f"reason={stop_reason}, token_id={token_id}, clob_max_pages={self._clob_max_pages}"
            )

        return collected

    def _fetch_clob_trades_page_signed(
        self,
        token_id: str,
        start_ts_sec: int,
        end_ts_sec: int,
        cursor: str,
    ) -> Any:
        from py_clob_client.clob_types import RequestArgs, TradeParams
        from py_clob_client.endpoints import TRADES
        from py_clob_client.headers.headers import create_level_2_headers
        from py_clob_client.http_helpers.helpers import add_query_trade_params, get

        clob_client = self._get_or_create_clob_l2_client()
        params = TradeParams(asset_id=token_id, after=start_ts_sec, before=end_ts_sec)
        request_args = RequestArgs(method="GET", request_path=TRADES)
        headers = create_level_2_headers(clob_client.signer, clob_client.creds, request_args)
        url = add_query_trade_params(f"{self._clob_base_url}{TRADES}", params=params, next_cursor=cursor)
        return get(url, headers=headers)

    def _get_or_create_clob_l2_client(self) -> Any:
        if self._clob_l2_client is not None:
            return self._clob_l2_client
        if not self._clob_private_key:
            raise RuntimeError("clob_private_key is required for signed CLOB queries")
        if self._clob_api_creds is None:
            raise RuntimeError("clob api creds are not initialized")

        from py_clob_client.client import ClobClient

        self._clob_l2_client = ClobClient(
            host=self._clob_base_url,
            chain_id=self._clob_chain_id,
            key=self._clob_private_key,
            creds=self._clob_api_creds,
        )
        return self._clob_l2_client

    def _has_clob_auth_capability(self) -> bool:
        return bool(self._clob_api_key or self._clob_private_key)

    async def _ensure_clob_api_key(self) -> str:
        if self._clob_api_key and (self._clob_private_key or self._clob_api_creds is not None):
            return self._clob_api_key
        if not self._clob_private_key:
            return self._clob_api_key

        async with self._clob_api_key_lock:
            if self._clob_api_key and self._clob_api_creds is not None:
                return self._clob_api_key

            creds = await self._derive_clob_api_creds_from_private_key()
            api_key = str(getattr(creds, "api_key", "")).strip()
            if not api_key:
                raise RuntimeError("derived clob api key is empty")

            self._clob_api_creds = creds
            self._clob_api_key = api_key
            self._clob_l2_client = None
            return self._clob_api_key

    async def _derive_clob_api_creds_from_private_key(self) -> Any:
        if not self._clob_private_key:
            raise RuntimeError("clob_private_key is empty")

        try:
            from py_clob_client.client import ClobClient
        except ImportError as exc:
            raise RuntimeError(
                "py-clob-client is required to derive CLOB API creds from private key"
            ) from exc

        def derive() -> Any:
            client = ClobClient(
                host=self._clob_base_url,
                chain_id=self._clob_chain_id,
                key=self._clob_private_key,
                signature_type=self._clob_signature_type,
                funder=self._clob_funder or None,
            )
            return client.create_or_derive_api_creds(self._clob_nonce)

        try:
            return await asyncio.to_thread(derive)
        except Exception as exc:
            raise RuntimeError(f"failed to derive clob api creds from private key: {exc}") from exc

    async def _derive_clob_api_key_from_private_key(self) -> str:
        creds = await self._derive_clob_api_creds_from_private_key()
        self._clob_api_creds = creds
        api_key = getattr(creds, "api_key", "")
        return str(api_key).strip()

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

    def _resolve_require_complete(self, value: Any) -> bool:
        if value is None:
            return False
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)) and value in {0, 1}:
            return bool(value)
        if not isinstance(value, str):
            raise ValueError("require_complete must be a boolean")

        key = value.strip().lower()
        if key in {"", "0", "false", "no", "n", "off"}:
            return False
        if key in {"1", "true", "yes", "y", "on"}:
            return True
        raise ValueError("require_complete must be a boolean")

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

    def _read_config_value(
        self,
        config: dict[str, Any],
        *,
        config_keys: list[str],
        env_keys: list[str],
        default: Any = None,
    ) -> Any:
        for config_key in config_keys:
            value = config.get(config_key)
            if value is None:
                continue
            if isinstance(value, str) and not value.strip():
                continue
            return value

        for env_key in env_keys:
            value = os.environ.get(env_key)
            if value is None:
                continue
            text = str(value).strip()
            if text:
                return text

        return default

    def _read_config_text(
        self,
        config: dict[str, Any],
        *,
        config_keys: list[str],
        env_keys: list[str],
    ) -> str:
        value = self._read_config_value(
            config,
            config_keys=config_keys,
            env_keys=env_keys,
            default="",
        )
        return str(value).strip() if value is not None else ""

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
