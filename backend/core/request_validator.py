from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from channels.base import QueryChannel, RealtimeChannel
from core.registry import ChannelRegistry
from transport.protocol import QueryRequest


@dataclass(slots=True)
class QueryValidationResult:
    channel: QueryChannel
    exchange: str
    symbol: str
    data_type: str
    params: dict[str, Any]


@dataclass(slots=True)
class RealtimeValidationResult:
    channel: RealtimeChannel
    exchange: str
    symbols: list[str]
    data_types: list[str]
    client_id: str | None


class RequestValidator:
    def __init__(self, registry: ChannelRegistry):
        self._registry = registry

    def validate_query(self, request: QueryRequest) -> QueryValidationResult:
        exchange = self._normalize_exchange(request.exchange)
        channels = self._registry.get_query_channels(exchange)
        if not channels:
            raise ValueError(f"No query channel available for exchange: {exchange}")

        channel = channels[0]
        normalized_exchange, normalized_symbol, normalized_data_type, normalized_params = (
            channel.validate_query(
                exchange=exchange,
                symbol=request.symbol,
                data_type=request.data_type,
                params=request.params,
            )
        )
        return QueryValidationResult(
            channel=channel,
            exchange=normalized_exchange,
            symbol=normalized_symbol,
            data_type=normalized_data_type,
            params=normalized_params,
        )

    def validate_realtime_subscription(self, request: QueryRequest) -> list[RealtimeValidationResult]:
        exchange = self._normalize_exchange(request.exchange)
        channels = self._registry.get_realtime_channels(exchange)
        if not channels:
            raise ValueError(f"No realtime channel available for exchange: {exchange}")

        request_symbols = request.symbols or ([request.symbol] if request.symbol else [])
        request_data_types = request.data_types or ([request.data_type] if request.data_type else ["ticker"])

        results: list[RealtimeValidationResult] = []
        for channel in channels:
            normalized_exchange, normalized_symbols, normalized_data_types = (
                channel.validate_subscription(
                    exchange=exchange,
                    symbols=request_symbols,
                    data_types=request_data_types,
                )
            )
            if not normalized_symbols:
                continue

            results.append(
                RealtimeValidationResult(
                    channel=channel,
                    exchange=normalized_exchange,
                    symbols=normalized_symbols,
                    data_types=normalized_data_types,
                    client_id=request.client_id,
                )
            )

        if not results:
            raise ValueError("no valid realtime subscriptions after validation")

        return results

    def _normalize_exchange(self, exchange: str) -> str:
        if not isinstance(exchange, str):
            raise ValueError("exchange is required")
        normalized = exchange.strip().lower()
        if not normalized:
            raise ValueError("exchange is required")
        return normalized

