from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from core.models import MarketData


@dataclass(slots=True)
class QueryRequest:
    request_id: str
    exchange: str
    symbol: str = ""
    data_type: str = ""
    params: dict[str, Any] | None = None
    action: str = "query"
    symbols: list[str] | None = None
    data_types: list[str] | None = None
    client_id: str | None = None

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"action": self.action}
        if self.action == "status":
            return payload

        payload["exchange"] = self.exchange
        if self.action == "query":
            payload["symbol"] = self.symbol
            payload["data_type"] = self.data_type
        elif self.action in {"subscribe", "unsubscribe"}:
            payload["symbols"] = self.symbols or ([self.symbol] if self.symbol else [])
            payload["data_types"] = self.data_types or ([self.data_type] if self.data_type else [])
            if self.client_id is not None:
                payload["client_id"] = self.client_id

        if self.params is not None:
            payload["params"] = self.params
        return payload

    @classmethod
    def from_payload(cls, payload: dict[str, Any], request_id: str) -> "QueryRequest":
        action = payload.get("action", "query")
        if action not in {"query", "status", "subscribe", "unsubscribe"}:
            raise ValueError(f"unsupported action: {action}")

        if action == "status":
            return cls(
                request_id=request_id,
                action="status",
                exchange="__status__",
                symbol="__status__",
                data_type="status",
                params=None,
            )

        exchange = payload.get("exchange")
        if not isinstance(exchange, str) or not exchange:
            raise ValueError("exchange is required")

        params = payload.get("params")
        if params is not None and not isinstance(params, dict):
            raise ValueError("params must be a dict")

        if action == "query":
            symbol = payload.get("symbol")
            data_type = payload.get("data_type")

            if not isinstance(symbol, str) or not symbol:
                raise ValueError("symbol is required")
            if not isinstance(data_type, str) or not data_type:
                raise ValueError("data_type is required")

            return cls(
                request_id=request_id,
                action=action,
                exchange=exchange,
                symbol=symbol,
                data_type=data_type,
                params=params,
            )

        symbols_value = payload.get("symbols")
        if symbols_value is None:
            symbol_value = payload.get("symbol")
            if not isinstance(symbol_value, str) or not symbol_value:
                raise ValueError("symbols is required")
            symbols = [symbol_value]
        else:
            if not isinstance(symbols_value, list) or not symbols_value:
                raise ValueError("symbols must be a non-empty list[str]")
            if not all(isinstance(item, str) and item for item in symbols_value):
                raise ValueError("symbols must be a non-empty list[str]")
            symbols = list(symbols_value)

        data_types_value = payload.get("data_types")
        if data_types_value is None:
            data_type_value = payload.get("data_type")
            if data_type_value is None:
                data_types = ["ticker"]
            elif not isinstance(data_type_value, str) or not data_type_value:
                raise ValueError("data_type is required")
            else:
                data_types = [data_type_value]
        else:
            if not isinstance(data_types_value, list) or not data_types_value:
                raise ValueError("data_types must be a non-empty list[str]")
            if not all(isinstance(item, str) and item for item in data_types_value):
                raise ValueError("data_types must be a non-empty list[str]")
            data_types = list(data_types_value)

        client_id = payload.get("client_id")
        if client_id is not None and (not isinstance(client_id, str) or not client_id):
            raise ValueError("client_id must be a non-empty string")

        return cls(
            request_id=request_id,
            action=action,
            exchange=exchange,
            symbol=symbols[0],
            data_type=data_types[0],
            params=params,
            symbols=symbols,
            data_types=data_types,
            client_id=client_id,
        )


@dataclass(slots=True)
class QueryResponse:
    status: str
    request_id: str
    data: MarketData | dict[str, Any] | None = None
    meta: dict[str, Any] | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "status": self.status,
            "request_id": self.request_id,
        }

        if self.data is not None:
            payload["data"] = self.data.to_dict() if isinstance(self.data, MarketData) else self.data
        if self.meta is not None:
            payload["meta"] = self.meta
        if self.error is not None:
            payload["error"] = self.error

        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "QueryResponse":
        data = payload.get("data")
        if isinstance(data, dict) and "data_type" in data:
            try:
                data = MarketData.from_dict(data)
            except ValueError:
                pass

        return cls(
            status=payload.get("status", "error"),
            request_id=payload.get("request_id", ""),
            data=data,
            meta=payload.get("meta"),
            error=payload.get("error"),
        )

    @classmethod
    def success(
        cls,
        request_id: str,
        data: MarketData | dict[str, Any],
        meta: dict[str, Any] | None = None,
    ) -> "QueryResponse":
        return cls(status="ok", request_id=request_id, data=data, meta=meta)

    @classmethod
    def fail(cls, request_id: str, error: str) -> "QueryResponse":
        return cls(status="error", request_id=request_id, error=error)
