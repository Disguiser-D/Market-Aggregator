from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from core.models import MarketData


@dataclass(slots=True)
class QueryRequest:
    request_id: str
    exchange: str
    symbol: str
    data_type: str
    params: dict[str, Any] | None = None

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "action": "query",
            "exchange": self.exchange,
            "symbol": self.symbol,
            "data_type": self.data_type,
        }
        if self.params is not None:
            payload["params"] = self.params
        return payload

    @classmethod
    def from_payload(cls, payload: dict[str, Any], request_id: str) -> "QueryRequest":
        action = payload.get("action", "query")
        if action != "query":
            raise ValueError(f"unsupported action: {action}")

        exchange = payload.get("exchange")
        symbol = payload.get("symbol")
        data_type = payload.get("data_type")
        params = payload.get("params")

        if not isinstance(exchange, str) or not exchange:
            raise ValueError("exchange is required")
        if not isinstance(symbol, str) or not symbol:
            raise ValueError("symbol is required")
        if not isinstance(data_type, str) or not data_type:
            raise ValueError("data_type is required")
        if params is not None and not isinstance(params, dict):
            raise ValueError("params must be a dict")

        return cls(
            request_id=request_id,
            exchange=exchange,
            symbol=symbol,
            data_type=data_type,
            params=params,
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

