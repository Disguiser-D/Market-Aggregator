from __future__ import annotations

from dataclasses import asdict, dataclass, field, fields
from typing import Any, ClassVar


@dataclass
class MarketData:
    exchange: str
    symbol: str
    channel: str
    timestamp: float
    received_at: float

    data_type: ClassVar[str] = "market_data"

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["data_type"] = self.data_type
        return payload

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "MarketData":
        data_type = payload.get("data_type")
        model_cls = MODEL_BY_DATA_TYPE.get(data_type)
        if model_cls is None:
            raise ValueError(f"unsupported data_type: {data_type}")

        init_field_names = {f.name for f in fields(model_cls)}
        init_kwargs = {k: v for k, v in payload.items() if k in init_field_names}
        return model_cls(**init_kwargs)


@dataclass
class TickerData(MarketData):
    last_price: float
    bid_price: float
    ask_price: float
    bid_size: float
    ask_size: float
    volume_24h: float
    high_24h: float
    low_24h: float
    change_pct_24h: float

    data_type: ClassVar[str] = "ticker"


@dataclass
class OHLCVData(MarketData):
    interval: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    open_time: float
    close_time: float

    data_type: ClassVar[str] = "ohlcv"


@dataclass
class OrderBookData(MarketData):
    bids: list[list[float]] = field(default_factory=list)
    asks: list[list[float]] = field(default_factory=list)
    depth: int = 0

    data_type: ClassVar[str] = "orderbook"


@dataclass
class TradeData(MarketData):
    trades: list[dict[str, Any]] = field(default_factory=list)

    data_type: ClassVar[str] = "trades"


MODEL_BY_DATA_TYPE: dict[str, type[MarketData]] = {
    TickerData.data_type: TickerData,
    OHLCVData.data_type: OHLCVData,
    OrderBookData.data_type: OrderBookData,
    TradeData.data_type: TradeData,
}
