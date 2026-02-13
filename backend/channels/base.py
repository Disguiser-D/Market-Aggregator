from __future__ import annotations

from abc import ABC, abstractmethod
from enum import Enum
from typing import Any, Awaitable, Callable

from core.models import MarketData


class ChannelType(str, Enum):
    REALTIME = "realtime"
    QUERY = "query"


class ChannelStatus(str, Enum):
    IDLE = "idle"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    DISCONNECTED = "disconnected"
    RECONNECTING = "reconnecting"
    ERROR = "error"


class BaseChannel(ABC):
    def __init__(self, channel_id: str, config: dict):
        self.channel_id = channel_id
        self.config = config
        self.status = ChannelStatus.IDLE

    @property
    @abstractmethod
    def channel_type(self) -> ChannelType:
        ...

    @abstractmethod
    def get_supported_exchanges(self) -> list[str]:
        ...


class RealtimeChannel(BaseChannel):
    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id=channel_id, config=config)
        self._on_data: Callable[[MarketData], Awaitable[None]] | None = None

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.REALTIME

    @abstractmethod
    async def connect(self) -> None:
        ...

    @abstractmethod
    async def disconnect(self) -> None:
        ...

    @abstractmethod
    async def subscribe(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> None:
        ...

    @abstractmethod
    async def unsubscribe(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> None:
        ...

    def validate_subscription(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> tuple[str, list[str], list[str]]:
        return exchange, symbols, data_types

    async def run(self) -> None:
        return None

    def set_on_data_callback(
        self,
        callback: Callable[[MarketData], Awaitable[None]],
    ) -> None:
        self._on_data = callback

    async def emit_data(self, data: MarketData) -> None:
        if self._on_data:
            await self._on_data(data)


class QueryChannel(BaseChannel):
    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.QUERY

    @abstractmethod
    async def query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict | None = None,
    ) -> MarketData:
        ...

    def validate_query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[str, str, str, dict[str, Any]]:
        normalized_params = params or {}
        if not isinstance(normalized_params, dict):
            raise ValueError("params must be a dict")
        return exchange, symbol, data_type, normalized_params
