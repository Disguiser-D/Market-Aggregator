from channels.base import QueryChannel, RealtimeChannel
from core.models import TickerData
from core.registry import ChannelRegistry


class DummyRealtime(RealtimeChannel):
    def get_supported_exchanges(self) -> list[str]:
        return ["binance"]

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None

    async def subscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        return None

    async def unsubscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        return None


class DummyQuery(QueryChannel):
    def get_supported_exchanges(self) -> list[str]:
        return ["okx"]

    async def query(self, exchange: str, symbol: str, data_type: str, params: dict | None = None):
        return TickerData(
            exchange=exchange,
            symbol=symbol,
            channel="dummy_query",
            timestamp=1.0,
            received_at=2.0,
            last_price=1.0,
            bid_price=1.0,
            ask_price=1.0,
            bid_size=1.0,
            ask_size=1.0,
            volume_24h=1.0,
            high_24h=1.0,
            low_24h=1.0,
            change_pct_24h=0.0,
        )


def test_registry_lookup() -> None:
    registry = ChannelRegistry()
    realtime = DummyRealtime(channel_id="rt", config={})
    query = DummyQuery(channel_id="q", config={})

    registry.register_channel(realtime, ["binance"])
    registry.register_channel(query, ["okx"])

    assert registry.get_channel("rt") is realtime
    assert registry.get_channel("q") is query
    assert registry.get_realtime_channels("binance") == [realtime]
    assert registry.get_query_channels("okx") == [query]
    assert registry.get_all_exchanges() == ["binance", "okx"]

